package search

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"

	"distributed-search/internal/model"
)

const (
	titleWeight = 2
	bm25K1      = 1.2
	bm25B       = 0.75
)

type TermFrequency struct {
	Title int `json:"title"`
	Body  int `json:"body"`
}

type GlobalStats struct {
	DocumentCount     int            `json:"document_count"`
	AverageDocLength  float64        `json:"average_document_length"`
	DocumentFrequency map[string]int `json:"document_frequency"`
}

type QueryStats struct {
	DocumentCount     int            `json:"document_count"`
	TotalDocLength    int64          `json:"total_document_length"`
	DocumentFrequency map[string]int `json:"document_frequency"`
	Generation        uint64         `json:"generation"`
}

type VectorStats struct {
	DocumentCount int    `json:"document_count"`
	Dimensions    int    `json:"dimensions"`
	Generation    uint64 `json:"generation"`
}

type Hit struct {
	Document model.Document `json:"document"`
	Score    float64        `json:"score"`
}

type documentTerms struct {
	title  map[string]int
	body   map[string]int
	length int
}

type Index struct {
	mu          sync.RWMutex
	documents   map[string]model.Document
	terms       map[string]documentTerms
	postings    map[string]map[string]TermFrequency
	docFreq     map[string]int
	vectors     map[string][]float32
	vectorDims  map[int]int
	totalLength int64
	generation  uint64
}

func NewIndex() *Index {
	return &Index{
		documents:  make(map[string]model.Document),
		terms:      make(map[string]documentTerms),
		postings:   make(map[string]map[string]TermFrequency),
		docFreq:    make(map[string]int),
		vectors:    make(map[string][]float32),
		vectorDims: make(map[int]int),
	}
}

func (i *Index) Upsert(doc model.Document) bool {
	titleTerms := countTerms(doc.Title)
	bodyTerms := countTerms(doc.Content)
	length := weightedLength(titleTerms, bodyTerms)

	i.mu.Lock()
	defer i.mu.Unlock()

	if old, ok := i.documents[doc.ID]; ok {
		if sameDocument(old, doc) {
			return false
		}
		i.removeDocumentTerms(doc.ID)
	}
	doc.Embedding = append([]float32(nil), doc.Embedding...)

	i.documents[doc.ID] = doc
	if len(doc.Embedding) > 0 {
		i.vectors[doc.ID] = doc.Embedding
		i.vectorDims[len(doc.Embedding)]++
	}
	i.terms[doc.ID] = documentTerms{title: titleTerms, body: bodyTerms, length: length}
	i.totalLength += int64(length)
	for term, frequency := range titleTerms {
		postings := i.postings[term]
		if postings == nil {
			postings = make(map[string]TermFrequency)
			i.postings[term] = postings
		}
		entry := postings[doc.ID]
		entry.Title = frequency
		postings[doc.ID] = entry
	}
	for term, frequency := range bodyTerms {
		postings := i.postings[term]
		if postings == nil {
			postings = make(map[string]TermFrequency)
			i.postings[term] = postings
		}
		entry := postings[doc.ID]
		entry.Body = frequency
		postings[doc.ID] = entry
	}
	for term := range combinedTerms(titleTerms, bodyTerms) {
		i.docFreq[term]++
	}
	i.generation++
	return true
}

func sameDocument(left, right model.Document) bool {
	if left.ID != right.ID || left.URL != right.URL || left.Title != right.Title ||
		left.Content != right.Content || !left.UpdatedAt.Equal(right.UpdatedAt) ||
		len(left.Embedding) != len(right.Embedding) {
		return false
	}
	for index := range left.Embedding {
		if left.Embedding[index] != right.Embedding[index] {
			return false
		}
	}
	return true
}

func (i *Index) removeDocumentTerms(id string) {
	oldTerms := i.terms[id]
	i.totalLength -= int64(oldTerms.length)
	for term := range combinedTerms(oldTerms.title, oldTerms.body) {
		delete(i.postings[term], id)
		i.docFreq[term]--
		if i.docFreq[term] == 0 {
			delete(i.docFreq, term)
			delete(i.postings, term)
		}
	}
	delete(i.terms, id)
	if oldVector, ok := i.vectors[id]; ok {
		dimension := len(oldVector)
		i.vectorDims[dimension]--
		if i.vectorDims[dimension] == 0 {
			delete(i.vectorDims, dimension)
		}
		delete(i.vectors, id)
	}
}

func (i *Index) VectorStats() VectorStats {
	i.mu.RLock()
	defer i.mu.RUnlock()
	dimensions := 0
	switch len(i.vectorDims) {
	case 0:
		dimensions = 0
	case 1:
		for dimension := range i.vectorDims {
			dimensions = dimension
		}
	default:
		dimensions = -1
	}
	return VectorStats{
		DocumentCount: len(i.vectors),
		Dimensions:    dimensions,
		Generation:    i.generation,
	}
}

func (i *Index) CanUpsertEmbedding(id string, dimensions int) error {
	i.mu.RLock()
	defer i.mu.RUnlock()
	for docID, vector := range i.vectors {
		if docID != id && len(vector) != dimensions {
			return fmt.Errorf("embedding dimension %d does not match shard dimension %d", dimensions, len(vector))
		}
	}
	return nil
}

func (i *Index) SemanticSearch(queryVector []float32, limit int) ([]Hit, int, error) {
	if err := model.ValidateEmbedding(queryVector); err != nil {
		return nil, 0, err
	}
	if limit <= 0 {
		return []Hit{}, 0, nil
	}

	i.mu.RLock()
	defer i.mu.RUnlock()
	if len(i.vectorDims) > 1 {
		return nil, 0, errors.New("shard contains vectors with inconsistent dimensions")
	}
	for dimensions := range i.vectorDims {
		if dimensions != len(queryVector) {
			return nil, 0, fmt.Errorf("query vector has %d dimensions, shard expects %d", len(queryVector), dimensions)
		}
	}

	queryNorm := vectorNorm(queryVector)
	hits := make([]Hit, 0, len(i.vectors))
	for id, vector := range i.vectors {
		score := cosineSimilarity(queryVector, queryNorm, vector)
		document := i.documents[id]
		document.Content = makeSnippet(document.Content, 320)
		document.Embedding = nil
		hits = append(hits, Hit{Document: document, Score: score})
	}
	total := len(hits)
	sort.Slice(hits, func(a, b int) bool {
		if hits[a].Score == hits[b].Score {
			return hits[a].Document.ID < hits[b].Document.ID
		}
		return hits[a].Score > hits[b].Score
	})
	if len(hits) > limit {
		hits = hits[:limit]
	}
	return hits, total, nil
}

func (i *Index) QueryStats(query string) QueryStats {
	terms := uniqueTerms(query)
	i.mu.RLock()
	defer i.mu.RUnlock()

	frequencies := make(map[string]int, len(terms))
	for _, term := range terms {
		frequencies[term] = i.docFreq[term]
	}
	return QueryStats{
		DocumentCount:     len(i.documents),
		TotalDocLength:    i.totalLength,
		DocumentFrequency: frequencies,
		Generation:        i.generation,
	}
}

func (i *Index) Search(query string, stats GlobalStats, limit int) ([]Hit, int) {
	if limit <= 0 {
		return []Hit{}, 0
	}
	queryTerms := uniqueTerms(query)
	if len(queryTerms) == 0 {
		return []Hit{}, 0
	}

	i.mu.RLock()
	defer i.mu.RUnlock()

	scores := make(map[string]float64)
	for _, term := range queryTerms {
		postings := i.postings[term]
		df := stats.DocumentFrequency[term]
		if len(postings) == 0 || df <= 0 || stats.DocumentCount <= 0 {
			continue
		}
		idf := math.Log(1 + (float64(stats.DocumentCount-df)+0.5)/(float64(df)+0.5))
		for id, frequency := range postings {
			tf := float64(frequency.Title*titleWeight + frequency.Body)
			docLength := float64(i.terms[id].length)
			averageLength := stats.AverageDocLength
			if averageLength <= 0 {
				averageLength = 1
			}
			normalizer := tf + bm25K1*(1-bm25B+bm25B*docLength/averageLength)
			scores[id] += idf * tf * (bm25K1 + 1) / normalizer
		}
	}

	hits := make([]Hit, 0, len(scores))
	for id, score := range scores {
		document := i.documents[id]
		document.Content = makeSnippet(document.Content, 320)
		document.Embedding = nil
		hits = append(hits, Hit{Document: document, Score: score})
	}
	totalHits := len(hits)
	sort.Slice(hits, func(a, b int) bool {
		if hits[a].Score == hits[b].Score {
			return hits[a].Document.ID < hits[b].Document.ID
		}
		return hits[a].Score > hits[b].Score
	})
	if len(hits) > limit {
		hits = hits[:limit]
	}
	return hits, totalHits
}

func makeSnippet(content string, maxRunes int) string {
	runes := []rune(content)
	if len(runes) <= maxRunes {
		return content
	}
	return string(runes[:maxRunes]) + "..."
}

func (i *Index) Stats() QueryStats {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return QueryStats{
		DocumentCount:  len(i.documents),
		TotalDocLength: i.totalLength,
		Generation:     i.generation,
	}
}

func (i *Index) Get(id string) (model.Document, bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	doc, ok := i.documents[id]
	doc.Embedding = append([]float32(nil), doc.Embedding...)
	return doc, ok
}

func countTerms(text string) map[string]int {
	counts := make(map[string]int)
	for _, term := range Tokenize(text) {
		counts[term]++
	}
	return counts
}

func weightedLength(title, body map[string]int) int {
	length := 0
	for _, frequency := range title {
		length += frequency * titleWeight
	}
	for _, frequency := range body {
		length += frequency
	}
	return length
}

func combinedTerms(title, body map[string]int) map[string]struct{} {
	terms := make(map[string]struct{}, len(title)+len(body))
	for term := range title {
		terms[term] = struct{}{}
	}
	for term := range body {
		terms[term] = struct{}{}
	}
	return terms
}

func vectorNorm(vector []float32) float64 {
	var sum float64
	for _, value := range vector {
		sum += float64(value) * float64(value)
	}
	return math.Sqrt(sum)
}

func cosineSimilarity(query []float32, queryNorm float64, document []float32) float64 {
	var dot, documentNormSquared float64
	for index, value := range query {
		docValue := float64(document[index])
		dot += float64(value) * docValue
		documentNormSquared += docValue * docValue
	}
	if documentNormSquared == 0 {
		return 0
	}
	return dot / (queryNorm * math.Sqrt(documentNormSquared))
}

func MergeQueryStats(stats []QueryStats, query string) GlobalStats {
	terms := uniqueTerms(query)
	merged := GlobalStats{DocumentFrequency: make(map[string]int, len(terms))}
	for _, shard := range stats {
		merged.DocumentCount += shard.DocumentCount
		merged.AverageDocLength += float64(shard.TotalDocLength)
		for _, term := range terms {
			merged.DocumentFrequency[term] += shard.DocumentFrequency[term]
		}
	}
	if merged.DocumentCount > 0 {
		merged.AverageDocLength /= float64(merged.DocumentCount)
	}
	return merged
}

func NormalizeQuery(query string) string {
	return strings.Join(uniqueTerms(query), " ")
}
