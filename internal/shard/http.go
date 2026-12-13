package shard

import (
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strings"

	"distributed-search/internal/model"
	"distributed-search/internal/search"
)

const (
	maxRequestBytes = 8 * 1024 * 1024
	maxSearchLimit  = 10000
)

type Handler struct {
	store *Store
	mux   *http.ServeMux
}

func NewHandler(store *Store) http.Handler {
	handler := &Handler{store: store, mux: http.NewServeMux()}
	handler.mux.HandleFunc("GET /health", handler.health)
	handler.mux.HandleFunc("GET /stats", handler.stats)
	handler.mux.HandleFunc("GET /query-stats", handler.queryStats)
	handler.mux.HandleFunc("GET /vector-stats", handler.vectorStats)
	handler.mux.HandleFunc("POST /documents", handler.upsertDocuments)
	handler.mux.HandleFunc("POST /search", handler.search)
	handler.mux.HandleFunc("POST /semantic-search", handler.semanticSearch)
	return handler.mux
}

func (h *Handler) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *Handler) stats(w http.ResponseWriter, _ *http.Request) {
	stats := h.store.Stats()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"document_count":        stats.DocumentCount,
		"total_document_length": stats.TotalDocLength,
		"generation":            stats.Generation,
	})
}

func (h *Handler) queryStats(w http.ResponseWriter, r *http.Request) {
	query, ok := readQuery(w, r)
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, h.store.QueryStats(query))
}

func (h *Handler) vectorStats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, h.store.VectorStats())
}

type documentsRequest struct {
	Documents []model.Document `json:"documents"`
}

func (h *Handler) upsertDocuments(w http.ResponseWriter, r *http.Request) {
	var request documentsRequest
	if !decodeJSON(w, r, &request) {
		return
	}
	if len(request.Documents) == 0 || len(request.Documents) > 1000 {
		writeError(w, http.StatusBadRequest, "documents must contain between 1 and 1000 items")
		return
	}
	for _, doc := range request.Documents {
		if _, err := model.NormalizeDocument(doc); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
	}

	updated := 0
	for idx, doc := range request.Documents {
		changed, err := h.store.Upsert(doc)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]interface{}{
				"error":    err.Error(),
				"accepted": idx,
				"updated":  updated,
			})
			return
		}
		if changed {
			updated++
		}
	}
	writeJSON(w, http.StatusOK, map[string]int{
		"accepted": len(request.Documents),
		"updated":  updated,
	})
}

type searchRequest struct {
	Query              string             `json:"query"`
	Stats              search.GlobalStats `json:"stats"`
	ExpectedGeneration uint64             `json:"expected_generation"`
	Limit              int                `json:"limit"`
}

func (h *Handler) search(w http.ResponseWriter, r *http.Request) {
	var request searchRequest
	if !decodeJSON(w, r, &request) {
		return
	}
	request.Query = strings.TrimSpace(request.Query)
	if request.Query == "" || len(request.Query) > 1024 {
		writeError(w, http.StatusBadRequest, "query must contain between 1 and 1024 bytes")
		return
	}
	if request.Limit < 1 || request.Limit > maxSearchLimit {
		writeError(w, http.StatusBadRequest, "limit must be between 1 and 10000")
		return
	}
	if request.Stats.DocumentCount < 0 ||
		request.Stats.AverageDocLength < 0 ||
		math.IsNaN(request.Stats.AverageDocLength) ||
		math.IsInf(request.Stats.AverageDocLength, 0) {
		writeError(w, http.StatusBadRequest, "invalid global search statistics")
		return
	}
	for _, frequency := range request.Stats.DocumentFrequency {
		if frequency < 0 || frequency > request.Stats.DocumentCount {
			writeError(w, http.StatusBadRequest, "invalid global term document frequency")
			return
		}
	}
	hits, total, err := h.store.Search(request.Query, request.Stats, request.ExpectedGeneration, request.Limit)
	if errors.Is(err, ErrStaleGeneration) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"hits": hits, "total_hits": total})
}

type semanticSearchRequest struct {
	Vector             []float32 `json:"vector"`
	ExpectedGeneration uint64    `json:"expected_generation"`
	Limit              int       `json:"limit"`
}

func (h *Handler) semanticSearch(w http.ResponseWriter, r *http.Request) {
	var request semanticSearchRequest
	if !decodeJSON(w, r, &request) {
		return
	}
	if err := model.ValidateEmbedding(request.Vector); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if request.Limit < 1 || request.Limit > maxSearchLimit {
		writeError(w, http.StatusBadRequest, "limit must be between 1 and 10000")
		return
	}
	hits, total, err := h.store.SemanticSearch(request.Vector, request.ExpectedGeneration, request.Limit)
	if errors.Is(err, ErrStaleGeneration) {
		writeError(w, http.StatusConflict, err.Error())
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"hits": hits, "total_hits": total})
}

func readQuery(w http.ResponseWriter, r *http.Request) (string, bool) {
	query := strings.TrimSpace(r.URL.Query().Get("q"))
	if query == "" || len(query) > 1024 {
		writeError(w, http.StatusBadRequest, "q must contain between 1 and 1024 bytes")
		return "", false
	}
	return query, true
}

func decodeJSON(w http.ResponseWriter, r *http.Request, destination interface{}) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON request: "+err.Error())
		return false
	}
	var extra interface{}
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "request must contain exactly one JSON value")
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, value interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}
