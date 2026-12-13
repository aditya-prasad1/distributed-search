package shard

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"distributed-search/internal/model"
	"distributed-search/internal/search"
)

type Store struct {
	mu    sync.RWMutex
	file  *os.File
	index *search.Index
}

func OpenStore(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create shard data directory: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open shard document log: %w", err)
	}
	store := &Store{file: file, index: search.NewIndex()}
	if err := store.replay(); err != nil {
		file.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) replay() error {
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind shard document log: %w", err)
	}
	reader := bufio.NewReader(s.file)
	var offset int64
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			terminated := line[len(line)-1] == '\n'
			record := line
			if terminated {
				record = line[:len(line)-1]
			}
			var doc model.Document
			if err := json.Unmarshal(record, &doc); err != nil {
				if readErr == io.EOF && !terminated {
					if err := s.file.Truncate(offset); err != nil {
						return fmt.Errorf("truncate incomplete final shard record: %w", err)
					}
					break
				}
				return fmt.Errorf("decode shard document log at byte %d: %w", offset, err)
			}
			doc, err := model.NormalizeDocument(doc)
			if err != nil {
				return fmt.Errorf("validate shard document log at byte %d: %w", offset, err)
			}
			if len(doc.Embedding) > 0 {
				if err := s.index.CanUpsertEmbedding(doc.ID, len(doc.Embedding)); err != nil {
					return fmt.Errorf("validate shard embedding dimensions at byte %d: %w", offset, err)
				}
			}
			s.index.Upsert(doc)
			offset += int64(len(line))
			if readErr == io.EOF && !terminated {
				if _, err := s.file.WriteAt([]byte{'\n'}, offset); err != nil {
					return fmt.Errorf("finish final shard log record: %w", err)
				}
				if err := s.file.Sync(); err != nil {
					return fmt.Errorf("sync final shard log record: %w", err)
				}
				offset++
				break
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return fmt.Errorf("read shard document log: %w", readErr)
		}
	}
	if _, err := s.file.Seek(0, io.SeekEnd); err != nil {
		return fmt.Errorf("seek shard document log: %w", err)
	}
	return nil
}

func (s *Store) Upsert(input model.Document) (bool, error) {
	doc, err := model.NormalizeDocument(input)
	if err != nil {
		return false, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return false, errors.New("shard store is closed")
	}
	if len(doc.Embedding) > 0 {
		if err := s.index.CanUpsertEmbedding(doc.ID, len(doc.Embedding)); err != nil {
			return false, err
		}
	}
	if existing, ok := s.index.Get(doc.ID); ok &&
		existing.URL == doc.URL && existing.Title == doc.Title && existing.Content == doc.Content &&
		sameEmbedding(existing.Embedding, doc.Embedding) {
		return false, nil
	}
	if input.UpdatedAt.IsZero() {
		doc.UpdatedAt = time.Now().UTC()
	}

	encoded, err := json.Marshal(doc)
	if err != nil {
		return false, fmt.Errorf("encode document: %w", err)
	}
	offset, err := s.file.Seek(0, io.SeekEnd)
	if err != nil {
		return false, fmt.Errorf("seek shard document log: %w", err)
	}
	record := append(encoded, '\n')
	written, err := s.file.Write(record)
	if err != nil || written != len(record) {
		if err == nil {
			err = io.ErrShortWrite
		}
		_ = s.file.Truncate(offset)
		_, _ = s.file.Seek(0, io.SeekEnd)
		return false, fmt.Errorf("append shard document log: %w", err)
	}
	if err := s.file.Sync(); err != nil {
		_ = s.file.Truncate(offset)
		_, _ = s.file.Seek(0, io.SeekEnd)
		return false, fmt.Errorf("sync shard document log: %w", err)
	}
	return s.index.Upsert(doc), nil
}

func sameEmbedding(left, right []float32) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}

func (s *Store) QueryStats(query string) search.QueryStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.index.QueryStats(query)
}

func (s *Store) Stats() search.QueryStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.index.Stats()
}

func (s *Store) VectorStats() search.VectorStats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.index.VectorStats()
}

func (s *Store) SemanticSearch(vector []float32, generation uint64, limit int) ([]search.Hit, int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	current := s.index.Stats()
	if current.Generation != generation {
		return nil, 0, ErrStaleGeneration
	}
	return s.index.SemanticSearch(vector, limit)
}

func (s *Store) Search(query string, stats search.GlobalStats, generation uint64, limit int) ([]search.Hit, int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	current := s.index.Stats()
	if current.Generation != generation {
		return nil, 0, ErrStaleGeneration
	}
	hits, total := s.index.Search(query, stats, limit)
	return hits, total, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

var ErrStaleGeneration = errors.New("index generation changed")
