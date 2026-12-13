package model

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"
	"time"
)

var ErrInvalidDocument = errors.New("invalid document")

type Document struct {
	ID        string    `json:"id"`
	URL       string    `json:"url"`
	Title     string    `json:"title"`
	Content   string    `json:"content"`
	Embedding []float32 `json:"embedding,omitempty"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
}

func NormalizeDocument(doc Document) (Document, error) {
	doc.URL = strings.TrimSpace(doc.URL)
	doc.Title = strings.TrimSpace(doc.Title)
	doc.Content = strings.TrimSpace(doc.Content)
	doc.ID = strings.TrimSpace(doc.ID)
	if len(doc.Embedding) > 0 {
		if err := ValidateEmbedding(doc.Embedding); err != nil {
			return Document{}, fmt.Errorf("%w: %v", ErrInvalidDocument, err)
		}
		doc.Embedding = append([]float32(nil), doc.Embedding...)
	}

	if len(doc.ID) > 256 || len(doc.URL) > 4096 || len(doc.Title) > 16*1024 || len(doc.Content) > 2*1024*1024 {
		return Document{}, fmt.Errorf("%w: a field exceeds its maximum size", ErrInvalidDocument)
	}
	if doc.URL != "" {
		canonicalURL, err := CanonicalizeURL(doc.URL)
		if err != nil {
			return Document{}, fmt.Errorf("%w: %v", ErrInvalidDocument, err)
		}
		doc.URL = canonicalURL
	}
	if doc.ID == "" && doc.URL != "" {
		doc.ID = IDFromURL(doc.URL)
	}
	if doc.ID == "" || doc.Title == "" && doc.Content == "" {
		return Document{}, fmt.Errorf("%w: id and at least one of title or content are required", ErrInvalidDocument)
	}
	if doc.UpdatedAt.IsZero() {
		doc.UpdatedAt = time.Now().UTC()
	}
	return doc, nil
}

func ValidateEmbedding(vector []float32) error {
	if len(vector) == 0 || len(vector) > 2048 {
		return errors.New("embedding must contain between 1 and 2048 dimensions")
	}
	var normSquared float64
	for _, value := range vector {
		if math.IsNaN(float64(value)) || math.IsInf(float64(value), 0) {
			return errors.New("embedding values must be finite")
		}
		normSquared += float64(value) * float64(value)
	}
	if normSquared < 1e-12 {
		return errors.New("embedding vector must not be all zero")
	}
	return nil
}

func CanonicalizeURL(rawURL string) (string, error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", err
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", errors.New("URL scheme must be http or https")
	}
	if parsed.Hostname() == "" || parsed.User != nil {
		return "", errors.New("URL must have a host and must not contain credentials")
	}
	parsed.Host = strings.ToLower(parsed.Host)
	parsed.Fragment = ""
	parsed.RawFragment = ""
	if parsed.Path == "" {
		parsed.Path = "/"
	}
	return parsed.String(), nil
}

func IDFromURL(canonicalURL string) string {
	sum := sha256.Sum256([]byte(canonicalURL))
	return hex.EncodeToString(sum[:])
}
