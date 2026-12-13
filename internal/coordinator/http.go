package coordinator

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"distributed-search/internal/crawl"
	"distributed-search/internal/model"
)

const (
	maxRequestBytes  = 16 * 1024 * 1024
	maxBulkDocuments = 1000
)

type Handler struct {
	coordinator *Coordinator
	mux         *http.ServeMux
}

func NewHandler(coordinator *Coordinator) http.Handler {
	handler := &Handler{coordinator: coordinator, mux: http.NewServeMux()}
	handler.mux.HandleFunc("GET /health", handler.health)
	handler.mux.HandleFunc("GET /shards", handler.shards)
	handler.mux.HandleFunc("GET /stats", handler.stats)
	handler.mux.HandleFunc("GET /search", handler.search)
	handler.mux.HandleFunc("POST /documents", handler.documents)
	handler.mux.HandleFunc("POST /crawl", handler.enqueueCrawl)
	handler.mux.HandleFunc("POST /internal/crawl/claim", handler.claimCrawl)
	handler.mux.HandleFunc("POST /internal/crawl/complete", handler.completeCrawl)
	return handler.mux
}

func (h *Handler) health(w http.ResponseWriter, r *http.Request) {
	status, shards := h.coordinator.Health(r.Context())
	writeJSON(w, status, map[string]interface{}{
		"status": healthLabel(status),
		"shards": shards,
	})
}

func (h *Handler) shards(w http.ResponseWriter, r *http.Request) {
	statuses := h.coordinator.ShardStatuses(r.Context())
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"count":  len(statuses),
		"shards": statuses,
	})
}

func (h *Handler) stats(w http.ResponseWriter, r *http.Request) {
	stats, err := h.coordinator.Stats(r.Context())
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

func (h *Handler) search(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query().Get("q")
	page, err := parseQueryInt(r.URL.Query().Get("page"), 1, maxSearchPage)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "page must be an integer between 1 and 1000"})
		return
	}
	size, err := parseQueryInt(r.URL.Query().Get("size"), 10, 100)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "size must be an integer between 1 and 100"})
		return
	}
	response, err := h.coordinator.Search(r.Context(), query, page, size)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrShardUnavailable) {
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, response)
}

func (h *Handler) documents(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Documents []model.Document `json:"documents"`
	}
	if !decodeJSON(w, r, &request) {
		return
	}
	if len(request.Documents) == 0 || len(request.Documents) > maxBulkDocuments {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "documents must contain between 1 and 1000 items"})
		return
	}
	accepted := 0
	for index, document := range request.Documents {
		if err := h.coordinator.Upsert(r.Context(), document); err != nil {
			status := http.StatusBadRequest
			if errors.Is(err, ErrShardUnavailable) {
				status = http.StatusServiceUnavailable
			}
			writeJSON(w, status, map[string]interface{}{
				"error":     err.Error(),
				"accepted":  accepted,
				"failed_at": index,
			})
			return
		}
		accepted++
	}
	writeJSON(w, http.StatusOK, map[string]int{"accepted": accepted})
}

func (h *Handler) enqueueCrawl(w http.ResponseWriter, r *http.Request) {
	var request struct {
		URLs  []string `json:"urls"`
		Depth int      `json:"depth"`
	}
	if !decodeJSON(w, r, &request) {
		return
	}
	if len(request.URLs) == 0 || len(request.URLs) > 100 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "urls must contain between 1 and 100 items"})
		return
	}
	added, err := h.coordinator.EnqueueURLs(request.URLs, request.Depth)
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, crawl.ErrQueueFull) {
			status = http.StatusTooManyRequests
		} else if errors.Is(err, ErrCrawlDisabled) {
			status = http.StatusServiceUnavailable
		}
		writeJSON(w, status, map[string]interface{}{"error": err.Error(), "enqueued": added})
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]int{"enqueued": added})
}

func (h *Handler) claimCrawl(w http.ResponseWriter, r *http.Request) {
	if !h.authorizeWorker(w, r) {
		return
	}
	task, err := h.coordinator.ClaimCrawlTask(time.Now().UTC())
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{"task": task})
}

func (h *Handler) completeCrawl(w http.ResponseWriter, r *http.Request) {
	if !h.authorizeWorker(w, r) {
		return
	}
	var request crawlCompleteRequest
	if !decodeJSON(w, r, &request) {
		return
	}
	if len(request.URL) > 4096 || len(request.DocumentURL) > 4096 || len(request.LeaseToken) > 128 ||
		len(request.Title) > 16*1024 || len(request.Content) > 2*1024*1024 ||
		len(request.Links) > 1000 || len(request.Error) > 4096 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "crawl completion exceeds a field size limit"})
		return
	}
	err := h.coordinator.CompleteCrawlTask(r.Context(), CrawlReport{
		URL: request.URL, DocumentURL: request.DocumentURL, LeaseToken: request.LeaseToken,
		Title: request.Title, Content: request.Content, Links: request.Links,
		Error: request.Error, Permanent: request.Permanent,
	}, time.Now().UTC())
	if err != nil {
		status := http.StatusBadRequest
		if errors.Is(err, ErrShardUnavailable) {
			status = http.StatusServiceUnavailable
		} else if errors.Is(err, crawl.ErrInvalidLease) || errors.Is(err, crawl.ErrNoActiveLease) {
			status = http.StatusConflict
		} else if errors.Is(err, crawl.ErrQueueFull) {
			status = http.StatusTooManyRequests
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "recorded"})
}

type crawlCompleteRequest struct {
	URL         string   `json:"url"`
	DocumentURL string   `json:"document_url,omitempty"`
	LeaseToken  string   `json:"lease_token"`
	Title       string   `json:"title,omitempty"`
	Content     string   `json:"content,omitempty"`
	Links       []string `json:"links,omitempty"`
	Error       string   `json:"error,omitempty"`
	Permanent   bool     `json:"permanent,omitempty"`
}

func (h *Handler) authorizeWorker(w http.ResponseWriter, r *http.Request) bool {
	if h.coordinator.workerToken == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "crawler worker API is not enabled"})
		return false
	}
	const prefix = "Bearer "
	header := r.Header.Get("Authorization")
	if !strings.HasPrefix(header, prefix) || !h.coordinator.AuthorizeWorker(strings.TrimPrefix(header, prefix)) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "valid worker bearer token is required"})
		return false
	}
	return true
}

func decodeJSON(w http.ResponseWriter, r *http.Request, destination interface{}) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON request: " + err.Error()})
		return false
	}
	var extra interface{}
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "request must contain exactly one JSON value"})
		return false
	}
	return true
}

func parseQueryInt(value string, fallback, maximum int) (int, error) {
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed < 1 || parsed > maximum {
		return 0, errors.New("value is outside the allowed range")
	}
	return parsed, nil
}

func healthLabel(status int) string {
	if status == http.StatusOK {
		return "ok"
	}
	return "degraded"
}

func writeJSON(w http.ResponseWriter, status int, value interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
