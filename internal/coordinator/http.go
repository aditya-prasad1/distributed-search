package coordinator

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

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
	page, err := parseQueryInt(r.URL.Query().Get("page"), 1, 10000)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "page must be an integer between 1 and 10000"})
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
