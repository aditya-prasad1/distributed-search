package crawl

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"distributed-search/internal/model"
)

var (
	ErrQueueFull     = errors.New("crawl queue capacity reached")
	ErrInvalidLease  = errors.New("crawl task lease is invalid or expired")
	ErrNoActiveLease = errors.New("crawl task is not currently leased")
	ErrQueueClosed   = errors.New("crawl queue is closed")
)

type Task struct {
	URL         string    `json:"url"`
	Depth       int       `json:"depth"`
	Status      string    `json:"status"`
	Attempts    int       `json:"attempts"`
	LeaseToken  string    `json:"lease_token,omitempty"`
	LeaseUntil  time.Time `json:"lease_until,omitempty"`
	NextAttempt time.Time `json:"next_attempt,omitempty"`
	LastError   string    `json:"last_error,omitempty"`
}

type QueueConfig struct {
	Path        string
	MaxTasks    int
	MaxAttempts int
	LeaseTime   time.Duration
}

type Queue struct {
	mu          sync.Mutex
	file        *os.File
	tasks       map[string]Task
	maxTasks    int
	maxAttempts int
	leaseTime   time.Duration
}

type queueEvent struct {
	Type      string    `json:"type"`
	Task      Task      `json:"task,omitempty"`
	Tasks     []Task    `json:"tasks,omitempty"`
	URL       string    `json:"url,omitempty"`
	Token     string    `json:"token,omitempty"`
	Error     string    `json:"error,omitempty"`
	RetryAt   time.Time `json:"retry_at,omitempty"`
	Completed time.Time `json:"completed,omitempty"`
}

func OpenQueue(config QueueConfig) (*Queue, error) {
	if config.Path == "" {
		return nil, errors.New("crawl queue path is required")
	}
	if config.MaxTasks > 1000000 {
		return nil, errors.New("crawl queue capacity cannot exceed 1000000 tasks")
	}
	if config.MaxTasks < 1 {
		config.MaxTasks = 100000
	}
	if config.MaxAttempts > 20 {
		return nil, errors.New("crawl attempts cannot exceed 20")
	}
	if config.MaxAttempts < 1 {
		config.MaxAttempts = 3
	}
	if config.LeaseTime > 24*time.Hour {
		return nil, errors.New("crawl lease time cannot exceed 24 hours")
	}
	if config.LeaseTime <= 0 {
		config.LeaseTime = 2 * time.Minute
	}
	if err := os.MkdirAll(filepath.Dir(config.Path), 0o755); err != nil {
		return nil, fmt.Errorf("create crawl queue directory: %w", err)
	}
	file, err := os.OpenFile(config.Path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open crawl queue: %w", err)
	}
	queue := &Queue{
		file: file, tasks: make(map[string]Task), maxTasks: config.MaxTasks,
		maxAttempts: config.MaxAttempts, leaseTime: config.LeaseTime,
	}
	if err := queue.replay(); err != nil {
		_ = file.Close()
		return nil, err
	}
	return queue, nil
}

func (q *Queue) replay() error {
	if _, err := q.file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("rewind crawl queue: %w", err)
	}
	reader := bufio.NewReader(q.file)
	var offset int64
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			terminated := line[len(line)-1] == '\n'
			record := line
			if terminated {
				record = line[:len(line)-1]
			}
			var event queueEvent
			if err := json.Unmarshal(record, &event); err != nil {
				if readErr == io.EOF && !terminated {
					if err := q.file.Truncate(offset); err != nil {
						return fmt.Errorf("truncate incomplete crawl queue event: %w", err)
					}
					break
				}
				return fmt.Errorf("decode crawl queue event at byte %d: %w", offset, err)
			}
			if err := validateQueueEvent(event); err != nil {
				return fmt.Errorf("invalid crawl queue event at byte %d: %w", offset, err)
			}
			q.apply(event)
			offset += int64(len(line))
			if readErr == io.EOF && !terminated {
				if _, err := q.file.WriteAt([]byte{'\n'}, offset); err != nil {
					return fmt.Errorf("finish final crawl queue event: %w", err)
				}
				if err := q.file.Sync(); err != nil {
					return fmt.Errorf("sync final crawl queue event: %w", err)
				}
				break
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return fmt.Errorf("read crawl queue: %w", readErr)
		}
	}
	if _, err := q.file.Seek(0, io.SeekEnd); err != nil {
		return fmt.Errorf("seek crawl queue: %w", err)
	}
	return nil
}

func (q *Queue) apply(event queueEvent) {
	switch event.Type {
	case "enqueue", "lease", "fail":
		q.tasks[event.Task.URL] = event.Task
	case "complete_with_links":
		q.tasks[event.Task.URL] = event.Task
		for _, task := range event.Tasks {
			q.tasks[task.URL] = task
		}
	}
}

func (q *Queue) append(event queueEvent) error {
	if q.file == nil {
		return ErrQueueClosed
	}
	if err := validateQueueEvent(event); err != nil {
		return err
	}
	encoded, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode crawl queue event: %w", err)
	}
	offset, err := q.file.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("seek crawl queue: %w", err)
	}
	record := append(encoded, '\n')
	written, err := q.file.Write(record)
	if err != nil || written != len(record) {
		if err == nil {
			err = io.ErrShortWrite
		}
		_ = q.file.Truncate(offset)
		_, _ = q.file.Seek(0, io.SeekEnd)
		return fmt.Errorf("append crawl queue: %w", err)
	}
	if err := q.file.Sync(); err != nil {
		_ = q.file.Truncate(offset)
		_, _ = q.file.Seek(0, io.SeekEnd)
		return fmt.Errorf("sync crawl queue: %w", err)
	}
	q.apply(event)
	return nil
}

func validateQueueEvent(event queueEvent) error {
	validTask := func(task Task, expectedStatus string) error {
		if task.Status != expectedStatus {
			return fmt.Errorf("task status must be %q", expectedStatus)
		}
		canonical, err := model.CanonicalizeURL(task.URL)
		if err != nil || canonical != task.URL {
			return errors.New("task URL is not canonical")
		}
		return nil
	}
	switch event.Type {
	case "enqueue":
		return validTask(event.Task, "queued")
	case "lease":
		if err := validTask(event.Task, "leased"); err != nil {
			return err
		}
		if event.Task.LeaseToken == "" || event.Task.LeaseUntil.IsZero() {
			return errors.New("leased task must contain a token and expiry")
		}
	case "fail":
		if event.Task.Status != "queued" && event.Task.Status != "failed" {
			return errors.New("failed task must be queued for retry or terminally failed")
		}
		canonical, err := model.CanonicalizeURL(event.Task.URL)
		if err != nil || canonical != event.Task.URL {
			return errors.New("failed task URL is invalid")
		}
	case "complete_with_links":
		if err := validTask(event.Task, "completed"); err != nil {
			return err
		}
		for _, task := range event.Tasks {
			if err := validTask(task, "queued"); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("unknown event type %q", event.Type)
	}
	return nil
}

func (q *Queue) Enqueue(urls []string, depth int) (int, error) {
	if depth < 0 || depth > 100 {
		return 0, errors.New("crawl depth must be between 0 and 100")
	}
	canonical := make([]string, 0, len(urls))
	seen := make(map[string]struct{}, len(urls))
	for _, rawURL := range urls {
		normalized, err := model.CanonicalizeURL(rawURL)
		if err != nil {
			return 0, fmt.Errorf("invalid crawl URL %q: %w", rawURL, err)
		}
		if _, ok := seen[normalized]; ok {
			continue
		}
		seen[normalized] = struct{}{}
		canonical = append(canonical, normalized)
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	if q.file == nil {
		return 0, ErrQueueClosed
	}
	outstanding := 0
	for _, task := range q.tasks {
		if task.Status == "queued" || task.Status == "leased" {
			outstanding++
		}
	}
	added := 0
	for _, normalized := range canonical {
		if _, exists := q.tasks[normalized]; exists {
			continue
		}
		if outstanding >= q.maxTasks {
			return added, ErrQueueFull
		}
		task := Task{URL: normalized, Depth: depth, Status: "queued"}
		if err := q.append(queueEvent{Type: "enqueue", Task: task}); err != nil {
			return added, err
		}
		added++
		outstanding++
	}
	return added, nil
}

func (q *Queue) Claim(now time.Time) (*Task, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.file == nil {
		return nil, ErrQueueClosed
	}
	urls := make([]string, 0, len(q.tasks))
	for rawURL := range q.tasks {
		urls = append(urls, rawURL)
	}
	sort.Strings(urls)
	for _, rawURL := range urls {
		task := q.tasks[rawURL]
		if task.Status == "queued" && task.NextAttempt.After(now) {
			continue
		}
		if task.Status != "queued" && !(task.Status == "leased" && !task.LeaseUntil.After(now)) {
			continue
		}
		if task.Attempts >= q.maxAttempts {
			task.Status = "failed"
			task.LastError = "maximum attempts reached after worker lease expired"
			task.LeaseToken = ""
			task.LeaseUntil = time.Time{}
			if err := q.append(queueEvent{Type: "fail", Task: task}); err != nil {
				return nil, err
			}
			continue
		}
		token, err := newLeaseToken()
		if err != nil {
			return nil, err
		}
		task.Status = "leased"
		task.Attempts++
		task.LeaseToken = token
		task.LeaseUntil = now.Add(q.leaseTime)
		if err := q.append(queueEvent{Type: "lease", Task: task}); err != nil {
			return nil, err
		}
		return &task, nil
	}
	return nil, nil
}

func (q *Queue) Complete(rawURL, token string, now time.Time) error {
	return q.CompleteAndEnqueue(rawURL, token, nil, 0, now)
}

func (q *Queue) Lookup(rawURL string) (*Task, error) {
	canonical, err := model.CanonicalizeURL(rawURL)
	if err != nil {
		return nil, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.file == nil {
		return nil, ErrQueueClosed
	}
	task, ok := q.tasks[canonical]
	if !ok {
		return nil, errors.New("crawl task does not exist")
	}
	return &task, nil
}

func (q *Queue) CompleteAndEnqueue(rawURL, token string, discovered []string, depth int, now time.Time) error {
	canonical, err := model.CanonicalizeURL(rawURL)
	if err != nil {
		return err
	}
	if depth < 0 || depth > 100 {
		return errors.New("crawl depth must be between 0 and 100")
	}
	normalizedLinks := make([]string, 0, len(discovered))
	seen := make(map[string]struct{}, len(discovered))
	for _, rawLink := range discovered {
		link, err := model.CanonicalizeURL(rawLink)
		if err != nil {
			return fmt.Errorf("invalid discovered URL %q: %w", rawLink, err)
		}
		if _, ok := seen[link]; ok || link == canonical {
			continue
		}
		seen[link] = struct{}{}
		normalizedLinks = append(normalizedLinks, link)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.file == nil {
		return ErrQueueClosed
	}
	task, ok := q.tasks[canonical]
	if !ok {
		return errors.New("crawl task does not exist")
	}
	if task.Status != "leased" {
		return ErrNoActiveLease
	}
	if token == "" || task.LeaseToken != token {
		return ErrInvalidLease
	}
	if !task.LeaseUntil.After(now) {
		return ErrInvalidLease
	}
	task.Status = "completed"
	task.LeaseToken = ""
	task.LeaseUntil = time.Time{}
	outstanding := 0
	for existingURL, existing := range q.tasks {
		if existingURL != canonical && (existing.Status == "queued" || existing.Status == "leased") {
			outstanding++
		}
	}
	newTasks := make([]Task, 0, len(normalizedLinks))
	for _, link := range normalizedLinks {
		if _, exists := q.tasks[link]; exists {
			continue
		}
		if outstanding >= q.maxTasks {
			break
		}
		newTasks = append(newTasks, Task{URL: link, Depth: depth, Status: "queued"})
		outstanding++
	}
	if err := q.append(queueEvent{Type: "complete_with_links", Task: task, Tasks: newTasks, Completed: now}); err != nil {
		return err
	}
	return nil
}

func (q *Queue) Fail(rawURL, token, message string, permanent bool, now time.Time) error {
	canonical, err := model.CanonicalizeURL(rawURL)
	if err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.file == nil {
		return ErrQueueClosed
	}
	task, ok := q.tasks[canonical]
	if !ok {
		return errors.New("crawl task does not exist")
	}
	if task.Status != "leased" {
		return ErrNoActiveLease
	}
	if token == "" || task.LeaseToken != token {
		return ErrInvalidLease
	}
	if !task.LeaseUntil.After(now) {
		return ErrInvalidLease
	}
	task.LastError = message
	task.LeaseToken = ""
	task.LeaseUntil = time.Time{}
	if permanent || task.Attempts >= q.maxAttempts {
		task.Status = "failed"
	} else {
		task.Status = "queued"
		backoff := time.Second * time.Duration(1<<min(task.Attempts-1, 8))
		task.NextAttempt = now.Add(backoff)
	}
	return q.append(queueEvent{Type: "fail", Task: task})
}

type QueueStats struct {
	Queued    int `json:"queued"`
	Leased    int `json:"leased"`
	Completed int `json:"completed"`
	Failed    int `json:"failed"`
}

func (q *Queue) Stats() QueueStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	var stats QueueStats
	for _, task := range q.tasks {
		switch task.Status {
		case "queued":
			stats.Queued++
		case "leased":
			stats.Leased++
		case "completed":
			stats.Completed++
		case "failed":
			stats.Failed++
		}
	}
	return stats
}

func (q *Queue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.file == nil {
		return nil
	}
	err := q.file.Close()
	q.file = nil
	return err
}

func newLeaseToken() (string, error) {
	var bytes [32]byte
	if _, err := rand.Read(bytes[:]); err != nil {
		return "", fmt.Errorf("generate crawl lease token: %w", err)
	}
	return hex.EncodeToString(bytes[:]), nil
}
