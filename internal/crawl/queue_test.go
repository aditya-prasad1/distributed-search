package crawl

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestQueueLeasesRetriesAndRejectsStaleTokens(t *testing.T) {
	queue, err := OpenQueue(QueueConfig{
		Path:        filepath.Join(t.TempDir(), "crawl.jsonl"),
		MaxAttempts: 2, LeaseTime: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	now := time.Now().UTC()
	added, err := queue.Enqueue([]string{"https://example.test/a#fragment"}, 0)
	if err != nil || added != 1 {
		t.Fatalf("Enqueue() = (%d, %v), want (1, nil)", added, err)
	}
	task, err := queue.Claim(now)
	if err != nil || task == nil || task.Attempts != 1 {
		t.Fatalf("first Claim() = (%+v, %v)", task, err)
	}
	if err := queue.Fail(task.URL, task.LeaseToken, "temporary", false, now); err != nil {
		t.Fatal(err)
	}
	if claimed, err := queue.Claim(now); err != nil || claimed != nil {
		t.Fatalf("claimed before retry delay: task=%+v err=%v", claimed, err)
	}
	task, err = queue.Claim(now.Add(2 * time.Second))
	if err != nil || task == nil || task.Attempts != 2 {
		t.Fatalf("retry Claim() = (%+v, %v)", task, err)
	}
	if err := queue.Complete(task.URL, "stale-token", now); !errors.Is(err, ErrInvalidLease) {
		t.Fatalf("Complete() with stale token = %v, want ErrInvalidLease", err)
	}
	if err := queue.Complete(task.URL, task.LeaseToken, now); err != nil {
		t.Fatal(err)
	}
	stats := queue.Stats()
	if stats.Completed != 1 || stats.Queued != 0 || stats.Leased != 0 {
		t.Fatalf("unexpected queue stats: %+v", stats)
	}
}

func TestQueueAtomicallyCompletesAndAddsDiscoveredLinks(t *testing.T) {
	queue, err := OpenQueue(QueueConfig{Path: filepath.Join(t.TempDir(), "crawl.jsonl"), MaxTasks: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	_, err = queue.Enqueue([]string{"https://example.test/"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	task, err := queue.Claim(time.Now())
	if err != nil || task == nil {
		t.Fatalf("Claim() = (%+v, %v)", task, err)
	}
	if err := queue.CompleteAndEnqueue(task.URL, task.LeaseToken,
		[]string{"https://example.test/next", "https://example.test/next#fragment"}, 1, time.Now()); err != nil {
		t.Fatal(err)
	}
	stats := queue.Stats()
	if stats.Completed != 1 || stats.Queued != 1 {
		t.Fatalf("unexpected stats after discovery: %+v", stats)
	}
}

func TestExpiredLeaseIsReissuedAndOldWorkerCannotComplete(t *testing.T) {
	queue, err := OpenQueue(QueueConfig{
		Path: filepath.Join(t.TempDir(), "crawl.jsonl"), MaxAttempts: 2, LeaseTime: time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	now := time.Now().UTC()
	if _, err := queue.Enqueue([]string{"https://example.test/lease"}, 0); err != nil {
		t.Fatal(err)
	}
	first, err := queue.Claim(now)
	if err != nil || first == nil {
		t.Fatalf("first Claim() = (%+v, %v)", first, err)
	}
	second, err := queue.Claim(now.Add(2 * time.Second))
	if err != nil || second == nil || second.LeaseToken == first.LeaseToken {
		t.Fatalf("reissued Claim() = (%+v, %v), want a new lease token", second, err)
	}
	if err := queue.Complete(first.URL, first.LeaseToken, now.Add(2*time.Second)); !errors.Is(err, ErrInvalidLease) {
		t.Fatalf("old lease completion = %v, want ErrInvalidLease", err)
	}
	if err := queue.Complete(second.URL, second.LeaseToken, now.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
}

func TestQueuePersistsStateAndTruncatesIncompleteTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "crawl.jsonl")
	queue, err := OpenQueue(QueueConfig{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	_, err = queue.Enqueue([]string{"https://example.test/"}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := queue.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteString(`{"type":"enqueue"`); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	queue, err = OpenQueue(QueueConfig{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	if stats := queue.Stats(); stats.Queued != 1 {
		t.Fatalf("replayed queue stats = %+v, want one queued task", stats)
	}
}

func TestQueueRejectsInvalidURLsAndCapacityOverflow(t *testing.T) {
	queue, err := OpenQueue(QueueConfig{Path: filepath.Join(t.TempDir(), "crawl.jsonl"), MaxTasks: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer queue.Close()
	if _, err := queue.Enqueue([]string{"file:///etc/passwd"}, 0); err == nil {
		t.Fatal("Enqueue accepted a non-HTTP URL")
	}
	if _, err := queue.Enqueue([]string{"https://example.test/a", "https://example.test/b"}, 0); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Enqueue over capacity = %v, want ErrQueueFull", err)
	}
}

func TestQueueRejectsMalformedCompleteLogEvents(t *testing.T) {
	path := filepath.Join(t.TempDir(), "crawl.jsonl")
	if err := os.WriteFile(path, []byte(`{"type":"unexpected"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenQueue(QueueConfig{Path: path}); err == nil {
		t.Fatal("OpenQueue accepted an unknown complete event")
	}
}
