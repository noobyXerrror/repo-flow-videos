package main

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func waitDone(t *testing.T, m *jobManager, id string) jobView {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		v, ok := m.get(id)
		if ok && (v.Status == jobDone || v.Status == jobError) {
			return v
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("job %s never finished", id)
	return jobView{}
}

func TestJobDedupeSingleflight(t *testing.T) {
	release := make(chan struct{})
	var runs atomic.Int32
	m := newJobManager(1, 10, 100, time.Hour, func(ctx context.Context, j *job) (*Flow, error) {
		runs.Add(1)
		<-release // hold the job in-flight
		return &Flow{Repo: j.Repo}, nil
	})

	v1, code, msg := m.submit("https://github.com/acme/app", "user-1", "", nil)
	if msg != "" || code != 202 {
		t.Fatalf("submit1: code=%d msg=%s", code, msg)
	}
	// Different user, same repo, while in-flight -> same job, no second run.
	v2, code, msg := m.submit("https://github.com/acme/app", "user-2", "", nil)
	if msg != "" || v2.JobID != v1.JobID {
		t.Fatalf("dedupe failed: v1=%s v2=%s code=%d msg=%s", v1.JobID, v2.JobID, code, msg)
	}
	close(release)
	done := waitDone(t, m, v1.JobID)
	if done.Status != jobDone || done.Result == nil {
		t.Fatalf("job not done: %+v", done)
	}
	if runs.Load() != 1 {
		t.Fatalf("analysis ran %d times, want 1", runs.Load())
	}

	// After completion the same repo is a free cache hit for anyone.
	v3, code, msg := m.submit("https://github.com/acme/app", "user-3", "", nil)
	if msg != "" || code != 200 || !v3.Cached || v3.Status != jobDone {
		t.Fatalf("cache hit expected: %+v code=%d msg=%s", v3, code, msg)
	}
	if runs.Load() != 1 {
		t.Fatalf("cache hit re-ran analysis: runs=%d", runs.Load())
	}
}

func TestJobQuotaAndPrivateCacheIsolation(t *testing.T) {
	m := newJobManager(2, 10, 1, time.Hour, func(ctx context.Context, j *job) (*Flow, error) {
		return &Flow{Repo: j.Repo}, nil
	})

	v1, _, msg := m.submit("https://github.com/acme/one", "user-1", "", nil)
	if msg != "" {
		t.Fatal(msg)
	}
	waitDone(t, m, v1.JobID)

	// Second FRESH repo same day exceeds FREE limit of 1.
	_, code, msg := m.submit("https://github.com/acme/two", "user-1", "", nil)
	if code != 429 || msg == "" {
		t.Fatalf("quota: code=%d msg=%q", code, msg)
	}
	// But the cached repo is still free and does not count.
	vCached, code, msg := m.submit("https://github.com/acme/one", "user-1", "", nil)
	if msg != "" || code != 200 || !vCached.Cached {
		t.Fatalf("cached after quota: %+v code=%d msg=%s", vCached, code, msg)
	}
	// A different user has their own quota.
	if _, _, msg := m.submit("https://github.com/acme/two", "user-2", "", nil); msg != "" {
		t.Fatalf("other user blocked: %s", msg)
	}

	// Private-token result must not be shared with a tokenless/other user.
	vp, _, msg := m.submit("https://github.com/acme/secret", "user-9", "token-A", nil)
	if msg != "" {
		t.Fatal(msg)
	}
	waitDone(t, m, vp.JobID)
	vOther, _, msg := m.submit("https://github.com/acme/secret", "user-10", "", nil)
	if msg != "" {
		t.Fatal(msg)
	}
	if vOther.Cached {
		t.Fatal("private-token cached result leaked to tokenless user")
	}
	waitDone(t, m, vOther.JobID)
}

func TestJobQueueFullBackpressure(t *testing.T) {
	release := make(chan struct{})
	m := newJobManager(1, 1, 100, time.Hour, func(ctx context.Context, j *job) (*Flow, error) {
		<-release
		return &Flow{Repo: j.Repo}, nil
	})
	// 1 running + 1 queued fills capacity; the third gets 429, not a crash.
	if _, _, msg := m.submit("https://github.com/acme/a", "u", "", nil); msg != "" {
		t.Fatal(msg)
	}
	time.Sleep(20 * time.Millisecond) // let worker pick up job a
	if _, _, msg := m.submit("https://github.com/acme/b", "u", "", nil); msg != "" {
		t.Fatal(msg)
	}
	_, code, msg := m.submit("https://github.com/acme/c", "u", "", nil)
	if code != 429 {
		t.Fatalf("queue full: code=%d msg=%s", code, msg)
	}
	close(release)

	s := m.stats()
	if s.Workers != 1 || s.QueueSize != 1 {
		t.Fatalf("stats: %+v", s)
	}
}
