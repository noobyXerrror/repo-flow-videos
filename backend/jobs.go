package main

// Async job queue + worker pool: the scaling core.
//
// Every user brings their OWN repo, so shared-cache hits are rare and the
// bottleneck is analysis compute, not GitHub. Requests therefore never
// analyse inline: POST /api/jobs enqueues and returns immediately, a
// bounded pool of Go workers drains the queue, identical in-flight repos
// dedupe to one job (singleflight), results cache per repo (private-token
// results keyed by token hash, never shared), and a per-user daily quota
// stops one user eating all capacity.
//
// In-memory state = single instance. For multi-instance deployment move
// the queue to Redis/Kafka, cache/quota to Redis, results to Postgres —
// the API shapes stay the same. See README "Scaling".

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type jobStatus string

const (
	jobQueued  jobStatus = "queued"
	jobRunning jobStatus = "running"
	jobDone    jobStatus = "done"
	jobError   jobStatus = "error"
)

type job struct {
	ID        string
	RepoURL   string
	Repo      string // owner/repo
	Status    jobStatus
	Cached    bool
	Result    *Flow
	Err       string
	CreatedAt time.Time
	StartedAt time.Time
	EndedAt   time.Time

	// Per-request secrets, held only until the job runs, then cleared.
	// Never serialised, stored, or logged.
	githubToken string
	llmHeaders  http.Header
	cacheKey    string
}

type jobView struct {
	JobID     string    `json:"jobId"`
	Repo      string    `json:"repo"`
	Status    jobStatus `json:"status"`
	Cached    bool      `json:"cached,omitempty"`
	Result    *Flow     `json:"result,omitempty"`
	Error     string    `json:"error,omitempty"`
	CreatedAt time.Time `json:"createdAt"`
}

func (j *job) view() jobView {
	return jobView{
		JobID: j.ID, Repo: j.Repo, Status: j.Status, Cached: j.Cached,
		Result: j.Result, Error: j.Err, CreatedAt: j.CreatedAt,
	}
}

type cacheEntry struct {
	flow    *Flow
	expires time.Time
}

type quotaEntry struct {
	day   string // YYYY-MM-DD (UTC)
	count int
}

type jobManager struct {
	queue      chan *job
	workers    int
	dailyLimit int
	cacheTTL   time.Duration
	run        func(ctx context.Context, j *job) (*Flow, error)

	mu       sync.Mutex
	jobs     map[string]*job
	inflight map[string]string // cacheKey -> jobID (queued or running)
	cache    map[string]cacheEntry
	quota    map[string]*quotaEntry
	done     int
	failed   int
}

func envInt(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return def
}

func newJobManager(workers, queueSize, dailyLimit int, cacheTTL time.Duration,
	run func(ctx context.Context, j *job) (*Flow, error)) *jobManager {
	if workers < 1 {
		workers = 1
	}
	if queueSize < 1 {
		queueSize = 1
	}
	m := &jobManager{
		queue:      make(chan *job, queueSize),
		workers:    workers,
		dailyLimit: dailyLimit,
		cacheTTL:   cacheTTL,
		run:        run,
		jobs:       map[string]*job{},
		inflight:   map[string]string{},
		cache:      map[string]cacheEntry{},
		quota:      map[string]*quotaEntry{},
	}
	for i := 0; i < workers; i++ {
		go m.worker()
	}
	return m
}

// defaultJobManager builds the manager from env: WORKERS (4),
// QUEUE_SIZE (100), FREE_DAILY_LIMIT (3), CACHE_TTL_HOURS (24).
func defaultJobManager() *jobManager {
	return newJobManager(
		envInt("WORKERS", 4),
		envInt("QUEUE_SIZE", 100),
		envInt("FREE_DAILY_LIMIT", 3),
		time.Duration(envInt("CACHE_TTL_HOURS", 24))*time.Hour,
		runAnalysis,
	)
}

// runAnalysis is the worker body: source-parse the repo, build the flow,
// attach exact facts. Falls back to the file-tree flow if the zip path
// fails but the tree API works.
func runAnalysis(ctx context.Context, j *job) (*Flow, error) {
	repo, files, facts, err := analyzeRepoSource(ctx, j.RepoURL, j.githubToken)
	if err != nil {
		repo2, files2, ferr := githubFiles(ctx, j.RepoURL, j.githubToken)
		if ferr != nil {
			return nil, err
		}
		flow := buildFlow(repo2, files2)
		flow.Warning = "Source parse unavailable (" + err.Error() + "); showing file-tree flow."
		return &flow, nil
	}
	flow := buildFlow(repo, files)
	enrichFlow(&flow, files, facts)
	applySpaceLogic(&flow, files)
	applyTechSignals(&flow, facts)
	flow.Facts = facts
	if j.llmHeaders != nil && j.llmHeaders.Get("X-LLM-Key") != "" {
		req := &http.Request{Header: j.llmHeaders}
		enhanceWithLLM(ctx, req, &flow, files)
	}
	return &flow, nil
}

func (m *jobManager) worker() {
	for j := range m.queue {
		m.mu.Lock()
		j.Status = jobRunning
		j.StartedAt = time.Now()
		m.mu.Unlock()

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		flow, err := m.run(ctx, j)
		cancel()

		m.mu.Lock()
		j.EndedAt = time.Now()
		j.githubToken = "" // clear secrets as soon as the job finishes
		j.llmHeaders = nil
		delete(m.inflight, j.cacheKey)
		if err != nil {
			j.Status = jobError
			j.Err = err.Error()
			m.failed++
		} else {
			j.Status = jobDone
			j.Result = flow
			m.done++
			m.cache[j.cacheKey] = cacheEntry{flow: flow, expires: time.Now().Add(m.cacheTTL)}
		}
		m.mu.Unlock()
	}
}

func tokenHash(token string) string {
	if token == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:8])
}

// cacheKeyFor: public results share across users; results fetched with a
// token are keyed by token hash so a private repo's analysis is never
// served to anyone else.
func cacheKeyFor(repo, token string) string {
	if token == "" {
		return repo
	}
	return repo + "@" + tokenHash(token)
}

func newJobID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// submit enqueues a job or returns an existing/cached one.
// Returns (view, httpStatus, errorMessage).
func (m *jobManager) submit(repoURL, userID, githubToken string, llmHeaders http.Header) (jobView, int, string) {
	match := repoRe.FindStringSubmatch(repoURL)
	if match == nil {
		return jobView{}, 400, "paste a GitHub repo URL like https://github.com/owner/repo"
	}
	repo := match[1] + "/" + match[2]
	key := cacheKeyFor(repo, githubToken)
	if userID == "" {
		userID = "anonymous"
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// 1. Fresh cache hit: instant, free, does not count against quota.
	if entry, ok := m.cache[key]; ok && time.Now().Before(entry.expires) {
		j := &job{
			ID: newJobID(), RepoURL: repoURL, Repo: repo, Status: jobDone,
			Cached: true, Result: entry.flow, CreatedAt: time.Now(), cacheKey: key,
		}
		m.jobs[j.ID] = j
		return j.view(), 200, ""
	}

	// 2. Singleflight: same repo already queued/running -> same job.
	if id, ok := m.inflight[key]; ok {
		if j, ok := m.jobs[id]; ok {
			return j.view(), 202, ""
		}
	}

	// 3. Per-user daily quota (fresh analyses only).
	today := time.Now().UTC().Format("2006-01-02")
	q := m.quota[userID]
	if q == nil || q.day != today {
		q = &quotaEntry{day: today}
		m.quota[userID] = q
	}
	if m.dailyLimit > 0 && q.count >= m.dailyLimit {
		return jobView{}, 429, fmt.Sprintf(
			"Free limit reached: %d fresh repo analyses/day. Cached repos are still free — try again tomorrow or upgrade/BYOK.",
			m.dailyLimit)
	}

	j := &job{
		ID: newJobID(), RepoURL: repoURL, Repo: repo, Status: jobQueued,
		CreatedAt: time.Now(), githubToken: githubToken,
		llmHeaders: llmHeaders, cacheKey: key,
	}

	// 4. Bounded queue: full means backpressure, not a crash.
	select {
	case m.queue <- j:
	default:
		return jobView{}, 429, "Analysis queue is full right now — please retry in a minute."
	}
	q.count++
	m.jobs[j.ID] = j
	m.inflight[key] = j.ID
	return j.view(), 202, ""
}

func (m *jobManager) get(id string) (jobView, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return jobView{}, false
	}
	return j.view(), true
}

type statsView struct {
	QueueDepth   int `json:"queueDepth"`
	QueueSize    int `json:"queueSize"`
	Workers      int `json:"workers"`
	JobsDone     int `json:"jobsDone"`
	JobsFailed   int `json:"jobsFailed"`
	JobsInflight int `json:"jobsInflight"`
	CacheSize    int `json:"cacheSize"`
}

func (m *jobManager) stats() statsView {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Prune expired cache entries so cacheSize is honest.
	now := time.Now()
	for k, e := range m.cache {
		if now.After(e.expires) {
			delete(m.cache, k)
		}
	}
	return statsView{
		QueueDepth:   len(m.queue),
		QueueSize:    cap(m.queue),
		Workers:      m.workers,
		JobsDone:     m.done,
		JobsFailed:   m.failed,
		JobsInflight: len(m.inflight),
		CacheSize:    len(m.cache),
	}
}

// ---------- HTTP handlers ----------

func (m *jobManager) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, 405, map[string]string{"error": "POST only"})
		return
	}
	var in struct {
		RepoURL string `json:"repoUrl"`
	}
	if json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&in) != nil || strings.TrimSpace(in.RepoURL) == "" {
		writeJSON(w, 400, map[string]string{"error": `send {"repoUrl":"https://github.com/owner/repo"}`})
		return
	}
	token := r.Header.Get("X-GitHub-Token")
	if token == "" {
		token = os.Getenv("GITHUB_TOKEN")
	}
	// Keep only the BYOK LLM headers for the worker; drop everything else.
	llm := http.Header{}
	for _, h := range []string{"X-LLM-Key", "X-LLM-Provider", "X-LLM-Model", "X-LLM-Base-URL"} {
		if v := r.Header.Get(h); v != "" {
			llm.Set(h, v)
		}
	}
	view, code, errMsg := m.submit(in.RepoURL, r.Header.Get("X-User-Id"), token, llm)
	if errMsg != "" {
		writeJSON(w, code, map[string]string{"error": errMsg})
		return
	}
	writeJSON(w, code, view)
}

func (m *jobManager) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/api/jobs/")
	if id == "" || strings.Contains(id, "/") {
		writeJSON(w, 404, map[string]string{"error": "job not found"})
		return
	}
	view, ok := m.get(id)
	if !ok {
		writeJSON(w, 404, map[string]string{"error": "job not found"})
		return
	}
	writeJSON(w, 200, view)
}

func (m *jobManager) handleStats(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, m.stats())
}

func registerJobRoutes(mux *http.ServeMux, m *jobManager) {
	mux.HandleFunc("/api/jobs", cors(m.handleCreateJob))
	mux.HandleFunc("/api/jobs/", cors(m.handleGetJob))
	mux.HandleFunc("/api/stats", cors(m.handleStats))
}
