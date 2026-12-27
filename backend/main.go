package main

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

// ---------- API types (this JSON is the contract with the React player) ----------

type Node struct {
	ID       string   `json:"id"`
	Label    string   `json:"label"`
	Kind     string   `json:"kind"`
	Files    []string `json:"files"`
	Col      int      `json:"col"`
	Detail   string   `json:"detail,omitempty"`
	Tech     []string `json:"tech,omitempty"`
	Detected bool     `json:"detected"`
}

type Edge struct {
	From  string `json:"from"`
	To    string `json:"to"`
	Label string `json:"label"`
}

type Step struct {
	NodeID    string `json:"nodeId"`
	Title     string `json:"title"`
	Narration string `json:"narration"`
}

type Flow struct {
	Repo      string       `json:"repo"`
	LLMMode   string       `json:"llmMode"` // "token-free" or "byok"
	Warning   string       `json:"warning,omitempty"`
	FileCount int          `json:"fileCount"`
	Nodes     []Node       `json:"nodes"`
	Edges     []Edge       `json:"edges"`
	Steps     []Step       `json:"steps"`
	Facts     *SourceFacts `json:"facts,omitempty"` // exact source facts (async jobs)
	Frameworks []string    `json:"frameworks,omitempty"`
	Languages  []string    `json:"languages,omitempty"`
}

type analyzeRequest struct {
	RepoURL string   `json:"repoUrl"`
	Files   []string `json:"files"` // for codebase upload: file paths only
}

// ---------- service detection: rules first, LLM only improves narration ----------

type serviceRule struct {
	id, label, kind, narration string
	signals                    []string
}

var rules = []serviceRule{
	{"frontend", "Frontend (React)", "client", "The user action starts here. The React UI collects input and calls the API.", []string{".tsx", ".jsx", "src/components", "src/pages", "app/page", "frontend/"}},
	{"api", "API / Routes", "gateway", "The request enters the backend through these routes. This layer validates input and decides which service handles it.", []string{"routes/", "controllers/", "controller/", "handlers/", "/api/", "router", "urls.py", "main.go", "server."}},
	{"auth", "Auth", "security", "Before business logic runs, auth checks who the user is and whether they are allowed.", []string{"auth", "jwt", "middleware", "session", "oauth"}},
	{"service", "Service Layer", "service", "This is the brain. Business rules live here, away from routes and database code.", []string{"services/", "service/", "usecase", "domain/", "core/"}},
	{"ai", "AI / RAG", "ai", "Here the app talks to an LLM or vector database — embeddings, retrieval and generation happen in this layer.", []string{"llm", "embedding", "qdrant", "openai", "langchain"}},
	{"db", "Database", "data", "Data is read and written here through models or repositories. This is the source of truth.", []string{"models/", "model/", "prisma", "migrations", "schema", "repository", "database", "postgres", "mongo"}},
	{"cache", "Cache (Redis)", "data", "Hot data is cached here so repeated requests do not hit the database every time.", []string{"redis", "cache"}},
	{"queue", "Queue / Workers", "async", "Slow work is pushed to a queue and processed by background workers, so the API stays fast.", []string{"kafka", "queue", "worker", "jobs/", "celery", "rabbitmq", "consumer"}},
	{"storage", "File Storage", "data", "Uploaded files and generated media are stored here, outside the database.", []string{"s3", "blob", "objectstorage"}},
	{"external", "External APIs", "external", "The app calls outside services here — payments, email, maps or third-party APIs.", []string{"stripe", "payment", "webhook", "twilio", "sendgrid", "razorpay"}},
}

func buildFlow(repo string, files []string) Flow {
	lower := make([]string, len(files))
	for i, f := range files {
		lower[i] = strings.ToLower(f)
	}
	nodes := []Node{{ID: "user", Label: "User", Kind: "actor", Files: []string{}}}
	steps := []Step{{NodeID: "user", Title: "User", Narration: "A user opens the product and performs an action. Watch the request travel through the system."}}

	for _, r := range rules {
		var matched []string
		for i, lf := range lower {
			for _, s := range r.signals {
				if strings.Contains(lf, s) {
					matched = append(matched, files[i])
					break
				}
			}
			if len(matched) >= 3 {
				break
			}
		}
		if len(matched) == 0 {
			continue
		}
		nodes = append(nodes, Node{ID: r.id, Label: r.label, Kind: r.kind, Files: matched})
		steps = append(steps, Step{NodeID: r.id, Title: r.label, Narration: r.narration})
	}
	if len(nodes) == 1 { // nothing detected: still return an honest minimal flow
		nodes = append(nodes, Node{ID: "app", Label: "Application", Kind: "service", Files: firstN(files, 3)})
		steps = append(steps, Step{NodeID: "app", Title: "Application", Narration: "No clear service boundaries were detected from file names alone. Connect an LLM key for a deeper reading of the code."})
	}

	edges := []Edge{}
	for i := 0; i+1 < len(nodes); i++ {
		edges = append(edges, Edge{From: nodes[i].ID, To: nodes[i+1].ID, Label: "request"})
	}
	return Flow{Repo: repo, LLMMode: "token-free", FileCount: len(files), Nodes: nodes, Edges: edges, Steps: steps}
}

func firstN(in []string, n int) []string {
	if len(in) <= n {
		return in
	}
	return in[:n]
}

// ---------- GitHub: file tree only, never the whole repo ----------

var repoRe = regexp.MustCompile(`github\.com[/:]([^/]+)/([^/.]+)`)

var (
	cacheMu sync.Mutex
	cache   = map[string][]string{} // owner/repo -> files; avoids repeat GitHub API calls
)

func githubFiles(ctx context.Context, repoURL, token string) (string, []string, error) {
	m := repoRe.FindStringSubmatch(repoURL)
	if m == nil {
		return "", nil, fmt.Errorf("paste a GitHub repo URL like https://github.com/owner/repo")
	}
	owner, repo := m[1], m[2]
	cacheMu.Lock()
	if files, ok := cache[owner+"/"+repo]; ok {
		cacheMu.Unlock()
		return owner + "/" + repo, files, nil
	}
	cacheMu.Unlock()

	var meta struct {
		DefaultBranch string `json:"default_branch"`
	}
	if err := getJSON(ctx, fmt.Sprintf("https://api.github.com/repos/%s/%s", owner, repo), token, &meta); err != nil {
		// Rate limited before we even know the branch: try codeload main, then master.
		for _, b := range []string{"main", "master"} {
			if files, ferr := codeloadFiles(ctx, owner, repo, b); ferr == nil && len(files) > 0 {
				cacheMu.Lock()
				cache[owner+"/"+repo] = files
				cacheMu.Unlock()
				return owner + "/" + repo, files, nil
			}
		}
		return "", nil, err
	}
	var tree struct {
		Tree []struct {
			Path string `json:"path"`
			Type string `json:"type"`
		} `json:"tree"`
	}
	url := fmt.Sprintf("https://api.github.com/repos/%s/%s/git/trees/%s?recursive=1", owner, repo, meta.DefaultBranch)
	if err := getJSON(ctx, url, token, &tree); err != nil {
		// Rate limited (403/429): fall back to codeload zip, which is not REST-API limited.
		if files, ferr := codeloadFiles(ctx, owner, repo, meta.DefaultBranch); ferr == nil {
			cacheMu.Lock()
			cache[owner+"/"+repo] = files
			cacheMu.Unlock()
			return owner + "/" + repo, files, nil
		}
		return "", nil, err
	}
	files := []string{}
	for _, t := range tree.Tree {
		if t.Type == "blob" && !strings.Contains(t.Path, "node_modules/") {
			files = append(files, t.Path)
		}
	}
	sort.Strings(files)
	cacheMu.Lock()
	cache[owner+"/"+repo] = files
	cacheMu.Unlock()
	return owner + "/" + repo, files, nil
}

// codeloadFiles downloads the repo zip and lists its files. Public repos only.
func codeloadFiles(ctx context.Context, owner, repo, branch string) ([]string, error) {
	if branch == "" {
		branch = "main"
	}
	url := fmt.Sprintf("https://codeload.github.com/%s/%s/zip/refs/heads/%s", owner, repo, branch)
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("codeload returned %s", resp.Status)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 100<<20)) // 100MB cap
	if err != nil {
		return nil, err
	}
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	files := []string{}
	for _, f := range zr.File {
		if !strings.HasSuffix(f.Name, "/") {
			parts := strings.SplitN(f.Name, "/", 2) // strip repo-branch/ prefix
			if len(parts) == 2 {
				files = append(files, parts[1])
			}
		}
	}
	sort.Strings(files)
	return files, nil
}

func getJSON(ctx context.Context, url, token string, out any) error {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	req.Header.Set("Accept", "application/vnd.github+json")
	if token != "" { // BYOK GitHub token: 60/hr -> 5,000/hr, never stored or logged
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set("User-Agent", "repo-flow-videos")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("github returned %s (private repo or rate limit?)", resp.Status)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 20<<20)).Decode(out)
}

// ---------- BYOK: key arrives per-request in a header, is never stored or logged ----------

func enhanceWithLLM(ctx context.Context, r *http.Request, flow *Flow, files []string) {
	key := r.Header.Get("X-LLM-Key")
	if key == "" {
		return // token-free mode
	}
	provider := strings.ToLower(r.Header.Get("X-LLM-Provider"))
	model := r.Header.Get("X-LLM-Model")
	base := strings.TrimRight(r.Header.Get("X-LLM-Base-URL"), "/")
	switch provider {
	case "openrouter":
		if base == "" {
			base = "https://openrouter.ai/api/v1"
		}
	case "custom", "ollama":
		if base == "" {
			base = "http://localhost:11434/v1"
		}
	default: // openai-compatible
		if base == "" {
			base = "https://api.openai.com/v1"
		}
	}
	if model == "" {
		model = "gpt-4o-mini"
	}

	// Only file paths + detected graph go to the LLM, not source code.
	graph, _ := json.Marshal(map[string]any{"nodes": flow.Nodes, "sampleFiles": firstN(files, 120)})
	prompt := "You are explaining a codebase for a KT session. Given this service graph and file paths, return ONLY a JSON array of short narration strings, one per node in order, each under 35 words, concrete and based only on the evidence. Graph: " + string(graph)

	body, _ := json.Marshal(map[string]any{
		"model": model,
		"messages": []map[string]string{
			{"role": "system", "content": "Return only valid JSON."},
			{"role": "user", "content": prompt},
		},
	})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/chat/completions", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+key) // used once, never persisted
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		flow.Warning = "LLM call failed, showing token-free narration."
		return
	}
	defer resp.Body.Close()
	var out struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if resp.StatusCode != 200 || json.NewDecoder(resp.Body).Decode(&out) != nil || len(out.Choices) == 0 {
		flow.Warning = "LLM returned an error (check key/model), showing token-free narration."
		return
	}
	var narrations []string
	content := strings.Trim(out.Choices[0].Message.Content, "` \n")
	content = strings.TrimPrefix(content, "json")
	if json.Unmarshal([]byte(strings.TrimSpace(content)), &narrations) != nil {
		flow.Warning = "LLM narration could not be parsed, showing token-free narration."
		return
	}
	for i := range flow.Steps {
		if i < len(narrations) && strings.TrimSpace(narrations[i]) != "" {
			flow.Steps[i].Narration = narrations[i]
		}
	}
	flow.LLMMode = "byok"
}

// ---------- HTTP ----------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func cors(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-LLM-Key, X-LLM-Provider, X-LLM-Model, X-LLM-Base-URL, X-GitHub-Token, X-User-Id")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next(w, r)
	}
}

func main() {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", cors(func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, map[string]string{"status": "ok", "backend": "golang"})
	}))
	mux.HandleFunc("/api/analyze", cors(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, 405, map[string]string{"error": "POST only"})
			return
		}
		var in analyzeRequest
		if json.NewDecoder(io.LimitReader(r.Body, 2<<20)).Decode(&in) != nil {
			writeJSON(w, 400, map[string]string{"error": "invalid JSON"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 45*time.Second)
		defer cancel()

		repo, files := "uploaded-codebase", in.Files
		if len(files) == 0 {
			var err error
			token := r.Header.Get("X-GitHub-Token")
			if token == "" {
				token = os.Getenv("GITHUB_TOKEN")
			}
			repo, files, err = githubFiles(ctx, in.RepoURL, token)
			if err != nil {
				writeJSON(w, 422, map[string]string{"error": err.Error()})
				return
			}
		}
		flow := buildFlow(repo, files)
		enhanceWithLLM(ctx, r, &flow, files)
		writeJSON(w, 200, flow)
	}))

	// Async scaling core: job queue + worker pool + quotas (jobs.go).
	registerJobRoutes(mux, defaultJobManager())

	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}
	log.Printf("repo-flow backend (golang) listening on :%s", port)
	log.Fatal(http.ListenAndServe(":"+port, mux))
}
