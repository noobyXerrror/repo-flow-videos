package main

// Source parser: reads actual source CONTENTS (not just file paths) and
// extracts exact facts with file:line evidence — HTTP routes, frontend
// actions/API calls, and Kafka producers/consumers. A producer topic that
// equals a consumer topic is an EXACT edge; anything linked by proximity
// (same file) is labelled "inferred". The LLM only narrates these facts;
// it never invents the chain.

import (
	"archive/zip"
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

type Route struct {
	Method string `json:"method"`
	Path   string `json:"path"`
	File   string `json:"file"`
	Line   int    `json:"line"`
}

// RouteGroup is a mounted route prefix (chi Mount/Route, gorilla
// PathPrefix, gin/echo Group). Routes registered under it carry only
// their sub-path in source, so the prefix is recorded separately.
type RouteGroup struct {
	Prefix string `json:"prefix"`
	Kind   string `json:"kind"` // Mount | Route | PathPrefix | Group
	File   string `json:"file"`
	Line   int    `json:"line"`
}

type KafkaEndpoint struct {
	Topic string `json:"topic"`
	File  string `json:"file"`
	Line  int    `json:"line"`
}

type FrontendAction struct {
	Label   string `json:"label"`
	Handler string `json:"handler,omitempty"`
	File    string `json:"file"`
	Line    int    `json:"line"`
}

type APICall struct {
	Method string `json:"method"`
	URL    string `json:"url"`
	File   string `json:"file"`
	Line   int    `json:"line"`
}

// KafkaEdge is an exact producer -> topic -> consumer link (topics match).
type KafkaEdge struct {
	Topic     string          `json:"topic"`
	Producers []KafkaEndpoint `json:"producers"`
	Consumers []KafkaEndpoint `json:"consumers"`
}

type JourneyStep struct {
	Kind       string `json:"kind"` // action | apiCall | route | kafkaPublish | kafkaConsume
	Title      string `json:"title"`
	Evidence   string `json:"evidence"`   // file:line
	Confidence string `json:"confidence"` // exact | inferred
}

type Journey struct {
	Name  string        `json:"name"`
	Steps []JourneyStep `json:"steps"`
}

type SourceFacts struct {
	TechSignals []string `json:"techSignals,omitempty"`
	Routes          []Route          `json:"routes"`
	RouteGroups     []RouteGroup     `json:"routeGroups"`
	KafkaProducers  []KafkaEndpoint  `json:"kafkaProducers"`
	KafkaConsumers  []KafkaEndpoint  `json:"kafkaConsumers"`
	KafkaEdges      []KafkaEdge      `json:"kafkaEdges"`
	FrontendActions []FrontendAction `json:"frontendActions"`
	APICalls        []APICall        `json:"apiCalls"`
	Journeys        []Journey        `json:"journeys"`
	FilesScanned    int              `json:"filesScanned"`
}

// ---------- download + safe extraction ----------

const (
	maxZipBytes       = 100 << 20 // 100MB download cap
	maxExtractedBytes = 300 << 20 // zip-bomb guard
	maxFileBytes      = 512 << 10 // per source file scanned
	maxFilesScanned   = 5000
)

// downloadRepoZip fetches the repo as a zip. Public repos come from
// codeload (not REST-API rate limited). With a token (X-GitHub-Token header
// or GITHUB_TOKEN env) it uses the API zipball endpoint, which also works
// for private repos the token can read. This is the token path only —
// GitHub App OAuth is documented in the README but needs the operator's
// own GitHub App credentials, so it is not implemented here.
func downloadRepoZip(ctx context.Context, owner, repo, token string) ([]byte, error) {
	var urls []string
	if token != "" {
		urls = append(urls, fmt.Sprintf("https://api.github.com/repos/%s/%s/zipball", owner, repo))
	}
	for _, b := range []string{"main", "master"} {
		urls = append(urls, fmt.Sprintf("https://codeload.github.com/%s/%s/zip/refs/heads/%s", owner, repo, b))
	}
	var lastErr error
	for _, url := range urls {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("User-Agent", "repo-flow-videos")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token) // never stored or logged
			req.Header.Set("Accept", "application/vnd.github+json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		data, err := io.ReadAll(io.LimitReader(resp.Body, maxZipBytes+1))
		resp.Body.Close()
		if err != nil {
			lastErr = err
			continue
		}
		if resp.StatusCode != 200 {
			lastErr = fmt.Errorf("github zip download returned %s (private repo, wrong branch, or rate limit?)", resp.Status)
			continue
		}
		if len(data) > maxZipBytes {
			return nil, fmt.Errorf("repo zip exceeds 100MB limit")
		}
		return data, nil
	}
	return nil, lastErr
}

func isSecretFile(name string) bool {
	base := strings.ToLower(filepath.Base(name))
	if base == ".env" || strings.HasPrefix(base, ".env.") ||
		strings.HasSuffix(base, ".pem") || strings.HasSuffix(base, ".key") ||
		base == "id_rsa" || strings.HasPrefix(base, "credentials") ||
		strings.Contains(base, "secret") {
		return true
	}
	return false
}

func skipPath(rel string) bool {
	parts := strings.Split(filepath.ToSlash(rel), "/")
	for _, p := range parts {
		switch p {
		case "node_modules", ".git", "vendor", "dist", "build", "target", ".next", "__pycache__":
			return true
		}
	}
	return isSecretFile(rel)
}

// extractZip safely extracts into dir: zip-slip protection, size caps,
// secret/vendor skipping. Returns relative file paths extracted.
func extractZip(data []byte, dir string) ([]string, error) {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, err
	}
	var files []string
	var total int64
	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		// Strip the top-level "repo-branch/" prefix GitHub adds.
		rel := f.Name
		if i := strings.Index(rel, "/"); i >= 0 {
			rel = rel[i+1:]
		}
		if rel == "" || skipPath(rel) {
			continue
		}
		dest := filepath.Join(dir, rel)
		// Zip-slip: dest must stay inside dir.
		if r, err := filepath.Rel(dir, dest); err != nil || strings.HasPrefix(r, ".."+string(filepath.Separator)) || r == ".." {
			continue
		}
		if f.UncompressedSize64 > maxExtractedBytes {
			continue
		}
		total += int64(f.UncompressedSize64)
		if total > maxExtractedBytes {
			return files, fmt.Errorf("repo exceeds extracted-size limit")
		}
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
			return files, err
		}
		rc, err := f.Open()
		if err != nil {
			continue
		}
		out, err := os.OpenFile(dest, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			rc.Close()
			continue
		}
		_, err = io.Copy(out, io.LimitReader(rc, maxExtractedBytes))
		out.Close()
		rc.Close()
		if err != nil {
			continue
		}
		files = append(files, filepath.ToSlash(rel))
	}
	sort.Strings(files)
	return files, nil
}

// analyzeRepoSource downloads, extracts to a temp dir, parses source, and
// always deletes the temp dir. Returns repo name, file list, exact facts.
func analyzeRepoSource(ctx context.Context, repoURL, token string) (string, []string, *SourceFacts, error) {
	m := repoRe.FindStringSubmatch(repoURL)
	if m == nil {
		return "", nil, nil, fmt.Errorf("paste a GitHub repo URL like https://github.com/owner/repo")
	}
	owner, repo := m[1], m[2]
	data, err := downloadRepoZip(ctx, owner, repo, token)
	if err != nil {
		return "", nil, nil, err
	}
	dir, err := os.MkdirTemp("", "repoflow-*")
	if err != nil {
		return "", nil, nil, err
	}
	defer os.RemoveAll(dir) // user code never persists
	files, err := extractZip(data, dir)
	if err != nil && len(files) == 0 {
		return "", nil, nil, err
	}
	facts, err := ParseSource(dir)
	if err != nil {
		return "", nil, nil, err
	}
	return owner + "/" + repo, files, facts, nil
}

// ---------- regex extractors ----------

var (
	// Java / Spring
	javaRouteRe   = regexp.MustCompile(`@(Get|Post|Put|Delete|Patch)Mapping\s*(?:\(\s*(?:value\s*=\s*|path\s*=\s*)?"([^"]*)")?`)
	javaReqMapRe  = regexp.MustCompile(`@RequestMapping\s*(?:\(\s*(?:value\s*=\s*|path\s*=\s*)?"([^"]*)")?`)
	javaMethodRe  = regexp.MustCompile(`method\s*=\s*RequestMethod\.(\w+)`)
	javaKafkaSend = regexp.MustCompile(`(?i)kafka\w*\.send\s*\(\s*"([^"]+)"`)
	javaKafkaLis  = regexp.MustCompile(`@KafkaListener\s*\(([^)]*)\)`)
	quotedRe      = regexp.MustCompile(`"([^"]+)"`)

	// JS / TS
	jsRouteRe    = regexp.MustCompile("\\b(?:app|router|server|fastify|api)\\.(get|post|put|delete|patch)\\s*\\(\\s*[\"'`]([^\"'`]+)[\"'`]")
	jsFetchRe    = regexp.MustCompile("\\bfetch\\s*\\(\\s*[\"'`]([^\"'`]+)[\"'`]")
	jsMethodRe   = regexp.MustCompile(`method\s*:\s*["'](\w+)["']`)
	jsAxiosRe    = regexp.MustCompile("\\baxios\\.(get|post|put|delete|patch)\\s*\\(\\s*[\"'`]([^\"'`]+)[\"'`]")
	jsProducerRe = regexp.MustCompile(`producer\.send\s*\(\s*\{[^}]*?topic\s*:\s*["']([^"']+)["']`)
	jsConsumerRe = regexp.MustCompile(`consumer\.subscribe\s*\(\s*\{[^}]*?topics?\s*:\s*(?:\[\s*)?["']([^"']+)["']`)
	jsxButtonRe  = regexp.MustCompile(`<button[^>]*(?:onClick=\{(\w+)\})?[^>]*>\s*([^<{]{2,60}?)\s*</button>`)
	jsxOnClickRe = regexp.MustCompile(`onClick=\{(\w+)\}`)

	// Go
	// gin/echo style: router.GET("/path", ...)
	goRouteRe = regexp.MustCompile(`\.(GET|POST|PUT|DELETE|PATCH|HEAD|OPTIONS)\s*\(\s*"(/[^"]*)"`)
	// chi style: r.Get("/path", ...), api.Post("/login", ...). The path
	// MUST start with "/" so r.URL.Query().Get("limit") and
	// r.Header.Get("Authorization") never match.
	goChiRouteRe = regexp.MustCompile(`\.(Get|Post|Put|Delete|Patch|Head|Options)\s*\(\s*"(/[^"]*)"`)
	// net/http + gorilla mux: http.HandleFunc("/path", ...),
	// r.HandleFunc("/path", ...), r.Handle("/path", ...)
	goHandleRe = regexp.MustCompile(`\.?Handle(?:Func)?\s*\(\s*"(/[^"]*)"`)
	// Route-group prefixes: chi Mount/Route, gorilla PathPrefix,
	// gin/echo Group.
	goGroupRe      = regexp.MustCompile(`\.(Mount|Route|PathPrefix|Group)\s*\(\s*"(/[^"]*)"`)
	goKafkaTopicRe = regexp.MustCompile(`Topic\s*:\s*"([^"]+)"`)

	// Python
	pyRouteRe = regexp.MustCompile(`@(?:app|router)\.(get|post|put|delete|patch)\s*\(\s*["']([^"']+)["']`)
)

var sourceExts = map[string]bool{
	".java": true, ".js": true, ".jsx": true, ".ts": true, ".tsx": true,
	".go": true, ".py": true, ".kt": true, ".yml": true, ".yaml": true, ".properties": true,
}

// ParseSource walks dir and extracts exact facts from source contents.
func ParseSource(dir string) (*SourceFacts, error) {
	facts := &SourceFacts{
		Routes: []Route{}, RouteGroups: []RouteGroup{},
		KafkaProducers: []KafkaEndpoint{}, KafkaConsumers: []KafkaEndpoint{},
		KafkaEdges: []KafkaEdge{}, FrontendActions: []FrontendAction{}, APICalls: []APICall{},
		Journeys: []Journey{},
	}
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		rel, _ := filepath.Rel(dir, path)
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if rel != "." && skipPath(rel+"/x") {
				return filepath.SkipDir
			}
			return nil
		}
		if skipPath(rel) || !sourceExts[strings.ToLower(filepath.Ext(rel))] {
			return nil
		}
		if facts.FilesScanned >= maxFilesScanned {
			return filepath.SkipAll
		}
		info, err := d.Info()
		if err != nil || info.Size() > maxFileBytes {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		facts.FilesScanned++
		parseFile(facts, rel, string(data))
		return nil
	})
	if err != nil {
		return nil, err
	}
	facts.KafkaEdges = matchKafkaEdges(facts)
	facts.Journeys = BuildJourneys(facts)
	return facts, nil
}

func parseFile(facts *SourceFacts, file, content string) {
	lines := strings.Split(content, "\n")
	ext := strings.ToLower(filepath.Ext(file))
	classPrefix := ""
	// Java class-level @RequestMapping prefix (annotation just before class decl).
	if ext == ".java" || ext == ".kt" {
		for i, line := range lines {
			if m := javaReqMapRe.FindStringSubmatch(line); m != nil && m[1] != "" {
				for j := i + 1; j < len(lines) && j <= i+3; j++ {
					if strings.Contains(lines[j], "class ") {
						classPrefix = m[1]
					}
				}
			}
		}
	}
	for _, sig := range []string{"mysql", "postgres", "mongodb", "redis", "kafka"} {
		if strings.Contains(strings.ToLower(content), sig) {
			found := false
			for _, x := range facts.TechSignals {
				if x == sig { found = true }
			}
			if !found { facts.TechSignals = append(facts.TechSignals, sig) }
		}
	}
	goIsProducer := strings.Contains(content, "WriteMessages")
	goIsConsumer := strings.Contains(content, "ReadMessage") || strings.Contains(content, "FetchMessage")

	for i, line := range lines {
		ln := i + 1
		// Lookahead window for multi-line calls (fetch options, producer.send).
		window := line
		if i+2 < len(lines) {
			window = strings.Join(lines[i:i+3], " ")
		}

		switch ext {
		case ".java", ".kt":
			if m := javaRouteRe.FindStringSubmatch(line); m != nil {
				facts.Routes = append(facts.Routes, Route{
					Method: strings.ToUpper(m[1]), Path: joinPath(classPrefix, m[2]), File: file, Line: ln,
				})
			} else if m := javaReqMapRe.FindStringSubmatch(line); m != nil && m[1] != classPrefix {
				method := "GET"
				if mm := javaMethodRe.FindStringSubmatch(line); mm != nil {
					method = mm[1]
				}
				// Only method-level mappings (not the class prefix itself).
				if !strings.Contains(strings.Join(lines[max(0, i-1):min(len(lines), i+3)], " "), "class ") || m[1] == "" {
					facts.Routes = append(facts.Routes, Route{
						Method: method, Path: joinPath(classPrefix, m[1]), File: file, Line: ln,
					})
				}
			}
			if m := javaKafkaSend.FindStringSubmatch(line); m != nil {
				facts.KafkaProducers = append(facts.KafkaProducers, KafkaEndpoint{Topic: m[1], File: file, Line: ln})
			} else if m := regexp.MustCompile(`(?i)kafka\w*\.send\s*\(\s*([A-Z][A-Z0-9_]*)`).FindStringSubmatch(line); m != nil {
				// Constant topic: resolve String NAME = "topic" in same file.
				if cm := regexp.MustCompile(m[1] + `\s*=\s*"([^"]+)"`).FindStringSubmatch(content); cm != nil {
					facts.KafkaProducers = append(facts.KafkaProducers, KafkaEndpoint{Topic: cm[1], File: file, Line: ln})
				}
			}
			if strings.Contains(line, "TopicBuilder.name(") {
				if m := regexp.MustCompile(`TopicBuilder\.name\(\s*"([^"]+)"`).FindStringSubmatch(window); m != nil {
					facts.KafkaProducers = append(facts.KafkaProducers, KafkaEndpoint{Topic: m[1], File: file, Line: ln})
				}
			}
			lisWindow := window
			if i+6 < len(lines) {
				lisWindow = strings.Join(lines[i:i+6], " ")
			}
			if m := javaKafkaLis.FindStringSubmatch(lisWindow); m != nil && strings.Contains(line, "@KafkaListener") {
				// Only the topics = "x" / topics = {"a","b"} part counts —
				// groupId etc. must not become topics.
				topicsPart := m[1]
				if tm := regexp.MustCompile(`topics\s*=\s*(\{[^}]*\}|"[^"]*")`).FindStringSubmatch(m[1]); tm != nil {
					topicsPart = tm[1]
				}
				for _, q := range quotedRe.FindAllStringSubmatch(topicsPart, -1) {
					if !strings.Contains(q[1], "${") { // skip property placeholders
						facts.KafkaConsumers = append(facts.KafkaConsumers, KafkaEndpoint{Topic: q[1], File: file, Line: ln})
					}
				}
			}
		case ".js", ".jsx", ".ts", ".tsx":
			if m := jsRouteRe.FindStringSubmatch(line); m != nil {
				facts.Routes = append(facts.Routes, Route{Method: strings.ToUpper(m[1]), Path: m[2], File: file, Line: ln})
			}
			if m := jsFetchRe.FindStringSubmatch(line); m != nil && isAPILike(m[1]) {
				method := "GET"
				if mm := jsMethodRe.FindStringSubmatch(window); mm != nil {
					method = strings.ToUpper(mm[1])
				}
				facts.APICalls = append(facts.APICalls, APICall{Method: method, URL: m[1], File: file, Line: ln})
			}
			if m := jsAxiosRe.FindStringSubmatch(line); m != nil && isAPILike(m[2]) {
				facts.APICalls = append(facts.APICalls, APICall{Method: strings.ToUpper(m[1]), URL: m[2], File: file, Line: ln})
			}
			if m := jsProducerRe.FindStringSubmatch(window); m != nil && strings.Contains(line, "producer.send") {
				facts.KafkaProducers = append(facts.KafkaProducers, KafkaEndpoint{Topic: m[1], File: file, Line: ln})
			}
			if m := jsConsumerRe.FindStringSubmatch(window); m != nil && strings.Contains(line, "consumer.subscribe") {
				facts.KafkaConsumers = append(facts.KafkaConsumers, KafkaEndpoint{Topic: m[1], File: file, Line: ln})
			}
			if m := jsxButtonRe.FindStringSubmatch(line); m != nil {
				label := strings.TrimSpace(m[2])
				handler := m[1]
				if handler == "" {
					if hm := jsxOnClickRe.FindStringSubmatch(line); hm != nil {
						handler = hm[1]
					}
				}
				if label != "" {
					facts.FrontendActions = append(facts.FrontendActions, FrontendAction{
						Label: label, Handler: handler, File: file, Line: ln,
					})
				}
			} else if (ext == ".jsx" || ext == ".tsx") && jsxOnClickRe.MatchString(line) && strings.Contains(line, "<button") {
				facts.FrontendActions = append(facts.FrontendActions, FrontendAction{
					Label: "Button", Handler: jsxOnClickRe.FindStringSubmatch(line)[1], File: file, Line: ln,
				})
			}
		case ".go":
			for _, m := range goRouteRe.FindAllStringSubmatch(line, -1) {
				facts.Routes = append(facts.Routes, Route{Method: m[1], Path: m[2], File: file, Line: ln})
			}
			for _, m := range goChiRouteRe.FindAllStringSubmatch(line, -1) {
				facts.Routes = append(facts.Routes, Route{Method: strings.ToUpper(m[1]), Path: m[2], File: file, Line: ln})
			}
			for _, m := range goHandleRe.FindAllStringSubmatch(line, -1) {
				facts.Routes = append(facts.Routes, Route{Method: "ANY", Path: m[1], File: file, Line: ln})
			}
			for _, m := range goGroupRe.FindAllStringSubmatch(line, -1) {
				facts.RouteGroups = append(facts.RouteGroups, RouteGroup{Prefix: m[2], Kind: m[1], File: file, Line: ln})
			}
			if m := goKafkaTopicRe.FindStringSubmatch(line); m != nil {
				if goIsProducer {
					facts.KafkaProducers = append(facts.KafkaProducers, KafkaEndpoint{Topic: m[1], File: file, Line: ln})
				}
				if goIsConsumer {
					facts.KafkaConsumers = append(facts.KafkaConsumers, KafkaEndpoint{Topic: m[1], File: file, Line: ln})
				}
			}
		case ".py":
			if m := pyRouteRe.FindStringSubmatch(line); m != nil {
				facts.Routes = append(facts.Routes, Route{Method: strings.ToUpper(m[1]), Path: m[2], File: file, Line: ln})
			}
		}
	}
}

func joinPath(prefix, p string) string {
	if prefix == "" {
		if p == "" {
			return "/"
		}
		return p
	}
	if p == "" {
		return prefix
	}
	return strings.TrimSuffix(prefix, "/") + "/" + strings.TrimPrefix(p, "/")
}

func isAPILike(url string) bool {
	return strings.HasPrefix(url, "/") || strings.Contains(url, "/api/") ||
		strings.HasPrefix(url, "http://localhost") || strings.HasPrefix(url, "${")
}

// matchKafkaEdges links producers and consumers whose topics are identical.
func matchKafkaEdges(facts *SourceFacts) []KafkaEdge {
	byTopic := map[string]*KafkaEdge{}
	var order []string
	get := func(topic string) *KafkaEdge {
		if e, ok := byTopic[topic]; ok {
			return e
		}
		e := &KafkaEdge{Topic: topic, Producers: []KafkaEndpoint{}, Consumers: []KafkaEndpoint{}}
		byTopic[topic] = e
		order = append(order, topic)
		return e
	}
	for _, p := range facts.KafkaProducers {
		e := get(p.Topic)
		e.Producers = append(e.Producers, p)
	}
	for _, c := range facts.KafkaConsumers {
		e := get(c.Topic)
		e.Consumers = append(e.Consumers, c)
	}
	sort.Strings(order)
	edges := []KafkaEdge{}
	for _, t := range order {
		edges = append(edges, *byTopic[t])
	}
	return edges
}

// ---------- journeys ----------

// pathMatches compares an API-call URL with a route path, treating
// :id / {id} / ${...} segments as wildcards.
func pathMatches(callURL, routePath string) bool {
	u := callURL
	if i := strings.Index(u, "://"); i >= 0 { // strip scheme+host
		rest := u[i+3:]
		if j := strings.Index(rest, "/"); j >= 0 {
			u = rest[j:]
		} else {
			u = "/"
		}
	}
	if i := strings.IndexAny(u, "?#"); i >= 0 {
		u = u[:i]
	}
	us := strings.Split(strings.Trim(u, "/"), "/")
	rs := strings.Split(strings.Trim(routePath, "/"), "/")
	// Frontend calls often include an /api prefix the route omits (or vice versa).
	if len(us) > len(rs) && us[0] == "api" {
		us = us[1:]
	}
	if len(rs) > len(us) && rs[0] == "api" {
		rs = rs[1:]
	}
	if len(us) != len(rs) {
		return false
	}
	for i := range us {
		if isWildcard(us[i]) || isWildcard(rs[i]) {
			continue
		}
		if us[i] != rs[i] {
			return false
		}
	}
	return true
}

func isWildcard(seg string) bool {
	return strings.HasPrefix(seg, ":") || strings.HasPrefix(seg, "{") ||
		strings.HasPrefix(seg, "${") || strings.HasPrefix(seg, "[")
}

func evidence(file string, line int) string { return fmt.Sprintf("%s:%d", file, line) }

// BuildJourneys chains frontend action -> API call -> matching route ->
// Kafka publish (same file as route = inferred link) -> consumer whose
// topic matches exactly. Kafka-only chains are emitted when there are no
// routes. Every step carries file:line evidence and a confidence label.
func BuildJourneys(facts *SourceFacts) []Journey {
	journeys := []Journey{}
	consumersByTopic := map[string][]KafkaEndpoint{}
	for _, c := range facts.KafkaConsumers {
		consumersByTopic[c.Topic] = append(consumersByTopic[c.Topic], c)
	}
	producersByFile := map[string][]KafkaEndpoint{}
	for _, p := range facts.KafkaProducers {
		producersByFile[p.File] = append(producersByFile[p.File], p)
	}

	addKafkaChain := func(steps []JourneyStep, producers []KafkaEndpoint, conf string) []JourneyStep {
		for _, p := range producers {
			steps = append(steps, JourneyStep{
				Kind: "kafkaPublish", Confidence: conf,
				Title:    fmt.Sprintf("Publishes event to Kafka topic %q", p.Topic),
				Evidence: evidence(p.File, p.Line),
			})
			for _, c := range consumersByTopic[p.Topic] {
				steps = append(steps, JourneyStep{
					Kind: "kafkaConsume", Confidence: "exact",
					Title:    fmt.Sprintf("Consumer receives %q and processes it", c.Topic),
					Evidence: evidence(c.File, c.Line),
				})
			}
		}
		return steps
	}

	seenRoute := map[string]bool{}
	for _, call := range facts.APICalls {
		for _, route := range facts.Routes {
			if (route.Method != "ANY" && route.Method != call.Method) || !pathMatches(call.URL, route.Path) {
				continue
			}
			key := call.Method + " " + route.Path
			if seenRoute[key] {
				continue
			}
			seenRoute[key] = true
			steps := []JourneyStep{}
			// Frontend action in the same file as the API call, if any.
			for _, a := range facts.FrontendActions {
				if a.File == call.File {
					steps = append(steps, JourneyStep{
						Kind: "action", Confidence: "inferred",
						Title:    fmt.Sprintf("User taps %q", a.Label),
						Evidence: evidence(a.File, a.Line),
					})
					break
				}
			}
			steps = append(steps,
				JourneyStep{Kind: "apiCall", Confidence: "exact",
					Title:    fmt.Sprintf("Frontend calls %s %s", call.Method, call.URL),
					Evidence: evidence(call.File, call.Line)},
				JourneyStep{Kind: "route", Confidence: "exact",
					Title:    fmt.Sprintf("Backend route %s %s handles it", route.Method, route.Path),
					Evidence: evidence(route.File, route.Line)},
			)
			steps = addKafkaChain(steps, producersByFile[route.File], "inferred")
			journeys = append(journeys, Journey{
				Name:  fmt.Sprintf("%s %s journey", call.Method, route.Path),
				Steps: steps,
			})
		}
		if len(journeys) >= 20 {
			return journeys
		}
	}

	// Routes with Kafka publishes but no detected frontend call.
	for _, route := range facts.Routes {
		key := route.Method + " " + route.Path
		if seenRoute[key] || len(producersByFile[route.File]) == 0 {
			continue
		}
		seenRoute[key] = true
		steps := []JourneyStep{{Kind: "route", Confidence: "exact",
			Title:    fmt.Sprintf("Request hits %s %s", route.Method, route.Path),
			Evidence: evidence(route.File, route.Line)}}
		steps = addKafkaChain(steps, producersByFile[route.File], "inferred")
		journeys = append(journeys, Journey{Name: key + " journey", Steps: steps})
		if len(journeys) >= 20 {
			return journeys
		}
	}

	// Kafka-only chains (no routes at all, e.g. a worker service).
	if len(journeys) == 0 {
		for _, e := range facts.KafkaEdges {
			steps := addKafkaChain([]JourneyStep{}, e.Producers, "exact")
			if len(steps) > 0 {
				journeys = append(journeys, Journey{
					Name:  fmt.Sprintf("Kafka %q event flow", e.Topic),
					Steps: steps,
				})
			}
		}
	}
	return journeys
}
