# Repo Flow Videos

Paste a GitHub repo (or upload a codebase folder) and get a graphical,
video-style KT walkthrough: services as connected nodes, a request flowing
through them step by step, with narration captions and the files involved.

The backend now parses **source contents**, not just file paths: exact HTTP
routes, frontend actions/API calls, and Kafka producer → topic → consumer
chains, each with `file:line` evidence and an `exact`/`inferred` confidence
label. User journeys chain tap → API call → route → Kafka publish → consume.

## Stack
- **Frontend:** React + Vite (`frontend/`)
- **Backend:** Golang, standard library only (`backend/`)
  - `main.go` — file-tree flow builder, BYOK LLM narration, `/health`, `/api/analyze`
  - `analyzer.go` — source parser (Java/Spring, JS/TS, Go, Python regex extractors)
  - `jobs.go` — async job queue, worker pool, dedupe, quotas, result cache, stats
- **LLM:** token-free by default. BYOK optional — the key is sent per request
  in the `X-LLM-Key` header, used once, never stored or logged. The LLM only
  narrates evidence-backed facts; it never invents the chain.

## Run
```bash
# terminal 1 — Golang backend
cd backend && go run .          # http://localhost:8080/health

# terminal 2 — React frontend
cd frontend && npm install && npm run dev
```

## API

### Async analysis (main path)
```http
POST /api/jobs            {"repoUrl": "https://github.com/owner/repo"}
→ 202 {"jobId":"…","repo":"owner/repo","status":"queued","createdAt":"…"}
→ 200 same shape with "status":"done","cached":true,"result":{…}  (cache hit)
→ 429 {"error":"Free limit reached: …"}  or queue-full backpressure

GET /api/jobs/:id
→ 200 {"jobId":"…","repo":"…","status":"queued|running|done|error",
       "cached":false,"result":{…flow…},"error":"…","createdAt":"…"}

GET /api/stats
→ 200 {"queueDepth":0,"queueSize":100,"workers":4,"jobsDone":0,
       "jobsFailed":0,"jobsInflight":0,"cacheSize":0}
```

Headers on `POST /api/jobs`:
- `X-User-Id` — per-user quota identity (frontend generates a stable id)
- `X-GitHub-Token` — optional; private repos + 5,000/hr instead of 60/hr.
  Never stored or logged; cleared when the job finishes.
- `X-LLM-Key`, `X-LLM-Provider` (openai | openrouter | ollama),
  `X-LLM-Model`, `X-LLM-Base-URL` — optional BYOK narration.

The `result` flow is `{ repo, llmMode, warning?, fileCount, nodes[],
edges[], steps[], facts? }` where `facts` is:
```json
{
  "routes":          [{"method":"POST","path":"/rides","file":"…/RideController.java","line":11}],
  "kafkaProducers":  [{"topic":"ride-requested","file":"…","line":13}],
  "kafkaConsumers":  [{"topic":"ride-requested","file":"…","line":7}],
  "kafkaEdges":      [{"topic":"ride-requested","producers":[…],"consumers":[…]}],
  "frontendActions": [{"label":"Book a Ride","handler":"handleBook","file":"…","line":7}],
  "apiCalls":        [{"method":"POST","url":"/api/rides","file":"…","line":5}],
  "journeys":        [{"name":"POST /rides journey","steps":[
                        {"kind":"action|apiCall|route|kafkaPublish|kafkaConsume",
                         "title":"…","evidence":"file:line","confidence":"exact|inferred"}]}],
  "filesScanned": 42
}
```
A producer topic equal to a consumer topic is an **exact** edge. A route →
publish link from the same file is **inferred** and labelled as such.

### Synchronous (kept working)
`POST /api/analyze` with `{"repoUrl": "…"}` or `{"files": ["src/App.jsx"]}`
for folder uploads. Returns the flow without `facts` (file paths only).

## How analysis works
1. Download the repo zip: codeload for public repos (not REST-API rate
   limited); with a token, the API zipball endpoint (private repos work).
   100MB cap.
2. Extract to a temp dir with zip-slip protection, skipping `.env`/secret
   files, `node_modules`, `.git`, `vendor`, build output. **Deleted after
   the scan — user code never persists.**
3. Regex extractors per language read source contents (≤512KB/file,
   ≤5,000 files): Spring `@PostMapping`/`kafkaTemplate.send`/
   `@KafkaListener`, Express `app.post`/`fetch`/`axios`/
   `producer.send({topic})`/`consumer.subscribe({topic})`/JSX buttons,
   Go `router.POST`/`HandleFunc`/Kafka `Topic:`, FastAPI `@app.get`.
4. Match producer topics to consumer topics (exact), match frontend API
   calls to routes (path params are wildcards), build journeys.

## Scaling

Every user brings **their own repo**, so shared-cache hits are rare and the
bottleneck is analysis compute + LLM cost, not GitHub. Design:

```text
Users → CDN → Load Balancer → Go API servers (stateless replicas)
                                  ↓
                            Redis cache ──hit──▶ ready result (free)
                                  ↓ miss
                            Job queue (bounded, 429 backpressure)
                                  ↓
                     Go workers (autoscale on queue depth)
                     zip → parse → journeys → LLM (BYOK/credits) → TTS
                                  ↓
                     Postgres + object storage (video) → CDN
```

**Worker math:** 6,000 own-repo analyses/hour × 30s each ÷ 3,600s =
**50 workers** running in parallel (2-minute analyses → 200). 6,000/day is
trivial on a handful of workers. Users see "queued/generating", never a
crash; the queue absorbs bursts.

**What is implemented here (single instance):**
- Bounded queue + worker pool (`WORKERS`, `QUEUE_SIZE`); full queue → 429.
- Singleflight dedupe: same repo queued/running → same job, one analysis.
- Result cache keyed `owner/repo`, TTL `CACHE_TTL_HOURS` (default 24).
  Results fetched with a GitHub token are keyed by token hash — a private
  repo's analysis is **never** served to another user.
- Per-user daily quota (`FREE_DAILY_LIMIT`, default 3 fresh analyses/day;
  cached results are free and don't count).
- `GET /api/stats` for queue/worker/cache observability.

**Cost control:** token-free heuristic analysis is the free default. LLM
narration is BYOK or paid credits — 6,000 × ~30k tokens on our key would be
a loss. Same for TTS: browser TTS free, premium voices cached by script hash.

**GitHub access at scale:** production should use a **GitHub App** — the
user clicks "Connect GitHub" once (no manual token), and each installation
gets its own token with its own 5,000/hr limit, so limits scale with users.
Codeload zip downloads also bypass the REST limit for public repos.
⚠️ GitHub App OAuth is **not implemented** — it needs the operator's own
GitHub App credentials (app id, private key, webhook secret). The token
header path (`X-GitHub-Token` / `GITHUB_TOKEN`) works today and is the seam
where installation tokens plug in.

**Multi-instance next step:** queue/cache/quota are in-memory, so this
build is single-instance. To scale horizontally: queue → Redis/Kafka,
cache + quota → Redis, jobs/results → Postgres, videos → S3 + CDN, workers
autoscaled on queue depth (Kubernetes/ECS). API shapes don't change.
Incremental re-analysis (commit-SHA diff, changed files only) and push
webhooks come with the GitHub App.

## Env vars (backend)
| Var | Default | Meaning |
|---|---|---|
| `PORT` | `8080` | HTTP port |
| `WORKERS` | `4` | analysis worker pool size |
| `QUEUE_SIZE` | `100` | bounded job queue; full → 429 |
| `FREE_DAILY_LIMIT` | `3` | fresh analyses/user/day (cached free) |
| `CACHE_TTL_HOURS` | `24` | result cache TTL |
| `GITHUB_TOKEN` | — | server-side token fallback (BYOK header wins) |

## Tests
```bash
cd backend && go vet ./... && go test ./...
```
Covers Java+JS source extraction, exact Kafka topic matching, journey
building (tap → fetch → route → publish → consume), Go/Python routes,
singleflight dedupe, quota, private-cache isolation, queue backpressure.

## Next steps
1. GitHub App OAuth + webhooks (needs operator credentials) → installation
   tokens, incremental analysis, "what changed" video on merged PRs.
2. Redis queue/cache + Postgres for multi-instance workers.
3. Tree-sitter AST parsing for deeper edges than regex.
4. TTS voiceover + Remotion render to MP4, served via CDN.
