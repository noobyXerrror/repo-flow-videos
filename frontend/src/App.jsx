import { useEffect, useRef, useState } from "react";

const API = import.meta.env.VITE_API_URL || "http://localhost:8080";

// Stable per-browser user id for the backend's per-user daily quota.
let cachedUserId = null;
function getUserId() {
  if (cachedUserId) return cachedUserId;
  try {
    cachedUserId = localStorage.getItem("repoflow-user-id");
    if (!cachedUserId) {
      cachedUserId = "user-" + Math.random().toString(36).slice(2, 10);
      localStorage.setItem("repoflow-user-id", cachedUserId);
    }
  } catch {
    cachedUserId = "user-" + Math.random().toString(36).slice(2, 10);
  }
  return cachedUserId;
}

export default function App() {
  const [repoUrl, setRepoUrl] = useState("https://github.com/facebook/react");
  const [flow, setFlow] = useState(null);
  const [step, setStep] = useState(0);
  const [playing, setPlaying] = useState(false);
  const [error, setError] = useState("");
  const [job, setJob] = useState(null); // {jobId,status,cached} while polling
  const [stats, setStats] = useState(null);

  // BYOK: keys live only in React state, sent as headers, never stored.
  const [provider, setProvider] = useState("openai");
  const [model, setModel] = useState("gpt-4o-mini");
  const [apiKey, setApiKey] = useState("");
  const [githubToken, setGithubToken] = useState("");
  const timer = useRef(null);
  const pollTimer = useRef(null);

  useEffect(() => {
    if (!playing || !flow) return;
    timer.current = setInterval(() => {
      setStep((s) => {
        if (s + 1 >= flow.steps.length) { setPlaying(false); return s; }
        return s + 1;
      });
    }, 2200);
    return () => clearInterval(timer.current);
  }, [playing, flow]);

  useEffect(() => () => clearTimeout(pollTimer.current), []);

  function headers() {
    const h = { "Content-Type": "application/json", "X-User-Id": getUserId() };
    if (apiKey) {
      h["X-LLM-Key"] = apiKey;
      h["X-LLM-Provider"] = provider;
      h["X-LLM-Model"] = model;
    }
    if (githubToken) h["X-GitHub-Token"] = githubToken;
    return h;
  }

  async function refreshStats() {
    try {
      const res = await fetch(`${API}/api/stats`);
      if (res.ok) setStats(await res.json());
    } catch { /* stats are best-effort */ }
  }

  function showFlow(data) {
    setFlow(data); setStep(0); setPlaying(true);
  }

  // Async job flow: POST /api/jobs returns immediately, then poll
  // GET /api/jobs/:id until done/error. Cached repos return done instantly.
  async function analyzeRepo() {
    setError(""); setPlaying(false); setStep(0); setFlow(null);
    try {
      const res = await fetch(`${API}/api/jobs`, {
        method: "POST", headers: headers(),
        body: JSON.stringify({ repoUrl }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || "Could not start analysis");
      setJob(data);
      refreshStats();
      if (data.status === "done") { setJob(null); showFlow(data.result); return; }
      pollJob(data.jobId);
    } catch (e) {
      setJob(null);
      setError(e.message + " — is the Go backend running on " + API + "?");
    }
  }

  function pollJob(jobId) {
    pollTimer.current = setTimeout(async () => {
      try {
        const res = await fetch(`${API}/api/jobs/${jobId}`);
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || "Job lookup failed");
        setJob(data);
        if (data.status === "done") {
          setJob(null); showFlow(data.result); refreshStats();
        } else if (data.status === "error") {
          setJob(null); setError(data.error || "Analysis failed"); refreshStats();
        } else {
          pollJob(jobId); // queued | running
        }
      } catch (e) {
        setJob(null);
        setError(e.message + " — is the Go backend running on " + API + "?");
      }
    }, 1500);
  }

  // Folder upload still uses the synchronous path-only endpoint.
  async function analyzeFiles(files) {
    setError(""); setPlaying(false); setStep(0);
    try {
      const res = await fetch(`${API}/api/analyze`, {
        method: "POST", headers: headers(),
        body: JSON.stringify({ files }),
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || "Analysis failed");
      showFlow(data);
    } catch (e) {
      setError(e.message + " — is the Go backend running on " + API + "?");
    }
  }

  const active = flow?.steps[step];
  const facts = flow?.facts;
  const busy = !!job;

  return (
    <main>
      <header>
        <h1>Repo Flow Videos</h1>
        <p>GitHub repo in → graphical KT flow video out. React frontend, Golang backend, async job queue.</p>
        {stats && (
          <p className="stats">
            queue {stats.queueDepth}/{stats.queueSize} · workers {stats.workers} ·
            done {stats.jobsDone} · failed {stats.jobsFailed} · cached repos {stats.cacheSize}
          </p>
        )}
      </header>

      <section className="panel">
        <input value={repoUrl} onChange={(e) => setRepoUrl(e.target.value)} placeholder="https://github.com/owner/repo" />
        <button onClick={analyzeRepo} disabled={busy}>
          {busy ? `Job ${job.status}…` : "Generate flow video"}
        </button>
        <label className="upload">
          Upload codebase folder
          <input type="file" webkitdirectory="" multiple hidden
            onChange={(e) => analyzeFiles([...e.target.files].map((f) => f.webkitRelativePath))} />
        </label>
      </section>

      {job && (
        <p className="jobStatus">
          {job.status === "queued" && "⏳ Queued — a worker will pick your repo up shortly…"}
          {job.status === "running" && "🔍 Analysing source: routes, Kafka topics, user journeys…"}
          {job.cached && "⚡ Cached result"}
        </p>
      )}

      <section className="panel byok">
        <strong>LLM: {apiKey ? "BYOK (your key, your tokens)" : "Token-free (no key)"}</strong>
        <select value={provider} onChange={(e) => setProvider(e.target.value)}>
          <option value="openai">OpenAI</option><option value="openrouter">OpenRouter</option>
          <option value="ollama">Ollama / custom</option>
        </select>
        <input value={model} onChange={(e) => setModel(e.target.value)} placeholder="model" />
        <input type="password" value={apiKey} onChange={(e) => setApiKey(e.target.value)} placeholder="LLM API key (optional, never stored)" />
        <input type="password" value={githubToken} onChange={(e) => setGithubToken(e.target.value)}
          placeholder="GitHub token (optional: private repos + higher limit, never stored)" />
      </section>

      {error && <p className="error">{error}</p>}
      {flow?.warning && <p className="error">{flow.warning}</p>}

      {flow && (
        <section className="player">
          <div className="meta">{flow.repo} · {flow.fileCount} files · mode: {flow.llmMode}</div>
          <div className="stage">
            {flow.nodes.map((n, i) => (
              <div className="nodeWrap" key={n.id}>
                <div className={"node" + (active?.nodeId === n.id ? " active" : "") + (i < step ? " done" : "")}>
                  <span>{n.label}</span><small>{n.kind}</small>
                </div>
                {i + 1 < flow.nodes.length && <div className={"edge" + (i === step ? " flowing" : "")}>→</div>}
              </div>
            ))}
          </div>
          <div className="caption">
            <h2>{active?.title}</h2><p>{active?.narration}</p>
            <small>{flow.nodes[step]?.files?.join("  ·  ")}</small>
          </div>
          <div className="controls">
            <button onClick={() => { setStep(0); setPlaying(true); }}>↺ Restart</button>
            <button onClick={() => setPlaying(!playing)}>{playing ? "⏸ Pause" : "▶ Play"}</button>
            <input type="range" min="0" max={flow.steps.length - 1} value={step}
              onChange={(e) => { setStep(+e.target.value); setPlaying(false); }} />
            <span>{step + 1}/{flow.steps.length}</span>
          </div>
        </section>
      )}

      {facts && (facts.kafkaEdges?.length > 0 || facts.journeys?.length > 0 || facts.routes?.length > 0) && (
        <section className="facts">
          <h2>Exact facts from source <small>({facts.filesScanned} files scanned)</small></h2>

          {facts.kafkaEdges?.length > 0 && (
            <>
              <h3>Kafka: producer → topic → consumer</h3>
              {facts.kafkaEdges.map((e) => (
                <div className="kafkaChain" key={e.topic}>
                  {e.producers.map((p, i) => (
                    <span key={"p" + i} className="chip producer">
                      📤 {p.file}:{p.line}
                    </span>
                  ))}
                  <span className="arrow">— publishes →</span>
                  <span className="chip topic">{e.topic}</span>
                  <span className="arrow">— consumed by →</span>
                  {e.consumers.length === 0 && <span className="chip none">no consumer found</span>}
                  {e.consumers.map((c, i) => (
                    <span key={"c" + i} className="chip consumer">
                      📥 {c.file}:{c.line}
                    </span>
                  ))}
                </div>
              ))}
            </>
          )}

          {facts.journeys?.length > 0 && (
            <>
              <h3>User journeys</h3>
              {facts.journeys.map((j) => (
                <div className="journey" key={j.name}>
                  <strong>{j.name}</strong>
                  <ol>
                    {j.steps.map((s, i) => (
                      <li key={i}>
                        {s.title}{" "}
                        <small className="evidence">{s.evidence}</small>{" "}
                        <span className={"conf " + s.confidence}>{s.confidence}</span>
                      </li>
                    ))}
                  </ol>
                </div>
              ))}
            </>
          )}

          {facts.routes?.length > 0 && (
            <>
              <h3>Routes ({facts.routes.length})</h3>
              <ul className="routes">
                {facts.routes.slice(0, 50).map((r, i) => (
                  <li key={i}>
                    <code>{r.method} {r.path}</code>{" "}
                    <small className="evidence">{r.file}:{r.line}</small>
                  </li>
                ))}
              </ul>
            </>
          )}
        </section>
      )}
    </main>
  );
}
