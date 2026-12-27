import { useEffect, useMemo, useRef, useState } from "react";

const API = import.meta.env.VITE_API_URL || "http://localhost:8080";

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

// Sample demo: only plays when the user explicitly taps "Play sample demo".
const SAMPLE = {
  repo: "sample · ride-booking (demo)",
  fileCount: 0,
  llmMode: "sample",
  nodes: [
    { id: "user", label: "User App", kind: "client", col:0, detected:false, detail:"Where every request starts.", tech:[], files: [] },
    { id: "api", col:2, detected:true, tech:[], detail:"", label: "API Gateway", kind: "gateway", files: [] },
    { id: "auth", col:3, detected:true, tech:[], detail:"", label: "Auth", kind: "security", files: [] },
    { id: "ride", col:4, detected:true, tech:[], detail:"", label: "Ride Service", kind: "service", files: [] },
    { id: "kafka", col:5, detected:true, tech:[], detail:"", label: "Kafka · ride-requested", kind: "queue", files: [] },
    { id: "match", col:4, detected:true, tech:[], detail:"", label: "Matching Service", kind: "service", files: [] },
    { id: "db", col:5, detected:true, tech:[], detail:"", label: "PostgreSQL", kind: "database", files: [] },
    { id: "notify", col:4, detected:true, tech:[], detail:"", label: "Notification", kind: "service", files: [] },
  ],
  steps: [
    { nodeId: "user", title: "Tap: Book a Ride", narration: "The user taps Book a Ride in the app. The phone sends pickup, drop and fare estimate to the backend." },
    { nodeId: "api", title: "Request hits the API", narration: "The API gateway receives POST /rides, checks rate limits and routes it to the ride service." },
    { nodeId: "auth", title: "Who are you?", narration: "Auth verifies the JWT, so only a logged-in rider can book. Invalid token, request stops here." },
    { nodeId: "ride", title: "Ride created", narration: "Ride Service creates the ride in REQUESTED state and publishes an event instead of calling matching directly." },
    { nodeId: "kafka", title: "Event → Kafka topic", narration: "Ride Service publishes to the ride-requested topic. The event waits in the partition with an offset, nothing is lost if matching is down." },
    { nodeId: "match", title: "Consumer picks it up", narration: "Matching Service consumes ride-requested, finds nearby drivers and commits the offset only after handling it." },
    { nodeId: "db", title: "Saved", narration: "The matched ride and driver are saved to PostgreSQL, the source of truth." },
    { nodeId: "notify", title: "Driver notified", narration: "Notification service pushes the request to the driver's phone over WebSocket / push." },
    { nodeId: "user", title: "Back to the user", narration: "The rider's app updates live: driver assigned, arriving in 4 minutes. Journey complete." },
  ],
  facts: {
    filesScanned: 0,
    kafkaEdges: [{ topic: "ride-requested", producers: [{ file: "Ride Service (sample)", line: 0 }], consumers: [{ file: "Matching Service (sample)", line: 0 }] }],
    journeys: [{ name: "Book a Ride (sample)", steps: [{ title: "Tap Book a Ride → API → Auth → Ride Service → Kafka ride-requested → Matching → DB → Notify", evidence: "sample demo", confidence: "inferred" }] }],
    routes: [{ method: "POST", path: "/rides", file: "sample", line: 0 }],
  },
};

function speak(text, voiceURI) {
  try {
    const u = new SpeechSynthesisUtterance(text);
    const voices = window.speechSynthesis.getVoices();
    const v = voices.find((x) => x.voiceURI === voiceURI) ||
      voices.find((x) => /en[-_]IN/i.test(x.lang)) ||
      voices.find((x) => /^en/i.test(x.lang));
    if (v) u.voice = v;
    u.rate = 0.95;
    window.speechSynthesis.cancel();
    window.speechSynthesis.speak(u);
  } catch { /* TTS is best-effort */ }
}

// Minimal zip central-directory reader: lists file names without a library.
async function zipFileNames(file) {
  const buf = new Uint8Array(await file.arrayBuffer());
  const dv = new DataView(buf.buffer);
  // Find End Of Central Directory record (scan last 64KB for signature).
  let eocd = -1;
  for (let i = buf.length - 22; i >= Math.max(0, buf.length - 65558); i--) {
    if (dv.getUint32(i, true) === 0x06054b50) { eocd = i; break; }
  }
  if (eocd < 0) throw new Error("That does not look like a .zip file");
  const count = dv.getUint16(eocd + 10, true);
  let off = dv.getUint32(eocd + 16, true);
  const names = [];
  const dec = new TextDecoder();
  for (let n = 0; n < count && off + 46 <= buf.length; n++) {
    if (dv.getUint32(off, true) !== 0x02014b50) break;
    const nameLen = dv.getUint16(off + 28, true);
    const extraLen = dv.getUint16(off + 30, true);
    const commentLen = dv.getUint16(off + 32, true);
    const name = dec.decode(buf.slice(off + 46, off + 46 + nameLen));
    if (!name.endsWith("/")) names.push(name);
    off += 46 + nameLen + extraLen + commentLen;
  }
  return names;
}

function payloadFor(node, step) {
  if (!node) return "{}";
  const k = (node.kind || "").toLowerCase();
  if (k.includes("client") || k.includes("actor")) return '{ tap: "action", screen: "home" }';
  if (k.includes("gateway")) return step?.title && /^(GET|POST|PUT|DELETE|PATCH) /.test(step.title) ? step.title : "API request { … }";
  if (k.includes("security")) return "JWT ✓  userId: 42";
  if (k.includes("queue")) return '{ event: "…", offset: 1042 }';
  if (k.includes("database")) return "INSERT … RETURNING id";
  if (k.includes("cache")) return "GET key → HIT";
  if (k.includes("storage")) return "PUT object · 2.4 MB";
  return step?.title ? `{ step: "${step.title.slice(0, 28)}" }` : "{ … }";
}

function MiniVisual({ node }) {
  const k = (node.kind || "").toLowerCase();
  if (k.includes("database")) return <div className="mini"><span className="dbCyl" /><small>rows · index · tx</small></div>;
  if (k.includes("queue")) return <div className="mini queueMini">{[1040,1041,1042,1043].map(o=><span key={o} className={o===1042?"hot":""}>{o}</span>)}</div>;
  if (k.includes("cache")) return <div className="mini"><small>key → value · TTL 60s · HIT</small></div>;
  if (k.includes("security")) return <div className="mini"><small>🔐 JWT · expiry · scopes</small></div>;
  if (k.includes("client") || k.includes("actor")) return <div className="mini"><small>📱 tap → request</small></div>;
  return <div className="mini"><small>⚙ handler · service · repo</small></div>;
}

function answerDoubt(q, flow) {
  if (!flow) return "First analyse a repo, then ask — I answer from its detected facts.";
  const text = q.toLowerCase();
  const facts = flow.facts || {};
  const hits = [];
  (facts.routes || []).forEach(r => { if (text.split(/\W+/).some(w => w.length>3 && (r.path+r.method).toLowerCase().includes(w))) hits.push(`Route ${r.method} ${r.path} — ${r.file}:${r.line}`); });
  (facts.kafkaEdges || []).forEach(e => { if (text.includes("kafka") || text.includes(e.topic.toLowerCase())) hits.push(`Kafka topic ${e.topic}: published by ${e.producers.map(p=>p.file+":"+p.line).join(", ")||"?"}, consumed by ${e.consumers.map(c=>c.file+":"+c.line).join(", ")||"no consumer found"}`); });
  (flow.nodes || []).forEach(n => { if (text.includes(n.label.toLowerCase().split(" ")[0])) hits.push(`${n.label} (${n.kind})${n.files?.length ? " — e.g. " + n.files.slice(0,3).join(", ") : ""}`); });
  (facts.journeys || []).forEach(j => { if (text.includes("journey") || text.includes(j.name.toLowerCase().split(" ")[0])) hits.push(`Journey ${j.name}: ${j.steps.map(s=>s.title).join(" → ")}`); });
  if (hits.length) return hits.slice(0,4).join("\n");
  return `From the scan of ${flow.repo}: services are ${flow.nodes.map(n=>n.label).join(", ")}. ${facts.routes?.length||0} routes, ${facts.kafkaEdges?.length||0} Kafka topics, ${facts.journeys?.length||0} journeys detected. Ask about a service, route, topic or journey by name for exact files.`;
}


const HISTORY_KEY = "repoflow-history-v1";
function loadHistory() {
  try { return JSON.parse(localStorage.getItem(HISTORY_KEY) || "[]"); } catch { return []; }
}
function saveHistory(list) {
  try { localStorage.setItem(HISTORY_KEY, JSON.stringify(list.slice(0, 8))); } catch { /* quota */ }
}

function nodeForJourneyStep(flow, journeyName, title) {
  const mod = journeyName.replace(/ journey$/i, "").toLowerCase().replace(/\s+/g, "-");
  const lt = title.toLowerCase();
  const ids = flow.nodes.map(n => n.id);
  const pick = (...cands) => cands.find(c => ids.includes(c));
  if (lt.includes("user opens") || lt.includes("ui updates") || lt.includes("tap")) return pick("user", "client") || ids[0];
  if (lt.includes("app calls") || lt.includes("api")) return pick("api") || ids[1] || ids[0];
  if (lt.includes("auth") || lt.includes("login") || lt.includes("token")) return pick("auth", "api") || ids[0];
  if (lt.includes("kafka") || lt.includes("topic") || lt.includes("event")) return pick("queue", "kafka", "mod-" + mod) || ids[0];
  if (lt.includes("postgresql") || lt.includes("database") || lt.includes("mysql") || lt.includes("saved")) return pick("db", "database") || ids[0];
  if (lt.includes("redis") || lt.includes("cache")) return pick("cache") || ids[0];
  if (lt.includes("websocket")) return pick("ws", "mod-websocket", "mod-" + mod) || ids[0];
  return pick("mod-" + mod) || flow.nodes.find(n => lt.includes(n.label.toLowerCase().split(" ")[0]))?.id || ids[0];
}

function buildLectures(flow) {
  if (!flow) return [];
  const lectures = [{
    id: "tour", icon: "🎬", title: "Full system tour",
    desc: "Every detected service, hop by hop, in request order.",
    steps: flow.steps || [],
  }];
  const auth = flow.nodes.find(n => n.id === "auth");
  if (auth) {
    const route = (flow.facts?.routes || []).find(r => /login|auth|otp/i.test(r.path));
    lectures.push({
      id: "auth", icon: "🔐", title: "Login / auth",
      desc: auth.detail || "How identity is checked before anything sensitive runs.",
      steps: [
        { nodeId: flow.nodes[0]?.id, title: "User signs in", narration: "The user enters credentials or taps a social login in the app." },
        ...(route ? [{ nodeId: "api", title: `${route.method} ${route.path}`, narration: `The request enters through this exact route — ${route.file}:${route.line}.` }] : []),
        { nodeId: "auth", title: auth.label, narration: (auth.detail || "Auth verifies identity.") + (auth.tech?.length ? ` Using ${auth.tech.join(", ")}.` : "") },
        { nodeId: flow.nodes.find(n => n.kind === "service")?.id || "auth", title: "Authorized", narration: "With a valid token, the request continues into the service layer. No valid token, it stops at auth." },
      ].filter(s => s.nodeId),
    });
  }
  flow.nodes.filter(n => n.kind === "service").slice(0, 6).forEach(n => {
    const routes = (flow.facts?.routes || []).filter(r => n.files?.some(f => r.file.startsWith(f.split("/").slice(0, 3).join("/"))));
    lectures.push({
      id: "svc-" + n.id, icon: "⚙️", title: n.label,
      desc: n.detail || "What this service owns and how a request flows through it.",
      steps: [
        { nodeId: flow.nodes[0]?.id, title: "Request starts", narration: `A user action eventually reaches ${n.label}. Watch the hop.` },
        ...(routes[0] ? [{ nodeId: "api", title: `${routes[0].method} ${routes[0].path}`, narration: `Entry route — ${routes[0].file}:${routes[0].line}.` }] : []),
        { nodeId: n.id, title: n.label, narration: (n.detail || "Business rules live here.") + (n.files?.length ? ` Code: ${n.files[0]}.` : "") },
        ...(flow.nodes.find(x => x.id === "db") ? [{ nodeId: "db", title: "Persisted", narration: "State is read/written in the database — the source of truth." }] : []),
        { nodeId: flow.nodes[0]?.id, title: "Back to the user", narration: "The app updates with the result." },
      ].filter(s => s.nodeId),
    });
  });
  (flow.facts?.kafkaEdges || []).slice(0, 3).forEach(e => {
    lectures.push({
      id: "kafka-" + e.topic, icon: "📨", title: `Kafka · ${e.topic}`,
      desc: "Producer → topic → consumer, exactly as found in source.",
      steps: [
        { nodeId: flow.nodes.find(n => n.kind === "service")?.id || flow.nodes[0]?.id, title: "Producer publishes", narration: `Published from ${e.producers.map(p => p.file + ":" + p.line).join(", ") || "producer service"}.` },
        { nodeId: flow.nodes.find(n => n.id === "queue")?.id || "queue", title: `Topic: ${e.topic}`, narration: "The event is appended to a partition; offset increments. It waits safely if consumers are down." },
        { nodeId: flow.nodes.filter(n => n.kind === "service")[1]?.id || flow.nodes[0]?.id, title: "Consumer handles it", narration: e.consumers.length ? `Consumed by ${e.consumers.map(c => c.file + ":" + c.line).join(", ")}. Offset commits only after success.` : "No consumer found in source — check for external consumers." },
      ].filter(s => s.nodeId),
    });
  });
  return lectures.filter(l => l.steps.length);
}

export default function App() {
  const [repoUrl, setRepoUrl] = useState("");
  const [flow, setFlow] = useState(null);
  const [cached, setCached] = useState(false);
  const [lectureId, setLectureId] = useState("tour");
  const [lectureSteps, setLectureSteps] = useState([]);
  const [step, setStep] = useState(0);
  const [playing, setPlaying] = useState(false);
  const [speed, setSpeed] = useState(0.75);
  const [stepMode, setStepMode] = useState(false);
  const [voiceOn, setVoiceOn] = useState(false);
  const [voiceURI, setVoiceURI] = useState("");
  const [voices, setVoices] = useState([]);
  const [error, setError] = useState("");
  const [job, setJob] = useState(null);
  const [stats, setStats] = useState(null);
  const [tab, setTab] = useState("lectures");
  const [settingsOpen, setSettingsOpen] = useState(false);
  const [provider, setProvider] = useState("openai");
  const [model, setModel] = useState("gpt-4o-mini");
  const [apiKey, setApiKey] = useState("");
  const [githubToken, setGithubToken] = useState("");
  const [cinematic, setCinematic] = useState(true);
  const [showFailure, setShowFailure] = useState(false);
  const [doubt, setDoubt] = useState("");
  const [doubtAnswer, setDoubtAnswer] = useState("");
  const [history, setHistory] = useState(loadHistory);
  const pollTimer = useRef(null);
  const playerRef = useRef(null);

  useEffect(() => {
    const load = () => setVoices(window.speechSynthesis ? window.speechSynthesis.getVoices() : []);
    load();
    if (window.speechSynthesis) window.speechSynthesis.onvoiceschanged = load;
    refreshStats();
    return () => clearTimeout(pollTimer.current);
  }, []);

  const lectures = useMemo(() => buildLectures(flow), [flow]);
  const steps = lectureSteps.length ? lectureSteps : (flow?.steps || []);
  const active = steps[step];
  const facts = flow?.facts;
  const busy = !!job;
  const activeIdx = flow && active ? flow.nodes.findIndex(n => n.id === active.nodeId) : -1;
  const activeNode = activeIdx >= 0 ? flow.nodes[activeIdx] : null;

  useEffect(() => {
    if (!playing || !flow || stepMode) return;
    const t = setTimeout(() => {
      if (step + 1 >= steps.length) { setPlaying(false); return; }
      setStep(step + 1);
    }, 3400 / speed);
    return () => clearTimeout(t);
  }, [playing, flow, step, speed, stepMode, steps.length]);

  useEffect(() => {
    if (voiceOn && playing && active) speak(active.title + ". " + active.narration, voiceURI);
  }, [step, voiceOn]); // eslint-disable-line

  function headers() {
    const h = { "Content-Type": "application/json", "X-User-Id": getUserId() };
    if (apiKey) { h["X-LLM-Key"] = apiKey; h["X-LLM-Provider"] = provider; h["X-LLM-Model"] = model; }
    if (githubToken) h["X-GitHub-Token"] = githubToken;
    return h;
  }

  async function refreshStats() {
    try { const res = await fetch(`${API}/api/stats`); if (res.ok) setStats(await res.json()); } catch { /* best-effort */ }
  }

  function showFlow(data, wasCached = false, record = true) {
    setFlow(data); setCached(!!wasCached);
    setLectureId("tour"); setLectureSteps(data.steps || []);
    setStep(0); setPlaying(true); setTab("lectures"); setDoubtAnswer("");
    if (record && data.repo && !data.repo.startsWith("sample")) {
      const entry = { repo: data.repo, at: new Date().toISOString(), nodes: data.nodes?.length || 0, files: data.fileCount || 0, flow: data };
      setHistory(prev => { const next = [entry, ...prev.filter(h => h.repo !== data.repo)]; saveHistory(next); return next; });
    }
    setTimeout(() => playerRef.current?.scrollIntoView({ behavior: "smooth", block: "start" }), 80);
  }

  function playLecture(lec) {
    setLectureId(lec.id); setLectureSteps(lec.steps); setStep(0); setPlaying(true);
    playerRef.current?.scrollIntoView({ behavior: "smooth", block: "start" });
  }

  function playJourney(j) {
    const jsteps = j.steps.map(st => ({
      nodeId: nodeForJourneyStep(flow, j.name, st.title),
      title: st.title,
      narration: st.title + (st.evidence && st.evidence !== "frontend" ? ` — evidence: ${st.evidence}` : "") + (st.confidence === "exact" ? " (exact from source)" : " (inferred hop)"),
    }));
    setLectureId("journey-" + j.name); setLectureSteps(jsteps); setStep(0); setPlaying(true);
    playerRef.current?.scrollIntoView({ behavior: "smooth", block: "start" });
  }

  async function analyzeRepo(urlOverride) {
    const url = (urlOverride || repoUrl).trim();
    if (!url) { setError("Paste a GitHub repo URL first — or tap Play sample demo."); return; }
    setError(""); setPlaying(false); setStep(0);
    try {
      const res = await fetch(`${API}/api/jobs`, { method: "POST", headers: headers(), body: JSON.stringify({ repoUrl: url }) });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || "Could not start analysis");
      setJob(data); refreshStats();
      if (data.status === "done") { setJob(null); showFlow(data.result, data.cached); return; }
      pollJob(data.jobId);
    } catch (e) {
      setJob(null);
      setError(e.message + " — backend may be waking up (free tier sleeps). Try again in a minute.");
    }
  }

  function pollJob(jobId) {
    pollTimer.current = setTimeout(async () => {
      try {
        const res = await fetch(`${API}/api/jobs/${jobId}`);
        const data = await res.json();
        if (!res.ok) throw new Error(data.error || "Job lookup failed");
        setJob(data);
        if (data.status === "done") { setJob(null); showFlow(data.result, data.cached); refreshStats(); }
        else if (data.status === "error") { setJob(null); setError(data.error || "Analysis failed"); refreshStats(); }
        else pollJob(jobId);
      } catch (e) { setJob(null); setError(e.message); }
    }, 1500);
  }

  async function analyzeFiles(files) {
    if (!files.length) return;
    setError(""); setPlaying(false); setStep(0);
    try {
      const res = await fetch(`${API}/api/analyze`, { method: "POST", headers: headers(), body: JSON.stringify({ files }) });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || "Analysis failed");
      showFlow(data);
    } catch (e) { setError(e.message); }
  }

  const repoName = flow?.repo?.split("/").pop() || "";
  const isGithubRepo = flow && /^[\w.-]+\/[\w.-]+$/.test(flow.repo || "");

  return (
    <main>
      <p className="eyebrow">PROTOTYPE FLOW GENERATOR · KT VIDEOS FROM CODE</p>
      <h1>Your repo, animated — journeys built from the stack it actually uses</h1>
      <p className="lede">
        Paste a GitHub repo (public, or private with your token) or upload a codebase.
        We scan its real services and tech — REST routes, WebSockets, Redis, database,
        auth, queues only if they're really there — and generate slow step-by-step video
        lectures of its own user journeys, with the real files behind every hop.
        Plus a live system-design simulation.
      </p>

      <section className="panel">
        <input className="repoInput" value={repoUrl} onChange={e => setRepoUrl(e.target.value)}
          placeholder="https://github.com/owner/repo"
          onKeyDown={e => e.key === "Enter" && analyzeRepo()} />
        <button className="primary" onClick={() => analyzeRepo()} disabled={busy}>
          {busy ? `Job ${job.status}…` : "Generate flow video"}
        </button>
        <div className="row">
          <label className="ghost">Upload codebase (.zip)
            <input type="file" accept=".zip" hidden onChange={async e => {
              const f = e.target.files[0]; if (!f) return;
              try { analyzeFiles(await zipFileNames(f)); } catch (err) { setError(err.message); }
            }} />
          </label>
          <label className="ghost">Upload folder
            <input type="file" webkitdirectory="" multiple hidden
              onChange={e => analyzeFiles([...e.target.files].map(f => f.webkitRelativePath))} />
          </label>
          <button className="ghost" onClick={() => { setError(""); showFlow(SAMPLE, false, false); }}>Play sample demo</button>
          <button className="ghost" onClick={() => setSettingsOpen(!settingsOpen)}>
            Settings · {apiKey ? "BYOK" : "Token-free"} ▾
          </button>
        </div>
        {settingsOpen && (
          <div className="settings">
            <strong>LLM: {apiKey ? "BYOK (your key, your tokens)" : "Token-free (no key)"}</strong>
            <div className="row">
              <select value={provider} onChange={e => setProvider(e.target.value)}>
                <option value="openai">OpenAI</option>
                <option value="openrouter">OpenRouter</option>
                <option value="ollama">Ollama / custom</option>
              </select>
              <input value={model} onChange={e => setModel(e.target.value)} placeholder="model" />
            </div>
            <input type="password" value={apiKey} onChange={e => setApiKey(e.target.value)} placeholder="LLM API key (optional, never stored)" />
            <input type="password" value={githubToken} onChange={e => setGithubToken(e.target.value)} placeholder="GitHub token (optional: private repos + higher limit, never stored)" />
            <small>Keys are sent per-request only, never stored or logged.</small>
          </div>
        )}
        <p className="note">
          Analyses are cached for 24h — re-analysing the same repo makes no GitHub API call.
          If GitHub rate-limits us, we automatically fall back to downloading the repo zip.
          Private repos work with a GitHub token in Settings.
          {stats && <> · queue {stats.queueDepth}/{stats.queueSize} · workers {stats.workers} · done {stats.jobsDone} · cached {stats.cacheSize}</>}
        </p>
      </section>

      {job && (
        <p className="jobStatus">
          {job.status === "queued" && "⏳ Queued — a worker will pick your repo up shortly…"}
          {job.status === "running" && "🔍 Analysing source: routes, events, user journeys…"}
          {job.cached && "⚡ Cached result"}
        </p>
      )}
      {error && <p className="error">{error}</p>}
      {flow?.warning && <p className="error">{flow.warning}</p>}

      <div className="cards">
        <button className={"card" + (tab === "system" ? " sel" : "")} onClick={() => setTab("system")}>
          <strong>🌐 System Design – live</strong>
          <span>Continuous traffic through CDN → load balancer → gateway → servers → cache / DB. Load slider, autoscaling, failures.</span>
        </button>
        <button className={"card" + (tab === "lectures" ? " sel" : "")} onClick={() => setTab("lectures")}>
          <strong>🎬 Flow Lectures</strong>
          <span>Slow step-by-step lectures built from this repo's detected services and journeys — with phone journey, voice and evidence files.</span>
        </button>
      </div>

      {tab === "system" && <SystemDesign flow={flow} />}

      {tab === "lectures" && flow && (
        <>
        <section className="player" ref={playerRef}>
          <div className="repoHead">
            <div>
              <p className="eyebrow small">FLOW LECTURE</p>
              <h2>{repoName} — how it actually works</h2>
              <div className="repoMeta">
                <span className="badge">{flow.repo}</span>
                {cached && <span className="badge cached">⚡ Cached · no GitHub API call</span>}
                <span className="badge">branch: main</span>
                <span className="badge">{flow.fileCount} files</span>
                <span className="badge">mode: {flow.llmMode}</span>
                {isGithubRepo && <a className="badge link" href={`https://github.com/${flow.repo}`} target="_blank" rel="noreferrer">View repo ↗</a>}
                {isGithubRepo && <button className="badge linkBtn" onClick={() => analyzeRepo(`https://github.com/${flow.repo}`)}>↻ Re-analyse</button>}
              </div>
              <div className="chips">
                {(flow.frameworks || []).map(f => <span key={f} className="chip topic">{f}</span>)}
                {(flow.languages || []).map(l => <span key={l} className="chip">{l}</span>)}
              </div>
            </div>
          </div>

          <h3 className="sectionTitle">Lectures</h3>
          <div className="lectureGrid">
            {lectures.map(lec => (
              <button key={lec.id} className={"lectureCard" + (lectureId === lec.id ? " sel" : "")} onClick={() => playLecture(lec)}>
                <strong>{lec.icon} {lec.title}</strong>
                <span>{lec.desc}</span>
                <small>{lec.steps.length} steps · ▶ play</small>
              </button>
            ))}
          </div>

          {facts?.journeys?.length > 0 && (
            <>
              <h3 className="sectionTitle">Detected user journeys</h3>
              <div className="journeyGrid">
                {facts.journeys.slice(0, 8).map(j => {
                  const exact = j.steps.filter(s => s.confidence === "exact").length;
                  return (
                    <div key={j.name} className={"journeyCard" + (lectureId === "journey-" + j.name ? " sel" : "")}>
                      <div className="journeyTop">
                        <strong>{j.name}</strong>
                        <span className={"conf " + (exact ? "exact" : "inferred")}>{exact ? `${exact} detected` : "inferred"}</span>
                      </div>
                      <div className="hopChain">
                        {j.steps.map((s, i) => (
                          <span key={i} className="hop">{s.title}{i + 1 < j.steps.length ? " → " : ""}</span>
                        ))}
                      </div>
                      <small className="evidence">
                        {j.steps.filter(s => s.evidence && s.evidence !== "frontend").slice(0, 2).map(s => s.evidence).join(" · ")}
                      </small>
                      <button className="ghost smallBtn" onClick={() => playJourney(j)}>▶ Play journey</button>
                    </div>
                  );
                })}
              </div>
            </>
          )}

          <div className="stageWrap">
            <div className="phoneMock">
              <div className="phoneNotch" />
              <strong>{repoName}</strong>
              <p>{step === 0 ? "👆 User action" : step >= steps.length - 1 ? "✅ Done — UI updated" : "⏳ Working…"}</p>
              <small>{active?.title}</small>
              <div className="phoneBar"><span style={{ width: `${steps.length ? ((step + 1) / steps.length) * 100 : 0}%` }} /></div>
              <small>STEP {steps.length ? step + 1 : 0}/{steps.length}</small>
            </div>
            <div className={"stageViewport" + (cinematic ? " cinematic" : "")}>
              <div className="colStage">
                {[0,1,2,3,4,5,6].map(col => {
                  const colNodes = flow.nodes.filter(n => (n.col ?? 4) === col);
                  if (!colNodes.length) return null;
                  return (
                    <div className="colGroup" key={col}>
                      {colNodes.map(n => {
                        const i = flow.nodes.indexOf(n);
                        return (
                          <div className={"node" + (n.id === active?.nodeId ? " active" : "") + (i < activeIdx ? " done" : "")} key={n.id}>
                            <span>{n.label}</span>
                            <small>{n.kind}{n.detected === false ? " · inferred" : ""}</small>
                            {n.tech?.length > 0 && <small className="techLine">{n.tech.join(" · ")}</small>}
                            {n.id === active?.nodeId && <><span className="packet" /><MiniVisual node={n} /></>}
                          </div>
                        );
                      })}
                      <div className="colArrow">➜</div>
                    </div>
                  );
                })}
              </div>
            </div>
          </div>

          <div className="payloadRow">
            <span className="payloadLabel">Payload now</span>
            <code key={lectureId + step} className="payload">{payloadFor(activeNode, active)}</code>
            <span className="latency">~{40 + ((step * 37) % 180)}ms hop</span>
          </div>

          {showFailure && (
            <div className="failureBranch">
              <strong>⚠ If this hop fails</strong>
              <p>{(activeNode?.kind || "").includes("queue")
                ? "Event stays in the topic at its offset. Consumer retries, then dead-letter topic. Nothing is lost, offset commits only after success."
                : (activeNode?.kind || "").includes("database") || (activeNode?.kind || "").includes("data")
                ? "Transaction rolls back, API returns 503, client retries with backoff. Cache still serves reads."
                : "Request times out → retry with exponential backoff → circuit breaker opens → fallback response, error logged with trace id."}</p>
            </div>
          )}

          <div className="caption">
            <p className="stepLabel">STEP {steps.length ? step + 1 : 0} / {steps.length}{activeNode ? ` · ${activeNode.label}` : ""}</p>
            <h2>{active?.title}</h2>
            <p>{active?.narration}</p>
            {activeNode?.detail && <p className="nodeDetail">{activeNode.detail}</p>}
            <small>{activeNode?.files?.slice(0, 4).join("  ·  ")}</small>
          </div>

          <div className="controls">
            <button className="ghost" onClick={() => { setStep(0); setPlaying(true); }}>↺ Restart</button>
            <button className="ghost" onClick={() => { setPlaying(false); setStep(Math.max(step - 1, 0)); }}>← Prev</button>
            <button className="ghost" onClick={() => setPlaying(!playing)}>{playing ? "⏸ Pause" : "▶ Play"}</button>
            <button className="ghost" onClick={() => { setPlaying(false); setStep(Math.min(step + 1, steps.length - 1)); }}>Next step →</button>
            <button className="ghost" onClick={() => { if (active) speak(active.title + ". " + active.narration, voiceURI); }}>↻ Replay step</button>
            <input type="range" min="0" max={Math.max(steps.length - 1, 0)} value={step}
              onChange={e => { setStep(+e.target.value); setPlaying(false); }} />
            <span>{steps.length ? step + 1 : 0}/{steps.length}</span>
          </div>
          <div className="controls">
            <label>Speed
              <select value={speed} onChange={e => setSpeed(+e.target.value)}>
                <option value={0.5}>0.5×</option><option value={0.75}>0.75×</option>
                <option value={1}>1×</option><option value={1.5}>1.5×</option>
              </select>
            </label>
            <label><input type="checkbox" checked={stepMode} onChange={e => setStepMode(e.target.checked)} /> Step-by-step</label>
            <label><input type="checkbox" checked={voiceOn} onChange={e => setVoiceOn(e.target.checked)} /> Voice (Browser TTS)</label>
            <label><input type="checkbox" checked={cinematic} onChange={e => setCinematic(e.target.checked)} /> Cinematic camera</label>
            <label><input type="checkbox" checked={showFailure} onChange={e => setShowFailure(e.target.checked)} /> Failure branch</label>
            {voiceOn && voices.length > 0 && (
              <select value={voiceURI} onChange={e => setVoiceURI(e.target.value)}>
                <option value="">Default voice</option>
                {voices.map(v => <option key={v.voiceURI} value={v.voiceURI}>{v.name} ({v.lang})</option>)}
              </select>
            )}
          </div>
          {step === steps.length - 1 && steps.length > 0 && (
            <div className="endCard"><strong>🎬 Lecture complete</strong><span>{flow.repo} · {flow.nodes.length} services · {steps.length} hops. Pick another lecture above, or analyse another repo.</span></div>
          )}

          <div className="askDoubt">
            <strong>Ask a doubt</strong>
            <div className="row">
              <input className="repoInput doubtInput" value={doubt} onChange={e => setDoubt(e.target.value)}
                placeholder="e.g. Where is Kafka used? Which route logs in?"
                onKeyDown={e => e.key === "Enter" && setDoubtAnswer(answerDoubt(doubt, flow))} />
              <button className="ghost" onClick={() => setDoubtAnswer(answerDoubt(doubt, flow))}>Ask</button>
            </div>
            {doubtAnswer && <pre className="doubtAnswer">{doubtAnswer}</pre>}
          </div>
        </section>

        <section className="facts">
          <h2>What the scan found {facts?.filesScanned ? <small>({facts.filesScanned} files scanned)</small> : null}</h2>
          <div className="scanGrid">
            {flow.nodes.map(n => (
              <div className="scanCard" key={n.id}>
                <div className="journeyTop">
                  <strong>{n.label}</strong>
                  <span className={"conf " + (n.detected === false ? "inferred" : "exact")}>{n.detected === false ? "inferred" : "detected"}</span>
                </div>
                <small className="scanKind">{n.kind}{n.tech?.length ? " · " + n.tech.join(" · ") : ""}</small>
                {n.detail && <p>{n.detail}</p>}
                {n.files?.length > 0 && <small className="evidence">{n.files.slice(0, 4).join("\n")}</small>}
              </div>
            ))}
          </div>

          {facts?.kafkaEdges?.length > 0 && (
            <>
              <h3>Kafka: producer → topic → consumer</h3>
              {facts.kafkaEdges.map(e => (
                <div className="kafkaChain" key={e.topic}>
                  {e.producers.map((p, i) => <span key={"p" + i} className="chip producer">📤 {p.file}:{p.line}</span>)}
                  <span className="arrow">— publishes →</span>
                  <span className="chip topic">{e.topic}</span>
                  <span className="arrow">— consumed by →</span>
                  {e.consumers.length === 0 && <span className="chip none">no consumer found</span>}
                  {e.consumers.map((c, i) => <span key={"c" + i} className="chip consumer">📥 {c.file}:{c.line}</span>)}
                </div>
              ))}
            </>
          )}

          {facts?.routes?.length > 0 && (
            <>
              <h3>Routes ({facts.routes.length})</h3>
              <ul className="routes">
                {facts.routes.slice(0, 50).map((r, i) => (
                  <li key={i}><code>{r.method} {r.path}</code> <small className="evidence">{r.file}:{r.line}</small></li>
                ))}
              </ul>
            </>
          )}
        </section>
        </>
      )}

      {tab === "lectures" && !flow && (
        <section className="player empty">
          <h2>🎬 No lecture yet</h2>
          <p>Paste a repo above and tap Generate — the lecture is built from whatever that repo actually uses. Or tap Play sample demo to see the style.</p>
        </section>
      )}

      {history.length > 0 && (
        <section className="facts historySection">
          <h2>Your generated flows</h2>
          <div className="historyGrid">
            {history.map(h => (
              <div className="historyCard" key={h.repo + h.at}>
                <strong>{h.repo}</strong>
                <small>{new Date(h.at).toLocaleString()} · {h.nodes} services · {h.files} files</small>
                <div className="row">
                  <button className="ghost smallBtn" onClick={() => h.flow && showFlow(h.flow, true, false)}>▶ Open</button>
                  <button className="ghost smallBtn danger" onClick={() => setHistory(prev => { const next = prev.filter(x => !(x.repo === h.repo && x.at === h.at)); saveHistory(next); return next; })}>Delete</button>
                </div>
              </div>
            ))}
          </div>
        </section>
      )}

      <footer>
        <p><strong>How it works:</strong> the Golang backend downloads the repo zip (no GitHub REST rate-limit), parses source for routes, Kafka producers/consumers, frontend actions and services, then deletes the code — only the graph, journeys and file evidence are kept. Lectures play as a live animated flow with browser TTS; token-free by default, BYOK optional for richer narration.</p>
        <p>React frontend · Golang backend · async job queue · analyses cached 24h</p>
      </footer>
    </main>
  );
}

function SystemDesign({ flow }) {
  const [load, setLoad] = useState(1000);
  const [fail, setFail] = useState("");
  const [tick, setTick] = useState(0);
  useEffect(() => {
    const t = setInterval(() => setTick(x => x + 1), 900);
    return () => clearInterval(t);
  }, []);
  const replicas = Math.max(1, Math.min(12, Math.ceil(load / 900)));
  const cacheHit = fail === "cache" ? 12 : 86;
  const latency = Math.round(28 + load / 90 + (fail === "db" ? 420 : 0) + (fail === "cache" ? 160 : 0));
  const errors = fail === "server" ? 8.4 : fail === "db" ? 22.1 : 0.2;
  const detected = flow ? flow.nodes.map(n => n.label) : [];
  const tiers = [
    { label: "Users", sub: `${load.toLocaleString()} req/s` },
    { label: "CDN", sub: "static + edge cache" },
    { label: "Load Balancer", sub: "round-robin" },
    { label: "API Gateway", sub: "rate limit · auth" },
    { label: `App Servers ×${replicas}`, sub: fail === "server" ? "1 replica down!" : "autoscaling" },
    { label: "Redis Cache", sub: `${cacheHit}% hit` },
    { label: "DB Primary + Replicas", sub: fail === "db" ? "primary down!" : "writes → primary" },
    { label: "Queue → Workers", sub: "async jobs" },
  ];
  return (
    <section className="player">
      <div className="meta">
        Live traffic simulation{flow ? ` · detected in ${flow.repo}: ${detected.join(", ")}` : " · analyse a repo to label its real tiers"}
      </div>
      <div className="stage">
        {tiers.map((t, i) => (
          <div className="nodeWrap" key={t.label}>
            <div className={"node" + (tick % tiers.length === i ? " active" : "") +
              ((fail === "db" && i === 6) || (fail === "cache" && i === 5) || (fail === "server" && i === 4) ? " failed" : "")}>
              <span>{t.label}</span><small>{t.sub}</small>
              {tick % tiers.length === i && <span className="packet" />}
            </div>
            {i + 1 < tiers.length && <div className={"edge" + (tick % tiers.length === i ? " flowing" : "")}><span className="edgeLine" />➜</div>}
          </div>
        ))}
      </div>
      <div className="controls">
        <label>Load {load.toLocaleString()} req/s
          <input type="range" min="10" max="10000" step="10" value={load} onChange={e => setLoad(+e.target.value)} />
        </label>
        <span className="hud">replicas {replicas} · p95 {latency}ms · errors {errors}% · cache {cacheHit}%</span>
      </div>
      <div className="controls">
        <span>Failures:</span>
        {[["", "None"], ["server", "Kill a server"], ["cache", "Cache down"], ["db", "DB primary down"]].map(([v, label]) => (
          <button key={label} className={"ghost" + (fail === v ? " selBtn" : "")} onClick={() => setFail(v)}>{label}</button>
        ))}
      </div>
      <p className="note">
        {fail === "server" && "Load balancer stops sending traffic to the dead replica; autoscaler replaces it. Users barely notice."}
        {fail === "cache" && "Cache miss storm: every read hits the DB, latency jumps. Fix: request coalescing + stale-while-revalidate."}
        {fail === "db" && "Writes fail until a read replica is promoted. Reads keep working from replicas + cache."}
        {!fail && "Drag the load slider: replicas autoscale, cache absorbs reads, queue smooths writes. Then break something."}
      </p>
    </section>
  );
}
