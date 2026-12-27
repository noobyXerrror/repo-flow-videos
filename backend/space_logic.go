package main

import "strings"

// Space-analyser logic ported to Go: tech/framework detection from paths,
// column layout, per-node detail + tech + evidence, detected vs inferred.

func hasAny(files []string, needles ...string) bool {
	for _, f := range files {
		lf := strings.ToLower(f)
		for _, n := range needles {
			if strings.Contains(lf, n) {
				return true
			}
		}
	}
	return false
}

func evidenceFiles(files []string, limit int, needles ...string) []string {
	var out []string
	for _, f := range files {
		lf := strings.ToLower(f)
		for _, n := range needles {
			if strings.Contains(lf, n) {
				out = append(out, f)
				break
			}
		}
		if len(out) >= limit {
			break
		}
	}
	if out == nil {
		out = []string{}
	}
	return out
}

func detectFrameworks(files []string) []string {
	checks := []struct {
		name    string
		needles []string
	}{
		{"React Native", []string{"react-native", "expo"}},
		{"Expo", []string{"expo"}},
		{"Next.js", []string{"next.config", "nextjs"}},
		{"React", []string{".tsx", ".jsx"}},
		{"Vue", []string{".vue", "nuxt"}},
		{"Angular", []string{"angular.json"}},
		{"Chi", []string{"go-chi", "/chi/", "chi.router"}},
		{"Gin", []string{"gin-gonic", "/gin/"}},
		{"FastAPI", []string{"fastapi"}},
		{"Django", []string{"django", "manage.py"}},
		{"Flask", []string{"flask"}},
		{"Spring Boot", []string{"spring", "pom.xml"}},
		{"Express", []string{"express"}},
		{"NestJS", []string{"nest"}},
		{"Kafka", []string{"kafka"}},
		{"Redis", []string{"redis"}},
		{"PostgreSQL", []string{"postgres", "pgx", "psycopg"}},
		{"MySQL", []string{"mysql"}},
		{"MongoDB", []string{"mongo"}},
		{"WebSocket", []string{"websocket", "socket.io", "/ws/"}},
		{"Docker", []string{"dockerfile", "docker-compose"}},
		{"Kubernetes", []string{"k8s", "kubernetes", "helm"}},
		{"GraphQL", []string{"graphql"}},
		{"gRPC", []string{"grpc", ".proto"}},
	}
	var out []string
	for _, c := range checks {
		if hasAny(files, c.needles...) {
			out = append(out, c.name)
		}
	}
	return out
}

func detectLanguages(files []string) []string {
	exts := []struct{ name, ext string }{
		{"Go", ".go"}, {"TypeScript", ".ts"}, {"JavaScript", ".js"},
		{"Python", ".py"}, {"Java", ".java"}, {"Kotlin", ".kt"},
		{"Rust", ".rs"}, {"SQL", ".sql"}, {"C++", ".cpp"}, {"Ruby", ".rb"},
	}
	var out []string
	for _, e := range exts {
		for _, f := range files {
			if strings.HasSuffix(strings.ToLower(f), e.ext) || strings.HasSuffix(strings.ToLower(f), e.ext+"x") {
				out = append(out, e.name)
				break
			}
		}
	}
	return out
}

var serviceDetails = map[string]string{
	"battle":      "Runs live head-to-head battles — questions, answers, scoring and the battle lifecycle.",
	"matchmaking": "Pairs players looking for a match and hands matched pairs into a battle.",
	"exam":        "Owns exams — categories, papers and attempts.",
	"leaderboard": "Ranks players and serves the leaderboard standings.",
	"practice":    "Practice mode — solo questions and streaks.",
	"question":    "Question bank — serving and validating questions.",
	"user":        "User profiles, settings and account data.",
	"websocket":   "Holds live WebSocket connections and pushes real-time messages between server and clients.",
	"ride":        "Ride lifecycle — request, accept, start, complete, fare.",
	"matching":    "Matches riders with nearby drivers.",
	"location":    "Live location tracking and geo queries.",
	"payment":     "Payments, refunds and billing state.",
	"order":       "Order lifecycle from cart to fulfilment.",
	"notification": "Push, email and SMS notifications.",
	"chat":        "Messaging between users in real time.",
	"search":      "Search indexing and querying.",
	"auth":        "Identity, tokens and sessions.",
}

// applySpaceLogic enriches nodes with col/detail/tech/detected and flow stats,
// mirroring the Space analyser's graph shape.
func applySpaceLogic(flow *Flow, files []string) {
	flow.Frameworks = detectFrameworks(files)
	flow.Languages = detectLanguages(files)
	fw := map[string]bool{}
	for _, f := range flow.Frameworks {
		fw[f] = true
	}

	for i, n := range flow.Nodes {
		n.Detected = n.ID != "user"
		switch {
		case n.ID == "user":
			n.Col = 0
			n.Label = "User / Client"
			n.Detail = "Where every request starts — a browser, mobile app or API consumer."
		case n.ID == "frontend":
			n.Col = 1
			if fw["React Native"] {
				n.Label = "React Native (Expo) App"
				n.Tech = []string{"React", "React Native", "Expo"}
				n.Detail = "Renders the screens, calls the REST API, and holds the live WebSocket connection for real-time updates."
			} else if fw["Next.js"] {
				n.Label = "Next.js Frontend"
				n.Tech = []string{"Next.js", "React"}
				n.Detail = "Renders pages (SSR/SSG), collects input and calls the API."
			} else {
				n.Label = "React Frontend"
				n.Tech = []string{"React"}
				n.Detail = "Renders the screens, collects input and calls the API."
			}
			n.Files = evidenceFiles(files, 4, "pages/", "screens/", "app/(tabs)", "src/app")
			if len(n.Files) == 0 {
				n.Files = evidenceFiles(files, 4, ".tsx", ".jsx")
			}
		case n.ID == "api":
			n.Col = 2
			apiFw := ""
			for _, cand := range []string{"Chi", "Gin", "FastAPI", "Spring Boot", "Express", "NestJS", "Django"} {
				if fw[cand] {
					apiFw = cand
					break
				}
			}
			if apiFw != "" {
				n.Label = apiFw + " API"
				n.Tech = []string{apiFw}
				n.Detail = "REST API built on " + apiFw + ": receives HTTP requests, validates them and routes each one to the right handler."
			} else {
				n.Label = "API"
				n.Detail = "Receives HTTP requests, validates them and routes each one to the right handler."
			}
			n.Files = evidenceFiles(files, 4, "cmd/api", "handler.go", "routes", "controllers", "main.py", "server.")
		case n.ID == "auth":
			n.Col = 3
			n.Label = "Auth & Sessions"
			var tech []string
			for _, t := range []struct{ name, needle string }{
				{"JWT", "jwt"}, {"Google Sign-In", "google"}, {"OTP", "otp"},
				{"Argon2 hashing", "argon"}, {"bcrypt hashing", "bcrypt"}, {"OAuth", "oauth"},
			} {
				if hasAny(files, t.needle) {
					tech = append(tech, t.name)
				}
			}
			n.Tech = tech
			n.Detail = "Checks who you are before anything sensitive runs"
			if len(tech) > 0 {
				n.Detail += " — " + strings.Join(tech, ", ")
			}
			n.Detail += "."
			n.Files = evidenceFiles(files, 4, "auth", "middleware")
		case strings.HasPrefix(n.ID, "mod-"):
			n.Col = 4
			name := strings.TrimPrefix(n.ID, "mod-")
			if d, ok := serviceDetails[name]; ok {
				n.Detail = d
			} else {
				n.Detail = "Where the real business rules for " + name + " live, away from the HTTP layer."
			}
			if name == "websocket" {
				n.Label = "WebSocket Hub"
				n.Tech = []string{"WebSocket"}
			}
			if hasAny(n.Files, "redis") {
				n.Tech = append(n.Tech, "Redis")
			}
		case n.ID == "ws":
			n.Col = 4
			n.Detail = "Holds live WebSocket connections and pushes real-time messages both ways — no polling."
			n.Tech = []string{"WebSocket"}
		case n.ID == "db":
			n.Col = 5
			if fw["PostgreSQL"] {
				n.Label = "PostgreSQL Database"
				n.Tech = []string{"PostgreSQL"}
				if hasAny(files, "pgx") {
					n.Tech = append(n.Tech, "pgx")
				}
			} else if fw["MySQL"] {
				n.Label = "MySQL Database"
				n.Tech = []string{"MySQL"}
			} else if fw["MongoDB"] {
				n.Label = "MongoDB"
				n.Tech = []string{"MongoDB"}
			}
			n.Detail = "The source of truth — records are read and written here."
			n.Files = evidenceFiles(files, 4, "migrations", "postgres", "database", "models/", "schema")
		case n.ID == "cache":
			n.Col = 5
			n.Label = "Redis"
			n.Tech = []string{"Redis"}
			n.Detail = "In-memory store for hot data and queues, so repeat requests skip the database."
			n.Files = evidenceFiles(files, 4, "redis")
		case n.ID == "queue":
			n.Col = 5
			if fw["Kafka"] {
				n.Label = "Kafka Broker"
				n.Tech = []string{"Kafka"}
				n.Detail = "Producer services publish events into named topics; consumer groups read each topic independently and commit offsets after processing."
			} else {
				n.Label = "Queue / Workers"
				n.Detail = "Slow work is queued and processed by background workers, so user requests stay fast."
			}
			n.Files = evidenceFiles(files, 4, "kafka", "queue", "worker", "consumer")
		case n.ID == "ai":
			n.Col = 5
			n.Detail = "Calls an LLM / vector store for retrieval and generation."
		case n.ID == "external":
			n.Col = 5
			n.Detail = "Calls outside services for things the system doesn't do itself."
		default:
			n.Col = 4
		}
		flow.Nodes[i] = n
	}

	// Refresh step narrations with node details (Space-style captions).
	byID := map[string]Node{}
	for _, n := range flow.Nodes {
		byID[n.ID] = n
	}
	for i, s := range flow.Steps {
		if n, ok := byID[s.NodeID]; ok && n.Detail != "" && !strings.Contains(s.Narration, n.Detail) {
			if strings.HasPrefix(s.NodeID, "mod-") || s.NodeID == "frontend" || s.NodeID == "api" || s.NodeID == "auth" {
				flow.Steps[i].Narration = n.Detail + " " + s.Narration
			}
		}
	}
}

func applyTechSignals(flow *Flow, facts *SourceFacts) {
	if facts == nil {
		return
	}
	for _, sig := range facts.TechSignals {
		name := map[string]string{"mysql": "MySQL", "postgres": "PostgreSQL", "mongodb": "MongoDB", "redis": "Redis", "kafka": "Kafka"}[sig]
		found := false
		for _, f := range flow.Frameworks {
			if f == name {
				found = true
			}
		}
		if !found && name != "" {
			flow.Frameworks = append(flow.Frameworks, name)
		}
		for i, n := range flow.Nodes {
			if n.ID == "db" && (sig == "mysql" || sig == "postgres" || sig == "mongodb") {
				flow.Nodes[i].Label = name + " Database"
				flow.Nodes[i].Tech = []string{name}
			}
		}
	}
}
