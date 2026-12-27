package main

import (
	"sort"
	"strings"
)

// Domain enrichment: turn generic template flow into this repo's own
// product lecture — domain services (battle, exam, leaderboard…),
// journeys per domain, and route prefixes from mounts/modules.

func titleCase(s string) string {
	s = strings.ReplaceAll(s, "-", " ")
	s = strings.ReplaceAll(s, "_", " ")
	parts := strings.Fields(s)
	for i, p := range parts {
		if len(p) > 0 {
			parts[i] = strings.ToUpper(p[:1]) + p[1:]
		}
	}
	return strings.Join(parts, " ")
}

var genericModules = map[string]bool{
	"auth": true, "config": true, "db": true, "database": true, "middleware": true,
	"models": true, "model": true, "repository": true, "utils": true, "util": true,
	"common": true, "shared": true, "handlers": true, "handler": true, "routes": true,
	"services": true, "service": true, "core": true, "app": true, "cmd": true,
	"internal": true, "pkg": true, "api": true, "server": true, "test": true,
	"tests": true, "migrations": true, "platform": true, "infra": true,
}

// domainModules finds product modules: backend/internal/<name>/,
// services/<name>/, modules/<name>/, features/<name>/ with real files.
func domainModules(files []string) map[string][]string {
	mods := map[string][]string{}
	for _, f := range files {
		parts := strings.Split(f, "/")
		if len(parts) > 1 && strings.HasSuffix(parts[0], "-service") {
			name := strings.TrimSuffix(parts[0], "-service")
			mods[name] = append(mods[name], f)
		}
		for i := 0; i+1 < len(parts); i++ {
			if parts[i] == "internal" || parts[i] == "modules" || parts[i] == "features" || parts[i] == "domains" {
				name := strings.ToLower(parts[i+1])
				if !genericModules[name] && !strings.Contains(name, ".") {
					mods[name] = append(mods[name], f)
				}
			}
		}
	}
	// Keep modules with at least 2 files, cap at 6 biggest.
	type kv struct {
		name  string
		files []string
	}
	var list []kv
	for n, fs := range mods {
		if len(fs) >= 2 {
			list = append(list, kv{n, fs})
		}
	}
	sort.Slice(list, func(i, j int) bool { return len(list[i].files) > len(list[j].files) })
	if len(list) > 6 {
		list = list[:6]
	}
	out := map[string][]string{}
	for _, e := range list {
		out[e.name] = e.files
	}
	return out
}

func moduleOfFile(file string) string {
	parts := strings.Split(file, "/")
	if len(parts) > 1 && strings.HasSuffix(parts[0], "-service") {
		return strings.TrimSuffix(parts[0], "-service")
	}
	for i := 0; i+1 < len(parts); i++ {
		if parts[i] == "internal" || parts[i] == "modules" || parts[i] == "features" {
			return strings.ToLower(parts[i+1])
		}
	}
	return ""
}

// enrichFlow rewrites a generic flow using source facts: domain nodes,
// per-domain journeys, prefixed routes, evidence-based narration.
func enrichFlow(flow *Flow, files []string, facts *SourceFacts) {
	if facts == nil {
		return
	}
	mods := domainModules(files)

	// Prefix routes: /api/v1 + mount/module when path is bare.
	mounts := map[string]string{}
	for _, g := range facts.RouteGroups {
		base := strings.Trim(g.Prefix, "/")
		if base != "" && !strings.Contains(base, "/") {
			mounts[strings.ToLower(base)] = g.Prefix
		}
	}
	for i, r := range facts.Routes {
		mod := moduleOfFile(r.File)
		prefix := ""
		if p, ok := mounts[mod]; ok {
			prefix = p
		} else if mod != "" && mod != "auth" {
			prefix = "/" + mod
		} else if mod == "auth" {
			prefix = "/auth"
		}
		if prefix != "" && !strings.HasPrefix(r.Path, prefix) && !strings.HasPrefix(r.Path, "/api/") {
			facts.Routes[i].Path = joinPath("/api/v1"+prefix, r.Path)
		}
	}

	if len(mods) == 0 {
		return
	}

	// Rebuild nodes: user, frontend?, api, auth?, domain services…, data tiers that exist.
	keep := map[string]Node{}
	for _, n := range flow.Nodes {
		keep[n.ID] = n
	}
	var nodes []Node
	add := func(id string) {
		if n, ok := keep[id]; ok {
			nodes = append(nodes, n)
		}
	}
	add("user")
	add("frontend")
	add("api")
	add("auth")

	names := make([]string, 0, len(mods))
	for n := range mods {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, name := range names {
		nodes = append(nodes, Node{
			ID:    "mod-" + name,
			Label: titleCase(name) + " Service",
			Kind:  "service",
			Files: firstN(mods[name], 3),
		})
	}
	// WebSocket hub if present in paths.
	_, hasWSMod := mods["websocket"]
	if !hasWSMod {
	for _, f := range files {
		lf := strings.ToLower(f)
		if strings.Contains(lf, "websocket") || strings.Contains(lf, "/ws/") || strings.Contains(lf, "hub.go") {
			nodes = append(nodes, Node{ID: "ws", Label: "WebSocket Hub", Kind: "realtime", Files: []string{f}})
			break
		}
	}
	}
	add("db")
	add("cache")
	add("queue")
	if _, hasAI := keep["ai"]; hasAI {
		// Only keep AI node with strong evidence in facts/files.
		strong := false
		for _, f := range files {
			lf := strings.ToLower(f)
			if strings.Contains(lf, "openai") || strings.Contains(lf, "qdrant") || strings.Contains(lf, "embedding") || strings.Contains(lf, "llm") {
				strong = true
				break
			}
		}
		if strong {
			add("ai")
		}
	}
	flow.Nodes = nodes

	// Journeys per domain from its routes.
	routesByMod := map[string][]Route{}
	for _, r := range facts.Routes {
		mod := moduleOfFile(r.File)
		if _, ok := mods[mod]; ok {
			routesByMod[mod] = append(routesByMod[mod], r)
		}
	}
	var journeys []Journey
	// Keep existing exact journeys first.
	journeys = append(journeys, facts.Journeys...)
	for _, name := range names {
		routes := routesByMod[name]
		steps := []JourneyStep{
			{Title: "User opens " + titleCase(name), Evidence: "frontend", Confidence: "inferred"},
		}
		if len(routes) > 0 {
			r := routes[0]
			steps = append(steps, JourneyStep{
				Title:      "App calls " + r.Method + " " + r.Path,
				Evidence:   evidence(r.File, r.Line),
				Confidence: "exact",
			})
		}
		steps = append(steps, JourneyStep{
			Title:      titleCase(name) + " Service handles it",
			Evidence:   firstN(mods[name], 1)[0],
			Confidence: "exact",
		})
		if _, ok := keep["db"]; ok {
			steps = append(steps, JourneyStep{Title: "Reads/writes the database", Evidence: "database layer", Confidence: "inferred"})
		}
		steps = append(steps, JourneyStep{Title: "UI updates with the result", Evidence: "frontend", Confidence: "inferred"})
		journeys = append(journeys, Journey{Name: titleCase(name) + " journey", Steps: steps})
	}
	facts.Journeys = journeys

	// Lecture steps: walk the main journey (first domain) hop by hop.
	main := names[0]
	flow.Steps = []Step{
		{NodeID: "user", Title: "Start: " + titleCase(main), Narration: "A user opens " + titleCase(main) + " in the app. Watch exactly what happens in this codebase, hop by hop."},
	}
	if _, ok := keep["frontend"]; ok {
		flow.Steps = append(flow.Steps, Step{NodeID: "frontend", Title: "Frontend sends the request", Narration: "The app collects the user's action and calls the backend API."})
	}
	if routes := routesByMod[main]; len(routes) > 0 {
		r := routes[0]
		flow.Steps = append(flow.Steps, Step{NodeID: "api", Title: r.Method + " " + r.Path, Narration: "The request enters through this exact route, defined at " + evidence(r.File, r.Line) + "."})
	} else if _, ok := keep["api"]; ok {
		flow.Steps = append(flow.Steps, Step{NodeID: "api", Title: "API receives it", Narration: "The API layer validates the request and routes it to the right service."})
	}
	if _, ok := keep["auth"]; ok {
		flow.Steps = append(flow.Steps, Step{NodeID: "auth", Title: "Auth check", Narration: "Auth verifies the user's token before any business logic runs."})
	}
	for _, name := range []string{main} {
		narration := titleCase(name) + " Service owns this part of the product"
		if routes := routesByMod[name]; len(routes) > 0 {
			narration += " — " + itoa(len(routes)) + " routes, e.g. " + routes[0].Method + " " + routes[0].Path
		}
		narration += ". Code: " + firstN(mods[name], 1)[0] + "."
		flow.Steps = append(flow.Steps, Step{NodeID: "mod-" + name, Title: titleCase(name) + " Service", Narration: narration})
	}
	for _, n := range nodes {
		if n.ID == "ws" {
			flow.Steps = append(flow.Steps, Step{NodeID: "ws", Title: "Live updates over WebSocket", Narration: "Real-time events push to connected clients through the WebSocket hub — no polling."})
		}
		if n.ID == "db" {
			flow.Steps = append(flow.Steps, Step{NodeID: "db", Title: "Saved to database", Narration: "State is persisted here — the source of truth for the whole system."})
		}
		if n.ID == "cache" {
			flow.Steps = append(flow.Steps, Step{NodeID: "cache", Title: "Cached in Redis", Narration: "Hot data — sessions, matchmaking, leaderboards — lives in Redis for speed."})
		}
		if n.ID == "queue" {
			flow.Steps = append(flow.Steps, Step{NodeID: "queue", Title: "Async via queue", Narration: "Slow work is queued and processed by workers so the API stays fast."})
		}
	}
	flow.Steps = append(flow.Steps, Step{NodeID: "user", Title: "Back to the user", Narration: "The app updates live with the result. That is the full journey through this repo."})

	edges := []Edge{}
	for i := 0; i+1 < len(flow.Nodes); i++ {
		edges = append(edges, Edge{From: flow.Nodes[i].ID, To: flow.Nodes[i+1].ID, Label: "request"})
	}
	flow.Edges = edges
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	digits := ""
	for n > 0 {
		digits = string(rune('0'+n%10)) + digits
		n /= 10
	}
	return digits
}
