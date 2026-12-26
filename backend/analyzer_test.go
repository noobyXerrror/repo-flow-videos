package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeSrc(t *testing.T, dir, rel, content string) {
	t.Helper()
	p := filepath.Join(dir, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

const rideController = `package com.ride;

import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/rides")
public class RideController {

    private final KafkaTemplate<String, String> kafkaTemplate;

    @PostMapping
    public String bookRide(@RequestBody String req) {
        kafkaTemplate.send("ride-requested", req);
        return "PENDING";
    }

    @GetMapping("/{id}")
    public String getRide(@PathVariable String id) { return id; }
}
`

const matchingConsumer = `package com.ride;

import org.springframework.kafka.annotation.KafkaListener;

public class MatchingConsumer {

    @KafkaListener(topics = "ride-requested", groupId = "matching")
    public void onRideRequested(String event) {
        System.out.println(event);
    }
}
`

const rideFrontend = `import React from "react";

export default function RidePage() {
  async function handleBook() {
    await fetch("/api/rides", { method: "POST", body: JSON.stringify({}) });
  }
  return <button onClick={handleBook}>Book a Ride</button>;
}
`

const orderServiceJS = `
const express = require("express");
const app = express();
app.post("/orders", async (req, res) => {
  await producer.send({ topic: "order-placed", messages: [{ value: "x" }] });
  res.json({ ok: true });
});
await consumer.subscribe({ topic: "order-placed", fromBeginning: true });
`

func TestParseSourceJavaAndJS(t *testing.T) {
	dir := t.TempDir()
	writeSrc(t, dir, "backend/RideController.java", rideController)
	writeSrc(t, dir, "backend/MatchingConsumer.java", matchingConsumer)
	writeSrc(t, dir, "frontend/RidePage.jsx", rideFrontend)
	writeSrc(t, dir, "orders/server.js", orderServiceJS)
	writeSrc(t, dir, ".env", "SECRET=should-not-be-read")
	writeSrc(t, dir, "node_modules/pkg/index.js", `app.get("/should-not-appear", h)`)

	facts, err := ParseSource(dir)
	if err != nil {
		t.Fatal(err)
	}

	// Routes: class prefix joined, JS route found, node_modules skipped.
	var sawPostRides, sawGetRide, sawPostOrders bool
	for _, r := range facts.Routes {
		if r.Path == "/should-not-appear" {
			t.Errorf("node_modules route leaked: %+v", r)
		}
		switch {
		case r.Method == "POST" && r.Path == "/rides":
			sawPostRides = true
			if r.File != "backend/RideController.java" || r.Line == 0 {
				t.Errorf("route evidence wrong: %+v", r)
			}
		case r.Method == "GET" && r.Path == "/rides/{id}":
			sawGetRide = true
		case r.Method == "POST" && r.Path == "/orders":
			sawPostOrders = true
		}
	}
	if !sawPostRides || !sawGetRide || !sawPostOrders {
		t.Fatalf("missing routes postRides=%v getRide=%v postOrders=%v routes=%+v",
			sawPostRides, sawGetRide, sawPostOrders, facts.Routes)
	}

	// Kafka producer/consumer extraction + exact topic matching.
	if len(facts.KafkaProducers) != 2 || len(facts.KafkaConsumers) != 2 {
		t.Fatalf("producers=%+v consumers=%+v", facts.KafkaProducers, facts.KafkaConsumers)
	}
	edges := map[string]KafkaEdge{}
	for _, e := range facts.KafkaEdges {
		edges[e.Topic] = e
	}
	ride, ok := edges["ride-requested"]
	if !ok || len(ride.Producers) != 1 || len(ride.Consumers) != 1 {
		t.Fatalf("ride-requested edge not exact-matched: %+v", facts.KafkaEdges)
	}
	if ride.Producers[0].File != "backend/RideController.java" ||
		ride.Consumers[0].File != "backend/MatchingConsumer.java" {
		t.Errorf("kafka evidence wrong: %+v", ride)
	}
	if e, ok := edges["order-placed"]; !ok || len(e.Producers) != 1 || len(e.Consumers) != 1 {
		t.Fatalf("order-placed edge missing: %+v", facts.KafkaEdges)
	}

	// Frontend action + API call.
	if len(facts.FrontendActions) != 1 || facts.FrontendActions[0].Label != "Book a Ride" {
		t.Fatalf("frontend actions: %+v", facts.FrontendActions)
	}
	if len(facts.APICalls) != 1 || facts.APICalls[0].Method != "POST" || facts.APICalls[0].URL != "/api/rides" {
		t.Fatalf("api calls: %+v", facts.APICalls)
	}

	// Journey: tap -> fetch -> POST /rides -> publish ride-requested -> consume.
	var rideJourney *Journey
	for i := range facts.Journeys {
		if strings.Contains(facts.Journeys[i].Name, "POST /rides") {
			rideJourney = &facts.Journeys[i]
			break
		}
	}
	if rideJourney == nil {
		t.Fatalf("no /rides journey: %+v", facts.Journeys)
	}
	kinds := []string{}
	for _, s := range rideJourney.Steps {
		kinds = append(kinds, s.Kind)
		if s.Evidence == "" || !strings.Contains(s.Evidence, ":") {
			t.Errorf("step missing file:line evidence: %+v", s)
		}
	}
	want := "action,apiCall,route,kafkaPublish,kafkaConsume"
	if strings.Join(kinds, ",") != want {
		t.Fatalf("journey kinds = %v, want %s (steps %+v)", kinds, want, rideJourney.Steps)
	}
	last := rideJourney.Steps[len(rideJourney.Steps)-1]
	if last.Confidence != "exact" || !strings.Contains(last.Title, "ride-requested") {
		t.Errorf("consumer step should be exact topic match: %+v", last)
	}
}

func TestParseSourceGoAndPython(t *testing.T) {
	dir := t.TempDir()
	writeSrc(t, dir, "main.go", `package main

func main() {
	router.POST("/payments", pay)
	http.HandleFunc("/health", health)
	w := &kafka.Writer{Topic: "payment-done"}
	_ = w.WriteMessages(ctx, kafka.Message{Topic: "payment-done"})
}
`)
	writeSrc(t, dir, "app.py", `
from fastapi import FastAPI
app = FastAPI()

@app.get("/items/{item_id}")
def read_item(item_id: int):
    return {"id": item_id}

@router.post("/items")
def create_item():
    return {}
`)
	facts, err := ParseSource(dir)
	if err != nil {
		t.Fatal(err)
	}
	var sawGo, sawPy bool
	for _, r := range facts.Routes {
		if r.Method == "POST" && r.Path == "/payments" {
			sawGo = true
		}
		if r.Method == "GET" && r.Path == "/items/{item_id}" {
			sawPy = true
		}
	}
	if !sawGo || !sawPy {
		t.Fatalf("routes: %+v", facts.Routes)
	}
	found := false
	for _, p := range facts.KafkaProducers {
		if p.Topic == "payment-done" {
			found = true
		}
	}
	if !found {
		t.Fatalf("go kafka producer missing: %+v", facts.KafkaProducers)
	}
}

func TestParseSourceChiRouter(t *testing.T) {
	dir := t.TempDir()
	writeSrc(t, dir, "routes.go", `package main

func routes(r chi.Router, api chi.Router) {
	r.Get("/health", health)
	r.Post("/login", login)
	r.Put("/users/{id}", updateUser)
	r.Delete("/users/{id}", deleteUser)
	r.Patch("/users/{id}/name", renameUser)
	api.Mount("/auth", authRoutes())
	r.Route("/api/v1", func(r chi.Router) {
		r.Get("/matches", listMatches)
	})
}

func handler(w http.ResponseWriter, r *http.Request) {
	limit := r.URL.Query().Get("limit")
	token := r.Header.Get("Authorization")
	_, _ = limit, token
}
`)
	facts, err := ParseSource(dir)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{
		"GET /health": true, "POST /login": true, "PUT /users/{id}": true,
		"DELETE /users/{id}": true, "PATCH /users/{id}/name": true,
		"GET /matches": true,
	}
	for _, r := range facts.Routes {
		delete(want, r.Method+" "+r.Path)
		if r.Path == "limit" || r.Path == "Authorization" {
			t.Errorf("false positive route: %+v", r)
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing chi routes %v, got %+v", want, facts.Routes)
	}
	if len(facts.Routes) != 6 {
		t.Fatalf("route count = %d, want 6: %+v", len(facts.Routes), facts.Routes)
	}
	var sawMount, sawRoute bool
	for _, g := range facts.RouteGroups {
		if g.Kind == "Mount" && g.Prefix == "/auth" {
			sawMount = true
		}
		if g.Kind == "Route" && g.Prefix == "/api/v1" {
			sawRoute = true
		}
	}
	if !sawMount || !sawRoute {
		t.Fatalf("route groups: %+v", facts.RouteGroups)
	}
}

func TestPathMatches(t *testing.T) {
	cases := []struct {
		call, route string
		want        bool
	}{
		{"/api/rides", "/rides", true},
		{"/rides/123", "/rides/{id}", true},
		{"/rides/${id}", "/rides/:id", true},
		{"http://localhost:8080/api/orders", "/orders", true},
		{"/users", "/rides", false},
		{"/rides/1/extra", "/rides/{id}", false},
	}
	for _, c := range cases {
		if got := pathMatches(c.call, c.route); got != c.want {
			t.Errorf("pathMatches(%q,%q)=%v want %v", c.call, c.route, got, c.want)
		}
	}
}
