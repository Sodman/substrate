// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The agent-team workload: one binary, role selected by the ROLE env
// var baked into each ActorTemplate. Serves POST /work (one pipeline
// step per request, answered by the Claude Messages API) and GET
// /readyz. Conversation history and counters live in process RAM and
// survive suspend/resume via the substrate checkpoint — a reviewer on
// iteration 2 still remembers what it flagged on iteration 1.
//
// After each response the agent lingers briefly and then suspends
// itself (the zero-idle pattern from demos/agent-secret), freeing its
// worker for the next pipeline step. The atenet router transparently
// resumes it on the next request.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
	"github.com/agent-substrate/substrate/internal/resources"
	"github.com/agent-substrate/substrate/pkg/proto/ateapipb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

const (
	actorIDFile = "/run/ate/actor-id"
	// Keep the resident conversation bounded so long runs don't grow
	// request tokens without limit. Must be even (user/assistant pairs).
	maxHistoryMessages = 16
	workTimeout        = 170 * time.Second
)

type server struct {
	role         string
	kind         string
	llm          llmClient
	suspendAfter time.Duration

	// inflight and generation coordinate self-suspension: suspend only
	// when no request is being served and none arrived after ours.
	inflight   atomic.Int64
	generation atomic.Int64

	// Resident state, preserved across suspend/resume by the checkpoint.
	mu               sync.Mutex
	history          []chatMessage
	callsHandled     int
	resumes          int
	suspendRequested bool
}

func main() {
	role := os.Getenv("ROLE")
	if !slices.Contains(protocol.Roles, role) {
		log.Fatalf("ROLE must be one of %v, got %q", protocol.Roles, role)
	}

	llm, err := newLLMClientFromEnv()
	if err != nil {
		log.Fatal(err)
	}

	suspendAfter := 5 * time.Second
	if v := os.Getenv("SUSPEND_AFTER_SECONDS"); v != "" {
		secs, err := strconv.Atoi(v)
		if err != nil {
			log.Fatalf("invalid SUSPEND_AFTER_SECONDS %q: %v", v, err)
		}
		suspendAfter = time.Duration(secs) * time.Second
	}

	s := &server{
		role:         role,
		kind:         protocol.KindForRole(role),
		llm:          llm,
		suspendAfter: suspendAfter,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})
	mux.HandleFunc("/work", s.handleWork)

	port := envOr("PORT", "80")
	log.Printf("agent-team %s listening on :%s (llm=%s suspendAfter=%s)", role, port, llm.describe(), suspendAfter)
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func (s *server) handleWork(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}

	s.inflight.Add(1)
	defer s.inflight.Add(-1)
	gen := s.generation.Add(1)

	var req protocol.WorkRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, fmt.Errorf("decode request: %w", err))
		return
	}
	if req.Kind != s.kind {
		s.writeError(w, http.StatusBadRequest, fmt.Errorf("role %s handles kind %q, got %q", s.role, s.kind, req.Kind))
		return
	}

	atespace, actorID := s.identity(r)

	// A request arriving after we asked to be suspended means the
	// checkpoint/restore cycle completed under us: count the resume.
	s.mu.Lock()
	if s.suspendRequested {
		s.resumes++
		s.suspendRequested = false
	}
	s.callsHandled++
	history := slices.Clone(s.history)
	s.mu.Unlock()

	userMsg, err := buildUserMessage(&req)
	if err != nil {
		s.writeError(w, http.StatusBadRequest, err)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), workTimeout)
	defer cancel()

	msgs := append(history, chatMessage{Role: "user", Content: userMsg})
	reply, err := s.llm.complete(ctx, systemPrompt(s.role), msgs)
	if err != nil {
		s.writeError(w, http.StatusBadGateway, fmt.Errorf("llm call: %w", err))
		return
	}

	resp, err := parseResult(req.Kind, reply)
	if err != nil {
		// One repair round-trip: show the model its own reply and the
		// parse error, ask for JSON only.
		log.Printf("%s: reply parse failed (%v), attempting repair", s.role, err)
		repairMsgs := append(msgs,
			chatMessage{Role: "assistant", Content: reply},
			chatMessage{Role: "user", Content: fmt.Sprintf(
				"Your reply could not be parsed (%v). Reply again with ONLY the JSON object, no other text.", err)},
		)
		reply, err = s.llm.complete(ctx, systemPrompt(s.role), repairMsgs)
		if err != nil {
			s.writeError(w, http.StatusBadGateway, fmt.Errorf("llm repair call: %w", err))
			return
		}
		if resp, err = parseResult(req.Kind, reply); err != nil {
			s.writeError(w, http.StatusBadGateway, fmt.Errorf("parse repaired reply: %w", err))
			return
		}
	}

	s.mu.Lock()
	s.history = append(s.history,
		chatMessage{Role: "user", Content: userMsg},
		chatMessage{Role: "assistant", Content: reply},
	)
	if len(s.history) > maxHistoryMessages {
		s.history = s.history[len(s.history)-maxHistoryMessages:]
	}
	resp.Agent = protocol.AgentMeta{
		Role:         s.role,
		ActorID:      actorID,
		CallsHandled: s.callsHandled,
		Resumes:      s.resumes,
		HistoryLen:   len(s.history),
	}
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, resp)
	s.scheduleSelfSuspend(atespace, actorID, gen)
}

// identity resolves this actor's (atespace, id). The router preserves
// the mesh Host header, which carries both; the identity mount plus
// the ATESPACE env var are the fallback. Empty results just disable
// self-suspension (e.g. plain local runs).
func (s *server) identity(r *http.Request) (atespace, actorID string) {
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if space, id, err := resources.ParseActorDNSName(host); err == nil {
		return space, id
	}
	if data, err := os.ReadFile(actorIDFile); err == nil {
		return os.Getenv("ATESPACE"), strings.TrimSpace(string(data))
	}
	return "", ""
}

// scheduleSelfSuspend arms the zero-idle timer: after suspendAfter of
// quiet (no in-flight and no newer request), ask the control plane to
// checkpoint us. The response has already been written; the router
// resumes us on the next request.
func (s *server) scheduleSelfSuspend(atespace, actorID string, gen int64) {
	if s.suspendAfter <= 0 || atespace == "" || actorID == "" {
		return
	}
	go func() {
		time.Sleep(s.suspendAfter)
		if s.inflight.Load() > 0 || s.generation.Load() != gen {
			return
		}
		s.suspendSelf(atespace, actorID)
	}()
}

func (s *server) suspendSelf(atespace, actorID string) {
	apiAddr := envOr("ATE_API_ADDR", "api.ate-system.svc.cluster.local:443")

	creds := credentials.NewTLS(&tls.Config{InsecureSkipVerify: true})
	conn, err := grpc.NewClient(apiAddr, grpc.WithTransportCredentials(creds))
	if err != nil {
		log.Printf("self-suspend: connect to ate api: %v", err)
		return
	}
	defer conn.Close()

	// Flag before the call: the suspend checkpoint freezes us at (or
	// right after) this line, and the flag must already be in RAM.
	s.mu.Lock()
	s.suspendRequested = true
	s.mu.Unlock()

	log.Printf("%s: idle, requesting self-suspension of %s/%s", s.role, atespace, actorID)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err = ateapipb.NewControlClient(conn).SuspendActor(ctx, &ateapipb.SuspendActorRequest{
		ActorRef: &ateapipb.ActorRef{Atespace: atespace, Name: actorID},
	})
	if err != nil {
		log.Printf("self-suspend failed: %v", err)
		s.mu.Lock()
		s.suspendRequested = false
		s.mu.Unlock()
	}
}

func (s *server) writeError(w http.ResponseWriter, status int, err error) {
	log.Printf("%s: %v", s.role, err)
	s.mu.Lock()
	meta := protocol.AgentMeta{
		Role:         s.role,
		CallsHandled: s.callsHandled,
		Resumes:      s.resumes,
		HistoryLen:   len(s.history),
	}
	s.mu.Unlock()
	writeJSON(w, status, &protocol.WorkResponse{Error: err.Error(), Agent: meta})
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}
