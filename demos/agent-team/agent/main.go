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

// The agent-team LLM workload: one binary, role selected by the ROLE
// env var baked into each ActorTemplate. Serves POST /work (one
// pipeline step per request, answered by the configured LLM provider)
// and GET /readyz. Conversation history and counters live in process
// RAM and survive suspend/resume via the substrate checkpoint, so a
// reviewer on iteration 2 still remembers what it flagged on
// iteration 1.
//
// After each response the agent lingers briefly and then suspends
// itself (the zero-idle pattern from demos/agent-secret), freeing its
// worker for the next pipeline step. The atenet router transparently
// resumes it on the next request.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
	"github.com/agent-substrate/substrate/demos/agent-team/internal/zeroidle"
)

const (
	// Keep the resident conversation bounded so long runs don't grow
	// request tokens without limit. Must be even (user/assistant pairs).
	maxHistoryMessages = 16
	// Individual stored turns are clipped too: a coder turn can carry
	// a whole project's files, and history exists for continuity (what
	// was discussed), not as the source of truth (each request already
	// arrives with full context).
	maxHistoryEntryBytes = 8192
	workTimeout          = 290 * time.Second
)

type server struct {
	role  string
	model string // provider/model from llm.describe(), fixed at boot
	llm   llmClient
	idle  *zeroidle.Suspender

	// Resident state, preserved across suspend/resume by the checkpoint.
	mu           sync.Mutex
	history      []chatMessage
	callsHandled int
	tokensIn     int
	tokensOut    int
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
		role:  role,
		model: llm.describe(),
		llm:   llm,
		idle:  &zeroidle.Suspender{After: suspendAfter, Name: role},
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

func clipHistoryEntry(s string) string {
	if len(s) <= maxHistoryEntryBytes {
		return s
	}
	return s[:maxHistoryEntryBytes] + "\n…[earlier content truncated in memory]"
}

func (s *server) handleWork(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}

	// Arm the zero-idle timer on EVERY response path: an error-ending
	// call must not strand the actor RUNNING on a worker forever.
	gen := s.idle.BeginRequest()
	atespace, actorID := zeroidle.Identity(r)
	defer s.idle.EndRequest(atespace, actorID, gen)

	var req protocol.WorkRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, fmt.Errorf("decode request: %w", err))
		return
	}
	if !slices.Contains(protocol.KindsForRole(s.role), req.Kind) {
		s.writeError(w, http.StatusBadRequest, fmt.Errorf("role %s handles kinds %v, got %q", s.role, protocol.KindsForRole(s.role), req.Kind))
		return
	}

	s.mu.Lock()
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

	// Agent-level work failures return 422: they are deterministic
	// enough that the orchestrator should contain them (mark the issue
	// failed for an explicit retry) rather than hammer retries.
	msgs := append(history, chatMessage{Role: "user", Content: userMsg})
	reply, usage, err := s.llm.complete(ctx, systemPrompt(s.role, req.Kind), msgs)
	s.addUsage(usage)
	if err != nil {
		s.writeError(w, http.StatusUnprocessableEntity, fmt.Errorf("llm call: %w", err))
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
		var repairUsage tokenUsage
		reply, repairUsage, err = s.llm.complete(ctx, systemPrompt(s.role, req.Kind), repairMsgs)
		s.addUsage(repairUsage)
		if err != nil {
			s.writeError(w, http.StatusUnprocessableEntity, fmt.Errorf("llm repair call: %w", err))
			return
		}
		if resp, err = parseResult(req.Kind, reply); err != nil {
			s.writeError(w, http.StatusUnprocessableEntity, fmt.Errorf("parse repaired reply: %w", err))
			return
		}
	}

	s.mu.Lock()
	s.history = append(s.history,
		chatMessage{Role: "user", Content: clipHistoryEntry(userMsg)},
		chatMessage{Role: "assistant", Content: clipHistoryEntry(reply)},
	)
	if len(s.history) > maxHistoryMessages {
		s.history = s.history[len(s.history)-maxHistoryMessages:]
	}
	resp.Agent = s.metaLocked(actorID)
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, resp)
}

func (s *server) addUsage(u tokenUsage) {
	if u.In == 0 && u.Out == 0 {
		return
	}
	s.mu.Lock()
	s.tokensIn += u.In
	s.tokensOut += u.Out
	s.mu.Unlock()
}

// metaLocked builds the AgentMeta snapshot. Caller holds s.mu.
func (s *server) metaLocked(actorID string) protocol.AgentMeta {
	return protocol.AgentMeta{
		Role:         s.role,
		ActorID:      actorID,
		CallsHandled: s.callsHandled,
		Resumes:      s.idle.Resumes(),
		HistoryLen:   len(s.history),
		TokensIn:     s.tokensIn,
		TokensOut:    s.tokensOut,
		Model:        s.model,
	}
}

func (s *server) writeError(w http.ResponseWriter, status int, err error) {
	log.Printf("%s: %v", s.role, err)
	s.mu.Lock()
	meta := s.metaLocked("")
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
