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

// Package zeroidle implements the self-suspension ("zero idle")
// behavior shared by the agent-team workload binaries: after serving a
// request and lingering briefly, an actor asks the control plane to
// checkpoint it, freeing its worker. The atenet router transparently
// resumes it on the next request.
package zeroidle

import (
	"context"
	"crypto/tls"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/agent-substrate/substrate/internal/resources"
	"github.com/agent-substrate/substrate/pkg/proto/ateapipb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

const actorIDFile = "/run/ate/actor-id"

// Suspender coordinates request tracking with self-suspension: suspend
// only when no request is being served and none arrived after ours,
// retrying transient failures so an actor is never stranded RUNNING.
// The resume counter lives in resident RAM and survives checkpoints.
type Suspender struct {
	// After is the idle linger before suspension; <= 0 disables.
	After time.Duration
	// Name is used in log lines (typically the role).
	Name string

	inflight   atomic.Int64
	generation atomic.Int64

	mu               sync.Mutex
	resumes          int
	suspendRequested bool
}

// BeginRequest marks a request in flight and returns its generation
// token. A request arriving after a suspension was requested means the
// checkpoint/restore cycle completed under us — count the resume.
func (s *Suspender) BeginRequest() int64 {
	s.inflight.Add(1)
	s.mu.Lock()
	if s.suspendRequested {
		s.resumes++
		s.suspendRequested = false
	}
	s.mu.Unlock()
	return s.generation.Add(1)
}

// EndRequest marks the request finished and arms the idle timer for it.
func (s *Suspender) EndRequest(atespace, actorID string, gen int64) {
	s.inflight.Add(-1)
	if s.After <= 0 || atespace == "" || actorID == "" {
		return
	}
	go func() {
		time.Sleep(s.After)
		for attempt := 1; attempt <= 5; attempt++ {
			if attempt > 1 {
				time.Sleep(3 * time.Second)
			}
			if s.inflight.Load() > 0 || s.generation.Load() != gen {
				return // a newer request owns the timer now
			}
			if s.suspendOnce(atespace, actorID) {
				return
			}
		}
		log.Printf("%s: self-suspend still failing after retries; staying resident until the next request", s.Name)
	}()
}

// Resumes returns the number of checkpoints this process has survived.
func (s *Suspender) Resumes() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resumes
}

// suspendOnce makes one suspension attempt. True means the actor is
// (or already was) being checkpointed.
func (s *Suspender) suspendOnce(atespace, actorID string) bool {
	apiAddr := os.Getenv("ATE_API_ADDR")
	if apiAddr == "" {
		apiAddr = "api.ate-system.svc.cluster.local:443"
	}

	creds := credentials.NewTLS(&tls.Config{InsecureSkipVerify: true})
	conn, err := grpc.NewClient(apiAddr, grpc.WithTransportCredentials(creds))
	if err != nil {
		log.Printf("self-suspend: connect to ate api: %v", err)
		return false
	}
	defer conn.Close()

	// Flag before the call: the suspend checkpoint freezes us at (or
	// right after) this line, and the flag must already be in RAM.
	s.mu.Lock()
	s.suspendRequested = true
	s.mu.Unlock()

	log.Printf("%s: idle, requesting self-suspension of %s/%s", s.Name, atespace, actorID)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err = ateapipb.NewControlClient(conn).SuspendActor(ctx, &ateapipb.SuspendActorRequest{
		ActorRef: &ateapipb.ActorRef{Atespace: atespace, Name: actorID},
	})
	if err == nil || status.Code(err) == codes.FailedPrecondition {
		// FailedPrecondition: not in a suspendable state — typically
		// already SUSPENDING/SUSPENDED. Done either way.
		return true
	}
	log.Printf("self-suspend failed: %v", err)
	s.mu.Lock()
	s.suspendRequested = false
	s.mu.Unlock()
	return false
}

// Identity resolves this actor's (atespace, id). The router preserves
// the mesh Host header, which carries both; the identity mount plus
// the ATESPACE env var are the fallback. Empty results just disable
// self-suspension (e.g. plain local runs).
func Identity(r *http.Request) (atespace, actorID string) {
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
