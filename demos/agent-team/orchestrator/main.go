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

// The agent-team orchestrator: drives the plan → triage → design →
// implement → review pipeline over 7 agent actors (calling them through
// the atenet router, which resumes suspended actors on demand) and
// serves the live dashboard.
//
// Runs in-cluster (the demo Deployment) or locally against
// port-forwards:
//
//	kubectl port-forward -n ate-system svc/api 8080:443 &
//	kubectl port-forward -n ate-system svc/atenet-router 8000:80 &
//	go run ./demos/agent-team/orchestrator
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"
)

//go:embed index.html
var indexHTML []byte

const defaultProject = "Build \"gopher-todo\": a command-line todo application in Go. " +
	"It must support adding a todo, listing todos, marking one done, and deleting one, " +
	"with all state stored in a JSON file in the user's home directory. " +
	"Keep it dependency-free (standard library only) with clear help text."

func main() {
	inCluster := os.Getenv("KUBERNETES_SERVICE_HOST") != ""
	defaultAteapi := "localhost:8080"
	defaultAtenet := "localhost:8000"
	if inCluster {
		defaultAteapi = "api.ate-system.svc.cluster.local:443"
		defaultAtenet = "atenet-router.ate-system.svc.cluster.local:80"
	}

	var (
		port       = pflag.String("port", envOr("PORT", "8090"), "Dashboard listen port")
		ateapiAddr = pflag.String("ateapi", envOr("ATEAPI_ADDR", defaultAteapi), "ateapi gRPC address")
		atenetAddr = pflag.String("atenet", envOr("ATENET_ADDR", defaultAtenet), "atenet router HTTP address")
		atespace   = pflag.String("atespace", envOr("ATESPACE", "agent-team"), "Atespace holding the agent actors")
		namespace  = pflag.String("namespace", envOr("DEMO_NAMESPACE", "agent-team-demo"), "Namespace of the ActorTemplates")
		project    = pflag.String("project", envOr("PROJECT_PROMPT", defaultProject), "Default project the team builds")
		outDir     = pflag.String("out-dir", os.Getenv("OUT_DIR"), "If set, dump the produced files here on completion")
		maxIters   = pflag.Int("max-review-iterations", envIntOr("MAX_REVIEW_ITERATIONS", defaultMaxIterations), "Review-loop cap per issue")
		autoStart  = pflag.Bool("auto-start", envOr("AUTO_START", "false") == "true", "Start a run with the default project on boot")
		bootstrap  = pflag.Bool("bootstrap", envOr("BOOTSTRAP", "true") == "true", "Create the atespace and actors before the first run (disable when they are managed externally, e.g. via kubectl ate)")
	)
	pflag.Parse()

	sub, err := newSubstrateClient(*ateapiAddr, *atenetAddr, *atespace, *namespace)
	if err != nil {
		log.Fatalf("dial ateapi: %v", err)
	}
	defer sub.close()

	pipe := newPipeline(sub, *maxIters, *outDir)
	if !*bootstrap {
		pipe.bootstrapped = true
	}

	// 1s state poller feeding the worker/actor panes.
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for range ticker.C {
			sub.poll(context.Background())
		}
	}()

	if *autoStart {
		if err := pipe.start(*project); err != nil {
			log.Printf("auto-start: %v", err)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && r.URL.Path != "/index.html" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(indexHTML)
	})
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "ateapi": *ateapiAddr, "atenet": *atenetAddr})
	})
	mux.HandleFunc("/api/state", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, pipe.snapshot())
	})
	mux.HandleFunc("/api/actors", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"actors": sub.actorSnapshot()})
	})
	mux.HandleFunc("/api/workers", func(w http.ResponseWriter, r *http.Request) {
		workers, err := sub.listWorkers(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"workers": workers})
	})
	mux.HandleFunc("/api/issue", func(w http.ResponseWriter, r *http.Request) {
		st, ok := pipe.issueSnapshot(r.URL.Query().Get("id"))
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "unknown issue"})
			return
		}
		writeJSON(w, http.StatusOK, st)
	})
	mux.HandleFunc("/api/start", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var body struct {
			Project string `json:"project"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		prompt := strings.TrimSpace(body.Project)
		if prompt == "" {
			prompt = *project
		}
		if err := pipe.start(prompt); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "started", "project": prompt})
	})
	mux.HandleFunc("/api/stop", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		pipe.stop()
		writeJSON(w, http.StatusOK, map[string]string{"status": "stopping"})
	})

	addr := "0.0.0.0:" + *port
	log.Printf("agent-team orchestrator on %s (ateapi=%s atenet=%s atespace=%s namespace=%s)",
		addr, *ateapiAddr, *atenetAddr, *atespace, *namespace)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("server error: %v", err)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envIntOr(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}
