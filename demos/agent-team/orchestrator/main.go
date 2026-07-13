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
	"archive/tar"
	"compress/gzip"
	"context"
	_ "embed"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
	"github.com/spf13/pflag"
)

//go:embed index.html
var indexHTML []byte

const defaultProject = "Build \"gopher-todo\": a browser-based todo web application in Go. " +
	"Serve a single self-contained HTML/CSS/JS page at / from a stdlib net/http server listening on 0.0.0.0:8080. " +
	"Provide a JSON API under /api/todos for add, list, mark done, and delete, with in-memory state. " +
	"Keep it dependency-free (standard library only). The page must be usable in a browser with no build step."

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
		parallel   = pflag.Int("parallel-issues", envIntOr("PARALLEL_ISSUES", defaultParallelIssues), "Initial concurrent issues (lanes); live-scalable from the dashboard")
		workerPool = pflag.String("worker-pool", envOr("WORKER_POOL", "agent-team"), "WorkerPool name to scale from the dashboard")
		autoStart  = pflag.Bool("auto-start", envOr("AUTO_START", "false") == "true", "Start a run with the default project on boot")
		bootstrap  = pflag.Bool("bootstrap", envOr("BOOTSTRAP", "true") == "true", "Create the atespace and actors before the first run (disable when they are managed externally, e.g. via kubectl ate)")

		// Continuous deployment: every completed issue rebuilds the
		// merged project into an image (builder agent + kaniko Job) and
		// rolls it out (deployer agent + server-side apply + HTTP probe).
		cdEnabled = pflag.Bool("cd", envOr("CD_ENABLED", "true") == "true", "Build and (re)deploy the produced project on every completed issue")
		pushRepo  = pflag.String("registry-push", envOr("REGISTRY_PUSH", "kind-registry:5000/agent-team-app"), "Image repo kaniko pushes to (reachable from inside the cluster)")
		pullRepo  = pflag.String("registry-pull", envOr("REGISTRY_PULL", "localhost:5001/agent-team-app"), "Same repo as the kubelet pulls it (containerd mirror name)")
		kanikoImg = pflag.String("kaniko-image", envOr("KANIKO_IMAGE", "gcr.io/kaniko-project/executor:v1.23.2"), "kaniko executor image for build Jobs")
		probeImg  = pflag.String("probe-image", envOr("PROBE_IMAGE", "curlimages/curl:8.11.1"), "Image for the post-rollout HTTP probe Job")
	)
	pflag.Parse()

	sub, err := newSubstrateClient(*ateapiAddr, *atenetAddr, *atespace, *namespace)
	if err != nil {
		log.Fatalf("dial ateapi: %v", err)
	}
	defer sub.close()

	pipe := newPipeline(sub, *maxIters, *parallel, *outDir)
	if !*bootstrap {
		pipe.bootstrapped = true
	}

	// Kube client is shared by worker scaling and CD. Degrades to nil
	// when there's no API (e.g. a plain local run without a kubeconfig)
	// so the rest of the demo still works.
	var kube *kubeClients
	if k, err := newKubeClients(); err != nil {
		log.Printf("kubernetes client unavailable (worker scaling and CD disabled): %v", err)
	} else {
		kube = k
		pipe.workerScaling = true
	}

	var dm *deployManager
	if *cdEnabled && kube != nil {
		dm = newDeployManager(pipe, kube, *pushRepo, *pullRepo, *namespace, *kanikoImg, *probeImg)
		pipe.deploy = dm
		go dm.loop(context.Background())
		log.Printf("continuous deployment enabled (push=%s pull=%s)", *pushRepo, *pullRepo)
	} else if *cdEnabled && kube == nil {
		log.Printf("continuous deployment disabled: no kubernetes client")
	}

	var ws *workerScaler
	if kube != nil {
		ws = newWorkerScaler(kube, sub.listWorkers, pipe, *namespace, *workerPool)
	}

	// 1s state poller feeding the worker/actor panes and resizing the
	// permit pool to the live worker count.
	go func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for range ticker.C {
			ctx := context.Background()
			sub.poll(ctx)
			if workers, err := sub.listWorkers(ctx); err == nil {
				pipe.setWorkerPool(workers)
			}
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
		// The page evolves with the orchestrator; a stale tab renders
		// newer states (e.g. failed issues) wrong.
		w.Header().Set("Cache-Control", "no-store")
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
	mux.HandleFunc("/api/files", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"files": pipe.projectFiles()})
	})
	mux.HandleFunc("/download/project.tar.gz", func(w http.ResponseWriter, _ *http.Request) {
		files := pipe.projectFiles()
		if len(files) == 0 {
			http.Error(w, "no project files yet; run the pipeline first", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/gzip")
		w.Header().Set("Content-Disposition", `attachment; filename="project.tar.gz"`)
		if err := writeTarGz(w, "project/", files); err != nil {
			log.Printf("project.tar.gz: %v", err)
		}
	})
	mux.HandleFunc("/api/deploy", func(w http.ResponseWriter, _ *http.Request) {
		if dm == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "continuous deployment is disabled"})
			return
		}
		writeJSON(w, http.StatusOK, dm.artifacts())
	})
	mux.HandleFunc("/api/deploy/trigger", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		if dm == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "continuous deployment is disabled"})
			return
		}
		dm.request()
		writeJSON(w, http.StatusOK, map[string]string{"status": "queued"})
	})
	mux.HandleFunc("/api/issue/retry", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var body struct {
			ID string `json:"id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if err := pipe.retryIssue(body.ID); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "queued"})
	})
	mux.HandleFunc("/api/feedback", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var body struct {
			Feedback string `json:"feedback"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		feedback := strings.TrimSpace(body.Feedback)
		if feedback == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "feedback is required"})
			return
		}
		if err := pipe.addFeedback(feedback); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "drafting"})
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
	mux.HandleFunc("/api/workers/add", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		if ws == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "worker scaling is unavailable (no kubernetes client)"})
			return
		}
		n, err := ws.add(r.Context())
		if err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"replicas": n})
	})
	mux.HandleFunc("/api/workers/remove", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		if ws == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "worker scaling is unavailable (no kubernetes client)"})
			return
		}
		n, err := ws.remove(r.Context())
		if err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"replicas": n})
	})
	mux.HandleFunc("/api/lanes/add", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		if err := pipe.addLane(); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]string{"status": "adding"})
	})
	mux.HandleFunc("/api/lanes/remove", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		if err := pipe.removeLane(); err != nil {
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "draining"})
	})

	// Live-app preview: reverse-proxy the CD Service onto this port so
	// one dashboard port-forward is enough. Host preview.localhost is
	// preferred (absolute paths work); /preview/* is the path fallback.
	pp := newPreviewProxy(dm, *namespace)
	mux.HandleFunc("/preview", pp.handlePath)
	mux.HandleFunc("/preview/", pp.handlePath)

	addr := "0.0.0.0:" + *port
	log.Printf("agent-team orchestrator on %s (ateapi=%s atenet=%s atespace=%s namespace=%s)",
		addr, *ateapiAddr, *atenetAddr, *atespace, *namespace)
	log.Printf("app preview: http://preview.localhost:%s/  (path fallback /preview/)", *port)
	srv := &http.Server{
		Addr:              addr,
		Handler:           wrapPreviewHost(mux, pp),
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

// writeTarGz streams files as a tar.gz archive, each entry prefixed
// with prefix ("project/" for the download link, "" for image build
// contexts, whose Dockerfile must sit at the archive root).
func writeTarGz(w io.Writer, prefix string, files []protocol.File) error {
	gz := gzip.NewWriter(w)
	tw := tar.NewWriter(gz)
	for _, f := range files {
		hdr := &tar.Header{
			Name:    prefix + strings.TrimPrefix(f.Path, "/"),
			Mode:    0o644,
			Size:    int64(len(f.Content)),
			ModTime: time.Now(),
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if _, err := tw.Write([]byte(f.Content)); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return gz.Close()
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
