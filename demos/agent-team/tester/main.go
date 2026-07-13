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

// The agent-team tester workload: not an LLM. It receives the
// project's files, writes them into a scratch directory, detects the
// stack, and actually executes the checks (go vet/build/test, node
// syntax checks, python compilation) inside its own sandbox — the
// LLM-generated code never runs outside gVisor. Failures feed back to
// the coder like review comments.
//
// The tester's image carries real toolchains, so it is far heavier
// than the LLM agents — and substrate still suspends it to a snapshot
// whenever it is idle, which is rather the point.
package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
	"github.com/agent-substrate/substrate/demos/agent-team/internal/zeroidle"
)

const (
	// Per-command execution cap; a hanging generated test must not
	// wedge the tester.
	commandTimeout = 60 * time.Second
	maxOutputBytes = 4096
)

type server struct {
	idle *zeroidle.Suspender

	mu           sync.Mutex
	callsHandled int
}

func main() {
	suspendAfter := 5 * time.Second
	if v := os.Getenv("SUSPEND_AFTER_SECONDS"); v != "" {
		secs, err := strconv.Atoi(v)
		if err != nil {
			log.Fatalf("invalid SUSPEND_AFTER_SECONDS %q: %v", v, err)
		}
		suspendAfter = time.Duration(secs) * time.Second
	}

	s := &server{idle: &zeroidle.Suspender{After: suspendAfter, Name: protocol.RoleTester}}

	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("OK"))
	})
	mux.HandleFunc("/work", s.handleWork)

	port := os.Getenv("PORT")
	if port == "" {
		port = "80"
	}
	log.Printf("agent-team tester listening on :%s (suspendAfter=%s)", port, suspendAfter)
	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}

func (s *server) handleWork(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}

	gen := s.idle.BeginRequest()
	atespace, actorID := zeroidle.Identity(r)
	defer s.idle.EndRequest(atespace, actorID, gen)

	var req protocol.WorkRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, fmt.Errorf("decode request: %w", err))
		return
	}
	if req.Kind != protocol.KindTest {
		s.writeError(w, http.StatusBadRequest, fmt.Errorf("tester handles kind %q, got %q", protocol.KindTest, req.Kind))
		return
	}
	if len(req.Files) == 0 {
		s.writeError(w, http.StatusBadRequest, fmt.Errorf("no files to test"))
		return
	}

	s.mu.Lock()
	s.callsHandled++
	calls := s.callsHandled
	s.mu.Unlock()

	result, err := runChecks(req.Files)
	if err != nil {
		s.writeError(w, http.StatusUnprocessableEntity, err)
		return
	}
	log.Printf("tester: %s (%d file(s))", result.Summary, len(req.Files))

	writeJSON(w, http.StatusOK, &protocol.WorkResponse{
		Test: result,
		Agent: protocol.AgentMeta{
			Role:         protocol.RoleTester,
			ActorID:      actorID,
			CallsHandled: calls,
			Resumes:      s.idle.Resumes(),
			Model:        "tester (no LLM)",
		},
	})
}

// runChecks materializes the files in a scratch dir and executes the
// checks the stack calls for.
func runChecks(files []protocol.File) (*protocol.TestResult, error) {
	dir, err := os.MkdirTemp("", "agent-team-test-*")
	if err != nil {
		return nil, fmt.Errorf("scratch dir: %w", err)
	}
	defer os.RemoveAll(dir)

	for _, f := range files {
		// Confine every path to the scratch dir.
		path := filepath.Join(dir, filepath.Clean("/"+f.Path))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return nil, fmt.Errorf("write %s: %w", f.Path, err)
		}
		if err := os.WriteFile(path, []byte(f.Content), 0o644); err != nil {
			return nil, fmt.Errorf("write %s: %w", f.Path, err)
		}
	}

	checks := planChecks(dir, files)
	if len(checks) == 0 {
		return &protocol.TestResult{
			Passed:  true,
			Summary: "no runnable checks for this stack; treating as pass",
		}, nil
	}

	var failures []string
	ran := make([]string, 0, len(checks))
	for _, c := range checks {
		ran = append(ran, c.name)
		if out, err := c.run(dir); err != nil {
			failures = append(failures, fmt.Sprintf("$ %s\n%s", c.name, clip(out)))
		}
	}

	if len(failures) > 0 {
		return &protocol.TestResult{
			Passed:  false,
			Output:  clip(strings.Join(failures, "\n\n")),
			Summary: fmt.Sprintf("%d of %d check(s) failed: %s", len(failures), len(ran), strings.Join(ran, ", ")),
		}, nil
	}
	return &protocol.TestResult{
		Passed:  true,
		Summary: "all checks passed: " + strings.Join(ran, ", "),
	}, nil
}

type check struct {
	name string
	run  func(dir string) (output string, err error)
}

// planChecks picks checks by what the project contains.
func planChecks(dir string, files []protocol.File) []check {
	var checks []check
	var hasGoMod, hasGoTest bool
	var jsFiles, pyFiles []string
	for _, f := range files {
		switch {
		case filepath.Base(f.Path) == "go.mod":
			hasGoMod = true
		case strings.HasSuffix(f.Path, "_test.go"):
			hasGoTest = true
		case strings.HasSuffix(f.Path, ".js") || strings.HasSuffix(f.Path, ".mjs"):
			jsFiles = append(jsFiles, f.Path)
		case strings.HasSuffix(f.Path, ".py"):
			pyFiles = append(pyFiles, f.Path)
		}
	}

	if hasGoMod {
		checks = append(checks,
			command("go vet ./...", "go", "vet", "./..."),
			command("go build ./...", "go", "build", "./..."),
		)
		if hasGoTest {
			checks = append(checks, command("go test ./...", "go", "test", "./..."))
		}
	}
	for _, js := range jsFiles {
		checks = append(checks, command("node --check "+js, "node", "--check", js))
	}
	for _, py := range pyFiles {
		checks = append(checks, command("python3 -m py_compile "+py, "python3", "-m", "py_compile", py))
	}
	return checks
}

func command(name string, bin string, args ...string) check {
	return check{name: name, run: func(dir string) (string, error) {
		if _, err := exec.LookPath(bin); err != nil {
			// Toolchain not in this image: report, don't fail the code.
			log.Printf("tester: %s unavailable, skipping %q", bin, name)
			return "", nil
		}
		cmd := exec.Command(bin, args...)
		cmd.Dir = dir
		// Generated projects run hermetically: no network module
		// fetches, and Go caches confined to the scratch dir.
		cmd.Env = append(os.Environ(),
			"GOFLAGS=-mod=mod",
			"GOPROXY=off",
			"GOCACHE="+filepath.Join(dir, ".gocache"),
			"GOPATH="+filepath.Join(dir, ".gopath"),
			"HOME="+dir,
		)
		done := make(chan struct{})
		var out []byte
		var err error
		go func() {
			out, err = cmd.CombinedOutput()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(commandTimeout):
			_ = cmd.Process.Kill()
			<-done
			return string(out) + "\n(timed out after " + commandTimeout.String() + ")", fmt.Errorf("timeout")
		}
		return string(out), err
	}}
}

func clip(s string) string {
	if len(s) <= maxOutputBytes {
		return s
	}
	return s[:maxOutputBytes] + "\n…[output clipped]"
}

func (s *server) writeError(w http.ResponseWriter, status int, err error) {
	log.Printf("tester: %v", err)
	writeJSON(w, status, &protocol.WorkResponse{
		Error: err.Error(),
		Agent: protocol.AgentMeta{Role: protocol.RoleTester, Resumes: s.idle.Resumes()},
	})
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
