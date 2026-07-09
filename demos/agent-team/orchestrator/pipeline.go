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

package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
)

// Pipeline phases surfaced to the dashboard.
const (
	phaseIdle          = "idle"
	phaseBootstrapping = "bootstrapping"
	phasePlanning      = "planning"
	phaseTriage        = "triage"
	phaseDesign        = "design"
	phaseImplement     = "implement"
	phaseReview        = "review"
	phaseComplete      = "complete"
	phaseFailed        = "failed"
)

const (
	maxEvents = 250
	// One initial pass plus up to two revision passes per issue; the
	// cap guarantees termination whatever the reviewers keep saying.
	defaultMaxIterations = 3
)

type event struct {
	At   time.Time `json:"at"`
	Text string    `json:"text"`
}

// issueState is the per-issue record: the moving artifacts plus the
// review trail, all rendered by the dashboard's artifact viewer.
type issueState struct {
	Issue     protocol.Issue           `json:"issue"`
	Design    string                   `json:"design"`
	Files     []protocol.File          `json:"files"`
	Summary   string                   `json:"summary"`
	Reviews   map[string]reviewOutcome `json:"reviews"`
	Iteration int                      `json:"iteration"`
}

type reviewOutcome struct {
	Approved  bool     `json:"approved"`
	Comments  []string `json:"comments"`
	Iteration int      `json:"iteration"`
}

// pipeline owns the run state machine. One run at a time; all state is
// behind mu so the dashboard can snapshot it whenever it polls.
type pipeline struct {
	sub           *substrateClient
	maxIterations int
	outDir        string

	mu             sync.Mutex
	phase          string
	project        string
	issuesDoc      string
	issues         []protocol.Issue
	issueStates    map[string]*issueState
	currentIssueID string
	iteration      int
	events         []event
	agents         map[string]protocol.AgentMeta
	startedAt      time.Time
	finishedAt     time.Time
	runErr         string
	running        bool
	cancelRun      context.CancelFunc
	bootstrapped   bool
}

func newPipeline(sub *substrateClient, maxIterations int, outDir string) *pipeline {
	if maxIterations <= 0 {
		maxIterations = defaultMaxIterations
	}
	return &pipeline{
		sub:           sub,
		maxIterations: maxIterations,
		outDir:        outDir,
		phase:         phaseIdle,
		issueStates:   make(map[string]*issueState),
		agents:        make(map[string]protocol.AgentMeta),
	}
}

// start kicks off a run. Returns an error if one is already in flight.
func (p *pipeline) start(project string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.running {
		return fmt.Errorf("a run is already in progress")
	}

	// Reset run state, keep bootstrap knowledge and agent meta.
	p.running = true
	p.project = project
	p.issues = nil
	p.issuesDoc = ""
	p.issueStates = make(map[string]*issueState)
	p.currentIssueID = ""
	p.iteration = 0
	p.events = nil
	p.runErr = ""
	p.startedAt = time.Now()
	p.finishedAt = time.Time{}

	ctx, cancel := context.WithCancel(context.Background())
	p.cancelRun = cancel
	go p.run(ctx, project)
	return nil
}

// stop cancels an in-flight run.
func (p *pipeline) stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cancelRun != nil {
		p.cancelRun()
	}
}

// run drives plan → (triage → design → implement → review-loop)* to
// completion. It is the only writer of phase transitions during a run.
func (p *pipeline) run(ctx context.Context, project string) {
	defer func() {
		p.mu.Lock()
		p.running = false
		p.finishedAt = time.Now()
		p.mu.Unlock()
	}()

	fail := func(err error) {
		if errAborted(err) {
			p.setPhase(phaseIdle, "run cancelled")
			return
		}
		p.mu.Lock()
		p.runErr = err.Error()
		p.mu.Unlock()
		p.setPhase(phaseFailed, "run failed: "+err.Error())
	}

	if err := p.ensureBootstrapped(ctx); err != nil {
		fail(err)
		return
	}

	// PLANNING
	p.setPhase(phasePlanning, "planner → breaking the project into issues")
	resp, err := p.call(ctx, protocol.RolePlanner, &protocol.WorkRequest{
		Kind:    protocol.KindPlan,
		Project: project,
	})
	if err != nil {
		fail(err)
		return
	}
	p.mu.Lock()
	p.issuesDoc = resp.Plan.Doc
	p.issues = resp.Plan.Issues
	for i := range p.issues {
		p.issues[i].Status = protocol.IssueTodo
		p.issueStates[p.issues[i].ID] = &issueState{
			Issue:   p.issues[i],
			Reviews: make(map[string]reviewOutcome),
		}
	}
	n := len(p.issues)
	p.mu.Unlock()
	p.eventf("planner produced %d issues", n)

	// Per-issue loop.
	for {
		todo := p.todoIssues()
		if len(todo) == 0 {
			break
		}

		// TRIAGE
		p.setPhase(phaseTriage, "triager → picking the next issue")
		resp, err := p.call(ctx, protocol.RoleTriager, &protocol.WorkRequest{
			Kind:   protocol.KindTriage,
			Issues: p.issueList(),
		})
		if err != nil {
			fail(err)
			return
		}
		issueID := resp.Triage.IssueID
		if !p.isTodo(issueID) {
			// The triager picked something invalid; fall back to the
			// first todo issue rather than failing the run.
			p.eventf("triager picked %q which is not a todo issue; using %s", issueID, todo[0].ID)
			issueID = todo[0].ID
		} else {
			p.eventf("triager picked %s — %s", issueID, resp.Triage.Rationale)
		}
		p.setCurrentIssue(issueID, protocol.IssueInProgress)

		if err := p.runIssue(ctx, issueID); err != nil {
			fail(err)
			return
		}
	}

	p.setPhase(phaseComplete, "all issues done — run complete")
	p.writeOutDir()
}

// runIssue drives design → implement → parallel review, looping on
// rejection up to the iteration cap.
func (p *pipeline) runIssue(ctx context.Context, issueID string) error {
	issue := p.issue(issueID)
	var comments []string

	for iter := 0; ; iter++ {
		p.mu.Lock()
		p.iteration = iter
		if st := p.issueStates[issueID]; st != nil {
			st.Iteration = iter
		}
		p.mu.Unlock()

		// DESIGN
		p.setPhase(phaseDesign, fmt.Sprintf("architect → designing %s (iteration %d)", issueID, iter))
		resp, err := p.call(ctx, protocol.RoleArchitect, &protocol.WorkRequest{
			Kind:      protocol.KindDesign,
			Issue:     &issue,
			Files:     p.projectFiles(),
			Comments:  comments,
			Iteration: iter,
		})
		if err != nil {
			return err
		}
		design := resp.Design.Design
		p.setIssueDesign(issueID, design)

		// IMPLEMENT
		p.setPhase(phaseImplement, fmt.Sprintf("coder → implementing %s (iteration %d)", issueID, iter))
		prev := p.issueFiles(issueID)
		if len(prev) == 0 {
			prev = p.projectFiles()
		}
		resp, err = p.call(ctx, protocol.RoleCoder, &protocol.WorkRequest{
			Kind:      protocol.KindImplement,
			Issue:     &issue,
			Design:    design,
			Files:     prev,
			Comments:  comments,
			Iteration: iter,
		})
		if err != nil {
			return err
		}
		files := resp.Implement.Files
		p.setIssueFiles(issueID, files, resp.Implement.Summary)
		p.eventf("coder produced %d file(s): %s", len(files), resp.Implement.Summary)

		// REVIEW — the multiplexing money shot: three concurrent
		// router calls resume all three reviewers at once, saturating
		// the 3-worker pool. Free the coder's worker up front instead
		// of waiting out its self-suspend linger.
		p.setCurrentIssueStatus(issueID, protocol.IssueInReview)
		p.setPhase(phaseReview, fmt.Sprintf("3 reviewers → reviewing %s in parallel (iteration %d)", issueID, iter))
		p.sub.suspendActor(ctx, protocol.RoleCoder)

		reviewers := []string{
			protocol.RoleReviewerQuality,
			protocol.RoleReviewerCompleteness,
			protocol.RoleReviewerSecurity,
		}
		type reviewReply struct {
			role   string
			result *protocol.ReviewResult
			err    error
		}
		replies := make(chan reviewReply, len(reviewers))
		for _, r := range reviewers {
			r := r
			go func() {
				resp, err := p.call(ctx, r, &protocol.WorkRequest{
					Kind:      protocol.KindReview,
					Issue:     &issue,
					Design:    design,
					Files:     files,
					Iteration: iter,
				})
				if err != nil {
					replies <- reviewReply{role: r, err: err}
					return
				}
				replies <- reviewReply{role: r, result: resp.Review}
			}()
		}

		comments = nil
		approved := true
		for range reviewers {
			reply := <-replies
			if reply.err != nil {
				return reply.err
			}
			p.setIssueReview(issueID, reply.role, reviewOutcome{
				Approved:  reply.result.Approved,
				Comments:  reply.result.Comments,
				Iteration: iter,
			})
			if reply.result.Approved {
				p.eventf("%s ✓ approved %s (iteration %d)", reply.role, issueID, iter)
			} else {
				approved = false
				p.eventf("%s ✗ requested changes on %s (iteration %d): %d comment(s)",
					reply.role, issueID, iter, len(reply.result.Comments))
				for _, cmt := range reply.result.Comments {
					comments = append(comments, fmt.Sprintf("[%s] %s", reply.role, cmt))
				}
			}
		}

		if approved {
			p.finishIssue(issueID, protocol.IssueDone)
			p.eventf("issue %s done — all reviewers approved", issueID)
			return nil
		}
		if iter+1 >= p.maxIterations {
			p.finishIssue(issueID, protocol.IssueDoneWaived)
			p.eventf("issue %s closed at the iteration cap (%d) with %d outstanding comment(s)",
				issueID, p.maxIterations, len(comments))
			return nil
		}
		p.setCurrentIssueStatus(issueID, protocol.IssueInProgress)
		p.eventf("review rejected %s — looping back to the architect (iteration %d)", issueID, iter+1)
	}
}

func (p *pipeline) ensureBootstrapped(ctx context.Context) error {
	p.mu.Lock()
	done := p.bootstrapped
	p.mu.Unlock()
	if done {
		return nil
	}
	p.setPhase(phaseBootstrapping, "creating atespace and actors")
	if err := p.sub.bootstrap(ctx, func(msg string) { p.eventf("%s", msg) }); err != nil {
		return err
	}
	p.mu.Lock()
	p.bootstrapped = true
	p.mu.Unlock()
	return nil
}

// call wraps substrateClient.callAgent and records the agent's resident
// meta (calls handled, resumes survived) for the roster display.
func (p *pipeline) call(ctx context.Context, role string, req *protocol.WorkRequest) (*protocol.WorkResponse, error) {
	start := time.Now()
	resp, err := p.sub.callAgent(ctx, role, req)
	if err != nil {
		return nil, err
	}
	log.Printf("%s handled %q in %s (calls=%d resumes=%d)",
		role, req.Kind, time.Since(start).Round(time.Millisecond),
		resp.Agent.CallsHandled, resp.Agent.Resumes)
	p.mu.Lock()
	p.agents[role] = resp.Agent
	p.mu.Unlock()
	return resp, nil
}

// --- state accessors (all take p.mu) ---

func (p *pipeline) setPhase(phase, msg string) {
	p.mu.Lock()
	p.phase = phase
	p.mu.Unlock()
	p.eventf("%s", msg)
}

func (p *pipeline) eventf(format string, args ...any) {
	text := fmt.Sprintf(format, args...)
	log.Print(text)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, event{At: time.Now(), Text: text})
	if len(p.events) > maxEvents {
		p.events = p.events[len(p.events)-maxEvents:]
	}
}

func (p *pipeline) todoIssues() []protocol.Issue {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []protocol.Issue
	for _, is := range p.issues {
		if is.Status == protocol.IssueTodo {
			out = append(out, is)
		}
	}
	return out
}

func (p *pipeline) issueList() []protocol.Issue {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]protocol.Issue, len(p.issues))
	copy(out, p.issues)
	return out
}

func (p *pipeline) isTodo(id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, is := range p.issues {
		if is.ID == id && is.Status == protocol.IssueTodo {
			return true
		}
	}
	return false
}

func (p *pipeline) issue(id string) protocol.Issue {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, is := range p.issues {
		if is.ID == id {
			return is
		}
	}
	return protocol.Issue{ID: id}
}

func (p *pipeline) setCurrentIssue(id, status string) {
	p.mu.Lock()
	p.currentIssueID = id
	p.mu.Unlock()
	p.setCurrentIssueStatus(id, status)
}

func (p *pipeline) setCurrentIssueStatus(id, status string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range p.issues {
		if p.issues[i].ID == id {
			p.issues[i].Status = status
		}
	}
	if st := p.issueStates[id]; st != nil {
		st.Issue.Status = status
	}
}

func (p *pipeline) finishIssue(id, status string) {
	p.setCurrentIssueStatus(id, status)
	p.mu.Lock()
	p.currentIssueID = ""
	p.iteration = 0
	p.mu.Unlock()
}

func (p *pipeline) setIssueDesign(id, design string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st := p.issueStates[id]; st != nil {
		st.Design = design
	}
}

func (p *pipeline) setIssueFiles(id string, files []protocol.File, summary string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st := p.issueStates[id]; st != nil {
		st.Files = files
		st.Summary = summary
	}
}

func (p *pipeline) setIssueReview(id, role string, outcome reviewOutcome) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st := p.issueStates[id]; st != nil {
		st.Reviews[role] = outcome
	}
}

func (p *pipeline) issueFiles(id string) []protocol.File {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st := p.issueStates[id]; st != nil {
		return st.Files
	}
	return nil
}

// projectFiles returns the union of files from completed issues, later
// completions overwriting earlier paths — the accumulated project the
// architect and coder build on.
func (p *pipeline) projectFiles() []protocol.File {
	p.mu.Lock()
	defer p.mu.Unlock()
	byPath := map[string]string{}
	var order []string
	for _, is := range p.issues {
		if is.Status != protocol.IssueDone && is.Status != protocol.IssueDoneWaived {
			continue
		}
		st := p.issueStates[is.ID]
		if st == nil {
			continue
		}
		for _, f := range st.Files {
			if _, seen := byPath[f.Path]; !seen {
				order = append(order, f.Path)
			}
			byPath[f.Path] = f.Content
		}
	}
	out := make([]protocol.File, 0, len(order))
	for _, path := range order {
		out = append(out, protocol.File{Path: path, Content: byPath[path]})
	}
	return out
}

// writeOutDir dumps the accumulated project to disk when --out-dir is
// set, so the produced code can be built and run for real.
func (p *pipeline) writeOutDir() {
	if p.outDir == "" {
		return
	}
	files := p.projectFiles()
	for _, f := range files {
		path := filepath.Join(p.outDir, filepath.Clean("/"+f.Path))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			log.Printf("out-dir: %v", err)
			return
		}
		if err := os.WriteFile(path, []byte(f.Content), 0o644); err != nil {
			log.Printf("out-dir: %v", err)
			return
		}
	}
	p.eventf("wrote %d file(s) to %s", len(files), p.outDir)
}

// stateSnapshot is the /api/state payload.
type stateSnapshot struct {
	Phase          string                        `json:"phase"`
	Project        string                        `json:"project"`
	IssuesDoc      string                        `json:"issuesDoc"`
	Issues         []protocol.Issue              `json:"issues"`
	CurrentIssueID string                        `json:"currentIssueId"`
	Iteration      int                           `json:"iteration"`
	MaxIterations  int                           `json:"maxIterations"`
	Events         []event                       `json:"events"`
	Agents         map[string]protocol.AgentMeta `json:"agents"`
	Running        bool                          `json:"running"`
	StartedAt      time.Time                     `json:"startedAt"`
	FinishedAt     time.Time                     `json:"finishedAt"`
	Error          string                        `json:"error,omitempty"`
}

func (p *pipeline) snapshot() stateSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	issues := make([]protocol.Issue, len(p.issues))
	copy(issues, p.issues)
	events := make([]event, len(p.events))
	copy(events, p.events)
	agents := make(map[string]protocol.AgentMeta, len(p.agents))
	for k, v := range p.agents {
		agents[k] = v
	}
	return stateSnapshot{
		Phase:          p.phase,
		Project:        p.project,
		IssuesDoc:      p.issuesDoc,
		Issues:         issues,
		CurrentIssueID: p.currentIssueID,
		Iteration:      p.iteration,
		MaxIterations:  p.maxIterations,
		Events:         events,
		Agents:         agents,
		Running:        p.running,
		StartedAt:      p.startedAt,
		FinishedAt:     p.finishedAt,
		Error:          p.runErr,
	}
}

func (p *pipeline) issueSnapshot(id string) (*issueState, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	st, ok := p.issueStates[id]
	if !ok {
		return nil, false
	}
	cp := *st
	cp.Reviews = make(map[string]reviewOutcome, len(st.Reviews))
	for k, v := range st.Reviews {
		cp.Reviews[k] = v
	}
	cp.Files = append([]protocol.File(nil), st.Files...)
	return &cp, true
}
