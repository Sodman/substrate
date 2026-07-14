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
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
)

// Global pipeline phases surfaced to the dashboard. While lanes are
// active the global phase is "running"; each lane reports its own
// phase (design/implement/review) on its lane entry.
const (
	phaseIdle          = "idle"
	phaseBootstrapping = "bootstrapping"
	phasePlanning      = "planning"
	phaseRunning       = "running"
	phaseComplete      = "complete"
	phaseFailed        = "failed"
)

// Per-lane phases.
const (
	lanePhaseTriage    = "triage"
	lanePhaseDesign    = "design"
	lanePhaseImplement = "implement"
	lanePhaseTest      = "test"
	lanePhaseReview    = "review"
	lanePhaseIdle      = "idle"
)

const (
	maxEvents = 250
	// One initial pass plus up to two revision passes per issue; the
	// cap guarantees termination whatever the reviewers keep saying.
	defaultMaxIterations = 3
	// A failing issue is retried automatically this many times in
	// total before parking as failed for a manual retry. Deterministic
	// failures (output truncation) skip the automatic retries.
	maxIssueAttempts = 3
	// Lanes = issues in flight at once. Lane 0 is the top-priority
	// lane: its agent calls jump the permit queue over lower lanes.
	// Every run starts at one lane; the dashboard adds lanes up to
	// maxLanes live.
	defaultLanes = 1
	maxLanes     = 8
	// Fallback worker count for the permit pool when ListWorkers
	// fails at run start.
	defaultWorkerCount = 4
)

type event struct {
	At   time.Time `json:"at"`
	Text string    `json:"text"`
}

// issueState is the per-issue record: the moving artifacts plus the
// review trail, all rendered by the dashboard's artifact viewer.
type issueState struct {
	Issue   protocol.Issue  `json:"issue"`
	Design  string          `json:"design"`
	Files   []protocol.File `json:"files"`
	Summary string          `json:"summary"`
	// Deleted paths this issue removes from the project when it lands.
	Deleted   []string                 `json:"deleted,omitempty"`
	Test      *protocol.TestResult     `json:"test,omitempty"`
	Reviews   map[string]reviewOutcome `json:"reviews"`
	Iteration int                      `json:"iteration"`
	Lane      int                      `json:"lane"`
	// Error holds the failure that parked this issue, cleared on retry.
	Error string `json:"error,omitempty"`
}

type reviewOutcome struct {
	Approved  bool     `json:"approved"`
	Comments  []string `json:"comments"`
	Iteration int      `json:"iteration"`
}

// laneState is one concurrent worker-lane of the pipeline.
type laneState struct {
	Lane      int    `json:"lane"`
	IssueID   string `json:"issueId"`
	Phase     string `json:"phase"`
	Iteration int    `json:"iteration"`
	// Draining is set when the operator removed this lane; it finishes
	// its current issue then retires (actors stay suspended).
	Draining bool `json:"draining,omitempty"`
}

// laneCtl is the per-lane runtime control (drain flag) keyed by lane
// index while a goroutine is live for that lane.
type laneCtl struct {
	drain bool
}

// pipeline owns the run state machine. One run at a time; all state is
// behind mu so the dashboard can snapshot it whenever it polls.
type pipeline struct {
	sub           *substrateClient
	maxIterations int
	outDir        string
	// deploy is the continuous-deployment stage; nil when CD is
	// disabled (no kube access or --cd=false).
	deploy *deployManager
	// workerScaling is true when kube clients are available so the
	// dashboard can add/remove WorkerPool replicas.
	workerScaling bool

	// sem rations worker permits between lanes for the current run.
	sem *prioritySemaphore
	// triageMu serializes triage so two lanes never claim the same
	// issue.
	triageMu sync.Mutex

	// laneBody is the per-lane body (defaults to runLane). Tests
	// override it so the tracker can be exercised without substrate.
	laneBody func(ctx context.Context, lane int) error

	mu           sync.Mutex
	phase        string
	project      string
	issuesDoc    string
	issues       []protocol.Issue
	issueStates  map[string]*issueState
	lanes        []laneState
	events       []event
	agents       map[string]protocol.AgentMeta
	startedAt    time.Time
	finishedAt   time.Time
	runErr       string
	running      bool
	cancelRun    context.CancelFunc
	bootstrapped bool
	// runGen increments per run; the deploy worker drops results whose
	// generation is stale instead of applying a previous run's project.
	runGen int

	// Desired active lane count (≥1). Live lanes may temporarily
	// exceed this while draining.
	laneCount int
	// laneCtls tracks live lane goroutines; draining flags live here.
	laneCtls map[int]*laneCtl
	// laneCtx/laneStop are non-nil while a lane batch is live.
	laneCtx  context.Context
	laneStop context.CancelFunc
	laneLive int
	laneDone chan struct{}
	laneErr  error

	// Live worker pool observation (refreshed by the 1s poller).
	workerCount int
	idleWorkers int
}

func newPipeline(sub *substrateClient, maxIterations, initialLanes int, outDir string) *pipeline {
	if maxIterations <= 0 {
		maxIterations = defaultMaxIterations
	}
	if initialLanes <= 0 {
		initialLanes = defaultLanes
	}
	p := &pipeline{
		sub:           sub,
		maxIterations: maxIterations,
		laneCount:     initialLanes,
		outDir:        outDir,
		phase:         phaseIdle,
		issueStates:   make(map[string]*issueState),
		agents:        make(map[string]protocol.AgentMeta),
		laneCtls:      make(map[int]*laneCtl),
	}
	p.laneBody = p.runLane
	return p
}

// laneActor returns the actor ID serving role in a lane. The planner
// and triager are shared singletons; the per-issue roles get one actor
// per lane (same template, distinct actor) so lanes work concurrently
// and reviewers keep per-issue conversation memory.
func laneActor(role string, lane int) string {
	switch role {
	case protocol.RolePlanner, protocol.RoleTriager, protocol.RoleBuilder, protocol.RoleDeployer:
		return role
	default:
		return fmt.Sprintf("%s-%d", role, lane+1)
	}
}

// laneActorSet returns the five per-lane (actorID, templateName) pairs
// for one lane (architect, coder, tester, two reviewers).
func laneActorSet(lane int) [][2]string {
	var set [][2]string
	for _, role := range []string{
		protocol.RoleArchitect,
		protocol.RoleCoder,
		protocol.RoleTester,
		protocol.RoleReviewerQuality,
		protocol.RoleReviewerSecurity,
	} {
		set = append(set, [2]string{laneActor(role, lane), role})
	}
	return set
}

// actorSet returns every (actorID, templateName) this run needs.
func (p *pipeline) actorSet() [][2]string {
	p.mu.Lock()
	n := p.laneCount
	p.mu.Unlock()
	set := [][2]string{{protocol.RolePlanner, protocol.RolePlanner}, {protocol.RoleTriager, protocol.RoleTriager}}
	for lane := 0; lane < n; lane++ {
		set = append(set, laneActorSet(lane)...)
	}
	// The CD stage runs one coalesced deploy at a time, so its agents
	// are shared singletons like the planner and triager.
	set = append(set,
		[2]string{protocol.RoleBuilder, protocol.RoleBuilder},
		[2]string{protocol.RoleDeployer, protocol.RoleDeployer})
	return set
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
	p.lanes = make([]laneState, p.laneCount)
	for i := range p.lanes {
		p.lanes[i] = laneState{Lane: i, Phase: lanePhaseIdle}
	}
	p.events = nil
	p.runErr = ""
	p.startedAt = time.Now()
	p.finishedAt = time.Time{}
	p.runGen++
	if p.deploy != nil {
		go p.deploy.reset()
	}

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

// run drives plan → N concurrent lanes of (triage → design → implement
// → review-loop) until no todo issues remain.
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

	// Size the permit pool to the actual worker pool.
	capacity := defaultWorkerCount
	if workers, err := p.sub.listWorkers(ctx); err == nil && len(workers) > 0 {
		capacity = len(workers)
	}
	// Under mu: the deploy worker reads the pool concurrently.
	p.mu.Lock()
	p.sem = newPrioritySemaphore(capacity)
	lanes := p.laneCount
	p.mu.Unlock()
	p.eventf("permit pool sized to %d workers, %d parallel lanes", capacity, lanes)

	// PLANNING
	p.setPhase(phasePlanning, "planner → breaking the project into issues")
	resp, err := p.call(ctx, 0, protocol.RolePlanner, laneActor(protocol.RolePlanner, 0), &protocol.WorkRequest{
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
	normalizeIssueDeps(p.issues)
	for i := range p.issues {
		p.issues[i].Status = protocol.IssueTodo
		p.issueStates[p.issues[i].ID] = &issueState{
			Issue:   p.issues[i],
			Reviews: make(map[string]reviewOutcome),
			Lane:    -1,
		}
	}
	n := len(p.issues)
	blocked := 0
	for _, is := range p.issues {
		if len(is.BlockedBy) > 0 {
			blocked++
		}
	}
	lanes = p.laneCount
	p.mu.Unlock()
	if blocked > 0 {
		p.eventf("planner produced %d issues (%d with blockers)", n, blocked)
	} else {
		p.eventf("planner produced %d issues", n)
	}

	// Lane count may have grown during planning via the dashboard;
	// create any new per-lane actors before the batch starts.
	if err := p.ensureBootstrapped(ctx); err != nil {
		fail(err)
		return
	}
	p.mu.Lock()
	lanes = p.laneCount
	p.mu.Unlock()

	p.setPhase(phaseRunning, fmt.Sprintf("running %d lanes over %d issues", lanes, n))

	if err := p.runLanes(ctx); err != nil {
		fail(err)
		return
	}
	p.finishRun()
}

// runLanes runs the current laneCount lanes to completion. Only
// cancellation propagates as an error; issue-level failures are
// contained per issue. Uses a counter+channel tracker (not WaitGroup)
// so addLane can safely spawn additional lanes mid-batch.
func (p *pipeline) runLanes(ctx context.Context) error {
	lctx, cancelLanes := context.WithCancel(ctx)
	defer cancelLanes()

	p.mu.Lock()
	p.laneCtx = lctx
	p.laneStop = cancelLanes
	p.laneErr = nil
	done := make(chan struct{})
	p.laneDone = done
	p.laneLive = 0
	p.laneCtls = make(map[int]*laneCtl)
	p.lanes = make([]laneState, p.laneCount)
	for i := range p.lanes {
		p.lanes[i] = laneState{Lane: i, Phase: lanePhaseIdle}
	}
	for lane := 0; lane < p.laneCount; lane++ {
		p.spawnLaneLocked(lctx, lane)
	}
	// If laneCount was 0 (shouldn't happen), close done immediately.
	if p.laneLive == 0 {
		p.laneCtx = nil
		close(done)
	}
	p.mu.Unlock()

	<-done
	p.mu.Lock()
	err := p.laneErr
	p.mu.Unlock()
	return err
}

// spawnLaneLocked registers a lane goroutine and starts it. Caller
// holds p.mu. Spawning is gated on laneCtx so a late add cannot race
// past batch end.
func (p *pipeline) spawnLaneLocked(ctx context.Context, lane int) {
	if p.laneCtx == nil {
		return
	}
	p.laneCtls[lane] = &laneCtl{}
	p.laneLive++
	go func() {
		err := p.laneBody(ctx, lane)
		p.mu.Lock()
		delete(p.laneCtls, lane)
		if err != nil && p.laneErr == nil {
			p.laneErr = err
			if p.laneStop != nil {
				p.laneStop()
			}
		}
		p.trimLanesLocked()
		p.laneLive--
		if p.laneLive == 0 {
			p.laneCtx = nil
			if p.laneDone != nil {
				close(p.laneDone)
			}
		}
		p.mu.Unlock()
	}()
}

// trimLanesLocked shrinks p.lanes from the tail while len > laneCount
// and the tail has no running goroutine. Draining lanes stay visible
// until they exit. Caller holds p.mu.
func (p *pipeline) trimLanesLocked() {
	for len(p.lanes) > p.laneCount {
		tail := len(p.lanes) - 1
		if _, live := p.laneCtls[tail]; live {
			break
		}
		p.lanes = p.lanes[:tail]
	}
}

// addLane raises the desired lane count (or un-drains a retiring
// lane). When a lane batch is live, bootstraps actors and spawns the
// new lane asynchronously so the HTTP handler does not block on golden
// snapshot creation.
func (p *pipeline) addLane() error {
	p.mu.Lock()
	// Prefer un-draining the lowest draining lane ≥ laneCount (still
	// running). Restoring the nearest retired lane keeps the active
	// range dense after successive removes.
	undrain := -1
	for lane, ctl := range p.laneCtls {
		if lane >= p.laneCount && ctl.drain && (undrain < 0 || lane < undrain) {
			undrain = lane
		}
	}
	if undrain >= 0 {
		p.laneCtls[undrain].drain = false
		if undrain < len(p.lanes) {
			p.lanes[undrain].Draining = false
		}
		// Raise desired count so the un-drained lane is active again.
		if undrain+1 > p.laneCount {
			p.laneCount = undrain + 1
		}
		p.mu.Unlock()
		p.eventf("lane %d un-drained; continues working", undrain)
		return nil
	}
	if p.laneCount >= maxLanes {
		p.mu.Unlock()
		return fmt.Errorf("at the %d-lane maximum", maxLanes)
	}
	lane := p.laneCount
	p.laneCount++
	p.lanes = append(p.lanes, laneState{Lane: lane, Phase: lanePhaseIdle})
	running := p.laneCtx != nil
	p.mu.Unlock()

	p.eventf("adding lane %d", lane)
	if !running {
		// Idle/planning: only raise laneCount. ensureBootstrapped runs
		// again before the next runLanes / resume and creates the new
		// actors (CreateActor is idempotent for the rest).
		return nil
	}

	// Async: bootstrap can take minutes on a cold golden snapshot.
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), bootstrapTimeout)
		defer cancel()
		if err := p.sub.bootstrap(ctx, laneActorSet(lane), func(msg string) { p.eventf("%s", msg) }); err != nil {
			p.mu.Lock()
			// Roll back only if this lane is still the tail.
			if p.laneCount == lane+1 {
				p.laneCount--
				p.trimLanesLocked()
			}
			p.mu.Unlock()
			p.eventf("adding lane %d failed: %v", lane, err)
			return
		}
		p.mu.Lock()
		if p.laneCtx != nil && lane < p.laneCount && p.laneCtls[lane] == nil {
			// Ensure lanes slice covers this index (may have been
			// re-sized by resumeIfIdle / runLanes in the interim).
			for len(p.lanes) <= lane {
				p.lanes = append(p.lanes, laneState{Lane: len(p.lanes), Phase: lanePhaseIdle})
			}
			p.spawnLaneLocked(p.laneCtx, lane)
			p.mu.Unlock()
			p.eventf("lane %d online", lane)
			return
		}
		p.mu.Unlock()
	}()
	return nil
}

// removeLane lowers the desired lane count. A live highest lane is
// marked draining (finishes current issue); an idle slot is trimmed
// immediately. Removed lanes' actors stay suspended (no DeleteActor).
func (p *pipeline) removeLane() error {
	var msgs []string
	p.mu.Lock()
	if p.laneCount <= 1 {
		p.mu.Unlock()
		return fmt.Errorf("at the 1-lane minimum")
	}
	p.laneCount--
	// The lane just above the new count is the one retiring.
	lane := p.laneCount
	if ctl, ok := p.laneCtls[lane]; ok {
		ctl.drain = true
		if lane < len(p.lanes) {
			p.lanes[lane].Draining = true
		}
		msgs = append(msgs, fmt.Sprintf("lane %d draining; will retire after its current issue", lane))
	} else {
		p.trimLanesLocked()
		msgs = append(msgs, fmt.Sprintf("lane %d removed", lane))
	}
	p.mu.Unlock()
	for _, m := range msgs {
		p.eventf("%s", m)
	}
	return nil
}

// setWorkerPool records live worker counts and resizes the permit
// pool to match. Driven by the 1s poller so CD (unattended) tracks
// scale changes without a dashboard tab open.
func (p *pipeline) setWorkerPool(workers []workerView) {
	idle := 0
	for _, w := range workers {
		if w.AssignedActor == "" {
			idle++
		}
	}
	p.mu.Lock()
	p.workerCount = len(workers)
	p.idleWorkers = idle
	sem := p.sem
	p.mu.Unlock()
	if sem != nil && len(workers) > 0 {
		sem.resize(len(workers))
	}
}

// finishRun closes out a batch of lane work, calling out issues parked
// in the failed state.
func (p *pipeline) finishRun() {
	failed := 0
	p.mu.Lock()
	for _, is := range p.issues {
		if is.Status == protocol.IssueFailed {
			failed++
		}
	}
	p.mu.Unlock()
	if failed > 0 {
		p.setPhase(phaseComplete, fmt.Sprintf("run finished; %d issue(s) failed, retry them from the board", failed))
	} else {
		p.setPhase(phaseComplete, "all issues done; run complete")
	}
	p.writeOutDir()
}

// runLane repeatedly triages and works one issue until none remain.
// A failing issue is parked as failed (for an explicit retry from the
// board) and the lane moves on; only cancellation stops the lane.
// A drain flag (removeLane) retires the lane after its current issue.
func (p *pipeline) runLane(ctx context.Context, lane int) error {
	for {
		p.mu.Lock()
		draining := false
		if ctl := p.laneCtls[lane]; ctl != nil {
			draining = ctl.drain
		}
		p.mu.Unlock()
		if draining {
			p.setLane(lane, "", lanePhaseIdle, 0)
			p.eventf("[lane %d] drained; retired (actors stay suspended)", lane)
			return nil
		}

		issueID, err := p.nextIssue(ctx, lane)
		if err != nil {
			return err
		}
		if issueID == "" {
			p.setLane(lane, "", lanePhaseIdle, 0)
			p.eventf("[lane %d] no todo issues left; lane done", lane)
			return nil
		}
		var runErr error
		for attempt := 1; attempt <= maxIssueAttempts; attempt++ {
			runErr = p.runIssue(ctx, lane, issueID)
			if runErr == nil || errAborted(runErr) {
				break
			}
			// Truncation is deterministic, so retrying it verbatim just
			// burns budget; park it for the operator instead.
			if strings.Contains(runErr.Error(), "truncated at the max output token limit") {
				break
			}
			if attempt < maxIssueAttempts {
				p.eventf("[lane %d] issue %s attempt %d/%d failed: %v; retrying automatically",
					lane, issueID, attempt, maxIssueAttempts, runErr)
			}
		}
		if runErr != nil {
			if errAborted(runErr) {
				return runErr
			}
			p.failIssue(lane, issueID, runErr)
		}
	}
}

// failIssue parks an issue in the failed state with its error, freeing
// the lane for other work.
func (p *pipeline) failIssue(lane int, issueID string, err error) {
	p.mu.Lock()
	for i := range p.issues {
		if p.issues[i].ID == issueID {
			p.issues[i].Status = protocol.IssueFailed
		}
	}
	if st := p.issueStates[issueID]; st != nil {
		st.Issue.Status = protocol.IssueFailed
		st.Error = err.Error()
	}
	p.mu.Unlock()
	p.setLane(lane, "", lanePhaseIdle, 0)
	p.eventf("[lane %d] issue %s failed: %v; retry it from the board", lane, issueID, err)
}

// nextIssue serializes triage across lanes: under triageMu it asks the
// shared triager for the next claimable (unblocked) todo issue and
// claims it before another lane can. When every remaining todo is
// blocked on work still in flight, the lane waits rather than exiting
// so it can pick the dependent up once the blocker lands. Returns ""
// when nothing is left to do (and nothing will become claimable).
func (p *pipeline) nextIssue(ctx context.Context, lane int) (string, error) {
	for {
		p.triageMu.Lock()
		claimable := p.claimableIssues()
		if len(claimable) == 0 {
			wait := p.shouldWaitForBlockers()
			p.triageMu.Unlock()
			if !wait {
				return "", nil
			}
			// Idle while prerequisites finish; release triageMu so the
			// lane that owns a blocker can still claim its next issue.
			p.setLane(lane, "", lanePhaseIdle, 0)
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(time.Second):
			}
			continue
		}

		p.setLane(lane, "", lanePhaseTriage, 0)
		issueID := ""
		resp, err := p.call(ctx, lane, protocol.RoleTriager, laneActor(protocol.RoleTriager, lane), &protocol.WorkRequest{
			Kind:   protocol.KindTriage,
			Issues: p.issueList(),
		})
		switch {
		case err != nil && errAborted(err):
			p.triageMu.Unlock()
			return "", err
		case err != nil:
			// Triage is advisory, so degrade to picking the first
			// claimable issue rather than failing anything.
			p.eventf("[lane %d] triager failed (%v); using %s", lane, err, claimable[0].ID)
			issueID = claimable[0].ID
		case !p.isClaimable(resp.Triage.IssueID):
			// Blocked or non-todo pick; fall back to the first
			// claimable issue rather than starting work out of order.
			p.eventf("[lane %d] triager picked %q which is not claimable; using %s",
				lane, resp.Triage.IssueID, claimable[0].ID)
			issueID = claimable[0].ID
		default:
			issueID = resp.Triage.IssueID
			p.eventf("[lane %d] triager picked %s: %s", lane, issueID, resp.Triage.Rationale)
		}
		p.claimIssue(lane, issueID)
		p.triageMu.Unlock()
		return issueID, nil
	}
}

// retryIssue moves a failed issue back to todo and respawns lanes if
// the run has already wound down.
func (p *pipeline) retryIssue(id string) error {
	p.mu.Lock()
	st := p.issueStates[id]
	if st == nil || st.Issue.Status != protocol.IssueFailed {
		p.mu.Unlock()
		return fmt.Errorf("issue %q is not in the failed state", id)
	}
	st.Issue.Status = protocol.IssueTodo
	st.Error = ""
	st.Lane = -1
	for i := range p.issues {
		if p.issues[i].ID == id {
			p.issues[i].Status = protocol.IssueTodo
		}
	}
	p.mu.Unlock()
	p.eventf("issue %s queued for retry", id)
	p.resumeIfIdle()
	return nil
}

// addFeedback asks the shared planner to turn freeform feedback into
// one or more issues and adds them to the board. Async: the planner
// call runs in the background and the issues appear when drafted.
func (p *pipeline) addFeedback(feedback string) error {
	p.mu.Lock()
	if p.issues == nil {
		p.mu.Unlock()
		return fmt.Errorf("no run yet; start a run before sending feedback")
	}
	project := p.project
	p.mu.Unlock()

	p.eventf("planner → breaking feedback into issues: %q", truncate(feedback, 80))
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), agentCallBudget)
		defer cancel()
		resp, err := p.callWithPermit(ctx, 0, 1, protocol.RolePlanner, laneActor(protocol.RolePlanner, 0), &protocol.WorkRequest{
			Kind:     protocol.KindFeedback,
			Feedback: feedback,
			Project:  project,
			Issues:   p.issueList(),
		})
		if err != nil {
			p.eventf("feedback drafting failed: %v; try again", err)
			return
		}
		if resp.Feedback == nil || len(resp.Feedback.Issues) == 0 {
			p.eventf("feedback drafting returned no issues; try again")
			return
		}

		p.mu.Lock()
		// Deduplicate ids against the live board and within the batch.
		// Drop unknown / self / cyclic blockedBy after all are appended.
		added := make([]protocol.Issue, 0, len(resp.Feedback.Issues))
		for _, issue := range resp.Feedback.Issues {
			issue.Status = protocol.IssueTodo
			base := issue.ID
			for n := 2; ; n++ {
				if _, exists := p.issueStates[issue.ID]; !exists {
					break
				}
				issue.ID = fmt.Sprintf("%s-%d", base, n)
			}
			// Reserve the id for later issues in this same batch.
			p.issueStates[issue.ID] = &issueState{
				Issue:   issue,
				Reviews: make(map[string]reviewOutcome),
				Lane:    -1,
			}
			p.issues = append(p.issues, issue)
			added = append(added, issue)
		}
		normalizeIssueDeps(p.issues)
		// Keep issueStates copies in sync if normalizeIssueDeps rewrote
		// any blockedBy edges, and refresh the added slice for events.
		for i := range p.issues {
			if st := p.issueStates[p.issues[i].ID]; st != nil {
				st.Issue = p.issues[i]
			}
		}
		for i := range added {
			if st := p.issueStates[added[i].ID]; st != nil {
				added[i] = st.Issue
			}
		}
		p.mu.Unlock()

		for _, issue := range added {
			if len(issue.BlockedBy) > 0 {
				p.eventf("planner drafted %s: %s (blocked on %s)", issue.ID, issue.Title, strings.Join(issue.BlockedBy, ", "))
			} else {
				p.eventf("planner drafted %s: %s", issue.ID, issue.Title)
			}
		}
		if n := len(added); n > 1 {
			p.eventf("planner turned feedback into %d issues", n)
		}
		p.resumeIfIdle()
	}()
	return nil
}

// resumeIfIdle respawns the lanes over the existing board when no run
// is active; used after retries and late-added issues.
func (p *pipeline) resumeIfIdle() {
	p.mu.Lock()
	if p.running || p.issues == nil {
		p.mu.Unlock()
		return
	}
	p.running = true
	p.runErr = ""
	p.finishedAt = time.Time{}
	// Re-size from the current laneCount so idle-time add/remove takes
	// effect on resume.
	p.lanes = make([]laneState, p.laneCount)
	for i := range p.lanes {
		p.lanes[i] = laneState{Lane: i, Phase: lanePhaseIdle}
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.cancelRun = cancel
	p.mu.Unlock()

	p.setPhase(phaseRunning, "lanes resuming over the updated board")
	go func() {
		defer func() {
			p.mu.Lock()
			p.running = false
			p.finishedAt = time.Now()
			p.mu.Unlock()
		}()
		// Idle-time +lane adds only raised laneCount; ensure the new
		// lane's actors exist before spawning.
		if err := p.ensureBootstrapped(ctx); err != nil {
			p.mu.Lock()
			p.runErr = err.Error()
			p.mu.Unlock()
			p.setPhase(phaseFailed, "run failed: "+err.Error())
			return
		}
		if err := p.runLanes(ctx); err != nil {
			if errAborted(err) {
				p.setPhase(phaseIdle, "run cancelled")
				return
			}
			p.mu.Lock()
			p.runErr = err.Error()
			p.mu.Unlock()
			p.setPhase(phaseFailed, "run failed: "+err.Error())
			return
		}
		p.finishRun()
	}()
}

// runIssue drives design → implement → test → parallel review, looping
// on test failure or rejection up to the iteration cap. All agent
// calls hold worker permits from the priority semaphore, so lane 0
// always outranks lower lanes when the pool is contended.
func (p *pipeline) runIssue(ctx context.Context, lane int, issueID string) error {
	issue := p.issue(issueID)
	var comments []string

	architect := laneActor(protocol.RoleArchitect, lane)
	coder := laneActor(protocol.RoleCoder, lane)
	tester := laneActor(protocol.RoleTester, lane)
	reviewers := []string{
		laneActor(protocol.RoleReviewerQuality, lane),
		laneActor(protocol.RoleReviewerSecurity, lane),
	}
	reviewerRoles := []string{
		protocol.RoleReviewerQuality,
		protocol.RoleReviewerSecurity,
	}

	for iter := 0; ; iter++ {
		p.setLane(lane, issueID, lanePhaseDesign, iter)
		p.mu.Lock()
		if st := p.issueStates[issueID]; st != nil {
			st.Iteration = iter
		}
		p.mu.Unlock()

		// DESIGN
		doneIssues := p.doneIssues()
		p.eventf("[lane %d] %s → designing %s (iteration %d)", lane, architect, issueID, iter)
		resp, err := p.callWithPermit(ctx, lane, 1, protocol.RoleArchitect, architect, &protocol.WorkRequest{
			Kind:       protocol.KindDesign,
			Issue:      &issue,
			Files:      p.projectFiles(),
			DoneIssues: doneIssues,
			Comments:   comments,
			Iteration:  iter,
		})
		if err != nil {
			return err
		}
		design := resp.Design.Design
		p.setIssueDesign(issueID, design)

		// IMPLEMENT
		p.setLane(lane, issueID, lanePhaseImplement, iter)
		p.eventf("[lane %d] %s → implementing %s (iteration %d)", lane, coder, issueID, iter)
		prev := p.issueFiles(issueID)
		if len(prev) == 0 {
			prev = p.projectFiles()
		}
		resp, err = p.callWithPermit(ctx, lane, 1, protocol.RoleCoder, coder, &protocol.WorkRequest{
			Kind:       protocol.KindImplement,
			Issue:      &issue,
			Design:     design,
			Files:      prev,
			DoneIssues: doneIssues,
			Comments:   comments,
			Iteration:  iter,
		})
		if err != nil {
			return err
		}
		// The coder outputs only the files it created or changed
		// (plus paths to delete); merge over the previous iteration's
		// set so untouched files survive revision passes.
		files := mergeFiles(p.issueFiles(issueID), resp.Implement.Files)
		files = removeFiles(files, resp.Implement.Deleted)
		p.setIssueFiles(issueID, files, resp.Implement.Deleted, resp.Implement.Summary)
		p.eventf("[lane %d] coder produced %d file(s), deleted %d: %s",
			lane, len(resp.Implement.Files), len(resp.Implement.Deleted), resp.Implement.Summary)

		// TEST: the tester actor executes the merged project (the
		// accumulated done work plus this issue's files) inside its
		// own sandbox and reports real build/test results.
		p.setCurrentIssueStatus(issueID, protocol.IssueTesting)
		p.setLane(lane, issueID, lanePhaseTest, iter)
		p.eventf("[lane %d] %s → running checks on %s (iteration %d)", lane, tester, issueID, iter)
		p.sub.suspendActor(ctx, coder)
		tresp, err := p.callWithPermit(ctx, lane, 1, protocol.RoleTester, tester, &protocol.WorkRequest{
			Kind:      protocol.KindTest,
			Issue:     &issue,
			Files:     p.testFileSet(issueID),
			Iteration: iter,
		})
		if err != nil {
			return err
		}
		p.setIssueTest(issueID, tresp.Test)
		if !tresp.Test.Passed {
			p.eventf("[lane %d] tester ✗ %s (iteration %d): %s", lane, issueID, iter, tresp.Test.Summary)
			comments = []string{fmt.Sprintf("[tester] real execution failed — fix these before anything else:\n%s", tresp.Test.Output)}
			if iter+1 >= p.maxIterations {
				p.finishIssue(lane, issueID, protocol.IssueDoneWaived)
				p.eventf("[lane %d] issue %s closed at the iteration cap (%d) with failing checks", lane, issueID, p.maxIterations)
				return nil
			}
			p.setCurrentIssueStatus(issueID, protocol.IssueInProgress)
			p.eventf("[lane %d] checks failed for %s — looping back to the architect (iteration %d)", lane, issueID, iter+1)
			continue
		}
		p.eventf("[lane %d] tester ✓ %s: %s", lane, issueID, tresp.Test.Summary)

		// REVIEW: both reviewers resume concurrently. The permits are
		// taken atomically so two lanes can't deadlock on partial
		// sets; lane 0's fan-out outranks lower lanes.
		p.setCurrentIssueStatus(issueID, protocol.IssueInReview)
		p.setLane(lane, issueID, lanePhaseReview, iter)
		p.eventf("[lane %d] %d reviewers → reviewing %s in parallel (iteration %d)", lane, len(reviewers), issueID, iter)

		granted, err := p.sem.acquire(ctx, lane, len(reviewers), waitLabel{Lane: lane, Role: "reviewers", Actors: reviewers})
		if err != nil {
			return err
		}
		type reviewReply struct {
			actor  string
			result *protocol.ReviewResult
			err    error
		}
		// Reviewers see the full merged project (done work + this issue)
		// so quality review can catch regressions of prior features.
		reviewFiles := p.testFileSet(issueID)
		replies := make(chan reviewReply, len(reviewers))
		for i, r := range reviewers {
			r, role := r, reviewerRoles[i]
			go func() {
				resp, err := p.call(ctx, lane, role, r, &protocol.WorkRequest{
					Kind:       protocol.KindReview,
					Issue:      &issue,
					Design:     design,
					Files:      reviewFiles,
					DoneIssues: doneIssues,
					Iteration:  iter,
				})
				if err != nil {
					replies <- reviewReply{actor: r, err: err}
					return
				}
				replies <- reviewReply{actor: r, result: resp.Review}
			}()
		}

		comments = nil
		approved := true
		var reviewErr error
		for range reviewers {
			reply := <-replies
			if reply.err != nil {
				if reviewErr == nil {
					reviewErr = reply.err
				}
				continue
			}
			p.setIssueReview(issueID, reply.actor, reviewOutcome{
				Approved:  reply.result.Approved,
				Comments:  reply.result.Comments,
				Iteration: iter,
			})
			if reply.result.Approved {
				p.eventf("[lane %d] %s ✓ approved %s (iteration %d)", lane, reply.actor, issueID, iter)
			} else {
				approved = false
				p.eventf("[lane %d] %s ✗ requested changes on %s (iteration %d): %d comment(s)",
					lane, reply.actor, issueID, iter, len(reply.result.Comments))
				for _, cmt := range reply.result.Comments {
					comments = append(comments, fmt.Sprintf("[%s] %s", reply.actor, cmt))
				}
			}
		}
		p.sem.release(granted)
		if reviewErr != nil {
			return reviewErr
		}

		if approved {
			p.finishIssue(lane, issueID, protocol.IssueDone)
			p.eventf("[lane %d] issue %s done; all reviewers approved", lane, issueID)
			return nil
		}
		if iter+1 >= p.maxIterations {
			p.finishIssue(lane, issueID, protocol.IssueDoneWaived)
			p.eventf("[lane %d] issue %s closed at the iteration cap (%d) with %d outstanding comment(s)",
				lane, issueID, p.maxIterations, len(comments))
			return nil
		}
		p.setCurrentIssueStatus(issueID, protocol.IssueInProgress)
		p.eventf("[lane %d] review rejected %s; looping back to the architect (iteration %d)", lane, issueID, iter+1)
	}
}

// ensureBootstrapped creates the atespace and every actor in the
// current actorSet. Safe to call repeatedly: CreateActor treats
// AlreadyExists as success, so a later call after laneCount grows only
// creates the new lane's actors. Unit tests pass a nil substrate and
// skip control-plane work.
func (p *pipeline) ensureBootstrapped(ctx context.Context) error {
	if p.sub == nil {
		p.mu.Lock()
		p.bootstrapped = true
		p.mu.Unlock()
		return nil
	}
	p.mu.Lock()
	first := !p.bootstrapped
	p.mu.Unlock()
	if first {
		p.setPhase(phaseBootstrapping, "creating atespace and actors")
	}
	// Always sync the current set so idle/planning-time +lane clicks
	// (which only raise laneCount) still get actors before work starts.
	if err := p.sub.bootstrap(ctx, p.actorSet(), func(msg string) { p.eventf("%s", msg) }); err != nil {
		return err
	}
	p.mu.Lock()
	p.bootstrapped = true
	p.mu.Unlock()
	return nil
}

// runGeneration returns the current run's generation counter.
func (p *pipeline) runGeneration() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.runGen
}

// semaphore returns the current run's permit pool (nil before the
// first run).
func (p *pipeline) semaphore() *prioritySemaphore {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.sem
}

// projectPrompt returns the current run's project description.
func (p *pipeline) projectPrompt() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.project
}

// callWithPermit wraps call with a single worker permit at the lane's
// priority.
func (p *pipeline) callWithPermit(ctx context.Context, lane, permits int, role, actorID string, req *protocol.WorkRequest) (*protocol.WorkResponse, error) {
	granted, err := p.sem.acquire(ctx, lane, permits, waitLabel{Lane: lane, Role: role, Actors: []string{actorID}})
	if err != nil {
		return nil, err
	}
	defer p.sem.release(granted)
	return p.call(ctx, lane, role, actorID, req)
}

// call wraps substrateClient.callAgent and records the agent's resident
// meta (calls handled, resumes survived) for the roster display.
// Callers hold worker permits where contention matters; the shared
// planner/triager calls (serialized by design) go straight through.
func (p *pipeline) call(ctx context.Context, lane int, role, actorID string, req *protocol.WorkRequest) (*protocol.WorkResponse, error) {
	start := time.Now()
	resp, err := p.sub.callAgent(ctx, actorID, req)
	if err != nil {
		return nil, err
	}
	log.Printf("[lane %d] %s handled %q in %s (calls=%d resumes=%d)",
		lane, actorID, req.Kind, time.Since(start).Round(time.Millisecond),
		resp.Agent.CallsHandled, resp.Agent.Resumes)
	p.mu.Lock()
	p.agents[actorID] = resp.Agent
	p.mu.Unlock()
	_ = role
	return resp, nil
}

// --- state accessors (all take p.mu) ---

func (p *pipeline) setPhase(phase, msg string) {
	p.mu.Lock()
	p.phase = phase
	p.mu.Unlock()
	p.eventf("%s", msg)
}

func (p *pipeline) setLane(lane int, issueID, phase string, iteration int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if lane >= 0 && lane < len(p.lanes) {
		// Preserve Draining so the dashboard keeps showing it while
		// the lane finishes its current issue.
		draining := p.lanes[lane].Draining
		p.lanes[lane] = laneState{Lane: lane, IssueID: issueID, Phase: phase, Iteration: iteration, Draining: draining}
	}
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

// claimableIssues returns todo issues whose blockedBy prerequisites
// are all done (or done-waived). These are the only issues a lane may
// claim. Caller need not hold p.mu (this locks).
func (p *pipeline) claimableIssues() []protocol.Issue {
	p.mu.Lock()
	defer p.mu.Unlock()
	return claimableIssuesLocked(p.issues)
}

// shouldWaitForBlockers is true when no issue is claimable yet but at
// least one todo could become claimable once in-flight (or still-todo)
// prerequisites finish. Lanes wait instead of exiting in that case.
// Caller need not hold p.mu.
func (p *pipeline) shouldWaitForBlockers() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return shouldWaitForBlockersLocked(p.issues)
}

func (p *pipeline) issueList() []protocol.Issue {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]protocol.Issue, len(p.issues))
	copy(out, p.issues)
	return out
}

func (p *pipeline) isClaimable(id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, is := range claimableIssuesLocked(p.issues) {
		if is.ID == id {
			return true
		}
	}
	return false
}

// issueLanded reports whether status counts as a finished prerequisite
// for blockedBy edges.
func issueLanded(status string) bool {
	return status == protocol.IssueDone || status == protocol.IssueDoneWaived
}

// claimableIssuesLocked returns todos with every blockedBy prerequisite
// landed. Caller holds the issues slice (snapshot or under p.mu).
func claimableIssuesLocked(issues []protocol.Issue) []protocol.Issue {
	status := make(map[string]string, len(issues))
	for _, is := range issues {
		status[is.ID] = is.Status
	}
	var out []protocol.Issue
	for _, is := range issues {
		if is.Status != protocol.IssueTodo {
			continue
		}
		if issueBlocked(is, status) {
			continue
		}
		out = append(out, is)
	}
	return out
}

// issueBlocked is true when any blockedBy prerequisite is missing or
// has not landed yet.
func issueBlocked(is protocol.Issue, status map[string]string) bool {
	for _, b := range is.BlockedBy {
		st, ok := status[b]
		if !ok || !issueLanded(st) {
			return true
		}
	}
	return false
}

// shouldWaitForBlockersLocked is true when every todo is currently
// blocked but at least one blocker is still not in a terminal
// failed-or-landed state that would permanently strand dependents
// (i.e. some prerequisite is todo / in-progress / testing / review).
func shouldWaitForBlockersLocked(issues []protocol.Issue) bool {
	if len(claimableIssuesLocked(issues)) > 0 {
		return false
	}
	status := make(map[string]string, len(issues))
	for _, is := range issues {
		status[is.ID] = is.Status
	}
	for _, is := range issues {
		if is.Status != protocol.IssueTodo {
			continue
		}
		for _, b := range is.BlockedBy {
			st, ok := status[b]
			if !ok {
				continue
			}
			// Prerequisite still running or itself waiting → wait.
			if !issueLanded(st) && st != protocol.IssueFailed {
				return true
			}
		}
	}
	// Also wait when any issue is mid-pipeline (a blocker finishing
	// will re-check claimable on the next poll).
	for _, is := range issues {
		switch is.Status {
		case protocol.IssueInProgress, protocol.IssueTesting, protocol.IssueInReview:
			return true
		}
	}
	return false
}

// normalizeIssueDeps cleans blockedBy edges on a plan: drops unknown
// and self references, de-dupes, and clears edges involved in cycles
// so the board cannot deadlock parallel lanes.
func normalizeIssueDeps(issues []protocol.Issue) {
	ids := make(map[string]bool, len(issues))
	for _, is := range issues {
		ids[is.ID] = true
	}
	for i := range issues {
		seen := make(map[string]bool, len(issues[i].BlockedBy))
		var cleaned []string
		for _, b := range issues[i].BlockedBy {
			if b == "" || b == issues[i].ID || !ids[b] || seen[b] {
				continue
			}
			seen[b] = true
			cleaned = append(cleaned, b)
		}
		issues[i].BlockedBy = cleaned
	}
	breakIssueDepCycles(issues)
}

// breakIssueDepCycles clears blockedBy on every issue that participates
// in a dependency cycle (Kahn residual). Acyclic edges are preserved.
func breakIssueDepCycles(issues []protocol.Issue) {
	if len(issues) == 0 {
		return
	}
	idx := make(map[string]int, len(issues))
	for i, is := range issues {
		idx[is.ID] = i
	}
	// remaining[i] = still-unsatisfied prerequisites of issues[i].
	remaining := make([]map[string]bool, len(issues))
	for i, is := range issues {
		remaining[i] = make(map[string]bool, len(is.BlockedBy))
		for _, b := range is.BlockedBy {
			remaining[i][b] = true
		}
	}
	// dependents[id] = indices that list id in blockedBy.
	dependents := make([][]int, len(issues))
	for i, is := range issues {
		for _, b := range is.BlockedBy {
			if j, ok := idx[b]; ok {
				dependents[j] = append(dependents[j], i)
			}
		}
	}
	// Kahn: peel issues with no remaining prerequisites.
	queue := make([]int, 0, len(issues))
	for i := range issues {
		if len(remaining[i]) == 0 {
			queue = append(queue, i)
		}
	}
	resolved := make([]bool, len(issues))
	for len(queue) > 0 {
		i := queue[0]
		queue = queue[1:]
		if resolved[i] {
			continue
		}
		resolved[i] = true
		for _, j := range dependents[i] {
			if !remaining[j][issues[i].ID] {
				continue
			}
			delete(remaining[j], issues[i].ID)
			if len(remaining[j]) == 0 {
				queue = append(queue, j)
			}
		}
	}
	// Anything not resolved sits in a cycle; drop its edges.
	for i := range issues {
		if !resolved[i] {
			issues[i].BlockedBy = nil
		}
	}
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

// claimIssue marks an issue in-progress and pins it to a lane. Caller
// holds triageMu.
func (p *pipeline) claimIssue(lane int, id string) {
	p.mu.Lock()
	for i := range p.issues {
		if p.issues[i].ID == id {
			p.issues[i].Status = protocol.IssueInProgress
		}
	}
	if st := p.issueStates[id]; st != nil {
		st.Issue.Status = protocol.IssueInProgress
		st.Lane = lane
	}
	p.mu.Unlock()
}

func (p *pipeline) setCurrentIssueStatus(id, status string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var doneAt time.Time
	if status == protocol.IssueDone || status == protocol.IssueDoneWaived {
		doneAt = time.Now()
	}
	for i := range p.issues {
		if p.issues[i].ID == id {
			p.issues[i].Status = status
			if !doneAt.IsZero() {
				p.issues[i].DoneAt = doneAt
			}
		}
	}
	if st := p.issueStates[id]; st != nil {
		st.Issue.Status = status
		if !doneAt.IsZero() {
			st.Issue.DoneAt = doneAt
		}
	}
}

func (p *pipeline) finishIssue(lane int, id, status string) {
	p.setCurrentIssueStatus(id, status)
	p.setLane(lane, "", lanePhaseIdle, 0)
	// Every landed issue kicks the CD stage; kicks coalesce while a
	// build is in flight.
	if p.deploy != nil {
		p.deploy.request()
	}
}

func (p *pipeline) setIssueDesign(id, design string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st := p.issueStates[id]; st != nil {
		st.Design = design
	}
}

func (p *pipeline) setIssueFiles(id string, files []protocol.File, deleted []string, summary string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	st := p.issueStates[id]
	if st == nil {
		return
	}
	st.Files = files
	st.Summary = summary
	// Accumulate deletions across iterations, dropping any path a
	// later revision re-created.
	for _, d := range deleted {
		if !slices.Contains(st.Deleted, d) {
			st.Deleted = append(st.Deleted, d)
		}
	}
	st.Deleted = slices.DeleteFunc(st.Deleted, func(d string) bool {
		return slices.ContainsFunc(files, func(f protocol.File) bool { return f.Path == d })
	})
}

func (p *pipeline) setIssueTest(id string, result *protocol.TestResult) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st := p.issueStates[id]; st != nil {
		st.Test = result
	}
}

func (p *pipeline) issueDeleted(id string) []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st := p.issueStates[id]; st != nil {
		return slices.Clone(st.Deleted)
	}
	return nil
}

// testFileSet is what the tester executes: the accumulated project
// with this issue's files overlaid and its deletions applied.
func (p *pipeline) testFileSet(id string) []protocol.File {
	merged := mergeFiles(p.projectFiles(), p.issueFiles(id))
	return removeFiles(merged, p.issueDeleted(id))
}

func (p *pipeline) setIssueReview(id, actor string, outcome reviewOutcome) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st := p.issueStates[id]; st != nil {
		st.Reviews[actor] = outcome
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

// mergeFiles overlays updates onto base by path, preserving base order
// and appending new paths.
func mergeFiles(base, updates []protocol.File) []protocol.File {
	out := append([]protocol.File(nil), base...)
	index := make(map[string]int, len(out))
	for i, f := range out {
		index[f.Path] = i
	}
	for _, f := range updates {
		if i, ok := index[f.Path]; ok {
			out[i] = f
		} else {
			index[f.Path] = len(out)
			out = append(out, f)
		}
	}
	return out
}

// removeFiles drops the given paths from a file set.
func removeFiles(files []protocol.File, deleted []string) []protocol.File {
	if len(deleted) == 0 {
		return files
	}
	return slices.DeleteFunc(slices.Clone(files), func(f protocol.File) bool {
		return slices.Contains(deleted, f.Path)
	})
}

// doneIssues returns completed issues (done or done-waived) as permanent
// acceptance criteria for later design / implement / review steps.
// BlockedBy is omitted — it is irrelevant for regression context.
func (p *pipeline) doneIssues() []protocol.Issue {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []protocol.Issue
	for _, is := range p.issues {
		if is.Status != protocol.IssueDone && is.Status != protocol.IssueDoneWaived {
			continue
		}
		out = append(out, protocol.Issue{
			ID:          is.ID,
			Title:       is.Title,
			Description: is.Description,
			Status:      is.Status,
		})
	}
	return out
}

// projectFiles returns the union of files from completed issues in
// issue order — later completions overwrite earlier paths, and each
// issue's deletions remove them; the accumulated project the
// architects, coders, and tester build on.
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
		for _, d := range st.Deleted {
			delete(byPath, d)
		}
	}
	out := make([]protocol.File, 0, len(order))
	for _, path := range order {
		if content, ok := byPath[path]; ok {
			out = append(out, protocol.File{Path: path, Content: content})
		}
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
	Phase         string                        `json:"phase"`
	Project       string                        `json:"project"`
	IssuesDoc     string                        `json:"issuesDoc"`
	Issues        []protocol.Issue              `json:"issues"`
	Lanes         []laneState                   `json:"lanes"`
	IssueLanes    map[string]int                `json:"issueLanes"`
	IssueErrors   map[string]string             `json:"issueErrors"`
	MaxIterations int                           `json:"maxIterations"`
	Events        []event                       `json:"events"`
	Agents        map[string]protocol.AgentMeta `json:"agents"`
	Running       bool                          `json:"running"`
	StartedAt     time.Time                     `json:"startedAt"`
	FinishedAt    time.Time                     `json:"finishedAt"`
	Error         string                        `json:"error,omitempty"`
	// Run totals summed from the agents' resident cumulative counters.
	TokensIn  int `json:"tokensIn"`
	TokensOut int `json:"tokensOut"`
	// Deploy is the CD pane; nil when CD is disabled.
	Deploy *deployStatus `json:"deploy,omitempty"`
	// Live scale controls.
	LaneCount     int  `json:"laneCount"`
	MaxLanes      int  `json:"maxLanes"`
	WorkerCount   int  `json:"workerCount"`
	IdleWorkers   int  `json:"idleWorkers"`
	MaxWorkers    int  `json:"maxWorkers"`
	WorkerScaling bool `json:"workerScaling"`
	// Pending is the worker-permit queue: agent calls blocked waiting
	// for a free worker, in grant order. Non-empty only when the pool
	// is over-subscribed.
	Pending []pendingAcquire `json:"pending"`
}

func (p *pipeline) snapshot() stateSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	issues := make([]protocol.Issue, len(p.issues))
	copy(issues, p.issues)
	lanes := make([]laneState, len(p.lanes))
	copy(lanes, p.lanes)
	events := make([]event, len(p.events))
	copy(events, p.events)
	agents := make(map[string]protocol.AgentMeta, len(p.agents))
	tokensIn, tokensOut := 0, 0
	for k, v := range p.agents {
		agents[k] = v
		tokensIn += v.TokensIn
		tokensOut += v.TokensOut
	}
	issueLanes := make(map[string]int, len(p.issueStates))
	issueErrors := make(map[string]string)
	for id, st := range p.issueStates {
		issueLanes[id] = st.Lane
		if st.Error != "" {
			issueErrors[id] = st.Error
		}
	}
	var deploy *deployStatus
	if p.deploy != nil {
		st := p.deploy.status()
		deploy = &st
	}
	// Actors blocked on a worker permit (empty unless over-subscribed).
	// Safe to call under p.mu: the semaphore never locks back into the
	// pipeline, so the p.mu→sem.mu order can't deadlock.
	var pending []pendingAcquire
	if p.sem != nil {
		pending = p.sem.pending()
	}
	return stateSnapshot{
		Deploy:        deploy,
		Phase:         p.phase,
		Project:       p.project,
		IssuesDoc:     p.issuesDoc,
		Issues:        issues,
		Lanes:         lanes,
		IssueLanes:    issueLanes,
		IssueErrors:   issueErrors,
		MaxIterations: p.maxIterations,
		Events:        events,
		Agents:        agents,
		Running:       p.running,
		StartedAt:     p.startedAt,
		FinishedAt:    p.finishedAt,
		Error:         p.runErr,
		TokensIn:      tokensIn,
		TokensOut:     tokensOut,
		LaneCount:     p.laneCount,
		MaxLanes:      maxLanes,
		WorkerCount:   p.workerCount,
		IdleWorkers:   p.idleWorkers,
		MaxWorkers:    maxWorkers,
		WorkerScaling: p.workerScaling,
		Pending:       pending,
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

// parseLaneSuffix splits "coder-2" into ("coder", 2). Unsuffixed
// singleton actors (planner, triager) return lane 0.
func parseLaneSuffix(actorID string) (base string, lane int) {
	i := strings.LastIndex(actorID, "-")
	if i < 0 {
		return actorID, 0
	}
	n, err := strconv.Atoi(actorID[i+1:])
	if err != nil {
		return actorID, 0
	}
	return actorID[:i], n
}
