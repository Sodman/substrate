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

// Package protocol defines the HTTP request/response shapes exchanged
// between the agent-team orchestrator and the agent actors. Both sides
// live under demos/agent-team, so this stays an internal package.
package protocol

import "time"

// Agent roles. Role names double as actor IDs and ActorTemplate names,
// so they must be valid DNS-1123 labels.
const (
	RolePlanner   = "planner"
	RoleTriager   = "triager"
	RoleArchitect = "architect"
	RoleCoder     = "coder"
	// RoleTester is not an LLM: it executes the produced code
	// (build/vet/tests) inside its own sandbox and reports real
	// results.
	RoleTester           = "tester"
	RoleReviewerQuality  = "reviewer-quality"
	RoleReviewerSecurity = "reviewer-security"
	// RoleBuilder owns the project's build file: it writes the
	// Dockerfile (plus aux build files) for the merged project and
	// revises it when a container build fails.
	RoleBuilder = "builder"
	// RoleDeployer owns the Kubernetes manifests for the built image;
	// the orchestrator sanitizes and applies whatever it produces.
	RoleDeployer = "deployer"
)

// Roles lists every agent role in pipeline order.
var Roles = []string{
	RolePlanner,
	RoleTriager,
	RoleArchitect,
	RoleCoder,
	RoleTester,
	RoleReviewerQuality,
	RoleReviewerSecurity,
	RoleBuilder,
	RoleDeployer,
}

// Work kinds.
const (
	KindPlan = "plan"
	// KindFeedback turns freeform user (or system) feedback into one
	// or more well-scoped issues. Handled by the planner.
	KindFeedback  = "feedback"
	KindTriage    = "triage"
	KindDesign    = "design"
	KindImplement = "implement"
	KindTest      = "test"
	KindReview    = "review"
	KindBuild     = "build"
	KindDeploy    = "deploy"
)

// KindsForRole returns the work kinds a role accepts.
func KindsForRole(role string) []string {
	switch role {
	case RolePlanner:
		return []string{KindPlan, KindFeedback}
	case RoleTriager:
		return []string{KindTriage}
	case RoleArchitect:
		return []string{KindDesign}
	case RoleCoder:
		return []string{KindImplement}
	case RoleTester:
		return []string{KindTest}
	case RoleReviewerQuality, RoleReviewerSecurity:
		return []string{KindReview}
	case RoleBuilder:
		return []string{KindBuild}
	case RoleDeployer:
		return []string{KindDeploy}
	default:
		return nil
	}
}

// Issue statuses tracked by the orchestrator's issue board.
const (
	IssueTodo       = "todo"
	IssueInProgress = "in-progress"
	IssueTesting    = "testing"
	IssueInReview   = "review"
	IssueDone       = "done"
	// IssueDoneWaived marks an issue closed at the review-iteration cap
	// with reviewer comments outstanding, guaranteeing termination.
	IssueDoneWaived = "done-waived"
	// IssueFailed marks an issue whose pipeline step failed. The lane
	// moves on; the issue waits on the board for an explicit retry.
	IssueFailed = "failed"
)

// Issue is one unit of work produced by the planner.
type Issue struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Status      string `json:"status,omitempty"`
	// BlockedBy lists prerequisite issue IDs that must reach done (or
	// done-waived) before this issue may be claimed by a lane. Empty
	// means the issue is free to start. Set by the planner; the
	// orchestrator enforces it so parallel lanes cannot pick work out
	// of order.
	BlockedBy []string `json:"blockedBy,omitempty"`
	// DoneAt is set by the orchestrator when the issue lands (done or
	// done-waived). Used by the dashboard to badge deploy status; not
	// sent to agents.
	DoneAt time.Time `json:"doneAt,omitempty"`
}

// File is one produced code artifact.
type File struct {
	Path    string `json:"path"`
	Content string `json:"content"`
}

// WorkRequest is the envelope POSTed to an agent's /work endpoint.
// Which fields are set depends on Kind.
type WorkRequest struct {
	Kind string `json:"kind"`

	// plan / feedback
	Project string `json:"project,omitempty"`

	// feedback: freeform user (or system) text for the planner to
	// break into one or more issues.
	Feedback string `json:"feedback,omitempty"`

	// triage / feedback (existing board context)
	Issues []Issue `json:"issues,omitempty"`

	// design / implement / review
	Issue  *Issue `json:"issue,omitempty"`
	Design string `json:"design,omitempty"`

	// DoneIssues lists previously completed issues (done / done-waived)
	// whose behavior is permanent acceptance criteria. Sent on design,
	// implement, and review so the team preserves prior features and
	// self-corrects regressions without user feedback.
	DoneIssues []Issue `json:"doneIssues,omitempty"`

	// review (and implement revision passes)
	Files []File `json:"files,omitempty"`

	// Reviewer comments feeding a revision pass.
	Comments  []string `json:"comments,omitempty"`
	Iteration int      `json:"iteration"`

	// build repair passes: the Dockerfile that failed and the tail of
	// the failing build log.
	PrevDockerfile string `json:"prevDockerfile,omitempty"`
	BuildLog       string `json:"buildLog,omitempty"`

	// deploy
	Image      string   `json:"image,omitempty"`      // exact image reference to run
	Namespace  string   `json:"namespace,omitempty"`  // target namespace
	AppName    string   `json:"appName,omitempty"`    // name for the workload objects
	Dockerfile string   `json:"dockerfile,omitempty"` // the builder's Dockerfile (runtime contract)
	Paths      []string `json:"paths,omitempty"`      // project file listing, no contents

	// deploy repair passes: the manifests that failed and why.
	PrevManifests string `json:"prevManifests,omitempty"`
	DeployError   string `json:"deployError,omitempty"`
}

// PlanResult is the planner's output.
type PlanResult struct {
	Issues []Issue `json:"issues"`
	Doc    string  `json:"doc"`
}

// FeedbackResult is the planner's output for a feedback request:
// one or more issues to add to the board.
type FeedbackResult struct {
	Issues []Issue `json:"issues"`
}

// TriageResult is the triager's output.
type TriageResult struct {
	IssueID   string `json:"issueId"`
	Rationale string `json:"rationale"`
}

// DesignResult is the architect's output.
type DesignResult struct {
	Design string `json:"design"`
}

// ImplementResult is the coder's output. Files carries created and
// changed files; Deleted lists paths to remove from the project.
type ImplementResult struct {
	Files   []File   `json:"files"`
	Deleted []string `json:"deleted,omitempty"`
	Summary string   `json:"summary"`
}

// TestResult is the tester's output: real build/test execution inside
// the tester's sandbox.
type TestResult struct {
	Passed bool `json:"passed"`
	// Output is the (clipped) combined output of the failed checks.
	Output  string `json:"output"`
	Summary string `json:"summary"`
}

// BuildResult is the builder's output. Files must include one at path
// exactly "Dockerfile"; any other files (.dockerignore, build scripts)
// join the image build context only — they never enter the project.
type BuildResult struct {
	Files   []File `json:"files"`
	Summary string `json:"summary"`
}

// DeployResult is the deployer's output: multi-document Kubernetes
// YAML the orchestrator sanitizes and applies.
type DeployResult struct {
	Manifests string `json:"manifests"`
	Summary   string `json:"summary"`
}

// ReviewResult is a reviewer's output.
type ReviewResult struct {
	Approved bool     `json:"approved"`
	Comments []string `json:"comments"`
}

// AgentMeta reports resident-RAM state that proves conversation memory
// and counters survive suspend/resume checkpoints.
type AgentMeta struct {
	Role         string `json:"role"`
	ActorID      string `json:"actorId"`
	CallsHandled int    `json:"callsHandled"`
	// Resumes counts requests that arrived after this agent had
	// requested its own suspension, i.e. checkpoints it survived.
	Resumes    int `json:"resumes"`
	HistoryLen int `json:"historyLen"`
	// Cumulative LLM token usage — resident RAM counters that survive
	// checkpoints like everything else. Zero for the tester.
	TokensIn  int `json:"tokensIn"`
	TokensOut int `json:"tokensOut"`
	// Model is the provider/model string this agent is configured with
	// (e.g. "fireworks/accounts/fireworks/models/kimi-k2p6"). Empty
	// for the non-LLM tester.
	Model string `json:"model,omitempty"`
}

// WorkResponse is the agent's reply. Exactly one result field matching
// the request kind is set on success.
type WorkResponse struct {
	Plan      *PlanResult      `json:"plan,omitempty"`
	Feedback  *FeedbackResult  `json:"feedback,omitempty"`
	Triage    *TriageResult    `json:"triage,omitempty"`
	Design    *DesignResult    `json:"design,omitempty"`
	Implement *ImplementResult `json:"implement,omitempty"`
	Test      *TestResult      `json:"test,omitempty"`
	Review    *ReviewResult    `json:"review,omitempty"`
	Build     *BuildResult     `json:"build,omitempty"`
	Deploy    *DeployResult    `json:"deploy,omitempty"`
	Agent     AgentMeta        `json:"agent"`
	Error     string           `json:"error,omitempty"`
}
