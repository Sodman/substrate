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

// Agent roles. Role names double as actor IDs and ActorTemplate names,
// so they must be valid DNS-1123 labels.
const (
	RolePlanner              = "planner"
	RoleTriager              = "triager"
	RoleArchitect            = "architect"
	RoleCoder                = "coder"
	RoleReviewerQuality      = "reviewer-quality"
	RoleReviewerCompleteness = "reviewer-completeness"
	RoleReviewerSecurity     = "reviewer-security"
)

// Roles lists every agent role in pipeline order.
var Roles = []string{
	RolePlanner,
	RoleTriager,
	RoleArchitect,
	RoleCoder,
	RoleReviewerQuality,
	RoleReviewerCompleteness,
	RoleReviewerSecurity,
}

// Work kinds. Each role accepts exactly one kind.
const (
	KindPlan      = "plan"
	KindTriage    = "triage"
	KindDesign    = "design"
	KindImplement = "implement"
	KindReview    = "review"
)

// KindForRole returns the single work kind a role accepts, or "" for an
// unknown role.
func KindForRole(role string) string {
	switch role {
	case RolePlanner:
		return KindPlan
	case RoleTriager:
		return KindTriage
	case RoleArchitect:
		return KindDesign
	case RoleCoder:
		return KindImplement
	case RoleReviewerQuality, RoleReviewerCompleteness, RoleReviewerSecurity:
		return KindReview
	default:
		return ""
	}
}

// Issue statuses tracked by the orchestrator's issue board.
const (
	IssueTodo       = "todo"
	IssueInProgress = "in-progress"
	IssueInReview   = "review"
	IssueDone       = "done"
	// IssueDoneWaived marks an issue closed at the review-iteration cap
	// with reviewer comments outstanding, guaranteeing termination.
	IssueDoneWaived = "done-waived"
)

// Issue is one unit of work produced by the planner.
type Issue struct {
	ID          string `json:"id"`
	Title       string `json:"title"`
	Description string `json:"description"`
	Status      string `json:"status,omitempty"`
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

	// plan
	Project string `json:"project,omitempty"`

	// triage
	Issues []Issue `json:"issues,omitempty"`

	// design / implement / review
	Issue  *Issue `json:"issue,omitempty"`
	Design string `json:"design,omitempty"`

	// review (and implement revision passes)
	Files []File `json:"files,omitempty"`

	// Reviewer comments feeding a revision pass.
	Comments  []string `json:"comments,omitempty"`
	Iteration int      `json:"iteration"`
}

// PlanResult is the planner's output.
type PlanResult struct {
	Issues []Issue `json:"issues"`
	Doc    string  `json:"doc"`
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

// ImplementResult is the coder's output.
type ImplementResult struct {
	Files   []File `json:"files"`
	Summary string `json:"summary"`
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
	// requested its own suspension — i.e. checkpoints it survived.
	Resumes    int `json:"resumes"`
	HistoryLen int `json:"historyLen"`
}

// WorkResponse is the agent's reply. Exactly one result field matching
// the request kind is set on success.
type WorkResponse struct {
	Plan      *PlanResult      `json:"plan,omitempty"`
	Triage    *TriageResult    `json:"triage,omitempty"`
	Design    *DesignResult    `json:"design,omitempty"`
	Implement *ImplementResult `json:"implement,omitempty"`
	Review    *ReviewResult    `json:"review,omitempty"`
	Agent     AgentMeta        `json:"agent"`
	Error     string           `json:"error,omitempty"`
}
