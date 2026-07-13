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
	"slices"
	"testing"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
)

func TestNormalizeIssueDepsDropsUnknownAndSelf(t *testing.T) {
	issues := []protocol.Issue{
		{ID: "a", BlockedBy: []string{"a", "missing", "b", "b", ""}},
		{ID: "b"},
	}
	normalizeIssueDeps(issues)
	if got := issues[0].BlockedBy; !slices.Equal(got, []string{"b"}) {
		t.Fatalf("a.blockedBy = %v, want [b]", got)
	}
	if len(issues[1].BlockedBy) != 0 {
		t.Fatalf("b.blockedBy = %v, want empty", issues[1].BlockedBy)
	}
}

func TestNormalizeIssueDepsBreaksCycles(t *testing.T) {
	issues := []protocol.Issue{
		{ID: "a", BlockedBy: []string{"b"}},
		{ID: "b", BlockedBy: []string{"c"}},
		{ID: "c", BlockedBy: []string{"a"}},
		// Acyclic edge must survive.
		{ID: "d", BlockedBy: []string{"e"}},
		{ID: "e"},
	}
	normalizeIssueDeps(issues)
	for _, id := range []string{"a", "b", "c"} {
		i := indexOf(issues, id)
		if len(issues[i].BlockedBy) != 0 {
			t.Errorf("%s still has blockedBy %v after cycle break", id, issues[i].BlockedBy)
		}
	}
	if got := issues[indexOf(issues, "d")].BlockedBy; !slices.Equal(got, []string{"e"}) {
		t.Errorf("d.blockedBy = %v, want [e]", got)
	}
}

func TestClaimableIssuesRespectsBlockers(t *testing.T) {
	issues := []protocol.Issue{
		{ID: "base", Status: protocol.IssueTodo},
		{ID: "feat", Status: protocol.IssueTodo, BlockedBy: []string{"base"}},
		{ID: "other", Status: protocol.IssueTodo},
	}
	got := idsOf(claimableIssuesLocked(issues))
	if !slices.Equal(got, []string{"base", "other"}) {
		t.Fatalf("claimable = %v, want [base other]", got)
	}

	issues[0].Status = protocol.IssueInProgress
	got = idsOf(claimableIssuesLocked(issues))
	if !slices.Equal(got, []string{"other"}) {
		t.Fatalf("claimable while base in progress = %v, want [other]", got)
	}

	issues[0].Status = protocol.IssueDone
	got = idsOf(claimableIssuesLocked(issues))
	if !slices.Equal(got, []string{"feat", "other"}) {
		t.Fatalf("claimable after base done = %v, want [feat other]", got)
	}

	// done-waived also unblocks.
	issues[0].Status = protocol.IssueDoneWaived
	issues[2].Status = protocol.IssueDone
	got = idsOf(claimableIssuesLocked(issues))
	if !slices.Equal(got, []string{"feat"}) {
		t.Fatalf("claimable after waived = %v, want [feat]", got)
	}
}

func TestShouldWaitForBlockers(t *testing.T) {
	// Unblocked work available → do not wait.
	issues := []protocol.Issue{
		{ID: "a", Status: protocol.IssueTodo},
		{ID: "b", Status: protocol.IssueTodo, BlockedBy: []string{"a"}},
	}
	if shouldWaitForBlockersLocked(issues) {
		t.Fatal("should not wait when claimable todos exist")
	}

	// Only blocked work, blocker still in progress → wait.
	issues[0].Status = protocol.IssueInProgress
	if !shouldWaitForBlockersLocked(issues) {
		t.Fatal("should wait while blocker is in progress")
	}

	// Blocker failed and nothing in flight → do not spin forever.
	issues[0].Status = protocol.IssueFailed
	if shouldWaitForBlockersLocked(issues) {
		t.Fatal("should not wait when only failed blockers remain")
	}

	// All done → nothing to wait for.
	issues = []protocol.Issue{
		{ID: "a", Status: protocol.IssueDone},
		{ID: "b", Status: protocol.IssueDone, BlockedBy: []string{"a"}},
	}
	if shouldWaitForBlockersLocked(issues) {
		t.Fatal("should not wait when board is finished")
	}
}

func TestPipelineDoneIssues(t *testing.T) {
	p := newPipeline(nil, 1, 1, "")
	p.issues = []protocol.Issue{
		{ID: "a", Title: "Storage", Description: "persist todos", Status: protocol.IssueDone, BlockedBy: []string{"x"}},
		{ID: "b", Title: "UI", Description: "list view", Status: protocol.IssueDoneWaived},
		{ID: "c", Title: "WIP", Description: "in flight", Status: protocol.IssueInProgress},
		{ID: "d", Title: "Todo", Description: "not started", Status: protocol.IssueTodo},
	}
	got := p.doneIssues()
	if len(got) != 2 {
		t.Fatalf("doneIssues len = %d, want 2: %+v", len(got), got)
	}
	if got[0].ID != "a" || got[0].Title != "Storage" || got[0].Description != "persist todos" || got[0].Status != protocol.IssueDone {
		t.Errorf("first done issue = %+v", got[0])
	}
	if got[1].ID != "b" || got[1].Status != protocol.IssueDoneWaived {
		t.Errorf("second done issue = %+v", got[1])
	}
	// BlockedBy must not leak into regression context.
	if len(got[0].BlockedBy) != 0 {
		t.Errorf("BlockedBy should be stripped, got %v", got[0].BlockedBy)
	}
}

func TestPipelineClaimableIssues(t *testing.T) {
	p := newPipeline(nil, 1, 1, "")
	p.issues = []protocol.Issue{
		{ID: "base", Status: protocol.IssueTodo},
		{ID: "feat", Status: protocol.IssueTodo, BlockedBy: []string{"base"}},
	}
	if got := idsOf(p.claimableIssues()); !slices.Equal(got, []string{"base"}) {
		t.Fatalf("claimable = %v, want [base]", got)
	}
	if p.isClaimable("feat") {
		t.Fatal("feat must not be claimable while base is todo")
	}
	if !p.isClaimable("base") {
		t.Fatal("base must be claimable")
	}
	p.issues[0].Status = protocol.IssueDone
	if !p.isClaimable("feat") {
		t.Fatal("feat must be claimable after base is done")
	}
}

func idsOf(issues []protocol.Issue) []string {
	out := make([]string, len(issues))
	for i, is := range issues {
		out[i] = is.ID
	}
	return out
}

func indexOf(issues []protocol.Issue, id string) int {
	for i, is := range issues {
		if is.ID == id {
			return i
		}
	}
	return -1
}
