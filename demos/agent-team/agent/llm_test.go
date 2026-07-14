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
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
)

func TestSystemPromptPlannerEmphasizesSimplicityAndTests(t *testing.T) {
	plan := systemPrompt(protocol.RolePlanner, protocol.KindPlan)
	for _, want := range []string{
		"simplest path",
		"avoid complexity",
		"parallel",
		"blockedBy",
		"automated tests",
	} {
		if !strings.Contains(plan, want) {
			t.Errorf("plan prompt missing %q", want)
		}
	}
	fb := systemPrompt(protocol.RolePlanner, protocol.KindFeedback)
	for _, want := range []string{
		"simplest path",
		"regression",
		"automated test",
	} {
		if !strings.Contains(fb, want) {
			t.Errorf("feedback prompt missing %q", want)
		}
	}
}

func TestSystemPromptPreserveAndRegression(t *testing.T) {
	arch := systemPrompt(protocol.RoleArchitect, protocol.KindDesign)
	if !strings.Contains(arch, "permanent acceptance criteria") {
		t.Error("architect prompt should require preserving completed issues")
	}
	coder := systemPrompt(protocol.RoleCoder, protocol.KindImplement)
	if !strings.Contains(coder, "permanent acceptance criteria") {
		t.Error("coder prompt should require preserving completed issues")
	}
	if !strings.Contains(coder, "automated tests") {
		t.Error("coder prompt should prefer automated tests")
	}
	qual := systemPrompt(protocol.RoleReviewerQuality, protocol.KindReview)
	for _, want := range []string{"regressions", "permanent acceptance criteria", "REJECT"} {
		if !strings.Contains(qual, want) {
			t.Errorf("quality reviewer prompt missing %q", want)
		}
	}
	// Security stays security-only (no regression mandate).
	sec := systemPrompt(protocol.RoleReviewerSecurity, protocol.KindReview)
	if strings.Contains(sec, "regressions against previously completed") {
		t.Error("security reviewer must not own regression review")
	}
}

func TestBuildUserMessageIncludesDoneIssues(t *testing.T) {
	done := []protocol.Issue{
		{ID: "issue-1-storage", Title: "Storage", Description: "persist todos", Status: protocol.IssueDone},
	}
	issue := &protocol.Issue{ID: "issue-2-ui", Title: "UI", Description: "list view"}

	for _, kind := range []string{protocol.KindDesign, protocol.KindImplement, protocol.KindReview} {
		req := &protocol.WorkRequest{
			Kind:       kind,
			Issue:      issue,
			Design:     "design doc",
			DoneIssues: done,
			Files:      []protocol.File{{Path: "main.go", Content: "package main"}},
			Iteration:  0,
		}
		msg, err := buildUserMessage(req)
		if err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
		if !strings.Contains(msg, "Previously completed issues") {
			t.Errorf("%s message missing done-issues section", kind)
		}
		if !strings.Contains(msg, "issue-1-storage") {
			t.Errorf("%s message missing done issue id", kind)
		}
	}

	// No section when empty.
	msg, err := buildUserMessage(&protocol.WorkRequest{
		Kind:  protocol.KindDesign,
		Issue: issue,
	})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(msg, "Previously completed issues") {
		t.Error("empty DoneIssues should not add the section")
	}
}

func TestBuildUserMessageReviewShowsFullProject(t *testing.T) {
	msg, err := buildUserMessage(&protocol.WorkRequest{
		Kind:      protocol.KindReview,
		Issue:     &protocol.Issue{ID: "x", Title: "t", Description: "d"},
		Design:    "d",
		Files:     []protocol.File{{Path: "a.go", Content: "package a"}},
		Iteration: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(msg, "Full project files after this change") {
		t.Error("review message should describe full project files for regression checks")
	}
}

func TestPrefersAnthropic(t *testing.T) {
	for _, tc := range []struct {
		model string
		want  bool
	}{
		{"claude-opus-4-8", true},
		{"claude-sonnet-4-5", true},
		{"anthropic.claude-3", true},
		{"accounts/fireworks/models/kimi-k2p6", false},
		{"gpt-5.1", false},
		{"", false},
	} {
		if got := prefersAnthropic(tc.model); got != tc.want {
			t.Errorf("prefersAnthropic(%q) = %v, want %v", tc.model, got, tc.want)
		}
	}
}

func TestNewLLMClientFromEnvClaudeModelUsesAnthropic(t *testing.T) {
	t.Setenv("FIREWORKS_API_KEY", "fw-test")
	t.Setenv("ANTHROPIC_API_KEY", "sk-ant-test")
	t.Setenv("MODEL", "claude-opus-4-8")
	t.Setenv("MAX_TOKENS", "")

	client, err := newLLMClientFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if got := client.describe(); got != "anthropic/claude-opus-4-8" {
		t.Fatalf("describe = %q, want anthropic/claude-opus-4-8", got)
	}
}

func TestNewLLMClientFromEnvClaudeModelRequiresAnthropicKey(t *testing.T) {
	t.Setenv("FIREWORKS_API_KEY", "fw-test")
	t.Setenv("ANTHROPIC_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "")
	t.Setenv("MODEL", "claude-opus-4-8")

	_, err := newLLMClientFromEnv()
	if err == nil {
		t.Fatal("expected error when Claude MODEL has no Anthropic key")
	}
	if !strings.Contains(err.Error(), "ANTHROPIC_API_KEY") {
		t.Fatalf("error = %v, want mention of ANTHROPIC_API_KEY", err)
	}
}

// A hung attempt must trip its own deadline in ~attemptTimeout and let
// the loop retry, instead of consuming the caller's whole budget. This
// is the fix for the stall where one hung Fireworks call ate the full
// 290s workTimeout.
func TestRetryLLMHungAttemptTripsAndRetries(t *testing.T) {
	old := retryBackoffBase
	retryBackoffBase = time.Millisecond
	defer func() { retryBackoffBase = old }()

	// Parent budget far larger than attemptTimeout: if the per-attempt
	// deadline were NOT applied, attempt 1 would block on the parent for
	// the full budget and no retry would ever run.
	parent, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var attempts int
	text, _, err := retryLLM(parent, "test", 30*time.Millisecond,
		func(actx context.Context) (string, tokenUsage, bool, error) {
			attempts++
			if attempts == 1 {
				<-actx.Done() // simulate a stalled upstream
				return "", tokenUsage{}, true, actx.Err()
			}
			return "ok", tokenUsage{}, false, nil
		})
	if err != nil {
		t.Fatalf("retryLLM err = %v, want nil (should have retried)", err)
	}
	if text != "ok" {
		t.Fatalf("text = %q, want %q", text, "ok")
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2 (hang on 1, success on 2)", attempts)
	}
}

// Each attempt runs under a deadline derived from, and tighter than, the
// parent context — that is what bounds a single call.
func TestRetryLLMAppliesPerAttemptDeadline(t *testing.T) {
	parent, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	parentDL, _ := parent.Deadline()

	_, _, err := retryLLM(parent, "test", 60*time.Second,
		func(actx context.Context) (string, tokenUsage, bool, error) {
			dl, ok := actx.Deadline()
			if !ok {
				t.Fatal("attempt ctx has no deadline")
			}
			if !dl.Before(parentDL) {
				t.Fatalf("attempt deadline %v not tighter than parent %v", dl, parentDL)
			}
			if d := time.Until(dl); d > 61*time.Second {
				t.Fatalf("attempt deadline %v too far out, want ~60s", d)
			}
			return "ok", tokenUsage{}, false, nil
		})
	if err != nil {
		t.Fatal(err)
	}
}

// A parent-context cancellation stops the loop rather than burning
// further retries against a dead budget.
func TestRetryLLMStopsWhenParentDone(t *testing.T) {
	old := retryBackoffBase
	retryBackoffBase = time.Millisecond
	defer func() { retryBackoffBase = old }()

	parent, cancel := context.WithCancel(context.Background())
	var attempts int
	_, _, err := retryLLM(parent, "test", time.Second,
		func(actx context.Context) (string, tokenUsage, bool, error) {
			attempts++
			cancel() // caller hangs up mid-call
			return "", tokenUsage{}, true, errors.New("transient")
		})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1 (must not retry a dead budget)", attempts)
	}
}

func TestNewLLMClientFromEnvAttemptTimeout(t *testing.T) {
	t.Setenv("FIREWORKS_API_KEY", "")
	t.Setenv("OPENAI_API_KEY", "")
	t.Setenv("ANTHROPIC_API_KEY", "sk-ant-test")
	t.Setenv("MODEL", "claude-haiku-4-5")

	t.Run("default", func(t *testing.T) {
		t.Setenv("LLM_ATTEMPT_TIMEOUT_SECONDS", "")
		c, err := newLLMClientFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		if got := c.(*claudeClient).attemptTimeout; got != defaultAttemptTimeout {
			t.Fatalf("attemptTimeout = %v, want default %v", got, defaultAttemptTimeout)
		}
	})
	t.Run("override", func(t *testing.T) {
		t.Setenv("LLM_ATTEMPT_TIMEOUT_SECONDS", "60")
		c, err := newLLMClientFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		if got := c.(*claudeClient).attemptTimeout; got != 60*time.Second {
			t.Fatalf("attemptTimeout = %v, want 60s", got)
		}
	})
	t.Run("invalid", func(t *testing.T) {
		t.Setenv("LLM_ATTEMPT_TIMEOUT_SECONDS", "0")
		if _, err := newLLMClientFromEnv(); err == nil {
			t.Fatal("expected error for LLM_ATTEMPT_TIMEOUT_SECONDS=0")
		}
	})
}

func TestNewLLMClientFromEnvFireworksWhenNoClaudeModel(t *testing.T) {
	t.Setenv("FIREWORKS_API_KEY", "fw-test")
	t.Setenv("ANTHROPIC_API_KEY", "sk-ant-test")
	t.Setenv("MODEL", "accounts/fireworks/models/kimi-k2p6")

	client, err := newLLMClientFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if got := client.describe(); !strings.HasPrefix(got, "fireworks/") {
		t.Fatalf("describe = %q, want fireworks/…", got)
	}
}
