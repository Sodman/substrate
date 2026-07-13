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
	"testing"
	"time"
)

func TestApplyActorStatusTracksLastRun(t *testing.T) {
	v := &actorView{ID: "coder-1"}
	base := time.Unix(1_700_000_000, 0)

	// Suspended → Resuming → Running → Suspending → Suspended, the
	// normal per-work-unit lifecycle. The run lasts 45s.
	applyActorStatus(v, "Suspended", base)
	applyActorStatus(v, "Resuming", base.Add(1*time.Second))
	if v.Resumes != 1 {
		t.Fatalf("resumes=%d after resuming, want 1", v.Resumes)
	}
	applyActorStatus(v, "Running", base.Add(2*time.Second))
	if v.LastRunMs != 0 {
		t.Fatalf("lastRunMs=%d while first run in flight, want 0", v.LastRunMs)
	}
	applyActorStatus(v, "Suspending", base.Add(47*time.Second)) // ran 45s
	if v.LastRunMs != 45_000 {
		t.Fatalf("lastRunMs=%d after run, want 45000", v.LastRunMs)
	}
	// Trailing Suspending → Suspended must not clobber the recorded run.
	applyActorStatus(v, "Suspended", base.Add(48*time.Second))
	if v.LastRunMs != 45_000 {
		t.Errorf("lastRunMs=%d after suspend, want 45000 (unchanged)", v.LastRunMs)
	}

	// A second, shorter run (10s) overwrites the previous duration.
	applyActorStatus(v, "Running", base.Add(60*time.Second))
	applyActorStatus(v, "Suspended", base.Add(70*time.Second))
	if v.LastRunMs != 10_000 {
		t.Errorf("lastRunMs=%d after second run, want 10000", v.LastRunMs)
	}
	if v.Resumes != 2 {
		t.Errorf("resumes=%d, want 2 (waking straight to Running counts)", v.Resumes)
	}
}

func TestApplyActorStatusFirstObservationRunning(t *testing.T) {
	// If the orchestrator starts polling while an actor is already
	// RUNNING, runStart is stamped so its first completed run is timed.
	v := &actorView{ID: "architect-1"}
	base := time.Unix(1_700_000_000, 0)
	applyActorStatus(v, "Running", base)
	if v.runStart != base {
		t.Fatalf("runStart not stamped on first-seen Running")
	}
	applyActorStatus(v, "Suspended", base.Add(30*time.Second))
	if v.LastRunMs != 30_000 {
		t.Errorf("lastRunMs=%d, want 30000", v.LastRunMs)
	}
}

func TestApplyActorStatusNoRunWithoutRunning(t *testing.T) {
	// Never-ran actor: no RUNNING observed → LastRunMs stays 0.
	v := &actorView{ID: "planner"}
	base := time.Unix(1_700_000_000, 0)
	applyActorStatus(v, "Suspended", base)
	applyActorStatus(v, "Suspended", base.Add(time.Second)) // no-op, unchanged
	applyActorStatus(v, "Resuming", base.Add(2*time.Second))
	if v.LastRunMs != 0 {
		t.Errorf("lastRunMs=%d without a completed run, want 0", v.LastRunMs)
	}
}
