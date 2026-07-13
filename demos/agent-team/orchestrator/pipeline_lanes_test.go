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
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// newTestPipeline builds a pipeline with a custom lane body and no
// substrate client (lane tracker unit tests only).
func newTestPipeline(lanes int, body func(ctx context.Context, lane int) error) *pipeline {
	p := newPipeline(nil, 1, lanes, "")
	if body != nil {
		p.laneBody = body
	}
	return p
}

func TestRunLanesWaitsForAll(t *testing.T) {
	var seen atomic.Int32
	var mu sync.Mutex
	ids := map[int]bool{}
	p := newTestPipeline(3, func(ctx context.Context, lane int) error {
		mu.Lock()
		ids[lane] = true
		mu.Unlock()
		seen.Add(1)
		time.Sleep(30 * time.Millisecond)
		return nil
	})
	if err := p.runLanes(context.Background()); err != nil {
		t.Fatalf("runLanes: %v", err)
	}
	if seen.Load() != 3 {
		t.Errorf("saw %d lanes, want 3", seen.Load())
	}
	for i := 0; i < 3; i++ {
		if !ids[i] {
			t.Errorf("lane %d never ran", i)
		}
	}
	p.mu.Lock()
	if p.laneCtx != nil {
		t.Error("laneCtx not cleared after batch end")
	}
	p.mu.Unlock()
}

func TestRunLanesPropagatesError(t *testing.T) {
	boom := errors.New("lane boom")
	p := newTestPipeline(2, func(ctx context.Context, lane int) error {
		if lane == 1 {
			return boom
		}
		// Sibling should observe cancel.
		<-ctx.Done()
		return ctx.Err()
	})
	err := p.runLanes(context.Background())
	if !errors.Is(err, boom) {
		t.Fatalf("got %v, want %v", err, boom)
	}
}

func TestRemoveLaneDrainsHighest(t *testing.T) {
	started := make(chan int, 2)
	release := make(chan struct{})
	p := newTestPipeline(2, nil)
	p.laneBody = func(ctx context.Context, lane int) error {
		started <- lane
		// Poll drain like runLane does.
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-release:
				return nil
			case <-time.After(5 * time.Millisecond):
				p.mu.Lock()
				draining := false
				if ctl := p.laneCtls[lane]; ctl != nil {
					draining = ctl.drain
				}
				p.mu.Unlock()
				if draining {
					return nil
				}
			}
		}
	}

	done := make(chan error, 1)
	go func() { done <- p.runLanes(context.Background()) }()

	// Wait for both lanes online.
	for i := 0; i < 2; i++ {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatal("lanes did not start")
		}
	}

	if err := p.removeLane(); err != nil {
		t.Fatalf("removeLane: %v", err)
	}
	p.mu.Lock()
	if p.laneCount != 1 {
		t.Errorf("laneCount=%d, want 1", p.laneCount)
	}
	ctl := p.laneCtls[1]
	if ctl == nil || !ctl.drain {
		t.Error("lane 1 not marked draining")
	}
	if len(p.lanes) < 2 || !p.lanes[1].Draining {
		t.Error("lanes[1].Draining not set")
	}
	p.mu.Unlock()

	// Release remaining work so the batch ends.
	close(release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runLanes: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runLanes did not finish")
	}
}

func TestRemoveLaneAtMinimum(t *testing.T) {
	p := newTestPipeline(1, nil)
	if err := p.removeLane(); err == nil {
		t.Fatal("expected 409-style error at 1-lane minimum")
	}
}

func TestRemoveWhileDrainingTargetsNext(t *testing.T) {
	// Three lanes; remove twice without waiting for drain exit.
	block := make(chan struct{})
	p := newTestPipeline(3, nil)
	p.laneBody = func(ctx context.Context, lane int) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-block:
			p.mu.Lock()
			d := p.laneCtls[lane] != nil && p.laneCtls[lane].drain
			p.mu.Unlock()
			if d {
				return nil
			}
			return nil
		}
	}
	go p.runLanes(context.Background())
	// Wait until all three are registered.
	deadline := time.Now().Add(2 * time.Second)
	for {
		p.mu.Lock()
		n := len(p.laneCtls)
		p.mu.Unlock()
		if n == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("lanes did not register")
		}
		time.Sleep(5 * time.Millisecond)
	}

	if err := p.removeLane(); err != nil {
		t.Fatal(err)
	}
	if err := p.removeLane(); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	if p.laneCount != 1 {
		t.Errorf("laneCount=%d, want 1", p.laneCount)
	}
	// Lanes 1 and 2 should both be draining (successive removes).
	for _, lane := range []int{1, 2} {
		ctl := p.laneCtls[lane]
		if ctl == nil || !ctl.drain {
			t.Errorf("lane %d not draining", lane)
		}
	}
	p.mu.Unlock()
	close(block)
}

func TestAddLaneUndrains(t *testing.T) {
	block := make(chan struct{})
	p := newTestPipeline(2, nil)
	p.laneBody = func(ctx context.Context, lane int) error {
		<-block
		return nil
	}
	go p.runLanes(context.Background())
	deadline := time.Now().Add(2 * time.Second)
	for {
		p.mu.Lock()
		n := len(p.laneCtls)
		p.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("lanes did not register")
		}
		time.Sleep(5 * time.Millisecond)
	}

	if err := p.removeLane(); err != nil {
		t.Fatal(err)
	}
	if err := p.addLane(); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	if p.laneCount != 2 {
		t.Errorf("laneCount=%d after un-drain, want 2", p.laneCount)
	}
	ctl := p.laneCtls[1]
	if ctl == nil {
		t.Fatal("lane 1 ctl missing")
	}
	if ctl.drain {
		t.Error("lane 1 still draining after un-drain")
	}
	if p.lanes[1].Draining {
		t.Error("lanes[1].Draining still set")
	}
	p.mu.Unlock()
	close(block)
}

func TestTrimLanesKeepsDrainingVisible(t *testing.T) {
	// Lane 0 exits once both are registered; lane 1 stays live while
	// draining so trim must keep it visible until it exits.
	hold1 := make(chan struct{})
	bothReady := make(chan struct{})
	p := newTestPipeline(2, nil)
	p.laneBody = func(ctx context.Context, lane int) error {
		// Wait until the test has observed both ctls (or cancel).
		select {
		case <-bothReady:
		case <-ctx.Done():
			return ctx.Err()
		}
		if lane == 0 {
			return nil
		}
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-hold1:
				return nil
			case <-time.After(5 * time.Millisecond):
				p.mu.Lock()
				d := p.laneCtls[lane] != nil && p.laneCtls[lane].drain
				p.mu.Unlock()
				if d {
					// Stay visible while draining until hold1 closes
					// (simulates finishing current issue).
					continue
				}
			}
		}
	}
	done := make(chan error, 1)
	go func() { done <- p.runLanes(context.Background()) }()

	// Wait for both registered, then let lane 0 exit and drain lane 1.
	deadline := time.Now().Add(2 * time.Second)
	for {
		p.mu.Lock()
		n := len(p.laneCtls)
		p.mu.Unlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("lanes did not register")
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(bothReady)
	if err := p.removeLane(); err != nil {
		t.Fatal(err)
	}
	// Lane 0 exits; trim must NOT drop lane 1 while it's still live.
	deadline = time.Now().Add(2 * time.Second)
	for {
		p.mu.Lock()
		_, live1 := p.laneCtls[1]
		nLanes := len(p.lanes)
		p.mu.Unlock()
		if live1 && nLanes >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected draining lane 1 still visible: live=%v len(lanes)=%d", live1, nLanes)
		}
		time.Sleep(5 * time.Millisecond)
	}
	p.mu.Lock()
	if len(p.lanes) < 2 {
		t.Errorf("lanes trimmed while draining: len=%d", len(p.lanes))
	}
	p.mu.Unlock()

	close(hold1)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("runLanes: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runLanes hung")
	}
	p.mu.Lock()
	if len(p.lanes) != 1 {
		t.Errorf("after drain exit len(lanes)=%d, want 1", len(p.lanes))
	}
	p.mu.Unlock()
}

func TestSpawnGuardWhenLaneCtxNil(t *testing.T) {
	p := newTestPipeline(1, func(ctx context.Context, lane int) error {
		return nil
	})
	// No live batch: spawn must be a no-op.
	p.mu.Lock()
	p.spawnLaneLocked(context.Background(), 0)
	if p.laneLive != 0 {
		t.Errorf("laneLive=%d, want 0 when laneCtx nil", p.laneLive)
	}
	if len(p.laneCtls) != 0 {
		t.Errorf("laneCtls=%v, want empty", p.laneCtls)
	}
	p.mu.Unlock()
}

func TestAddLaneAtMaximum(t *testing.T) {
	p := newTestPipeline(maxLanes, nil)
	if err := p.addLane(); err == nil {
		t.Fatal("expected error at maxLanes")
	}
}

func TestAddLaneWhileIdleRaisesCount(t *testing.T) {
	// nil substrate: add while idle only bumps laneCount (no bootstrap).
	p := newTestPipeline(1, nil)
	if err := p.addLane(); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	if p.laneCount != 2 {
		t.Errorf("laneCount=%d, want 2", p.laneCount)
	}
	p.mu.Unlock()
}

// ensureBootstrapped used to short-circuit after the first call, so a
// laneCount increase during planning never created architect-N actors
// and every non-lane-0 issue failed with atenet 404. It must stay safe
// to call again after laneCount grows (nil substrate: just mark ready).
func TestEnsureBootstrappedResyncsAfterLaneGrowth(t *testing.T) {
	p := newTestPipeline(1, nil)
	if err := p.ensureBootstrapped(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := p.addLane(); err != nil {
		t.Fatal(err)
	}
	// Second call must not no-op-skip on bootstrapped=true; with a real
	// substrate it would CreateActor the new lane's set. nil sub is a
	// no-op that still succeeds.
	if err := p.ensureBootstrapped(context.Background()); err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	bootstrapped, n := p.bootstrapped, p.laneCount
	p.mu.Unlock()
	if !bootstrapped || n != 2 {
		t.Errorf("bootstrapped=%v laneCount=%d, want true/2", bootstrapped, n)
	}
	// actorSet must include the new lane's roles.
	set := p.actorSet()
	want := map[string]bool{"architect-2": true, "coder-2": true, "tester-2": true}
	got := map[string]bool{}
	for _, pair := range set {
		got[pair[0]] = true
	}
	for id := range want {
		if !got[id] {
			t.Errorf("actorSet after +lane missing %s: %v", id, set)
		}
	}
}

func TestSetWorkerPoolResizesSem(t *testing.T) {
	p := newTestPipeline(1, nil)
	p.mu.Lock()
	p.sem = newPrioritySemaphore(2)
	p.mu.Unlock()

	workers := []workerView{
		{Pod: "a", AssignedActor: "x"},
		{Pod: "b", AssignedActor: ""},
		{Pod: "c", AssignedActor: ""},
	}
	p.setWorkerPool(workers)
	p.mu.Lock()
	if p.workerCount != 3 || p.idleWorkers != 2 {
		t.Errorf("counts worker=%d idle=%d, want 3/2", p.workerCount, p.idleWorkers)
	}
	p.mu.Unlock()

	// Capacity should now be 3: acquire 3 succeeds.
	g, err := p.sem.acquire(context.Background(), 0, 3, waitLabel{})
	if err != nil {
		t.Fatalf("acquire after resize: %v", err)
	}
	if g != 3 {
		t.Errorf("granted %d, want 3", g)
	}
	p.sem.release(g)
}

func TestLaneActorSet(t *testing.T) {
	set := laneActorSet(0)
	if len(set) != 5 {
		t.Fatalf("len=%d, want 5", len(set))
	}
	// architect-1, coder-1, …
	if set[0][0] != "architect-1" {
		t.Errorf("first actor %q, want architect-1", set[0][0])
	}
	set2 := laneActorSet(1)
	if set2[0][0] != "architect-2" {
		t.Errorf("lane 1 first actor %q, want architect-2", set2[0][0])
	}
}
