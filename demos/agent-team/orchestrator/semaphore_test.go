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
	"sync"
	"testing"
	"time"
)

func TestSemaphoreResizeGrowDispatches(t *testing.T) {
	s := newPrioritySemaphore(1)
	// Hold the single permit.
	g1, err := s.acquire(context.Background(), 0, 1, waitLabel{})
	if err != nil {
		t.Fatal(err)
	}

	var got int
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		n, err := s.acquire(context.Background(), 0, 1, waitLabel{})
		if err != nil {
			t.Errorf("queued acquire: %v", err)
			return
		}
		got = n
	}()

	// Give the waiter a moment to enqueue.
	time.Sleep(20 * time.Millisecond)
	s.resize(2)
	wg.Wait()
	if got != 1 {
		t.Errorf("granted %d, want 1", got)
	}
	s.release(g1)
	s.release(got)
}

func TestSemaphoreResizeShrinkDrains(t *testing.T) {
	s := newPrioritySemaphore(2)
	g1, err := s.acquire(context.Background(), 0, 1, waitLabel{})
	if err != nil {
		t.Fatal(err)
	}
	g2, err := s.acquire(context.Background(), 0, 1, waitLabel{})
	if err != nil {
		t.Fatal(err)
	}

	// Pool is full; shrink capacity so free goes negative relative to held permits.
	s.resize(1)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := s.acquire(ctx, 0, 1, waitLabel{}); err == nil {
		t.Fatal("acquire granted while pool is over-subscribed after shrink")
	}

	// Release both held permits; free becomes 1 (cap).
	s.release(g1)
	s.release(g2)

	n, err := s.acquire(context.Background(), 0, 1, waitLabel{})
	if err != nil {
		t.Fatalf("acquire after releases: %v", err)
	}
	if n != 1 {
		t.Errorf("granted %d, want 1", n)
	}
	s.release(n)
}

func TestSemaphoreResizeReclampsQueuedWaiter(t *testing.T) {
	s := newPrioritySemaphore(3)
	// Exhaust the pool.
	g, err := s.acquire(context.Background(), 0, 3, waitLabel{})
	if err != nil {
		t.Fatal(err)
	}

	var granted int
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		// Fan-out style multi-permit request.
		n, err := s.acquire(context.Background(), 0, 3, waitLabel{})
		if err != nil {
			t.Errorf("acquire: %v", err)
			return
		}
		granted = n
	}()

	time.Sleep(20 * time.Millisecond)
	// Shrink while the waiter is queued: n must re-clamp to 1.
	s.resize(1)
	s.release(g)
	wg.Wait()

	if granted != 1 {
		t.Errorf("granted %d after resize re-clamp, want 1 (regression: acquire must return w.n)", granted)
	}
	s.release(granted)
}

func TestSemaphorePendingReportsWaitersInGrantOrder(t *testing.T) {
	s := newPrioritySemaphore(2)
	// Hold both permits so everything else queues (and the 2-permit
	// reviewer fan-out below isn't clamped down to the pool size).
	g, err := s.acquire(context.Background(), 0, 2, waitLabel{})
	if err != nil {
		t.Fatal(err)
	}
	// Nothing is queued yet.
	if p := s.pending(); len(p) != 0 {
		t.Fatalf("pending=%d before contention, want 0", len(p))
	}

	// Queue a low-priority lane, then a high-priority one; the head of
	// the queue must be the higher-priority (lower value) waiter.
	var wg sync.WaitGroup
	for _, w := range []struct {
		priority int
		label    waitLabel
	}{
		{priority: 5, label: waitLabel{Lane: 5, Role: "coder", Actors: []string{"coder-6"}}},
		{priority: 0, label: waitLabel{Lane: 0, Role: "reviewers", Actors: []string{"reviewer-quality-1", "reviewer-security-1"}}},
	} {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			n, err := s.acquire(context.Background(), w.priority, len(w.label.Actors), w.label)
			if err == nil {
				s.release(n)
			}
		}()
	}

	// Let both waiters enqueue. The single held permit can satisfy
	// neither (lane 0 wants 2, lane 5 wants 1 but is behind lane 0), so
	// both stay queued and observable.
	deadline := time.Now().Add(time.Second)
	var pend []pendingAcquire
	for time.Now().Before(deadline) {
		pend = s.pending()
		if len(pend) == 2 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(pend) != 2 {
		t.Fatalf("pending=%d, want 2 queued acquires", len(pend))
	}
	// Head is the top-priority reviewer fan-out.
	if pend[0].Role != "reviewers" || pend[0].Lane != 0 || pend[0].Permits != 2 {
		t.Errorf("head = %+v, want reviewers/lane 0/2 permits", pend[0])
	}
	if len(pend[0].Actors) != 2 {
		t.Errorf("head actors = %v, want 2", pend[0].Actors)
	}
	if pend[1].Role != "coder" || pend[1].Lane != 5 {
		t.Errorf("tail = %+v, want coder/lane 5", pend[1])
	}

	// Releasing enough permits drains the queue.
	s.release(g)
	wg.Wait()
	if p := s.pending(); len(p) != 0 {
		t.Errorf("pending=%d after drain, want 0", len(p))
	}
}

func TestSemaphoreResizeIgnoresLessThanOne(t *testing.T) {
	s := newPrioritySemaphore(2)
	s.resize(0)
	s.resize(-3)
	// Capacity unchanged: can still acquire 2.
	g, err := s.acquire(context.Background(), 0, 2, waitLabel{})
	if err != nil {
		t.Fatalf("acquire after invalid resize: %v", err)
	}
	if g != 2 {
		t.Errorf("granted %d, want 2", g)
	}
	s.release(g)
}
