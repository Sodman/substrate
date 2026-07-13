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
	"sort"
	"sync"
)

// prioritySemaphore rations worker capacity between pipeline lanes.
// Substrate's scheduler has no priority or preemption (a resume takes
// any free worker), so the orchestrator gates its own agent calls
// instead: every call holds one permit per actor it activates, and
// permits are granted strictly in priority order. When the pool is
// contended, lane 0's next call always jumps the queue over lower
// lanes.
//
// acquire is all-or-nothing for multi-permit requests (the reviewer
// fan-out takes all 3 at once), so two lanes can never deadlock
// holding partial permit sets.
type prioritySemaphore struct {
	mu      sync.Mutex
	free    int
	cap     int
	seq     int64
	waiters []*semWaiter
}

type semWaiter struct {
	priority int
	n        int
	seq      int64
	granted  bool
	label    waitLabel
	ch       chan struct{}
}

// waitLabel names the actors a queued acquire will resume, so the
// dashboard can show which agents are awaiting a worker permit (i.e.
// blocked because the pool is over-subscribed). It carries no
// scheduling meaning — only the priority/n arguments do.
type waitLabel struct {
	Lane   int      // originating lane; -1 for shared/CD work
	Role   string   // "architect", "reviewers", "builder", …
	Actors []string // actor IDs this acquire will activate
}

// pendingAcquire is one queued (not-yet-granted) acquire, in the order
// it will be granted. Exposed in the /api/state snapshot.
type pendingAcquire struct {
	Lane    int      `json:"lane"` // -1 for shared/CD work
	Role    string   `json:"role"`
	Actors  []string `json:"actors"`
	Permits int      `json:"permits"`
}

func newPrioritySemaphore(capacity int) *prioritySemaphore {
	return &prioritySemaphore{free: capacity, cap: capacity}
}

// acquire blocks until n permits are granted or ctx is done. Requests
// larger than the pool are clamped so they can still be admitted.
// The returned grant count is the waiter's final n (which resize may
// have shrunk while queued). label names the actors this call will
// resume, purely so pending() can report them to the dashboard.
func (s *prioritySemaphore) acquire(ctx context.Context, priority, n int, label waitLabel) (granted int, err error) {
	s.mu.Lock()
	if n > s.cap {
		n = s.cap
	}
	w := &semWaiter{priority: priority, n: n, seq: s.seq, label: label, ch: make(chan struct{})}
	s.seq++
	s.waiters = append(s.waiters, w)
	// Stable order: priority first (lower value wins), arrival second.
	sort.SliceStable(s.waiters, func(i, j int) bool {
		if s.waiters[i].priority != s.waiters[j].priority {
			return s.waiters[i].priority < s.waiters[j].priority
		}
		return s.waiters[i].seq < s.waiters[j].seq
	})
	s.dispatch()
	s.mu.Unlock()

	select {
	case <-w.ch:
		// w.n may have been re-clamped by resize while queued.
		return w.n, nil
	case <-ctx.Done():
		s.mu.Lock()
		if w.granted {
			// The grant raced the cancellation: hand the permits back.
			s.free += w.n
			s.dispatch()
			s.mu.Unlock()
			return 0, ctx.Err()
		}
		for i, o := range s.waiters {
			if o == w {
				s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
				break
			}
		}
		s.mu.Unlock()
		return 0, ctx.Err()
	}
}

func (s *prioritySemaphore) release(n int) {
	s.mu.Lock()
	s.free += n
	s.dispatch()
	s.mu.Unlock()
}

// resize changes the pool capacity. free is adjusted by the delta so
// currently-held permits still account correctly; queued waiters are
// re-clamped to the new cap and dispatch runs. Ignores capacity < 1
// and no-ops when unchanged.
func (s *prioritySemaphore) resize(capacity int) {
	if capacity < 1 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if capacity == s.cap {
		return
	}
	s.free += capacity - s.cap
	s.cap = capacity
	for _, w := range s.waiters {
		if w.n > s.cap {
			w.n = s.cap
		}
	}
	s.dispatch()
}

// dispatch grants from the head of the queue only, strictly by
// priority. If the head needs more permits than are free, lower
// waiters wait behind it even if they would fit; that is what lets
// the top lane's fan-out preempt a stream of single-permit calls.
func (s *prioritySemaphore) dispatch() {
	for len(s.waiters) > 0 && s.waiters[0].n <= s.free {
		w := s.waiters[0]
		s.waiters = s.waiters[1:]
		s.free -= w.n
		w.granted = true
		close(w.ch)
	}
}

// pending returns the queued acquires — the actors currently awaiting a
// worker permit — in the order they will be granted (head first). The
// queue is only non-empty when the pool is over-subscribed; a call that
// finds free capacity is granted immediately and never appears here.
func (s *prioritySemaphore) pending() []pendingAcquire {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]pendingAcquire, 0, len(s.waiters))
	for _, w := range s.waiters {
		out = append(out, pendingAcquire{
			Lane:    w.label.Lane,
			Role:    w.label.Role,
			Actors:  append([]string(nil), w.label.Actors...),
			Permits: w.n,
		})
	}
	return out
}
