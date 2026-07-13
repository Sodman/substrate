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
	"sync"
)

// workerScaler scales the demo WorkerPool via the Kubernetes API.
// Add always bumps replicas; remove only when an idle worker exists
// (and never below minWorkers). The mutex serializes concurrent
// dashboard clicks.
type workerScaler struct {
	kube        *kubeClients
	listWorkers func(ctx context.Context) ([]workerView, error)
	p           *pipeline
	namespace   string
	pool        string
	mu          sync.Mutex
}

func newWorkerScaler(kube *kubeClients, listWorkers func(ctx context.Context) ([]workerView, error), p *pipeline, namespace, pool string) *workerScaler {
	return &workerScaler{
		kube:        kube,
		listWorkers: listWorkers,
		p:           p,
		namespace:   namespace,
		pool:        pool,
	}
}

// add raises WorkerPool replicas by one (capped at maxWorkers).
func (ws *workerScaler) add(ctx context.Context) (int, error) {
	ws.mu.Lock()
	defer ws.mu.Unlock()

	replicas, err := ws.kube.getWorkerPoolReplicas(ctx, ws.namespace, ws.pool)
	if err != nil {
		return 0, err
	}
	if replicas >= maxWorkers {
		return replicas, fmt.Errorf("at the %d-worker maximum", maxWorkers)
	}
	next := replicas + 1
	if err := ws.kube.scaleWorkerPool(ctx, ws.namespace, ws.pool, next); err != nil {
		return replicas, err
	}
	ws.p.eventf("worker pool scaled to %d replicas", next)
	return next, nil
}

// remove lowers WorkerPool replicas by one, preferring a deterministic
// idle victim via the pod-deletion-cost annotation. Conflicts when at
// the minimum or when no idle worker is available.
func (ws *workerScaler) remove(ctx context.Context) (int, error) {
	ws.mu.Lock()
	defer ws.mu.Unlock()

	replicas, err := ws.kube.getWorkerPoolReplicas(ctx, ws.namespace, ws.pool)
	if err != nil {
		return 0, err
	}
	if replicas <= minWorkers {
		return replicas, fmt.Errorf("at the %d-worker minimum", minWorkers)
	}

	workers, err := ws.listWorkers(ctx)
	if err != nil {
		return replicas, fmt.Errorf("list workers: %w", err)
	}
	// listWorkers already sorts by pod name; pick the last idle so the
	// choice is deterministic across polls.
	victim := ""
	for i := len(workers) - 1; i >= 0; i-- {
		if workers[i].AssignedActor == "" {
			victim = workers[i].Pod
			break
		}
	}
	if victim == "" {
		return replicas, fmt.Errorf("no idle worker; wait for an agent to suspend")
	}

	if err := ws.kube.annotateDeletionCost(ctx, ws.namespace, ws.pool, victim); err != nil {
		return replicas, err
	}
	next := replicas - 1
	if err := ws.kube.scaleWorkerPool(ctx, ws.namespace, ws.pool, next); err != nil {
		return replicas, err
	}
	ws.p.eventf("worker pool scaled to %d replicas (removing idle %s)", next, victim)
	return next, nil
}
