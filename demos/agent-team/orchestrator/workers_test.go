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
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
	k8sfake "k8s.io/client-go/kubernetes/fake"
)

const (
	testNS   = "agent-team-demo"
	testPool = "agent-team"
)

// stubDyn is a minimal dynamic.Interface that holds one WorkerPool's
// replicas. dynamic/fake is not vendored in this module.
type stubDyn struct {
	mu       sync.Mutex
	replicas int64
	patches  int
}

func (s *stubDyn) Resource(gvr schema.GroupVersionResource) dynamic.NamespaceableResourceInterface {
	return &stubNS{s: s}
}

type stubNS struct {
	s *stubDyn
}

func (n *stubNS) Namespace(string) dynamic.ResourceInterface { return n }
func (n *stubNS) Create(context.Context, *unstructured.Unstructured, metav1.CreateOptions, ...string) (*unstructured.Unstructured, error) {
	return nil, fmt.Errorf("not implemented")
}
func (n *stubNS) Update(context.Context, *unstructured.Unstructured, metav1.UpdateOptions, ...string) (*unstructured.Unstructured, error) {
	return nil, fmt.Errorf("not implemented")
}
func (n *stubNS) UpdateStatus(context.Context, *unstructured.Unstructured, metav1.UpdateOptions) (*unstructured.Unstructured, error) {
	return nil, fmt.Errorf("not implemented")
}
func (n *stubNS) Delete(context.Context, string, metav1.DeleteOptions, ...string) error {
	return fmt.Errorf("not implemented")
}
func (n *stubNS) DeleteCollection(context.Context, metav1.DeleteOptions, metav1.ListOptions) error {
	return fmt.Errorf("not implemented")
}
func (n *stubNS) Get(_ context.Context, name string, _ metav1.GetOptions, _ ...string) (*unstructured.Unstructured, error) {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ate.dev/v1alpha1",
		"kind":       "WorkerPool",
		"metadata":   map[string]any{"name": name, "namespace": testNS},
		"spec":       map[string]any{"replicas": n.s.replicas},
	}}, nil
}
func (n *stubNS) List(context.Context, metav1.ListOptions) (*unstructured.UnstructuredList, error) {
	return nil, fmt.Errorf("not implemented")
}
func (n *stubNS) Watch(context.Context, metav1.ListOptions) (watch.Interface, error) {
	return nil, fmt.Errorf("not implemented")
}
func (n *stubNS) Patch(_ context.Context, _ string, pt types.PatchType, data []byte, _ metav1.PatchOptions, _ ...string) (*unstructured.Unstructured, error) {
	n.s.mu.Lock()
	defer n.s.mu.Unlock()
	n.s.patches++
	if pt == types.MergePatchType {
		var body struct {
			Spec struct {
				Replicas *int64 `json:"replicas"`
			} `json:"spec"`
		}
		if err := json.Unmarshal(data, &body); err != nil {
			return nil, err
		}
		if body.Spec.Replicas != nil {
			n.s.replicas = *body.Spec.Replicas
		}
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "ate.dev/v1alpha1",
		"kind":       "WorkerPool",
		"metadata":   map[string]any{"name": testPool, "namespace": testNS},
		"spec":       map[string]any{"replicas": n.s.replicas},
	}}, nil
}
func (n *stubNS) Apply(context.Context, string, *unstructured.Unstructured, metav1.ApplyOptions, ...string) (*unstructured.Unstructured, error) {
	return nil, fmt.Errorf("not implemented")
}
func (n *stubNS) ApplyStatus(context.Context, string, *unstructured.Unstructured, metav1.ApplyOptions) (*unstructured.Unstructured, error) {
	return nil, fmt.Errorf("not implemented")
}

var _ dynamic.Interface = (*stubDyn)(nil)

func workerPod(name string, annotations map[string]string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   testNS,
			Labels:      map[string]string{workerPoolLabel: testPool},
			Annotations: annotations,
		},
	}
}

func newTestKube(replicas int64, pods ...runtime.Object) (*kubeClients, *stubDyn) {
	dyn := &stubDyn{replicas: replicas}
	return &kubeClients{
		clientset: k8sfake.NewClientset(pods...),
		dyn:       dyn,
	}, dyn
}

func TestWorkerScalerRemoveNoIdle(t *testing.T) {
	kube, dyn := newTestKube(3, workerPod("w-a", nil), workerPod("w-b", nil))
	p := newPipeline(nil, 1, 1, "")
	ws := newWorkerScaler(kube, func(ctx context.Context) ([]workerView, error) {
		return []workerView{
			{Pod: "w-a", AssignedActor: "architect-1"},
			{Pod: "w-b", AssignedActor: "coder-1"},
			{Pod: "w-c", AssignedActor: "tester-1"},
		}, nil
	}, p, testNS, testPool)

	_, err := ws.remove(context.Background())
	if err == nil || !strings.Contains(err.Error(), "no idle worker") {
		t.Fatalf("got %v, want no idle worker conflict", err)
	}
	if dyn.patches != 0 {
		t.Errorf("unexpected scale patches: %d", dyn.patches)
	}
}

func TestWorkerScalerRemoveAtMinimum(t *testing.T) {
	kube, _ := newTestKube(1)
	p := newPipeline(nil, 1, 1, "")
	ws := newWorkerScaler(kube, func(ctx context.Context) ([]workerView, error) {
		return []workerView{{Pod: "w-a", AssignedActor: ""}}, nil
	}, p, testNS, testPool)

	_, err := ws.remove(context.Background())
	if err == nil || !strings.Contains(err.Error(), "minimum") {
		t.Fatalf("got %v, want minimum conflict", err)
	}
}

func TestWorkerScalerRemoveHappyPath(t *testing.T) {
	// Victim is the last idle in sorted order (w-b). Sibling w-a has a
	// stale deletion-cost that must be cleared; w-c is busy.
	kube, dyn := newTestKube(3,
		workerPod("w-a", map[string]string{deletionCostAnno: "-1000"}),
		workerPod("w-b", nil),
		workerPod("w-c", nil),
	)
	p := newPipeline(nil, 1, 1, "")
	ws := newWorkerScaler(kube, func(ctx context.Context) ([]workerView, error) {
		return []workerView{
			{Pod: "w-a", AssignedActor: ""},
			{Pod: "w-b", AssignedActor: ""},
			{Pod: "w-c", AssignedActor: "coder-1"},
		}, nil
	}, p, testNS, testPool)

	n, err := ws.remove(context.Background())
	if err != nil {
		t.Fatalf("remove: %v", err)
	}
	if n != 2 {
		t.Errorf("replicas=%d, want 2", n)
	}

	podA, err := kube.clientset.CoreV1().Pods(testNS).Get(context.Background(), "w-a", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, has := podA.Annotations[deletionCostAnno]; has {
		t.Errorf("stale annotation not cleared on w-a: %v", podA.Annotations)
	}
	podB, err := kube.clientset.CoreV1().Pods(testNS).Get(context.Background(), "w-b", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if podB.Annotations[deletionCostAnno] != "-1000" {
		t.Errorf("victim annotation=%q, want -1000", podB.Annotations[deletionCostAnno])
	}

	if dyn.replicas != 2 {
		t.Errorf("spec.replicas=%d, want 2", dyn.replicas)
	}
	if dyn.patches != 1 {
		t.Errorf("scale patches=%d, want 1", dyn.patches)
	}
}

func TestWorkerScalerAddAtMax(t *testing.T) {
	kube, _ := newTestKube(int64(maxWorkers))
	p := newPipeline(nil, 1, 1, "")
	ws := newWorkerScaler(kube, nil, p, testNS, testPool)

	_, err := ws.add(context.Background())
	if err == nil || !strings.Contains(err.Error(), "maximum") {
		t.Fatalf("got %v, want maximum conflict", err)
	}
}

func TestWorkerScalerAddHappyPath(t *testing.T) {
	kube, dyn := newTestKube(4)
	p := newPipeline(nil, 1, 1, "")
	ws := newWorkerScaler(kube, nil, p, testNS, testPool)

	n, err := ws.add(context.Background())
	if err != nil {
		t.Fatalf("add: %v", err)
	}
	if n != 5 {
		t.Errorf("replicas=%d, want 5", n)
	}
	if dyn.replicas != 5 {
		t.Errorf("spec.replicas=%d, want 5", dyn.replicas)
	}
}
