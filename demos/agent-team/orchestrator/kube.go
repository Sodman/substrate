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
	"fmt"
	"io"
	"strings"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/utils/ptr"
)

const (
	// cdLabel marks every object the CD stage creates or manages, so
	// cleanup and pod lookups are label-driven.
	cdLabelKey   = "app.kubernetes.io/managed-by"
	cdLabelValue = "agent-team-cd"
	// cdFieldManager owns server-side-applied fields.
	cdFieldManager = "agent-team-orchestrator"
	// cdBuildPrefix names build Jobs and their context ConfigMaps.
	cdBuildPrefix = "agent-team-build-"
	// cdProbePrefix names HTTP probe Jobs that verify a deployed app
	// answers on its Service.
	cdProbePrefix = "agent-team-probe-"

	// maxContextBytes keeps the gzipped build context safely under the
	// 1MiB ConfigMap limit.
	maxContextBytes = 900_000
	// maxLogTail is how much of a build or app log is kept for repair
	// prompts and the dashboard.
	maxLogTail = 4096

	buildTimeout   = 10 * time.Minute
	rolloutTimeout = 2 * time.Minute
	probeTimeout   = 2 * time.Minute

	// Worker pool scale bounds (dashboard +/-).
	maxWorkers = 16
	minWorkers = 1
	// workerPoolLabel is the label worker pods carry identifying their
	// WorkerPool (set by the WorkerPool controller).
	workerPoolLabel = "ate.dev/worker-pool"
	// deletionCostAnno steers ReplicaSet scale-down toward a specific
	// idle pod (standard Kubernetes controller annotation).
	deletionCostAnno = "controller.kubernetes.io/pod-deletion-cost"
)

// workerPoolGVR is the WorkerPool custom resource.
var workerPoolGVR = schema.GroupVersionResource{
	Group:    "ate.dev",
	Version:  "v1alpha1",
	Resource: "workerpools",
}

// cdGVRs is the full set of kinds the deployer may emit. The demo's
// vendor tree has no cached discovery client, and a fixed allowlist
// makes a RESTMapper unnecessary anyway.
var cdGVRs = map[string]schema.GroupVersionResource{
	"apps/v1/Deployment": {Group: "apps", Version: "v1", Resource: "deployments"},
	"v1/Service":         {Version: "v1", Resource: "services"},
	"v1/ConfigMap":       {Version: "v1", Resource: "configmaps"},
}

// Existing demo objects the deployer's manifests must never touch.
var cdReservedNames = map[string]bool{
	"agent-team-orchestrator": true,
	"agent-team-dashboard":    true,
}

// kubeClients wraps the Kubernetes API access the CD stage needs. The
// rest of the demo talks only to substrate (ateapi/atenet); everything
// k8s-native lives behind this type.
type kubeClients struct {
	clientset kubernetes.Interface
	dyn       dynamic.Interface
}

// getWorkerPoolReplicas returns spec.replicas of the named WorkerPool.
func (k *kubeClients) getWorkerPoolReplicas(ctx context.Context, ns, pool string) (int, error) {
	obj, err := k.dyn.Resource(workerPoolGVR).Namespace(ns).Get(ctx, pool, metav1.GetOptions{})
	if err != nil {
		return 0, fmt.Errorf("get workerpool %s/%s: %w", ns, pool, err)
	}
	replicas, found, err := unstructured.NestedInt64(obj.Object, "spec", "replicas")
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, fmt.Errorf("workerpool %s/%s has no spec.replicas", ns, pool)
	}
	return int(replicas), nil
}

// scaleWorkerPool patches spec.replicas on the WorkerPool CR.
func (k *kubeClients) scaleWorkerPool(ctx context.Context, ns, pool string, replicas int) error {
	patch := fmt.Sprintf(`{"spec":{"replicas":%d}}`, replicas)
	_, err := k.dyn.Resource(workerPoolGVR).Namespace(ns).Patch(ctx, pool, types.MergePatchType,
		[]byte(patch), metav1.PatchOptions{})
	if err != nil {
		return fmt.Errorf("scale workerpool %s/%s to %d: %w", ns, pool, replicas, err)
	}
	return nil
}

// annotateDeletionCost marks victimPod for preferential deletion on
// scale-down (−1000) and clears any stale deletion-cost annotation on
// sibling worker pods of the same pool.
func (k *kubeClients) annotateDeletionCost(ctx context.Context, ns, pool, victimPod string) error {
	pods, err := k.clientset.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{
		LabelSelector: labels.Set{workerPoolLabel: pool}.String(),
	})
	if err != nil {
		return fmt.Errorf("list worker pods: %w", err)
	}
	for _, pod := range pods.Items {
		want := ""
		if pod.Name == victimPod {
			want = "-1000"
		}
		cur := pod.Annotations[deletionCostAnno]
		if cur == want {
			continue
		}
		var patch []byte
		if want == "" {
			// Null clears the annotation.
			patch = []byte(fmt.Sprintf(`{"metadata":{"annotations":{%q:null}}}`, deletionCostAnno))
		} else {
			patch = []byte(fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, deletionCostAnno, want))
		}
		if _, err := k.clientset.CoreV1().Pods(ns).Patch(ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
			return fmt.Errorf("annotate pod %s: %w", pod.Name, err)
		}
	}
	return nil
}

// newKubeClients connects in-cluster when possible, falling back to
// the local kubeconfig for host-side runs against port-forwards.
func newKubeClients() (*kubeClients, error) {
	cfg, err := rest.InClusterConfig()
	if err != nil {
		cfg, err = clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
			clientcmd.NewDefaultClientConfigLoadingRules(), nil).ClientConfig()
		if err != nil {
			return nil, fmt.Errorf("no in-cluster config and no kubeconfig: %w", err)
		}
	}
	clientset, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, err
	}
	return &kubeClients{clientset: clientset, dyn: dyn}, nil
}

// runKanikoBuild ships the build context to the cluster as a ConfigMap
// and runs a kaniko Job over it, pushing the image to destination.
// Blocks until the Job succeeds or fails.
func (k *kubeClients) runKanikoBuild(ctx context.Context, namespace, name, kanikoImage, destination string, contextTgz []byte) error {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{cdLabelKey: cdLabelValue},
		},
		BinaryData: map[string][]byte{"context.tar.gz": contextTgz},
	}
	if _, err := k.clientset.CoreV1().ConfigMaps(namespace).Create(ctx, cm, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("create build context: %w", err)
	}

	job := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{cdLabelKey: cdLabelValue},
		},
		Spec: batchv1.JobSpec{
			// The builder's LLM repair loop is the retry policy; kaniko
			// rerunning an identical broken Dockerfile helps nobody.
			BackoffLimit:            ptr.To(int32(0)),
			ActiveDeadlineSeconds:   ptr.To(int64(buildTimeout / time.Second)),
			TTLSecondsAfterFinished: ptr.To(int32(1800)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{cdLabelKey: cdLabelValue},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:  "kaniko",
						Image: kanikoImage,
						Args: []string{
							"--dockerfile=Dockerfile",
							"--context=tar:///context/context.tar.gz",
							"--destination=" + destination,
							// The kind registry speaks plain HTTP.
							"--insecure",
							"--insecure-pull",
							// kind mounts these into every container;
							// kaniko's between-stage filesystem wipe
							// hits "device or resource busy" on them.
							// Harmless elsewhere.
							"--ignore-path=/product_uuid",
							"--ignore-path=/product_name",
						},
						VolumeMounts: []corev1.VolumeMount{{Name: "context", MountPath: "/context"}},
					}},
					Volumes: []corev1.Volume{{
						Name: "context",
						VolumeSource: corev1.VolumeSource{
							ConfigMap: &corev1.ConfigMapVolumeSource{
								LocalObjectReference: corev1.LocalObjectReference{Name: name},
							},
						},
					}},
				},
			},
		},
	}
	if _, err := k.clientset.BatchV1().Jobs(namespace).Create(ctx, job, metav1.CreateOptions{}); err != nil {
		return fmt.Errorf("create build job: %w", err)
	}
	return k.waitJob(ctx, namespace, name, buildTimeout)
}

// probeJobSpec builds a short-lived Job that curls url until it gets a
// successful HTTP response (2xx or 3xx) or the deadline. 4xx/5xx count
// as failure: a live nginx returning 403 is not a working app.
// Pure and unit-testable.
func probeJobSpec(namespace, name, image, url string) *batchv1.Job {
	// Retry loop: ~20 attempts × (curl 5s + sleep 3s) fits inside the
	// 120s ActiveDeadlineSeconds with headroom.
	script := fmt.Sprintf(`for i in $(seq 1 20); do
  code=$(curl -s -o /dev/null -w "%%{http_code}" --max-time 5 %q || true)
  if [ -n "$code" ] && [ "$code" != "000" ] && [ "$code" -ge 200 ] && [ "$code" -lt 400 ]; then
    echo "probe ok: HTTP $code"
    exit 0
  fi
  echo "attempt $i: HTTP ${code:-000}"
  sleep 3
done
echo "probe failed after retries (need HTTP 2xx/3xx from the app)"
exit 1`, url)
	return &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels:    map[string]string{cdLabelKey: cdLabelValue},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            ptr.To(int32(0)),
			ActiveDeadlineSeconds:   ptr.To(int64(probeTimeout / time.Second)),
			TTLSecondsAfterFinished: ptr.To(int32(1800)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{cdLabelKey: cdLabelValue},
				},
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:    "probe",
						Image:   image,
						Command: []string{"sh", "-c"},
						Args:    []string{script},
					}},
				},
			},
		},
	}
}

// probeFailure distinguishes a Job that ran and failed (app unreachable)
// from infra errors creating/watching the Job.
type probeFailure struct {
	JobFailed bool
	Detail    string
}

func (e *probeFailure) Error() string { return e.Detail }

// probeHTTP creates a curl probe Job against url and waits for it.
func (k *kubeClients) probeHTTP(ctx context.Context, namespace, name, image, url string) error {
	job := probeJobSpec(namespace, name, image, url)
	if _, err := k.clientset.BatchV1().Jobs(namespace).Create(ctx, job, metav1.CreateOptions{}); err != nil {
		return &probeFailure{Detail: fmt.Sprintf("create probe job: %v", err)}
	}
	if err := k.waitJob(ctx, namespace, name, probeTimeout); err != nil {
		return &probeFailure{JobFailed: true, Detail: err.Error()}
	}
	return nil
}

// waitJob polls a Job until it reports Complete or Failed.
func (k *kubeClients) waitJob(ctx context.Context, namespace, name string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout + time.Minute)
	for {
		job, err := k.clientset.BatchV1().Jobs(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return fmt.Errorf("watch job: %w", err)
		}
		for _, c := range job.Status.Conditions {
			if c.Status != corev1.ConditionTrue {
				continue
			}
			switch c.Type {
			case batchv1.JobComplete:
				return nil
			case batchv1.JobFailed, batchv1.JobFailureTarget:
				return fmt.Errorf("job failed: %s", c.Message)
			}
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("job %s timed out after %s", name, timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// buildLogTail fetches the tail of the build Job's pod log — the raw
// material for the builder's repair prompt.
func (k *kubeClients) buildLogTail(ctx context.Context, namespace, jobName string) string {
	pods, err := k.clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + jobName,
	})
	if err != nil || len(pods.Items) == 0 {
		return ""
	}
	// The freshest pod has the log that matters.
	pod := pods.Items[len(pods.Items)-1]
	return k.podLogTail(ctx, namespace, pod.Name, "")
}

func (k *kubeClients) podLogTail(ctx context.Context, namespace, podName, container string) string {
	req := k.clientset.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{Container: container})
	rc, err := req.Stream(ctx)
	if err != nil {
		return ""
	}
	defer rc.Close()
	data, err := io.ReadAll(io.LimitReader(rc, 1<<20))
	if err != nil && len(data) == 0 {
		return ""
	}
	return tailString(string(data), maxLogTail)
}

// applyManifests server-side-applies sanitized objects; SSA is
// create-or-update in one verb with clean field ownership.
func (k *kubeClients) applyManifests(ctx context.Context, namespace string, objs []*unstructured.Unstructured) error {
	for _, obj := range objs {
		gvr, ok := cdGVRs[obj.GetAPIVersion()+"/"+obj.GetKind()]
		if !ok {
			return fmt.Errorf("unsupported kind %s/%s", obj.GetAPIVersion(), obj.GetKind())
		}
		data, err := obj.MarshalJSON()
		if err != nil {
			return err
		}
		if _, err := k.dyn.Resource(gvr).Namespace(namespace).Patch(ctx, obj.GetName(), types.ApplyPatchType, data,
			metav1.PatchOptions{FieldManager: cdFieldManager, Force: ptr.To(true)}); err != nil {
			return fmt.Errorf("apply %s %q: %w", obj.GetKind(), obj.GetName(), err)
		}
	}
	return nil
}

// rolloutFailure describes why a Deployment failed to come up.
// CodeFailure means the app itself crashes — a problem no manifest
// revision can fix, only new project code.
type rolloutFailure struct {
	CodeFailure bool
	Detail      string
	AppLog      string
}

func (e *rolloutFailure) Error() string { return e.Detail }

// waitRollout polls a Deployment until it is available, classifying
// failures into manifest-shaped (deployer repairs) and code-shaped
// (fix-it issue for the team).
func (k *kubeClients) waitRollout(ctx context.Context, namespace, name string) error {
	deadline := time.Now().Add(rolloutTimeout)
	var lastPodDetail string
	var lastPodLog string
	for {
		dep, err := k.clientset.AppsV1().Deployments(namespace).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return &rolloutFailure{Detail: fmt.Sprintf("get deployment %s: %v", name, err)}
		}
		replicas := int32(1)
		if dep.Spec.Replicas != nil {
			replicas = *dep.Spec.Replicas
		}
		if dep.Status.ObservedGeneration >= dep.Generation &&
			dep.Status.UpdatedReplicas == replicas &&
			dep.Status.AvailableReplicas >= 1 {
			return nil
		}

		// Peek at the pods: a crash-looping app is definitive long
		// before the rollout deadline.
		if sel, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector); err == nil {
			pods, err := k.clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
			if err == nil {
				for _, pod := range pods.Items {
					for _, cs := range pod.Status.ContainerStatuses {
						if w := cs.State.Waiting; w != nil && w.Reason != "" && w.Reason != "ContainerCreating" && w.Reason != "PodInitializing" {
							lastPodDetail = fmt.Sprintf("pod %s container %s: %s: %s", pod.Name, cs.Name, w.Reason, w.Message)
							if w.Reason == "CrashLoopBackOff" {
								return &rolloutFailure{
									CodeFailure: true,
									Detail:      lastPodDetail,
									AppLog:      k.podLogTail(ctx, namespace, pod.Name, cs.Name),
								}
							}
						}
						if t := cs.LastTerminationState.Terminated; t != nil && t.ExitCode != 0 {
							lastPodLog = k.podLogTail(ctx, namespace, pod.Name, cs.Name)
							lastPodDetail = fmt.Sprintf("pod %s container %s exited with code %d", pod.Name, cs.Name, t.ExitCode)
						}
					}
				}
			}
		}

		if time.Now().After(deadline) {
			detail := fmt.Sprintf("deployment %s not available after %s", name, rolloutTimeout)
			if lastPodDetail != "" {
				detail += ": " + lastPodDetail
			}
			// Repeated non-zero exits without CrashLoopBackOff yet still
			// point at the app, not the manifests.
			return &rolloutFailure{CodeFailure: lastPodLog != "", Detail: detail, AppLog: lastPodLog}
		}
		select {
		case <-ctx.Done():
			return &rolloutFailure{Detail: ctx.Err().Error()}
		case <-time.After(2 * time.Second):
		}
	}
}

// cleanupBuilds removes finished build Jobs and their context
// ConfigMaps; called before each build and on run reset.
func (k *kubeClients) cleanupBuilds(ctx context.Context, namespace string) {
	sel := metav1.ListOptions{LabelSelector: labels.Set{cdLabelKey: cdLabelValue}.String()}
	prop := metav1.DeleteOptions{PropagationPolicy: ptr.To(metav1.DeletePropagationBackground)}
	if jobs, err := k.clientset.BatchV1().Jobs(namespace).List(ctx, sel); err == nil {
		for _, j := range jobs.Items {
			_ = k.clientset.BatchV1().Jobs(namespace).Delete(ctx, j.Name, prop)
		}
	}
	if cms, err := k.clientset.CoreV1().ConfigMaps(namespace).List(ctx, sel); err == nil {
		for _, cm := range cms.Items {
			if strings.HasPrefix(cm.Name, cdBuildPrefix) {
				_ = k.clientset.CoreV1().ConfigMaps(namespace).Delete(ctx, cm.Name, metav1.DeleteOptions{})
			}
		}
	}
}

// deleteWorkload best-effort removes CD-managed app objects (used when
// a new run starts, so the previous project's app doesn't linger).
func (k *kubeClients) deleteWorkload(ctx context.Context, namespace string) {
	sel := metav1.ListOptions{LabelSelector: labels.Set{cdLabelKey: cdLabelValue}.String()}
	prop := metav1.DeleteOptions{PropagationPolicy: ptr.To(metav1.DeletePropagationBackground)}
	if deps, err := k.clientset.AppsV1().Deployments(namespace).List(ctx, sel); err == nil {
		for _, d := range deps.Items {
			_ = k.clientset.AppsV1().Deployments(namespace).Delete(ctx, d.Name, prop)
		}
	}
	if svcs, err := k.clientset.CoreV1().Services(namespace).List(ctx, sel); err == nil {
		for _, s := range svcs.Items {
			_ = k.clientset.CoreV1().Services(namespace).Delete(ctx, s.Name, metav1.DeleteOptions{})
		}
	}
	if cms, err := k.clientset.CoreV1().ConfigMaps(namespace).List(ctx, sel); err == nil {
		for _, cm := range cms.Items {
			if !strings.HasPrefix(cm.Name, cdBuildPrefix) {
				_ = k.clientset.CoreV1().ConfigMaps(namespace).Delete(ctx, cm.Name, metav1.DeleteOptions{})
			}
		}
	}
}

// --- manifest sanitizing -------------------------------------------------

// sanitizeManifests parses and constrains the deployer's YAML before
// anything touches the API server. The deployer is an LLM writing
// manifests the orchestrator applies with real RBAC, so the rules are
// hard ones: allowlisted kinds only, namespace pinned, images
// overwritten with the freshly built reference, no privilege escalation
// or secret access, replicas capped, exactly one Service named appName
// whose targetPort is in exposedPorts and whose selector matches the
// Deployment pod labels.
func sanitizeManifests(manifests, image, namespace, appName string, exposedPorts []int32) ([]*unstructured.Unstructured, error) {
	dec := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(manifests), 4096)
	var objs []*unstructured.Unstructured
	var deployments, services []*unstructured.Unstructured
	for {
		var raw map[string]any
		if err := dec.Decode(&raw); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("parse manifests: %w", err)
		}
		if len(raw) == 0 {
			continue
		}
		obj := &unstructured.Unstructured{Object: raw}

		key := obj.GetAPIVersion() + "/" + obj.GetKind()
		if _, ok := cdGVRs[key]; !ok {
			return nil, fmt.Errorf("kind %s is not allowed; only apps/v1 Deployment, v1 Service, and v1 ConfigMap are", key)
		}
		name := obj.GetName()
		if name == "" {
			return nil, fmt.Errorf("%s has no metadata.name", key)
		}
		if cdReservedNames[name] || strings.HasPrefix(name, cdBuildPrefix) || strings.HasPrefix(name, cdProbePrefix) {
			return nil, fmt.Errorf("name %q is reserved by the demo infrastructure", name)
		}
		obj.SetNamespace(namespace)
		setNestedLabel(obj.Object, cdLabelKey, cdLabelValue, "metadata", "labels")

		switch obj.GetKind() {
		case "Deployment":
			if err := sanitizeDeployment(obj, image); err != nil {
				return nil, fmt.Errorf("deployment %q: %w", name, err)
			}
			deployments = append(deployments, obj)
		case "Service":
			if err := sanitizeService(obj, exposedPorts); err != nil {
				return nil, fmt.Errorf("service %q: %w", name, err)
			}
			services = append(services, obj)
		}
		objs = append(objs, obj)
	}
	if len(deployments) == 0 {
		return nil, errors.New("manifests contain no apps/v1 Deployment")
	}
	if len(services) == 0 {
		return nil, errors.New("manifests contain no v1 Service; every deploy must expose the app via a Service")
	}
	if len(services) > 1 {
		return nil, fmt.Errorf("manifests contain %d Services; exactly one is required", len(services))
	}
	svc := services[0]
	if svc.GetName() != appName {
		return nil, fmt.Errorf("service name %q must equal the app name %q", svc.GetName(), appName)
	}
	// Selector ↔ pod labels cross-check needs both objects decoded,
	// and YAML order isn't guaranteed.
	if err := checkServiceSelector(svc, deployments); err != nil {
		return nil, err
	}
	return objs, nil
}

// sanitizeService enforces ClusterIP-only, numeric targetPorts in the
// Dockerfile's EXPOSE set, and a non-empty selector.
func sanitizeService(obj *unstructured.Unstructured, exposedPorts []int32) error {
	if t, _, _ := unstructured.NestedString(obj.Object, "spec", "type"); t != "" && t != "ClusterIP" {
		return fmt.Errorf("type %s is not allowed; use ClusterIP", t)
	}
	ports, found, _ := unstructured.NestedSlice(obj.Object, "spec", "ports")
	if !found || len(ports) == 0 {
		return errors.New("spec.ports is empty")
	}
	exposed := map[int32]bool{}
	for _, p := range exposedPorts {
		exposed[p] = true
	}
	for i, p := range ports {
		pm, ok := p.(map[string]any)
		if !ok {
			return fmt.Errorf("ports[%d] is not an object", i)
		}
		// targetPort, when set, must be numeric and ∈ exposedPorts.
		// When absent, port itself must be ∈ exposedPorts (k8s defaults
		// targetPort to port).
		var checkPort int64
		if tp, hasTP := pm["targetPort"]; hasTP {
			switch v := tp.(type) {
			case int64:
				checkPort = v
			case float64:
				checkPort = int64(v)
			case int:
				checkPort = int64(v)
			case string:
				// Named ports are rejected: the probe and port-forward
				// need a concrete number, and EXPOSE is numeric.
				return fmt.Errorf("ports[%d].targetPort must be numeric, got %q", i, v)
			default:
				return fmt.Errorf("ports[%d].targetPort has unsupported type %T", i, tp)
			}
		} else {
			checkPort = asInt64(pm["port"])
		}
		if checkPort <= 0 {
			return fmt.Errorf("ports[%d]: missing or invalid port/targetPort", i)
		}
		if len(exposed) > 0 && !exposed[int32(checkPort)] {
			return fmt.Errorf("ports[%d].targetPort %d is not in the Dockerfile EXPOSE list %v", i, checkPort, exposedPorts)
		}
	}
	sel, found, _ := unstructured.NestedStringMap(obj.Object, "spec", "selector")
	if !found || len(sel) == 0 {
		return errors.New("spec.selector is empty")
	}
	return nil
}

// checkServiceSelector requires the Service selector to be a subset of
// at least one Deployment's pod template labels.
func checkServiceSelector(svc *unstructured.Unstructured, deployments []*unstructured.Unstructured) error {
	sel, _, _ := unstructured.NestedStringMap(svc.Object, "spec", "selector")
	for _, dep := range deployments {
		labels, _, _ := unstructured.NestedStringMap(dep.Object, "spec", "template", "metadata", "labels")
		if labels == nil {
			continue
		}
		match := true
		for k, v := range sel {
			if labels[k] != v {
				match = false
				break
			}
		}
		if match {
			return nil
		}
	}
	return fmt.Errorf("service %q selector %v does not match any Deployment pod template labels", svc.GetName(), sel)
}

func sanitizeDeployment(obj *unstructured.Unstructured, image string) error {
	// Cap replicas: this is a demo namespace, not a fleet.
	if r, found, _ := unstructured.NestedFieldNoCopy(obj.Object, "spec", "replicas"); found {
		if asInt64(r) > 2 {
			_ = unstructured.SetNestedField(obj.Object, int64(2), "spec", "replicas")
		}
	}
	setNestedLabel(obj.Object, cdLabelKey, cdLabelValue, "spec", "template", "metadata", "labels")

	podSpec, found, _ := unstructured.NestedMap(obj.Object, "spec", "template", "spec")
	if !found {
		return errors.New("no pod template spec")
	}
	for _, key := range []string{"hostNetwork", "hostPID", "hostIPC"} {
		if v, ok := podSpec[key].(bool); ok && v {
			return fmt.Errorf("%s is not allowed", key)
		}
	}
	// The app must not run as the orchestrator's ServiceAccount (or any
	// other), and its pod gets no API token.
	delete(podSpec, "serviceAccountName")
	delete(podSpec, "serviceAccount")
	podSpec["automountServiceAccountToken"] = false

	if vols, ok := podSpec["volumes"].([]any); ok {
		for _, v := range vols {
			vol, _ := v.(map[string]any)
			if vol == nil {
				continue
			}
			if _, has := vol["hostPath"]; has {
				return errors.New("hostPath volumes are not allowed")
			}
			if _, has := vol["secret"]; has {
				return errors.New("secret volumes are not allowed")
			}
		}
	}
	for _, listKey := range []string{"containers", "initContainers"} {
		cs, ok := podSpec[listKey].([]any)
		if !ok {
			continue
		}
		if listKey == "containers" && len(cs) == 0 {
			return errors.New("pod template has no containers")
		}
		for _, c := range cs {
			container, _ := c.(map[string]any)
			if container == nil {
				continue
			}
			// Exactly the image we just built — nothing else gets pulled,
			// and the unique tag guarantees the rollout is real.
			container["image"] = image
			if sc, ok := container["securityContext"].(map[string]any); ok {
				if v, ok := sc["privileged"].(bool); ok && v {
					return errors.New("privileged containers are not allowed")
				}
				if v, ok := sc["allowPrivilegeEscalation"].(bool); ok && v {
					return errors.New("allowPrivilegeEscalation is not allowed")
				}
			}
			if envs, ok := container["env"].([]any); ok {
				for _, e := range envs {
					env, _ := e.(map[string]any)
					if env == nil {
						continue
					}
					if vf, ok := env["valueFrom"].(map[string]any); ok {
						if _, has := vf["secretKeyRef"]; has {
							return errors.New("secretKeyRef env vars are not allowed")
						}
					}
				}
			}
			if envFroms, ok := container["envFrom"].([]any); ok {
				for _, e := range envFroms {
					ef, _ := e.(map[string]any)
					if ef == nil {
						continue
					}
					if _, has := ef["secretRef"]; has {
						return errors.New("envFrom secretRef is not allowed")
					}
				}
			}
		}
	}
	return unstructured.SetNestedMap(obj.Object, podSpec, "spec", "template", "spec")
}

// deploymentNames lists the Deployment object names in a sanitized set,
// for rollout waiting.
func deploymentNames(objs []*unstructured.Unstructured) []string {
	var names []string
	for _, obj := range objs {
		if obj.GetKind() == "Deployment" {
			names = append(names, obj.GetName())
		}
	}
	return names
}

// serviceInfo returns the first Service's name and its first port
// (the port-forward / probe target).
func serviceInfo(objs []*unstructured.Unstructured) (name string, port int32) {
	for _, obj := range objs {
		if obj.GetKind() != "Service" {
			continue
		}
		ports, _, _ := unstructured.NestedSlice(obj.Object, "spec", "ports")
		if len(ports) == 0 {
			return obj.GetName(), 0
		}
		pm, _ := ports[0].(map[string]any)
		return obj.GetName(), int32(asInt64(pm["port"]))
	}
	return "", 0
}

// appPodLogTail returns the log tail of the first pod matching the
// named Deployment's selector, for fix-it issues when the app is
// unreachable.
func (k *kubeClients) appPodLogTail(ctx context.Context, namespace, deployName string) string {
	dep, err := k.clientset.AppsV1().Deployments(namespace).Get(ctx, deployName, metav1.GetOptions{})
	if err != nil {
		return ""
	}
	sel, err := metav1.LabelSelectorAsSelector(dep.Spec.Selector)
	if err != nil {
		return ""
	}
	pods, err := k.clientset.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
	if err != nil || len(pods.Items) == 0 {
		return ""
	}
	pod := pods.Items[0]
	container := ""
	if len(pod.Spec.Containers) > 0 {
		container = pod.Spec.Containers[0].Name
	}
	return k.podLogTail(ctx, namespace, pod.Name, container)
}

func setNestedLabel(obj map[string]any, key, value string, path ...string) {
	labelsMap, _, _ := unstructured.NestedMap(obj, path...)
	if labelsMap == nil {
		labelsMap = map[string]any{}
	}
	labelsMap[key] = value
	_ = unstructured.SetNestedMap(obj, labelsMap, path...)
}

// asInt64 normalizes the number types JSON/YAML decoding produces.
func asInt64(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case float64:
		return int64(n)
	case int:
		return int64(n)
	}
	return 0
}

// tailString returns the last max bytes of s, cutting at a line break
// where possible.
func tailString(s string, max int) string {
	if len(s) <= max {
		return s
	}
	s = s[len(s)-max:]
	if i := strings.IndexByte(s, '\n'); i >= 0 && i < len(s)-1 {
		s = s[i+1:]
	}
	return s
}
