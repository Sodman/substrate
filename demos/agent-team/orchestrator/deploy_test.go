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
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
)

const (
	testImage   = "localhost:5001/agent-team-app:r1-a1-120000"
	testAppName = "agent-team-app"
	// testNS is declared in workers_test.go (same package).
)

var testExposed = []int32{8080}

// withService appends a valid Service for the given deployment so
// rejection fixtures fail on their intended rule, not "no Service".
func withService(deploymentYAML string) string {
	return deploymentYAML + `
---
apiVersion: v1
kind: Service
metadata:
  name: ` + testAppName + `
spec:
  selector: {app: ` + testAppName + `}
  ports: [{port: 80, targetPort: 8080}]
`
}

func sanitize(t *testing.T, manifests string) ([]string, error) {
	t.Helper()
	objs, err := sanitizeManifests(manifests, testImage, testNS, testAppName, testExposed)
	if err != nil {
		return nil, err
	}
	var kinds []string
	for _, o := range objs {
		kinds = append(kinds, o.GetKind())
	}
	return kinds, nil
}

func TestSanitizeManifestsHappyPath(t *testing.T) {
	manifests := `
apiVersion: apps/v1
kind: Deployment
metadata:
  name: agent-team-app
  namespace: somewhere-else
spec:
  replicas: 5
  selector:
    matchLabels: {app: agent-team-app}
  template:
    metadata:
      labels: {app: agent-team-app}
    spec:
      serviceAccountName: sneaky
      containers:
      - name: app
        image: evil.example.com/whatever:latest
        ports: [{containerPort: 8080}]
---
apiVersion: v1
kind: Service
metadata:
  name: agent-team-app
spec:
  selector: {app: agent-team-app}
  ports: [{port: 80, targetPort: 8080}]
`
	objs, err := sanitizeManifests(manifests, testImage, testNS, testAppName, testExposed)
	if err != nil {
		t.Fatalf("sanitize: %v", err)
	}
	if len(objs) != 2 {
		t.Fatalf("got %d objects, want 2", len(objs))
	}
	dep := objs[0]
	if ns := dep.GetNamespace(); ns != testNS {
		t.Errorf("namespace not pinned: %q", ns)
	}
	if got := dep.GetLabels()[cdLabelKey]; got != cdLabelValue {
		t.Errorf("missing managed-by label: %v", dep.GetLabels())
	}
	spec := dep.Object["spec"].(map[string]any)
	if r := asInt64(spec["replicas"]); r != 2 {
		t.Errorf("replicas not capped: %d", r)
	}
	podSpec := spec["template"].(map[string]any)["spec"].(map[string]any)
	if _, has := podSpec["serviceAccountName"]; has {
		t.Error("serviceAccountName not stripped")
	}
	if v, _ := podSpec["automountServiceAccountToken"].(bool); v {
		t.Error("automountServiceAccountToken not disabled")
	}
	c := podSpec["containers"].([]any)[0].(map[string]any)
	if c["image"] != testImage {
		t.Errorf("image not rewritten: %v", c["image"])
	}
}

func TestSanitizeManifestsRejections(t *testing.T) {
	// Labeled Deployment so withService's selector matches when needed.
	dep := func(podSpecExtra string) string {
		return `
apiVersion: apps/v1
kind: Deployment
metadata: {name: ` + testAppName + `}
spec:
  template:
    metadata:
      labels: {app: ` + testAppName + `}
    spec:
      containers:
      - name: app
        image: x
` + podSpecExtra
	}
	cases := []struct {
		name      string
		manifests string
		wantErr   string
	}{
		{"disallowed kind", "apiVersion: v1\nkind: Pod\nmetadata: {name: p}", "not allowed"},
		{"cluster kind", "apiVersion: rbac.authorization.k8s.io/v1\nkind: ClusterRole\nmetadata: {name: r}", "not allowed"},
		{"reserved deployment", "apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: agent-team-orchestrator}", "reserved"},
		{"reserved service", dep("") + "\n---\napiVersion: v1\nkind: Service\nmetadata: {name: agent-team-dashboard}\nspec:\n  selector: {app: x}\n  ports: [{port: 80, targetPort: 8080}]", "reserved"},
		{"build-prefix name", "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: agent-team-build-x}", "reserved"},
		{"probe-prefix name", "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: agent-team-probe-x}", "reserved"},
		{"no name", "apiVersion: v1\nkind: ConfigMap\nmetadata: {}", "no metadata.name"},
		{"no deployment", "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: cfg}", "no apps/v1 Deployment"},
		{"no service", dep(""), "no v1 Service"},
		{"hostNetwork", withService(dep("      hostNetwork: true")), "hostNetwork"},
		{"hostPath volume", withService(dep("      volumes:\n      - name: h\n        hostPath: {path: /}")), "hostPath"},
		{"secret volume", withService(dep("      volumes:\n      - name: s\n        secret: {secretName: llm-api-key}")), "secret volumes"},
		{"nodeport service", dep("") + "\n---\napiVersion: v1\nkind: Service\nmetadata: {name: " + testAppName + "}\nspec: {type: NodePort, selector: {app: " + testAppName + "}, ports: [{port: 80, targetPort: 8080}]}", "NodePort"},
		{"two services", withService(dep("")) + "\n---\napiVersion: v1\nkind: Service\nmetadata: {name: other}\nspec:\n  selector: {app: " + testAppName + "}\n  ports: [{port: 80, targetPort: 8080}]", "exactly one"},
		{"service name mismatch", dep("") + "\n---\napiVersion: v1\nkind: Service\nmetadata: {name: wrong-name}\nspec:\n  selector: {app: " + testAppName + "}\n  ports: [{port: 80, targetPort: 8080}]", "must equal the app name"},
		{"selector mismatch", dep("") + "\n---\napiVersion: v1\nkind: Service\nmetadata: {name: " + testAppName + "}\nspec:\n  selector: {app: other}\n  ports: [{port: 80, targetPort: 8080}]", "does not match"},
		{"targetPort not exposed", dep("") + "\n---\napiVersion: v1\nkind: Service\nmetadata: {name: " + testAppName + "}\nspec:\n  selector: {app: " + testAppName + "}\n  ports: [{port: 80, targetPort: 9999}]", "not in the Dockerfile EXPOSE"},
		{"string targetPort", dep("") + "\n---\napiVersion: v1\nkind: Service\nmetadata: {name: " + testAppName + "}\nspec:\n  selector: {app: " + testAppName + "}\n  ports: [{port: 80, targetPort: http}]", "must be numeric"},
		{"empty ports", dep("") + "\n---\napiVersion: v1\nkind: Service\nmetadata: {name: " + testAppName + "}\nspec:\n  selector: {app: " + testAppName + "}\n  ports: []", "spec.ports is empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sanitize(t, tc.manifests)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got err %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestSanitizeManifestsRejectsSecretRefs(t *testing.T) {
	manifests := withService(`
apiVersion: apps/v1
kind: Deployment
metadata: {name: ` + testAppName + `}
spec:
  template:
    metadata:
      labels: {app: ` + testAppName + `}
    spec:
      containers:
      - name: app
        image: x
        env:
        - name: KEY
          valueFrom:
            secretKeyRef: {name: llm-api-key, key: api-key}
`)
	if _, err := sanitize(t, manifests); err == nil || !strings.Contains(err.Error(), "secretKeyRef") {
		t.Fatalf("got err %v, want secretKeyRef rejection", err)
	}
	manifests = withService(`
apiVersion: apps/v1
kind: Deployment
metadata: {name: ` + testAppName + `}
spec:
  template:
    metadata:
      labels: {app: ` + testAppName + `}
    spec:
      containers:
      - name: app
        image: x
        envFrom:
        - secretRef: {name: llm-api-key}
`)
	if _, err := sanitize(t, manifests); err == nil || !strings.Contains(err.Error(), "secretRef") {
		t.Fatalf("got err %v, want envFrom secretRef rejection", err)
	}
}

func TestSanitizeManifestsPrivileged(t *testing.T) {
	manifests := withService(`
apiVersion: apps/v1
kind: Deployment
metadata: {name: ` + testAppName + `}
spec:
  template:
    metadata:
      labels: {app: ` + testAppName + `}
    spec:
      containers:
      - name: app
        image: x
        securityContext: {privileged: true}
`)
	if _, err := sanitize(t, manifests); err == nil || !strings.Contains(err.Error(), "privileged") {
		t.Fatalf("got err %v, want privileged rejection", err)
	}
}

func TestServiceInfo(t *testing.T) {
	manifests := withService(`
apiVersion: apps/v1
kind: Deployment
metadata: {name: ` + testAppName + `}
spec:
  template:
    metadata:
      labels: {app: ` + testAppName + `}
    spec:
      containers:
      - name: app
        image: x
`)
	objs, err := sanitizeManifests(manifests, testImage, testNS, testAppName, testExposed)
	if err != nil {
		t.Fatal(err)
	}
	name, port := serviceInfo(objs)
	if name != testAppName || port != 80 {
		t.Errorf("serviceInfo = (%q, %d), want (%q, 80)", name, port, testAppName)
	}
	if n, p := serviceInfo(nil); n != "" || p != 0 {
		t.Errorf("empty serviceInfo = (%q, %d)", n, p)
	}
}

func TestProbeJobSpec(t *testing.T) {
	url := "http://agent-team-app.agent-team-demo.svc.cluster.local:80/"
	job := probeJobSpec(testNS, "agent-team-probe-x", "curlimages/curl:8.11.1", url)
	if job.Name != "agent-team-probe-x" || job.Namespace != testNS {
		t.Errorf("name/ns: %s/%s", job.Namespace, job.Name)
	}
	if job.Labels[cdLabelKey] != cdLabelValue {
		t.Errorf("missing managed-by label: %v", job.Labels)
	}
	if job.Spec.BackoffLimit == nil || *job.Spec.BackoffLimit != 0 {
		t.Errorf("BackoffLimit = %v, want 0", job.Spec.BackoffLimit)
	}
	if job.Spec.Template.Spec.RestartPolicy != corev1.RestartPolicyNever {
		t.Errorf("RestartPolicy = %s", job.Spec.Template.Spec.RestartPolicy)
	}
	c := job.Spec.Template.Spec.Containers[0]
	if c.Image != "curlimages/curl:8.11.1" {
		t.Errorf("image = %s", c.Image)
	}
	script := strings.Join(c.Args, " ")
	if !strings.Contains(script, url) {
		t.Errorf("script missing url: %s", script)
	}
	if !strings.Contains(script, "curl") {
		t.Errorf("script missing curl: %s", script)
	}
	// 4xx (e.g. nginx 403 from unreadable html dir) must not count as success.
	if !strings.Contains(script, "-ge 200") || !strings.Contains(script, "-lt 400") {
		t.Errorf("probe must require HTTP 2xx/3xx, got script: %s", script)
	}
	if strings.Contains(script, "-lt 500") && !strings.Contains(script, "-lt 400") {
		t.Errorf("probe still accepts any <500 status: %s", script)
	}
}

// The build context archives files at the root (no project/ prefix) and
// the builder's files win path collisions so its Dockerfile is
// authoritative.
func TestBuildContextTar(t *testing.T) {
	project := []protocol.File{
		{Path: "main.go", Content: "package main"},
		{Path: "Dockerfile", Content: "FROM stale"},
	}
	build := []protocol.File{
		{Path: "Dockerfile", Content: "FROM golang:1.23"},
		{Path: ".dockerignore", Content: "*.md"},
	}
	var buf bytes.Buffer
	if err := writeTarGz(&buf, "", mergeFiles(project, build)); err != nil {
		t.Fatal(err)
	}
	gz, err := gzip.NewReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	entries := map[string]string{}
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(tr)
		entries[hdr.Name] = string(data)
	}
	if entries["Dockerfile"] != "FROM golang:1.23" {
		t.Errorf("builder's Dockerfile did not win: %q", entries["Dockerfile"])
	}
	if _, ok := entries["main.go"]; !ok {
		t.Errorf("project file missing at archive root: %v", entries)
	}
	if len(entries) != 3 {
		t.Errorf("got %d entries, want 3: %v", len(entries), entries)
	}
}

// N kicks while the worker is busy coalesce into exactly one queued
// token plus the pending flag.
func TestKickCoalescing(t *testing.T) {
	dm := newDeployManager(nil, nil, "", "", testNS, "", "")
	for i := 0; i < 5; i++ {
		dm.request()
	}
	if !dm.status().Pending {
		t.Error("pending flag not set")
	}
	select {
	case <-dm.kick:
	default:
		t.Fatal("no token queued")
	}
	select {
	case <-dm.kick:
		t.Fatal("kicks did not coalesce: second token queued")
	default:
	}
}

func TestStaleGeneration(t *testing.T) {
	p := newPipeline(nil, 1, 1, "")
	dm := newDeployManager(p, nil, "", "", testNS, "", "")
	gen := p.runGeneration()
	if dm.stale(gen) {
		t.Error("current generation reported stale")
	}
	p.mu.Lock()
	p.runGen++
	p.mu.Unlock()
	if !dm.stale(gen) {
		t.Error("previous generation not reported stale")
	}
}

func TestWaitJob(t *testing.T) {
	job := func(cond batchv1.JobConditionType) *batchv1.Job {
		return &batchv1.Job{
			ObjectMeta: metav1.ObjectMeta{Name: "agent-team-build-x", Namespace: testNS},
			Status: batchv1.JobStatus{Conditions: []batchv1.JobCondition{
				{Type: cond, Status: corev1.ConditionTrue, Message: "boom"},
			}},
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	k := &kubeClients{clientset: fake.NewClientset(job(batchv1.JobComplete))}
	if err := k.waitJob(ctx, testNS, "agent-team-build-x", buildTimeout); err != nil {
		t.Errorf("complete job: %v", err)
	}
	k = &kubeClients{clientset: fake.NewClientset(job(batchv1.JobFailed))}
	if err := k.waitJob(ctx, testNS, "agent-team-build-x", buildTimeout); err == nil ||
		!strings.Contains(err.Error(), "boom") || !strings.Contains(err.Error(), "job failed:") {
		t.Errorf("failed job: got %v, want 'job failed: ... boom'", err)
	}
}

func TestTailString(t *testing.T) {
	if got := tailString("short", 100); got != "short" {
		t.Errorf("short string mangled: %q", got)
	}
	long := strings.Repeat("x", 50) + "\n" + strings.Repeat("y", 50)
	got := tailString(long, 60)
	if len(got) > 60 || !strings.HasPrefix(got, "y") {
		t.Errorf("tail did not cut at the line break: %q", got)
	}
}

func TestFinishHistoryBounded(t *testing.T) {
	dm := newDeployManager(nil, nil, "", "", testNS, "", "")
	for i := 0; i < cdHistoryLen+5; i++ {
		dm.finish(cdDeployed, "tag", time.Now(), "", "")
	}
	if n := len(dm.status().History); n != cdHistoryLen {
		t.Errorf("history has %d records, want %d", n, cdHistoryLen)
	}
}

func TestFinishRecordsLastOKStartedAt(t *testing.T) {
	// finish() eventf's failures, so it needs a real pipeline.
	p := newPipeline(nil, 1, 1, "")
	dm := newDeployManager(p, nil, "", "", testNS, "", "")
	start := time.Now().Add(-time.Minute).Truncate(time.Second)
	dm.finish(cdDeployed, "tag", start, "", "")
	if got := dm.status().LastOKStartedAt; !got.Equal(start) {
		t.Errorf("LastOKStartedAt = %v, want %v", got, start)
	}
	// Failures must not clobber a prior success marker.
	dm.finish(cdBuildFailed, "tag2", time.Now(), "boom", "")
	if got := dm.status().LastOKStartedAt; !got.Equal(start) {
		t.Errorf("failure overwrote LastOKStartedAt: %v", got)
	}
}

func TestIssueDeployBadge(t *testing.T) {
	done := time.Now().Add(-time.Minute)
	earlier := done.Add(-time.Minute)
	later := done.Add(time.Minute)

	cases := []struct {
		name string
		st   deployStatus
		want string
	}{
		{"idle", deployStatus{Phase: cdIdle}, ""},
		{"pending rebuild", deployStatus{Phase: cdIdle, Pending: true}, deployBadgeBuilding},
		{"building covered", deployStatus{Phase: cdBuilding, StartedAt: later}, deployBadgeBuilding},
		{"building older snapshot", deployStatus{Phase: cdBuilding, StartedAt: earlier, Pending: true}, deployBadgeBuilding},
		{"deploying covered", deployStatus{Phase: cdDeploying, StartedAt: later}, deployBadgeDeploying},
		{"verifying covered", deployStatus{Phase: cdVerifying, StartedAt: later}, deployBadgeDeploying},
		{"deployed covered", deployStatus{Phase: cdDeployed, LastOKStartedAt: later, StartedAt: later}, deployBadgeDeployed},
		{"deployed stays across rebuild", deployStatus{
			Phase: cdBuilding, StartedAt: later.Add(time.Hour),
			LastOKStartedAt: later, Pending: false,
		}, deployBadgeDeployed},
		{"failed without prior success", deployStatus{Phase: cdBuildFailed, StartedAt: later}, ""},
		{"new issue after last ok", deployStatus{
			Phase: cdDeployed, LastOKStartedAt: earlier, StartedAt: earlier, Pending: true,
		}, deployBadgeBuilding},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := issueDeployBadge(done, tc.st); got != tc.want {
				t.Errorf("issueDeployBadge = %q, want %q", got, tc.want)
			}
		})
	}
	if got := issueDeployBadge(time.Time{}, deployStatus{Phase: cdBuilding, Pending: true}); got != "" {
		t.Errorf("zero DoneAt should be empty, got %q", got)
	}
}

func TestSanitizeDockerfileNginxChmod(t *testing.T) {
	// Bare COPY pattern that produced the live 403.
	in := "FROM nginx:alpine\nCOPY . /usr/share/nginx/html\nEXPOSE 80\n"
	got := sanitizeDockerfile(in)
	if !strings.Contains(got, "chmod -R a+rX /usr/share/nginx/html") {
		t.Fatalf("expected chmod injection, got:\n%s", got)
	}
	// chmod should sit before EXPOSE so it runs in the image.
	if i, j := strings.Index(got, "chmod"), strings.Index(got, "EXPOSE"); i < 0 || j < 0 || i > j {
		t.Fatalf("chmod should precede EXPOSE:\n%s", got)
	}
	// Idempotent when already present.
	if again := sanitizeDockerfile(got); again != got {
		t.Fatalf("second sanitize changed Dockerfile:\n%s\nvs\n%s", got, again)
	}
	// Non-nginx Dockerfiles untouched.
	goDF := "FROM golang:1.23\nCOPY . .\nRUN go build -o /app\nEXPOSE 8080\nCMD [\"/app\"]\n"
	if got := sanitizeDockerfile(goDF); got != goDF {
		t.Fatalf("mutated non-nginx Dockerfile:\n%s", got)
	}
}
