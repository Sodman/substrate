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
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
)

// CD phases surfaced on the dashboard.
const (
	cdIdle         = "idle"
	cdBuilding     = "building"
	cdDeploying    = "deploying"
	cdVerifying    = "verifying"
	cdDeployed     = "deployed"
	cdBuildFailed  = "build-failed"
	cdDeployFailed = "deploy-failed"
	cdUnreachable  = "unreachable"
)

const (
	// The builder gets the failing log back this many times before the
	// build is declared broken; likewise the deployer for manifests.
	cdMaxBuildRepairs  = 2
	cdMaxDeployRepairs = 2
	// At most this many auto-filed fix-it issues per run, so a project
	// the team cannot fix doesn't loop forever.
	cdMaxFixIts = 2
	// cdAppName seeds the deployer's object naming.
	cdAppName = "agent-team-app"
	// cdHistoryLen bounds the deploy history strip.
	cdHistoryLen = 10
	// cdPriority is the lowest permit priority: CD never preempts a
	// lane, it just borrows the pool's headroom. Decoupled from the
	// live lane count so scaling lanes does not change CD priority.
	cdPriority = 1 << 20
)

// deployRecord is one row of the deploy history.
type deployRecord struct {
	Tag         string    `json:"tag"`
	Outcome     string    `json:"outcome"`
	At          time.Time `json:"at"`
	DurationSec int       `json:"durationSec"`
}

// deployStatus is the CD pane of /api/state.
type deployStatus struct {
	Phase         string    `json:"phase"`
	Image         string    `json:"image,omitempty"`
	Service       string    `json:"service,omitempty"`
	Port          int32     `json:"port,omitempty"`
	Attempt       int       `json:"attempt"`
	Pending       bool      `json:"pending"`
	BuildRepairs  int       `json:"buildRepairs"`
	DeployRepairs int       `json:"deployRepairs"`
	FixItsFiled   int       `json:"fixItsFiled"`
	StartedAt     time.Time `json:"startedAt"`
	FinishedAt    time.Time `json:"finishedAt"`
	// LastOKStartedAt is the StartedAt of the most recent successful
	// deploy. Issues with DoneAt at or before this time are live in
	// the running app (dashboard "Deployed" badge).
	LastOKStartedAt time.Time      `json:"lastOkStartedAt,omitempty"`
	Error           string         `json:"error,omitempty"`
	LogTail         string         `json:"logTail,omitempty"`
	History         []deployRecord `json:"history,omitempty"`
}

// Issue deploy badges rendered on done-column cards.
const (
	deployBadgeDeployed  = "Deployed"
	deployBadgeBuilding  = "Building"
	deployBadgeDeploying = "Deploying"
)

// issueDeployBadge returns the done-column CD badge for an issue that
// finished at doneAt, or "" when no badge applies (still idle, failed
// without a later retry, etc.).
//
// Once an issue has shipped (LastOKStartedAt >= DoneAt) the badge
// stays "Deployed" across later rebuilds. Until then, in-flight or
// queued CD shows Building/Deploying.
func issueDeployBadge(doneAt time.Time, st deployStatus) string {
	if doneAt.IsZero() {
		return ""
	}
	// Already live in a successful deploy that snapshotted this issue.
	if !st.LastOKStartedAt.IsZero() && !st.LastOKStartedAt.Before(doneAt) {
		return deployBadgeDeployed
	}
	// Current attempt includes this issue (snapshot taken at StartedAt).
	covered := !st.StartedAt.IsZero() && !st.StartedAt.Before(doneAt)
	if covered {
		switch st.Phase {
		case cdBuilding:
			return deployBadgeBuilding
		case cdDeploying, cdVerifying:
			return deployBadgeDeploying
		}
	}
	// Rebuild queued after this issue landed, or an older snapshot is
	// still in flight and this issue waits for the coalesced follow-up.
	// Show Building (not Deploying) so we don't imply this issue's
	// code is mid-rollout when it is not in the current snapshot.
	if st.Pending || st.Phase == cdBuilding || st.Phase == cdDeploying || st.Phase == cdVerifying {
		return deployBadgeBuilding
	}
	return ""
}

// deployArtifacts is the /api/deploy payload: the full CD artifacts
// kept out of the 1s state poll.
type deployArtifacts struct {
	Status     deployStatus `json:"status"`
	Dockerfile string       `json:"dockerfile,omitempty"`
	Manifests  string       `json:"manifests,omitempty"`
	BuildLog   string       `json:"buildLog,omitempty"`
}

// deployManager owns the continuous-deployment stage: every completed
// issue kicks it, and it rebuilds the merged project into an image
// (builder agent writes the Dockerfile, a kaniko Job executes it) and
// rolls it out (deployer agent writes the manifests, the orchestrator
// sanitizes and applies them).
//
// One worker goroutine; the buffered-1 kick channel IS the coalescing:
// however many issues land during a build, exactly one follow-up
// rebuild of the then-latest project runs afterwards.
type deployManager struct {
	p           *pipeline
	kube        *kubeClients
	pushRepo    string // image repo kaniko pushes to (in-cluster reachable)
	pullRepo    string // same repo as the nodes pull it (containerd mirror name)
	namespace   string
	kanikoImage string
	probeImage  string // curlimages/curl used by the post-rollout probe Job

	kick chan struct{}

	// mu guards the fields below. Never held across pipeline or kube
	// calls: pipeline.snapshot() takes p.mu then dm.mu, so the reverse
	// order would deadlock.
	mu         sync.Mutex
	st         deployStatus
	attempt    int
	dockerfile string
	manifests  string
	buildLog   string
}

func newDeployManager(p *pipeline, kube *kubeClients, pushRepo, pullRepo, namespace, kanikoImage, probeImage string) *deployManager {
	return &deployManager{
		p:           p,
		kube:        kube,
		pushRepo:    pushRepo,
		pullRepo:    pullRepo,
		namespace:   namespace,
		kanikoImage: kanikoImage,
		probeImage:  probeImage,
		kick:        make(chan struct{}, 1),
		st:          deployStatus{Phase: cdIdle},
	}
}

// request asks for a (re)deploy of the latest merged project. Called
// from finishIssue; non-blocking and coalescing.
func (dm *deployManager) request() {
	dm.mu.Lock()
	dm.st.Pending = true
	dm.mu.Unlock()
	select {
	case dm.kick <- struct{}{}:
	default:
	}
}

// reset clears CD state for a new run and reaps the previous run's
// builds and deployed workload. Called from pipeline.start.
func (dm *deployManager) reset() {
	dm.mu.Lock()
	dm.st = deployStatus{Phase: cdIdle}
	dm.attempt = 0
	dm.dockerfile, dm.manifests, dm.buildLog = "", "", ""
	dm.mu.Unlock()
	select {
	case <-dm.kick:
	default:
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	dm.kube.cleanupBuilds(ctx, dm.namespace)
	dm.kube.deleteWorkload(ctx, dm.namespace)
}

func (dm *deployManager) status() deployStatus {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	st := dm.st
	st.History = append([]deployRecord(nil), dm.st.History...)
	return st
}

func (dm *deployManager) artifacts() deployArtifacts {
	dm.mu.Lock()
	defer dm.mu.Unlock()
	st := dm.st
	st.History = append([]deployRecord(nil), dm.st.History...)
	return deployArtifacts{
		Status:     st,
		Dockerfile: dm.dockerfile,
		Manifests:  dm.manifests,
		BuildLog:   dm.buildLog,
	}
}

// loop is the single deploy worker.
func (dm *deployManager) loop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-dm.kick:
		}
		dm.mu.Lock()
		dm.st.Pending = false
		dm.mu.Unlock()

		gen := dm.p.runGeneration()
		files := dm.p.projectFiles()
		if len(files) == 0 {
			continue
		}
		dm.buildAndDeploy(ctx, gen, files)
	}
}

// stale reports whether a new run started after this deploy was
// snapshotted; stale results are dropped, never applied.
func (dm *deployManager) stale(gen int) bool {
	return dm.p.runGeneration() != gen
}

func (dm *deployManager) buildAndDeploy(ctx context.Context, gen int, files []protocol.File) {
	start := time.Now()
	dm.mu.Lock()
	dm.attempt++
	attempt := dm.attempt
	dm.st.Attempt = attempt
	dm.st.Phase = cdBuilding
	dm.st.StartedAt = start
	dm.st.FinishedAt = time.Time{}
	dm.st.Error = ""
	dm.st.LogTail = ""
	dm.st.BuildRepairs = 0
	dm.st.DeployRepairs = 0
	dm.mu.Unlock()

	tag := fmt.Sprintf("r%d-a%d-%s", gen, attempt, start.Format("150405"))
	pushRef := dm.pushRepo + ":" + tag
	pullRef := dm.pullRepo + ":" + tag
	project := dm.p.projectPrompt()

	dm.kube.cleanupBuilds(ctx, dm.namespace)
	dm.p.eventf("[cd] building %s from %d project file(s)", pushRef, len(files))

	// BUILD: the builder owns the Dockerfile; kaniko executes it. On
	// failure the builder sees its own Dockerfile plus the log and
	// revises, up to the repair cap.
	var dockerfile, lastLog string
	built := false
	for r := 0; r <= cdMaxBuildRepairs && !dm.stale(gen); r++ {
		req := &protocol.WorkRequest{Kind: protocol.KindBuild, Project: project, Files: files, Iteration: r}
		if r > 0 {
			req.PrevDockerfile = dockerfile
			req.BuildLog = lastLog
			dm.setBuildRepairs(r)
			dm.p.eventf("[cd] builder → revising the Dockerfile (repair %d/%d)", r, cdMaxBuildRepairs)
		} else {
			dm.p.eventf("[cd] builder → writing the Dockerfile")
		}
		resp, err := dm.callCD(protocol.RoleBuilder, req)
		if err != nil {
			dm.finish(cdBuildFailed, tag, start, "builder agent failed: "+err.Error(), "")
			return
		}
		dockerfile = sanitizeDockerfile(fileContent(resp.Build.Files, "Dockerfile"))
		buildFiles := setFileContent(resp.Build.Files, "Dockerfile", dockerfile)
		dm.mu.Lock()
		dm.dockerfile = dockerfile
		dm.mu.Unlock()

		// Reject Dockerfiles without EXPOSE before spending a kaniko Job.
		// The agent-side parseResult also checks this; this is the
		// orchestrator backstop for free repair rounds.
		if len(protocol.ExposedPorts(dockerfile)) == 0 {
			lastLog = "Dockerfile has no EXPOSE instruction; the image must serve HTTP and EXPOSE the listening port (e.g. EXPOSE 8080). Servers must listen on 0.0.0.0, not 127.0.0.1."
			dm.setLogTail(lastLog)
			dm.p.eventf("[cd] Dockerfile rejected: no EXPOSE")
			continue
		}

		var buf bytes.Buffer
		if err := writeTarGz(&buf, "", mergeFiles(files, buildFiles)); err != nil {
			dm.finish(cdBuildFailed, tag, start, "pack build context: "+err.Error(), "")
			return
		}
		if buf.Len() > maxContextBytes {
			dm.finish(cdBuildFailed, tag, start,
				fmt.Sprintf("build context is %d bytes gzipped; the ConfigMap transport caps at %d", buf.Len(), maxContextBytes), "")
			return
		}
		if dm.stale(gen) {
			return
		}

		jobName := fmt.Sprintf("%s%s-b%d", cdBuildPrefix, tag, r)
		err = dm.kube.runKanikoBuild(ctx, dm.namespace, jobName, dm.kanikoImage, pushRef, buf.Bytes())
		if err == nil {
			built = true
			break
		}
		lastLog = dm.kube.buildLogTail(ctx, dm.namespace, jobName)
		if lastLog == "" {
			lastLog = err.Error()
		}
		dm.setLogTail(lastLog)
		dm.p.eventf("[cd] container build failed: %v", err)
	}
	if dm.stale(gen) {
		return
	}
	if !built {
		dm.finish(cdBuildFailed, tag, start,
			fmt.Sprintf("container build still failing after %d Dockerfile repairs", cdMaxBuildRepairs), lastLog)
		dm.fileFixIt(gen, "the project does not build inside a container", lastLog)
		return
	}
	dm.p.eventf("[cd] image pushed: %s", pushRef)
	ports := protocol.ExposedPorts(dockerfile)

	// DEPLOY: the deployer owns the manifests; the orchestrator
	// sanitizes and server-side-applies them, then waits for the
	// rollout and probes HTTP on the Service. Manifest-shaped
	// failures loop back to the deployer; a crashing or unreachable
	// app is the team's code to fix.
	dm.setPhase(cdDeploying)
	paths := make([]string, len(files))
	for i, f := range files {
		paths[i] = f.Path
	}
	var manifests, deployErr string
	for r := 0; r <= cdMaxDeployRepairs && !dm.stale(gen); r++ {
		req := &protocol.WorkRequest{
			Kind:       protocol.KindDeploy,
			Project:    project,
			AppName:    cdAppName,
			Namespace:  dm.namespace,
			Image:      pullRef,
			Dockerfile: dockerfile,
			Paths:      paths,
			Iteration:  r,
		}
		if r > 0 {
			req.PrevManifests = manifests
			req.DeployError = deployErr
			dm.setDeployRepairs(r)
			dm.p.eventf("[cd] deployer → revising the manifests (repair %d/%d)", r, cdMaxDeployRepairs)
		} else {
			dm.p.eventf("[cd] deployer → writing the manifests")
		}
		resp, err := dm.callCD(protocol.RoleDeployer, req)
		if err != nil {
			dm.finish(cdDeployFailed, tag, start, "deployer agent failed: "+err.Error(), "")
			return
		}
		manifests = resp.Deploy.Manifests
		dm.mu.Lock()
		dm.manifests = manifests
		dm.mu.Unlock()

		objs, err := sanitizeManifests(manifests, pullRef, dm.namespace, cdAppName, ports)
		if err != nil {
			deployErr = err.Error()
			dm.p.eventf("[cd] manifests rejected: %v", err)
			continue
		}
		if dm.stale(gen) {
			return
		}
		if err := dm.kube.applyManifests(ctx, dm.namespace, objs); err != nil {
			deployErr = err.Error()
			dm.p.eventf("[cd] apply failed: %v", err)
			continue
		}

		var rolloutErr error
		for _, name := range deploymentNames(objs) {
			if err := dm.kube.waitRollout(ctx, dm.namespace, name); err != nil {
				rolloutErr = err
				break
			}
		}
		if rolloutErr != nil {
			var rf *rolloutFailure
			if errors.As(rolloutErr, &rf) && rf.CodeFailure {
				detail := rf.AppLog
				if detail == "" {
					detail = rf.Detail
				}
				dm.finish(cdDeployFailed, tag, start, "the deployed app crashes: "+rf.Detail, rf.AppLog)
				dm.fileFixIt(gen, "the deployed app crashes on startup", detail)
				return
			}
			deployErr = rolloutErr.Error()
			dm.p.eventf("[cd] rollout failed: %v", rolloutErr)
			continue
		}

		// Rollout is Available; verify the app answers HTTP.
		if dm.stale(gen) {
			return
		}
		svcName, svcPort := serviceInfo(objs)
		probeURL := fmt.Sprintf("http://%s.%s.svc.cluster.local:%d/", svcName, dm.namespace, svcPort)
		dm.setPhase(cdVerifying)
		dm.p.eventf("[cd] verifying %s answers HTTP", probeURL)
		probeName := cdProbePrefix + tag
		probeErr := dm.kube.probeHTTP(ctx, dm.namespace, probeName, dm.probeImage, probeURL)
		if probeErr == nil {
			dm.mu.Lock()
			dm.st.Image = pullRef
			dm.st.Service = svcName
			dm.st.Port = svcPort
			dm.mu.Unlock()
			dm.finish(cdDeployed, tag, start, "", "")
			dm.p.eventf("[cd] ✓ deployed %s to %s in %s — open http://preview.localhost:<dashboard-port>/ (or /preview/)",
				pullRef, dm.namespace, time.Since(start).Round(time.Second))
			return
		}
		var pf *probeFailure
		if errors.As(probeErr, &pf) && pf.JobFailed {
			// Static sanitizer checks already eliminated manifest-shaped
			// causes; the app is not listening or bound to 127.0.0.1.
			probeLog := dm.kube.buildLogTail(ctx, dm.namespace, probeName)
			appLog := ""
			if deps := deploymentNames(objs); len(deps) > 0 {
				appLog = dm.kube.appPodLogTail(ctx, dm.namespace, deps[0])
			}
			combined := probeLog
			if appLog != "" {
				if combined != "" {
					combined += "\n--- app pod log ---\n"
				}
				combined += appLog
			}
			if combined == "" {
				combined = pf.Detail
			}
			// Prefer an EXPOSE port for the fix-it reason (container
			// listen port), falling back to the Service port.
			listenPort := svcPort
			if len(ports) > 0 {
				listenPort = ports[0]
			}
			dm.finish(cdUnreachable, tag, start,
				fmt.Sprintf("app does not answer HTTP 2xx/3xx on %s: %s", probeURL, pf.Detail), combined)
			dm.fileFixIt(gen,
				fmt.Sprintf("the deployed app does not return HTTP 2xx/3xx on GET / (Service port %d, container EXPOSE %d). "+
					"Make the process listen on 0.0.0.0:%d and serve real content at /. "+
					"If using nginx:alpine, ensure files under /usr/share/nginx/html are world-readable and the directory is traversable "+
					"(e.g. RUN chmod -R a+rX /usr/share/nginx/html) — a bare COPY often leaves the dir 750 root:root so nginx workers get Permission denied → 403. "+
					"Prefer running the project's own HTTP server over wrapping with nginx.",
					svcPort, listenPort, listenPort),
				combined)
			return
		}
		// Probe infra error (create/watch failed) — not a code bug.
		dm.finish(cdDeployFailed, tag, start, "HTTP probe failed: "+probeErr.Error(), "")
		return
	}
	if dm.stale(gen) {
		return
	}
	dm.finish(cdDeployFailed, tag, start,
		fmt.Sprintf("rollout still failing after %d manifest repairs: %s", cdMaxDeployRepairs, deployErr), "")
}

// callCD calls a CD agent holding one worker permit at the lowest
// priority: CD work never preempts a lane, it just borrows the pool's
// headroom. The permit wait is surfaced when the lanes starve it.
func (dm *deployManager) callCD(role string, req *protocol.WorkRequest) (*protocol.WorkResponse, error) {
	ctx, cancel := context.WithTimeout(context.Background(), agentCallBudget)
	defer cancel()
	sem := dm.p.semaphore()
	if sem == nil {
		return nil, errors.New("no permit pool; has a run started?")
	}
	waitStart := time.Now()
	granted, err := sem.acquire(ctx, cdPriority, 1, waitLabel{Lane: -1, Role: role, Actors: []string{role}})
	if err != nil {
		return nil, err
	}
	defer sem.release(granted)
	if wait := time.Since(waitStart); wait > time.Minute {
		dm.p.eventf("[cd] waited %s for a worker permit (lanes have priority)", wait.Round(time.Second))
	}
	// CD agents are shared singletons: the actor ID is the role name.
	// lane arg is log-only; -1 marks CD outside the numbered lanes.
	return dm.p.call(ctx, -1, role, role, req)
}

// fileFixIt turns a code-shaped CD failure into one or more normal
// issues on the board (via the planner's feedback path), so the team
// fixes the project and completion triggers the next deploy. Capped
// per run.
func (dm *deployManager) fileFixIt(gen int, reason, logTail string) {
	dm.mu.Lock()
	if dm.st.FixItsFiled >= cdMaxFixIts {
		dm.mu.Unlock()
		dm.p.eventf("[cd] fix-it cap (%d) reached for this run; not filing another issue", cdMaxFixIts)
		return
	}
	dm.st.FixItsFiled++
	dm.mu.Unlock()
	if dm.stale(gen) {
		return
	}
	feedback := fmt.Sprintf("Continuous deployment found a runtime problem: %s. "+
		"Fix the project code so it builds and runs cleanly in a container.\n\nLog tail:\n%s",
		reason, logTail)
	if err := dm.p.addFeedback(feedback); err != nil {
		dm.p.eventf("[cd] filing fix-it issue failed: %v", err)
		return
	}
	dm.p.eventf("[cd] filed a fix-it issue with the failure log")
}

func (dm *deployManager) setPhase(phase string) {
	dm.mu.Lock()
	dm.st.Phase = phase
	dm.mu.Unlock()
}

func (dm *deployManager) setBuildRepairs(n int) {
	dm.mu.Lock()
	dm.st.BuildRepairs = n
	dm.mu.Unlock()
}

func (dm *deployManager) setDeployRepairs(n int) {
	dm.mu.Lock()
	dm.st.DeployRepairs = n
	dm.mu.Unlock()
}

func (dm *deployManager) setLogTail(log string) {
	dm.mu.Lock()
	dm.st.LogTail = log
	dm.buildLog = log
	dm.mu.Unlock()
}

// finish records the outcome of one build+deploy attempt.
func (dm *deployManager) finish(phase, tag string, start time.Time, errMsg, logTail string) {
	dm.mu.Lock()
	dm.st.Phase = phase
	dm.st.FinishedAt = time.Now()
	dm.st.Error = errMsg
	if phase == cdDeployed {
		// Snapshot time of the build that just went live — issues done
		// at or before start are included in this image.
		dm.st.LastOKStartedAt = start
	}
	if logTail != "" {
		dm.st.LogTail = logTail
		dm.buildLog = logTail
	}
	dm.st.History = append(dm.st.History, deployRecord{
		Tag:         tag,
		Outcome:     phase,
		At:          time.Now(),
		DurationSec: int(time.Since(start).Seconds()),
	})
	if len(dm.st.History) > cdHistoryLen {
		dm.st.History = dm.st.History[len(dm.st.History)-cdHistoryLen:]
	}
	dm.mu.Unlock()
	if errMsg != "" {
		dm.p.eventf("[cd] ✗ %s: %s", phase, errMsg)
	}
}

// fileContent returns the content of the file at path, or "".
func fileContent(files []protocol.File, path string) string {
	for _, f := range files {
		if f.Path == path {
			return f.Content
		}
	}
	return ""
}

// setFileContent returns a copy of files with path's content replaced
// (or appended if missing).
func setFileContent(files []protocol.File, path, content string) []protocol.File {
	out := make([]protocol.File, len(files))
	copy(out, files)
	for i := range out {
		if out[i].Path == path {
			out[i].Content = content
			return out
		}
	}
	return append(out, protocol.File{Path: path, Content: content})
}

// sanitizeDockerfile patches common LLM Dockerfile mistakes that produce
// a "deployed" but unusable image. The big one: nginx:alpine with a bare
// COPY into /usr/share/nginx/html leaves the dir mode 750 root:root, so
// nginx workers (uid nginx) get Permission denied → HTTP 403.
func sanitizeDockerfile(df string) string {
	lower := strings.ToLower(df)
	if !strings.Contains(lower, "nginx") {
		return df
	}
	if !strings.Contains(df, "/usr/share/nginx/html") {
		return df
	}
	// Already world-readable / traversable?
	if strings.Contains(lower, "chmod") && strings.Contains(df, "/usr/share/nginx/html") {
		return df
	}
	fix := "\n# injected by orchestrator: nginx workers cannot read a 750 root:root html dir\n" +
		"RUN chmod -R a+rX /usr/share/nginx/html\n"
	// Prefer inserting before a trailing EXPOSE/CMD/ENTRYPOINT block so
	// the RUN still lands in the final image stage.
	lines := strings.Split(df, "\n")
	insertAt := len(lines)
	for i := len(lines) - 1; i >= 0; i-- {
		trim := strings.TrimSpace(lines[i])
		if trim == "" || strings.HasPrefix(trim, "#") {
			continue
		}
		fields := strings.Fields(trim)
		if len(fields) == 0 {
			continue
		}
		switch strings.ToUpper(fields[0]) {
		case "EXPOSE", "CMD", "ENTRYPOINT", "HEALTHCHECK", "STOPSIGNAL", "SHELL":
			insertAt = i
			continue
		}
		break
	}
	out := make([]string, 0, len(lines)+2)
	out = append(out, lines[:insertAt]...)
	out = append(out, strings.TrimSuffix(fix, "\n"))
	out = append(out, lines[insertAt:]...)
	return strings.Join(out, "\n")
}
