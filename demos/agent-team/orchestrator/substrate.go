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
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
	"github.com/agent-substrate/substrate/internal/resources"
	"github.com/agent-substrate/substrate/pkg/proto/ateapipb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

const (
	rpcTimeout = 10 * time.Second
	// LLM calls dominate agent latency (reasoning models can spend
	// minutes thinking before answering), and the router also absorbs
	// a cold resume before the request reaches the workload. Must stay
	// above the agent's own work deadline (290s) so agents time out
	// first and report a clean error.
	agentCallTimeout = 300 * time.Second
	// Transient failures (a resume finding no free worker while
	// another agent is still checkpointing, transport blips) are
	// retried until this budget runs out. They delay a step; they
	// never kill the run.
	agentCallBudget       = 10 * time.Minute
	agentCallRetryBackoff = 3 * time.Second
	// Golden snapshots can take minutes to build after the templates
	// are applied; bootstrap patiently retries CreateActor.
	bootstrapTimeout = 15 * time.Minute
)

// substrateClient wraps the ateapi control plane and the atenet router
// for everything the orchestrator needs: bootstrapping actors, calling
// agents, and polling live worker/actor state for the dashboard.
type substrateClient struct {
	control    ateapipb.ControlClient
	conn       *grpc.ClientConn
	atenetAddr string
	atespace   string
	namespace  string
	selfIP     string
	hc         *http.Client

	mu     sync.Mutex
	actors map[string]*actorView
}

// actorView is the dashboard's per-actor state, enriched with
// poll-diffed data ateapi doesn't expose (time-in-state, resume count,
// last active-run duration).
type actorView struct {
	ID       string    `json:"id"`
	Template string    `json:"template"`
	Status   string    `json:"status"`
	Pod      string    `json:"pod"`
	Since    time.Time `json:"since"`
	Resumes  int       `json:"resumes"`
	// LastRunMs is how long the actor spent RUNNING the last time it was
	// active, before it suspended again (0 until it has completed one
	// run). Quantized to the 1s poll interval.
	LastRunMs int64     `json:"lastRunMs"`
	LastSeen  time.Time `json:"-"`
	// runStart marks when the actor last entered RUNNING; used to
	// compute LastRunMs when it leaves. Unexported: never serialized.
	runStart time.Time
}

// workerView is the dashboard's per-worker (warm pod) state.
type workerView struct {
	Pod           string `json:"pod"`
	Pool          string `json:"pool"`
	Node          string `json:"node"`
	AssignedActor string `json:"assignedActor"`
}

func newSubstrateClient(ateapiAddr, atenetAddr, atespace, namespace string) (*substrateClient, error) {
	// Mirrors demos/sandbox/client: ateapi serves a self-signed cert.
	creds := credentials.NewTLS(&tls.Config{InsecureSkipVerify: true})
	conn, err := grpc.NewClient(ateapiAddr, grpc.WithTransportCredentials(creds))
	if err != nil {
		return nil, err
	}
	return &substrateClient{
		control:    ateapipb.NewControlClient(conn),
		conn:       conn,
		atenetAddr: atenetAddr,
		atespace:   atespace,
		namespace:  namespace,
		selfIP:     privateSelfIP(),
		hc:         &http.Client{Timeout: agentCallTimeout},
		actors:     make(map[string]*actorView),
	}, nil
}

// privateSelfIP returns this process's first private IPv4 address, for
// the X-Forwarded-For stamp callAgent needs (only a private address
// makes Envoy classify the request as internal). Empty if none.
func privateSelfIP() string {
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return ""
	}
	for _, a := range addrs {
		ipNet, ok := a.(*net.IPNet)
		if !ok {
			continue
		}
		ip := ipNet.IP.To4()
		if ip != nil && ip.IsPrivate() {
			return ip.String()
		}
	}
	return ""
}

func (c *substrateClient) close() { _ = c.conn.Close() }

// bootstrap creates the demo atespace and the given (actorID,
// templateName) set, retrying until the golden snapshots are ready.
// AlreadyExists is success: the orchestrator may restart across runs.
func (c *substrateClient) bootstrap(ctx context.Context, actors [][2]string, onEvent func(string)) error {
	ctx, cancel := context.WithTimeout(ctx, bootstrapTimeout)
	defer cancel()

	if err := c.retryUntilReady(ctx, "atespace "+c.atespace, func(rctx context.Context) error {
		_, err := c.control.CreateAtespace(rctx, &ateapipb.CreateAtespaceRequest{Name: c.atespace})
		return err
	}); err != nil {
		return err
	}
	onEvent("atespace " + c.atespace + " ready")

	for _, pair := range actors {
		actorID, template := pair[0], pair[1]
		if err := c.retryUntilReady(ctx, "actor "+actorID, func(rctx context.Context) error {
			_, err := c.control.CreateActor(rctx, &ateapipb.CreateActorRequest{
				ActorRef:               &ateapipb.ActorRef{Atespace: c.atespace, Name: actorID},
				ActorTemplateNamespace: c.namespace,
				ActorTemplateName:      template,
			})
			return err
		}); err != nil {
			return err
		}
		onEvent("actor " + actorID + " ready")
	}
	return nil
}

// retryUntilReady runs op until success, AlreadyExists, or ctx expiry.
// Everything else (template golden snapshot not Ready yet, transient
// control-plane conflicts) is retried with backoff.
func (c *substrateClient) retryUntilReady(ctx context.Context, what string, op func(context.Context) error) error {
	backoff := 2 * time.Second
	for {
		rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
		err := op(rctx)
		cancel()
		if err == nil || status.Code(err) == codes.AlreadyExists {
			return nil
		}
		log.Printf("bootstrap %s: %v (retrying in %s)", what, err, backoff)
		select {
		case <-ctx.Done():
			return fmt.Errorf("bootstrap %s: %w (last error: %v)", what, ctx.Err(), err)
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff += 2 * time.Second
		}
	}
}

// callAgent POSTs one unit of work to an agent actor through the atenet
// router, which transparently resumes it if suspended. Transport errors
// and router-level 5xx (e.g. a resume finding no free worker while a
// previous agent is still checkpointing) are retried until the call
// budget runs out; agent-level errors are not.
func (c *substrateClient) callAgent(ctx context.Context, actorID string, req *protocol.WorkRequest) (*protocol.WorkResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, agentCallBudget)
	defer cancel()

	var lastErr error
	for attempt := 1; ; attempt++ {
		if attempt > 1 {
			select {
			case <-ctx.Done():
				return nil, fmt.Errorf("%w (last error: %v)", ctx.Err(), lastErr)
			case <-time.After(agentCallRetryBackoff):
			}
		}

		// Per-attempt deadline: the outer budget may span several
		// attempts, but a single proxied LLM call gets its usual cap.
		attemptCtx, attemptCancel := context.WithTimeout(ctx, agentCallTimeout)
		resp, retryable, err := c.callAgentOnce(attemptCtx, actorID, body)
		attemptCancel()
		if err == nil {
			return resp, nil
		}
		if !retryable {
			return nil, err
		}
		lastErr = err
		log.Printf("callAgent %s attempt %d (retrying): %v", actorID, attempt, err)
	}
}

func (c *substrateClient) callAgentOnce(ctx context.Context, actorID string, body []byte) (*protocol.WorkResponse, bool, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"http://"+c.atenetAddr+"/work", bytes.NewReader(body))
	if err != nil {
		return nil, false, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	// The router's Envoy route has a 10s upstream timeout, far
	// shorter than an LLM call. Envoy honors this per-request
	// override only for requests it classifies as internal, and
	// with use_remote_address unset that classification comes
	// from X-Forwarded-For, so stamp our own (RFC1918 pod) IP.
	httpReq.Header.Set("x-envoy-upstream-rq-timeout-ms",
		fmt.Sprintf("%d", agentCallTimeout.Milliseconds()))
	if c.selfIP != "" {
		httpReq.Header.Set("X-Forwarded-For", c.selfIP)
	}
	// The mesh Host header is the actor address; the router does
	// the rest (resolve, resume if suspended, proxy).
	httpReq.Host = resources.ActorDNSName(c.atespace, actorID)

	httpResp, err := c.hc.Do(httpReq)
	if err != nil {
		return nil, true, fmt.Errorf("call %s: %w", actorID, err)
	}

	respBody, readErr := io.ReadAll(httpResp.Body)
	_ = httpResp.Body.Close()
	if readErr != nil {
		return nil, true, fmt.Errorf("call %s: read response: %w", actorID, readErr)
	}

	if httpResp.StatusCode >= 500 {
		return nil, true, fmt.Errorf("call %s: status %d: %s", actorID, httpResp.StatusCode, truncate(string(respBody), 300))
	}
	// 404 from the router usually means the actor was never created
	// (e.g. a lane was added before its actors were bootstrapped).
	// Surface the body so the dashboard error is actionable.
	if httpResp.StatusCode == http.StatusNotFound {
		return nil, false, fmt.Errorf("call %s: status 404: %s", actorID, truncate(string(respBody), 300))
	}
	if httpResp.StatusCode >= 400 {
		return nil, false, fmt.Errorf("call %s: status %d: %s", actorID, httpResp.StatusCode, truncate(string(respBody), 300))
	}

	var workResp protocol.WorkResponse
	if err := json.Unmarshal(respBody, &workResp); err != nil {
		return nil, false, fmt.Errorf("call %s: decode response (status %d): %w; body=%s",
			actorID, httpResp.StatusCode, err, truncate(string(respBody), 200))
	}
	if workResp.Error != "" {
		return nil, false, fmt.Errorf("agent %s: %s", actorID, workResp.Error)
	}
	return &workResp, false, nil
}

// suspendActor asks the control plane to checkpoint an actor now.
// Best-effort: used to free a worker ahead of the reviewer fan-out
// without waiting out the agent's self-suspend linger.
func (c *substrateClient) suspendActor(ctx context.Context, actorID string) {
	rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	_, err := c.control.SuspendActor(rctx, &ateapipb.SuspendActorRequest{
		ActorRef: &ateapipb.ActorRef{Atespace: c.atespace, Name: actorID},
	})
	if err != nil && status.Code(err) != codes.FailedPrecondition {
		log.Printf("suspend %s (best-effort): %v", actorID, err)
	}
}

// poll refreshes actor state once, diffing against the previous poll to
// stamp time-in-state and count resume transitions. Runs on a 1s ticker.
func (c *substrateClient) poll(ctx context.Context) {
	rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()

	var all []*ateapipb.Actor
	pageToken := ""
	for {
		resp, err := c.control.ListActors(rctx, &ateapipb.ListActorsRequest{
			Atespace:  c.atespace,
			PageToken: pageToken,
		})
		if err != nil {
			log.Printf("poll ListActors: %v", err)
			return
		}
		all = append(all, resp.GetActors()...)
		pageToken = resp.GetNextPageToken()
		if pageToken == "" {
			break
		}
	}

	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range all {
		id := a.GetActorId()
		st := actorStatusString(a.GetStatus())
		v, ok := c.actors[id]
		if !ok {
			v = &actorView{ID: id, Since: now}
			c.actors[id] = v
		}
		applyActorStatus(v, st, now)
		v.Template = a.GetActorTemplateName()
		v.Pod = a.GetAteomPodName()
		v.LastSeen = now
	}
}

// applyActorStatus folds one polled status into an actor's view,
// diffing against the previous poll. It counts observed resumes and
// records how long the actor spent RUNNING the last time it was active
// (LastRunMs), stamped from runStart when it enters RUNNING and closed
// out when it next leaves. now is the poll timestamp; a run shorter
// than the poll interval may go unobserved, but agent LLM calls run for
// tens of seconds so this is essentially always caught. No-op when the
// status is unchanged.
func applyActorStatus(v *actorView, st string, now time.Time) {
	if v.Status == st {
		return
	}
	// Entering RESUMING (or waking straight to RUNNING from SUSPENDED
	// between polls) is one observed resume.
	if st == "Resuming" || (v.Status == "Suspended" && st == "Running") {
		v.Resumes++
	}
	switch {
	case st == "Running":
		v.runStart = now
	case v.Status == "Running" && !v.runStart.IsZero():
		v.LastRunMs = now.Sub(v.runStart).Milliseconds()
	}
	v.Status = st
	v.Since = now
}

// actorSnapshot returns the dashboard view of all demo actors.
func (c *substrateClient) actorSnapshot() []actorView {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]actorView, 0, len(c.actors))
	for _, v := range c.actors {
		out = append(out, *v)
	}
	// Pipeline order first, lane second: planner, triager, then
	// architect-1, architect-2, coder-1, …
	sort.Slice(out, func(i, j int) bool {
		bi, li := parseLaneSuffix(out[i].ID)
		bj, lj := parseLaneSuffix(out[j].ID)
		if roleOrder(bi) != roleOrder(bj) {
			return roleOrder(bi) < roleOrder(bj)
		}
		if li != lj {
			return li < lj
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// listWorkers returns the demo pool's workers with their assignments.
func (c *substrateClient) listWorkers(ctx context.Context) ([]workerView, error) {
	rctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	resp, err := c.control.ListWorkers(rctx, &ateapipb.ListWorkersRequest{})
	if err != nil {
		return nil, err
	}
	out := make([]workerView, 0, len(resp.GetWorkers()))
	for _, w := range resp.GetWorkers() {
		if w.GetWorkerNamespace() != c.namespace {
			continue
		}
		wv := workerView{
			Pod:  w.GetWorkerPod(),
			Pool: w.GetWorkerPool(),
			Node: w.GetNodeName(),
		}
		if asg := w.GetAssignment(); asg != nil && asg.GetActor() != nil {
			wv.AssignedActor = asg.GetActor().GetName()
		}
		out = append(out, wv)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Pod < out[j].Pod })
	return out, nil
}

func actorStatusString(s ateapipb.Actor_Status) string {
	switch s {
	case ateapipb.Actor_STATUS_RESUMING:
		return "Resuming"
	case ateapipb.Actor_STATUS_RUNNING:
		return "Running"
	case ateapipb.Actor_STATUS_SUSPENDING:
		return "Suspending"
	case ateapipb.Actor_STATUS_SUSPENDED:
		return "Suspended"
	case ateapipb.Actor_STATUS_PAUSING:
		return "Pausing"
	case ateapipb.Actor_STATUS_PAUSED:
		return "Paused"
	case ateapipb.Actor_STATUS_CRASHED:
		return "Crashed"
	default:
		return "Unknown"
	}
}

// roleOrder sorts actors in pipeline order on the dashboard roster.
func roleOrder(role string) int {
	for i, r := range protocol.Roles {
		if r == role {
			return i
		}
	}
	return len(protocol.Roles)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// errAborted reports whether the run was cancelled by the user or a
// shutdown rather than failing on its own.
func errAborted(err error) bool {
	return errors.Is(err, context.Canceled) ||
		strings.Contains(err.Error(), context.Canceled.Error())
}
