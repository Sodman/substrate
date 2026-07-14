# Agent-team demo: a multi-agent coding pipeline on substrate

A team of coding agents works on a software project together, and
substrate multiplexes them onto warm worker pods (4 by default). The
pipeline works issues in parallel **lanes** (1 by default; live-scalable
from the dashboard). Each lane has its own architect, coder, executing
tester, and two reviewers, and the team shares a planner, triager,
builder, and deployer, so the default run is 9 actors. Any agent that
isn't mid-call is checkpointed (suspended) and resumed on demand by the
atenet router.

| Agent | Job |
|---|---|
| `planner` (shared) | Breaks the project into 6–8 small issues; also turns freeform feedback into one or more issues |
| `triager` (shared) | Picks the next todo issue a lane should tackle |
| `architect-N` | Designs the implementation for one issue |
| `coder-N` | Implements the design (changed files + deletions) |
| `tester-N` | **Not an LLM**: executes the code (go vet/build/test, node and python syntax checks) in its own sandbox — real gate for automated tests left by prior issues |
| `reviewer-quality-N` | Reviews for quality **and regressions** against completed issues (reject → redesign loop) |
| `reviewer-security-N` | Reviews for security defects |
| `builder` (shared) | Owns the Dockerfile: writes it for the merged project, revises it when a container build fails |
| `deployer` (shared) | Owns the k8s manifests for the built image; the orchestrator sanitizes and applies them |

Per lane, per issue:

```mermaid
flowchart LR
    triage["triage<br/>shared triager claims<br/>the next todo issue"] --> design["design<br/>architect-N"]
    design --> implement["implement<br/>coder-N"]
    implement --> test{"test<br/>tester-N — REAL execution<br/>go vet/build/test · node · python"}
    test -->|"checks pass"| review{"review · 2 reviewers IN PARALLEL<br/>quality (+ regressions) · security"}
    test -->|"checks fail"| design
    review -->|"all approve"| done(["done"])
    review -->|"any reviewer rejects"| design
    test -.->|"iteration cap (3)"| waived(["done<br/>with waivers"])
    review -.->|"iteration cap (3)"| waived
```

Design, implement, and quality review receive the list of **done** issues as
permanent acceptance criteria so later work does not silently drop earlier
features. The planner asks for automated tests where practical; the tester
re-runs the full merged project (including those tests) on every issue.

And every issue that lands triggers the continuous-deployment stage
(coalesced: builds never stack):

```mermaid
flowchart TB
    done(["issue reaches done"]) -->|"kick · coalesced: builds never stack"| builder["builder<br/>writes Dockerfile<br/>(mandatory EXPOSE)"]
    builder --> kaniko{"kaniko Job<br/>build + push image"}
    kaniko -->|"build fails · max 2 repairs"| builder
    builder -->|"no EXPOSE · free repair"| builder
    kaniko --> deployer["deployer<br/>writes k8s manifests"]
    deployer --> apply{"orchestrator<br/>sanitize + server-side apply"}
    apply -->|"apply / rollout fails · max 2 repairs"| deployer
    apply --> rollout["rollout Available"]
    rollout --> probe{"curl probe Job<br/>GET / over cluster DNS"}
    probe -->|"HTTP 2xx/3xx"| deployed(["deployed"])
    probe -->|"crash / unreachable"| fixit["file a fix-it issue<br/>via the planner feedback path<br/>(max 2 per run)"]
    fixit -.->|"team fixes the code → lands → re-triggers CD"| done
```

With more lanes than free workers, demand exceeds the pool. That is the
point — and both the lane count and the worker pool can be scaled live
from the dashboard while a run is in flight.

## What substrate does here

```mermaid
flowchart TB
    user(["Operator · browser dashboard"])

    subgraph orch["Orchestrator + Dashboard · in-cluster Deployment"]
        pipe["Pipeline state machine<br/>issue board · parallel lanes"]
        cd["CD stage<br/>kaniko build · sanitize + k8s apply"]
        sem{{"Priority semaphore<br/>sized to the live worker count<br/>permits granted strictly in lane order"}}
    end

    router[["atenet router<br/>addresses agents by Host header<br/>(role.agent-team.actors…)<br/>restores a checkpoint onto any free worker"]]
    cp["Substrate control-plane API"]

    subgraph pool["WorkerPool · 4 pods (live-scalable 1–16)"]
        direction LR
        w0["worker-0<br/>coder-1 RUNNING"]
        w1["worker-1<br/>reviewer-quality-1 RUNNING"]
        w2["worker-2<br/>reviewer-security-1 RUNNING"]
        w3["worker-3<br/>idle"]
    end

    subgraph roster["Actors · 9 by default — idle ones are SUSPENDED snapshots (RAM rides in the checkpoint)"]
        direction LR
        shared["Shared singletons<br/>planner · triager<br/>builder · deployer"]
        perlane["Per lane × N<br/>architect · coder · tester<br/>reviewer-quality · reviewer-security"]
    end

    api[("Provider API<br/>Fireworks / OpenAI / Anthropic")]

    user -->|"start run · feedback · scale lanes / workers"| pipe
    pipe --> sem
    cd --> sem
    sem -->|"1 permit per actor it activates"| router
    router -->|"resume onto a free worker"| pool
    pool -.->|"the running actor is one of"| roster
    roster -->|"non-streaming LLM call from inside the gVisor sandbox"| api
    roster -.->|"idle 5s → self-suspend"| cp
    cp -.->|"checkpoint saved, worker released"| pool
```

- **9 actors on 4 workers (defaults).** Each role is an `ActorTemplate`,
  and each lane gets its own actor per role from that template (shared
  roles are singletons). Actors are cheap because idle ones are just
  snapshots. Add a lane from the dashboard and five more actors appear
  (bootstrap is async); remove a lane and it drains after its current
  issue, leaving its actors suspended with conversation memory intact.
- **Untrusted code executes inside a sandboxed actor.** The tester's
  image carries real toolchains (go, node, python) — hundreds of MB —
  and runs whatever the coders produced, safely confined by gVisor.
  When it's idle, that heavyweight sandbox is just a snapshot like
  everything else; the golden-snapshot boot cost is paid once.
- **Priority between lanes.** Substrate's scheduler has no priority or
  preemption (a resume takes any free worker), so the orchestrator
  rations its own calls through a worker-sized priority semaphore.
  Every agent call holds one permit per actor it activates (a review
  fan-out takes its permits atomically), and permits are granted strictly in
  lane order. When the pool is contended, lane 0's next call jumps the
  queue ahead of the lower lanes, which soak up whatever capacity is
  left.
- **Zero idle.** After answering, an agent lingers 5 s
  (`SUSPEND_AFTER_SECONDS`) and then suspends itself through the
  control-plane API (the same pattern as `demos/agent-secret`), freeing
  its worker right away.
- **Resume on demand.** The orchestrator addresses agents through the
  atenet router (`Host: <role>.agent-team.actors.…`). The router
  restores a suspended agent's checkpoint onto any free worker before
  proxying the request.
- **RAM survives.** Each agent keeps its conversation history and
  counters in process memory. That memory rides along in the
  checkpoint, so a reviewer on iteration 2 still remembers what it
  flagged on iteration 1 even though it was frozen in between. The
  dashboard roster shows each agent's calls handled, resumes survived,
  and resident memory size.

## Deploy (kind)

```bash
./hack/create-kind-cluster.sh
./hack/install-ate-kind.sh --deploy-ate-system

FIREWORKS_API_KEY=fw-...     ./hack/install-ate-kind.sh --deploy-demo-agent-team
# or
OPENAI_API_KEY=sk-...        ./hack/install-ate-kind.sh --deploy-demo-agent-team
# or
ANTHROPIC_API_KEY=sk-ant-... ./hack/install-ate-kind.sh --deploy-demo-agent-team

kubectl wait --for=condition=Ready actortemplate --all -n agent-team-demo --timeout=15m
```

The agents talk to the Fireworks, OpenAI, or Anthropic API. Every key
you supply is mounted into the agents; the primary provider is the
cheapest key present (Fireworks, then OpenAI, then Anthropic).
Fireworks serves open models behind an OpenAI-compatible endpoint and
is the cheap option when you're iterating on the demo itself.

Every role defaults to the primary provider's **fast, non-reasoning
tier** (GLM 5.2 / GPT-5.6 Luna / Claude Haiku 4.5). Short agent turns
keep actors cycling through the worker pool in near-real time — which
is what the demo is showing off. Point `AGENT_MODEL` (or a per-role
override below) at a bigger model when you want output fidelity over
pace, e.g. `AGENT_MODEL_PLANNER=claude-opus-4-8`.

On GKE, use `./hack/install-ate.sh --deploy-demo-agent-team` with your
usual env (`BUCKET_NAME`, `KO_DOCKER_REPO`, …) plus one or more keys.

Optional model env vars (baked into each ActorTemplate's `MODEL`):

| Env | Roles | Default |
|---|---|---|
| `AGENT_MODEL` | every LLM role (default) | Fireworks: `glm-5p2`; OpenAI: `gpt-5.6-luna`; Anthropic: `claude-haiku-4-5` |
| `AGENT_MODEL_PLANNER` | planner | primary default |
| `AGENT_MODEL_ARCHITECT` | architect | primary default |
| `AGENT_MODEL_BUILDER` | builder | primary default |
| `AGENT_MODEL_DEPLOYER` | deployer | primary default |

The dashboard roster shows each actor's model after its first `/work` call.

## Run

The orchestrator Deployment (installed with the demo) bootstraps the
`agent-team` atespace and the actors, then drives the pipeline and
serves the dashboard:

```bash
kubectl port-forward -n agent-team-demo svc/agent-team-dashboard 8090:80
```

Open <http://localhost:8090>, type a project (or leave it blank for the
default, a browser-based "gopher-todo" web app in Go), and hit **Start run**.

The dashboard shows, live (1 s polling):

- the worker pods and which actor each one currently hosts,
- the agent roster with status, time-in-state, and resume counts,
- the issue board (todo → in progress → testing → review → done) with
  live agent chips and the revision counter on active cards,
- the continuous-deployment panel (build/deploy phase, image tag,
  recent deploy history; click it for the builder's Dockerfile, the
  deployer's manifests, and the build log),
- per-agent and run-total LLM token usage (the counters live in agent
  RAM and survive checkpoints like everything else),
- a scrolling event feed, and per-issue artifacts (design, files,
  review comments) on click.

Board and scale interactions:

- **Send feedback**: type freeform feedback in the Feedback section and
  the shared planner turns it into one or more proper issues (unique
  ids, titles, precise descriptions, blockers) that get triaged like
  any other. Prefer a short note ("add dark mode") or a multi-part
  request; the planner splits only when the work is independent. This
  works even after the run has finished; the lanes respawn to pick the
  new issues up.
- **Retry a failed issue**: when a step fails (an unparseable LLM
  reply, a timed-out generation, an exhausted call budget), the same
  lane retries it automatically up to 2 more times. Only then is the
  issue parked as failed, and the lane moves on with the rest of the
  board. The red card shows the error and a ↻ retry button; retrying
  re-queues the issue and resumes the lanes if needed. Output
  truncation is deterministic, so it skips the automatic retries (raise
  `MAX_TOKENS` instead), and deterministic agent-side failures return
  HTTP 422 so the orchestrator fails fast rather than burning its
  transport-retry budget on them.
- **Scale lanes (+/− next to the phase badge)**: start at 1 (up to 8).
  Adding mid-run bootstraps five new actors and spawns the lane;
  removing marks the highest lane draining so it finishes its current
  issue then retires (actors stay suspended — re-adding un-drains or
  reuses them with memory intact).
- **Scale workers (+/− on the worker pods heading)**: patches the
  `WorkerPool` CR's `spec.replicas` (1–16). Remove only succeeds when
  an idle worker exists (no assigned actor); the orchestrator steers
  which pod is deleted via `controller.kubernetes.io/pod-deletion-cost`.
  Re-applying the demo template resets replicas to 4.

### See what the team built

Once at least one issue is done, the issue board header shows a built
project link (a browser for the merged file set, the union of all
completed issues' files) and a ⬇ tar.gz download. You can also fetch it
directly:

```bash
curl -o project.tar.gz http://localhost:8090/download/project.tar.gz
tar xzf project.tar.gz && cd project && go build ./... && ls
```

Individual issue cards show that issue's design, files, and review
trail. `GET /api/files` returns the merged file set as JSON. The run
state, and so the built project, lives in orchestrator memory: it
survives re-runs but not an orchestrator restart, so download anything
you want to keep.

### Continuous deployment

Every issue that reaches done kicks the CD stage: the shared `builder`
agent writes a Dockerfile for the merged project, the orchestrator
ships project + Dockerfile to a kaniko Job as a ConfigMap-borne build
context and pushes the image to the local registry, then the shared
`deployer` agent writes Deployment/Service manifests which the
orchestrator sanitizes and server-side-applies into `agent-team-demo`.
After the rollout is Available, a short-lived curl probe Job hits the
Service over the cluster DNS (`verifying` phase) so `deployed` only
means the app returns HTTP 2xx/3xx on `GET /` (a bare nginx 403/404
is treated as failure and becomes a fix-it issue). Kicks coalesce: however many
issues land during a build, exactly one follow-up rebuild of the
then-latest project runs afterwards. Each deploy uses a fresh image tag
(`r<run>-a<attempt>-<hhmmss>`), so rollouts are real.

**Serve-HTTP guarantee.** Every deployed app is reachable via a k8s
Service. The builder always produces an HTTP-serving image with a
mandatory `EXPOSE` (static sites via nginx/`http.server`; CLIs wrapped
so something browsable exists). The deployer always emits exactly one
ClusterIP Service named `agent-team-app` with `port: 80` and a numeric
`targetPort` matching the Dockerfile's EXPOSE. Servers must listen on
`0.0.0.0`, not `127.0.0.1`.

Failure handling mirrors the team's review loops:

- **Dockerfile has no EXPOSE** → free builder repair round (no kaniko
  Job spent); also rejected agent-side before the reply is accepted.
- **Build fails** → the builder sees its own Dockerfile plus the log
  tail and revises, up to 2 repairs.
- **Apply/rollout fails for manifest reasons** (missing/misnamed
  Service, selector mismatch, targetPort not in EXPOSE, …) → the
  deployer sees its manifests plus the error and revises, up to 2
  repairs.
- **The app itself won't build, crashes on startup, or is
  `unreachable`** (probe Job fails after a clean rollout) → the
  orchestrator files a *fix-it* via the planner's feedback path
  (same as the dashboard Feedback section) carrying the probe/app log
  tail; the team fixes the code, and those issues landing trigger the
  next deploy. Capped at 2 per run.

The deployer's YAML is applied with real RBAC, so it is constrained
hard: only Deployment/Service/ConfigMap, namespace pinned, every
container image rewritten to the just-built reference, exactly one
Service named after the app, selector must match pod labels,
targetPort must be numeric and in the Dockerfile EXPOSE list, no
secrets, no host* settings, no privilege escalation, replicas capped,
and the demo's own object names (plus `agent-team-build-` /
`agent-team-probe-` prefixes) are reserved. The orchestrator's
ServiceAccount has a namespace-scoped Role, so the worst case is a
broken demo app inside `agent-team-demo`. Probe Jobs reuse the same
jobs/pods/pods-log permissions as kaniko builds.

Try it end to end (once the panel shows `deployed`):

```bash
kubectl -n agent-team-demo get deploy,svc,jobs -l app.kubernetes.io/managed-by=agent-team-cd
```

The orchestrator reverse-proxies the live app on the **same** port as the
dashboard — no second port-forward. With the dashboard tunnel above:

- **Open live app** in the CD panel, or browse
  <http://preview.localhost:8090/> (Host-based; absolute paths like
  `/api/...` work — browsers resolve `*.localhost` to `127.0.0.1`)
- Path fallback: <http://localhost:8090/preview/> (breaks apps that
  hard-code root-absolute URLs)

The preview target always follows the current successful deploy
(`agent-team-app` Service); rebuilds keep the same URL.

CD is on by default in-cluster (`CD_ENABLED=false` turns it off).
`REGISTRY_PUSH`/`REGISTRY_PULL` default to the kind local registry:
kaniko pushes to `kind-registry:5000/...` over the docker network, and
the kubelet pulls the same image as `localhost:5001/...` through the
containerd mirror (see `hack/create-kind-cluster.sh`). On other
clusters set both to a repo that's valid from both sides (e.g. an
Artifact Registry path) via `CD_REGISTRY_PUSH`/`CD_REGISTRY_PULL` at
install time. The post-rollout probe image defaults to
`curlimages/curl:8.11.1` (`PROBE_IMAGE` / `--probe-image`).

### Running the orchestrator locally instead

Useful when iterating on the orchestrator or dashboard:

```bash
kubectl port-forward -n ate-system svc/api 8080:443 &
kubectl port-forward -n ate-system svc/atenet-router 8000:80 &
go run ./demos/agent-team/orchestrator --out-dir /tmp/agent-team-out
```

`--out-dir` dumps the produced project files on completion so you can
`go build` what the team wrote. `--bootstrap=false` skips actor
creation if you manage actors yourself with `kubectl ate`.
Issues in flight always equals the lane count: every run starts at one
lane, and you scale lanes (and workers) live from the dashboard — more
lanes means more actors and more worker contention for the priority
semaphore to arbitrate.

## Watch the multiplexing

```bash
watch -n1 kubectl ate get actors
kubectl ate get workers
```

At no instant should more actors be `RUNNING`/`RESUMING` than the
worker count (the orchestrator's permit pool is sized to the live
WorkerPool and follows dashboard scale changes within ~1 s). During a
review phase both reviewers run at once — possibly alongside a builder
or deployer call, which holds a lowest-priority permit so CD never
preempts lane work; in between, agents wink out to `SUSPENDED` a few
seconds after their turn.

## Notes

- **The API key is captured in golden snapshots.** The provider key is
  injected via `secretKeyRef` at template creation, so the key bytes
  live inside the snapshots in your bucket, and rotating the Secret
  does not affect existing actors (recreate the templates to pick up a
  new key). That is fine for a demo, but don't use a production key.
- The built project is the union of the per-issue file sets (later
  issues overwrite earlier paths). Parallel lanes can leave stale
  helper files behind, such as a demo program from an early issue that
  no later issue rewrote. The produced code is demo output, not
  guaranteed-green CI.
- **ActorTemplate specs are immutable** (an image change would
  invalidate the golden snapshot). To pick up a rebuilt agent image,
  run `--delete-demo-agent-team` first, then deploy again.
- The review-loop cap (`--max-review-iterations`, default 3) guarantees
  a run terminates however opinionated the reviewers are; capped issues
  close as "done with waivers".
- Agent calls are real, non-streaming LLM API calls made from inside
  the sandbox; a coder turn typically takes 10 to 30 s on the default
  fast models (longer if you override to a bigger one). The orchestrator
  allows 180 s per call and retries transport-level failures with
  backoff for up to 5 minutes per step. Two transient races are normal
  and recover silently: a resume finding no free worker while another
  agent is still checkpointing, and a 503 from routing to an agent
  caught mid-self-suspend (a request landing inside its linger window).

## Cleanup

```bash
./hack/install-ate-kind.sh --delete-demo-agent-team
```
