# Agent Team demo — a multi-agent coding pipeline on substrate

A team of 7 LLM coding agents collaborates on a software project, and
substrate multiplexes them onto **4 warm worker pods**. The pipeline is
mostly sequential — at any instant only one or three agents are
working — so idle agents are checkpointed (suspended) and transparently
resumed by the atenet router when the pipeline needs them again.

| Agent | Job |
|---|---|
| `planner` | Breaks the project description into 4–8 small issues |
| `triager` | Picks the next todo issue to tackle |
| `architect` | Designs the implementation for one issue |
| `coder` | Implements the design (complete files) |
| `reviewer-quality` | Reviews for idiomatic, non-repetitive code |
| `reviewer-completeness` | Reviews that the code does what the issue intended |
| `reviewer-security` | Reviews for security defects |

The pipeline per issue:

```
plan → triage → design → implement → review (3 reviewers IN PARALLEL)
                  ↑                       |
                  └── any reviewer rejects┘  (max 3 iterations, then
                                              the issue closes "with waivers")
```

The parallel review is the multiplexing money shot: three concurrent
router calls resume all three reviewers at once, filling 3 of the 4
workers while the architect and coder get suspended.

## What substrate does here

- **7 actors on 4 workers.** Each agent is an `ActorTemplate` running
  the same ko-built Go binary with a different `ROLE` env var. A
  4-replica `WorkerPool` hosts whichever agents are currently active —
  the pipeline's peak concurrency (the 3-reviewer fan-out) plus one
  slot of headroom for an agent still mid-checkpoint.
- **Zero idle.** After answering, an agent lingers 5 s
  (`SUSPEND_AFTER_SECONDS`) and then suspends **itself** via the
  control-plane API (the pattern from `demos/agent-secret`), freeing
  its worker immediately.
- **Resume on demand.** The orchestrator addresses agents through the
  atenet router (`Host: <role>.agent-team.actors.…`); the router
  restores a suspended agent's checkpoint onto any free worker before
  proxying the request.
- **RAM survives.** Each agent keeps its Claude conversation history
  and counters in process memory. That memory rides along in the
  checkpoint — a reviewer on iteration 2 still remembers what it
  flagged on iteration 1, despite having been frozen in between. The
  dashboard's roster shows each agent's calls handled, resumes
  survived, and resident memory size.

## Deploy (kind)

```bash
./hack/create-kind-cluster.sh
./hack/install-ate-kind.sh --deploy-ate-system

OPENAI_API_KEY=sk-...     ./hack/install-ate-kind.sh --deploy-demo-agent-team
# — or —
ANTHROPIC_API_KEY=sk-ant-... ./hack/install-ate-kind.sh --deploy-demo-agent-team

kubectl wait --for=condition=Ready actortemplate --all -n agent-team-demo --timeout=15m
```

The agents speak either the OpenAI Chat Completions API or the
Anthropic Messages API — the provider is chosen by which key you
supply (`OPENAI_API_KEY` wins if both are set).

On GKE, use `./hack/install-ate.sh --deploy-demo-agent-team` with your
usual env (`BUCKET_NAME`, `KO_DOCKER_REPO`, …) plus one of the keys.

Optional: `AGENT_MODEL` overrides the model (default `gpt-5.1` for
OpenAI, `claude-opus-4-8` for Anthropic).

## Run

The orchestrator Deployment (installed with the demo) bootstraps the
`agent-team` atespace and the 7 actors, then drives the pipeline and
serves the dashboard:

```bash
kubectl port-forward -n agent-team-demo svc/agent-team-dashboard 8090:80
```

Open <http://localhost:8090>, type a project (or leave blank for the
default — a small "gopher-todo" CLI app in Go) and hit **Start run**.

The dashboard shows, live (1 s polling):

- the 3 worker pods and which actor each one currently hosts,
- the 7-agent roster with status, time-in-state, and resume counts,
- the issue board (todo → in progress → review → done) with the
  review-iteration counter on the active card,
- a scrolling event feed, and per-issue artifacts (design, files,
  review comments) on click.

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

## Watch the multiplexing

```bash
watch -n1 kubectl ate get actors
kubectl ate get workers
```

At no instant should more than 4 actors be `RUNNING`/`RESUMING`. During
a review phase all three reviewers run at once; in between, agents wink
out to `SUSPENDED` a few seconds after their turn.

## Notes

- **The API key is captured in golden snapshots.** The provider key is
  injected via `secretKeyRef` at template creation, so the key bytes
  live inside the snapshots in your bucket, and rotating the Secret
  does not affect existing actors (recreate the templates to pick up a
  new key). Fine for a demo — don't use a production key.
- The review-loop cap (`--max-review-iterations`, default 3) guarantees
  a run terminates however opinionated the reviewers are; capped issues
  close as "done with waivers".
- Agent calls are real, non-streaming LLM API calls made from inside
  the sandbox; a coder turn can take 30–60 s. The orchestrator allows
  180 s per call and retries transport-level failures with backoff for
  up to 5 minutes per step. Two transient races are normal and recover
  silently: a resume finding no free worker while another agent is
  still checkpointing, and a 503 from routing to an agent caught
  mid-self-suspend (a request landing inside its linger window).

## Cleanup

```bash
./hack/install-ate-kind.sh --delete-demo-agent-team
```
