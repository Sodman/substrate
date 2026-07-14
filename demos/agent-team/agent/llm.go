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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/agent-substrate/substrate/demos/agent-team/internal/protocol"
)

// Raw HTTP clients instead of provider SDKs: the demo needs a single
// non-streaming call shape per provider, and this repo vendors
// dependencies, so each SDK would add a large vendor tree for ~60
// lines of HTTP.
const (
	anthropicBaseURL = "https://api.anthropic.com/v1/messages"
	anthropicVersion = "2023-06-01"
	openaiBaseURL    = "https://api.openai.com/v1/chat/completions"
	// Fireworks serves open models behind an OpenAI-compatible API,
	// a cheap way to iterate on this demo. It wants the legacy
	// max_tokens parameter, not max_completion_tokens.
	fireworksBaseURL = "https://api.fireworks.ai/inference/v1/chat/completions"
	defaultMaxTokens = 16384
	// Reasoning models (e.g. Kimi K2.6) spend max_tokens on
	// chain-of-thought before the answer, so Fireworks keeps extra
	// headroom in case MODEL is pointed at one.
	defaultFireworksMaxTokens = 32768
	llmAttempts               = 3
	// defaultAttemptTimeout bounds a SINGLE provider HTTP round-trip so a
	// stalled upstream fails fast and retryLLM can try again within the
	// handler's workTimeout budget, rather than one hung attempt eating
	// the whole thing. Overridable per role via LLM_ATTEMPT_TIMEOUT_SECONDS
	// — the triager, whose replies are tiny, runs a tighter cap. Sized so
	// all llmAttempts tries plus backoff still fit under workTimeout.
	defaultAttemptTimeout = 120 * time.Second
)

// errTruncated means the model hit the output-token cap mid-reply. A
// repair round-trip cannot fix this (it would just truncate again), so
// the caller fails fast with a message that names the actual problem.
var errTruncated = errors.New("reply truncated at the max output token limit; raise MAX_TOKENS or split the issue into smaller pieces")

// Default models per provider, overridable via the MODEL env var.
// The defaults are each provider's fast, non-reasoning tier: short
// agent turns keep actors cycling through the worker pool, which is
// what the demo is showing off.
const (
	defaultAnthropicModel = "claude-haiku-4-5"
	defaultOpenAIModel    = "gpt-5.6-luna"
	defaultFireworksModel = "accounts/fireworks/models/glm-5p2"
)

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// tokenUsage is one call's token consumption as reported by the
// provider. Zero when the call never reached the provider.
type tokenUsage struct {
	In  int
	Out int
}

// llmClient is one round-trip to a chat model: system prompt plus the
// conversation so far in, assistant text (and token usage) out.
type llmClient interface {
	complete(ctx context.Context, system string, msgs []chatMessage) (string, tokenUsage, error)
	describe() string
}

// prefersAnthropic reports whether MODEL names an Anthropic Claude model.
// Used so a role (e.g. planner with claude-opus-4-8) can route to Anthropic
// even when a cheaper Fireworks/OpenAI key is also present for other roles.
func prefersAnthropic(model string) bool {
	return strings.HasPrefix(model, "claude-") || strings.HasPrefix(model, "anthropic.")
}

// newLLMClientFromEnv picks the provider from MODEL (when it clearly
// names a Claude model and ANTHROPIC_API_KEY is set) or, otherwise,
// from which API key is set. Key precedence when several are present
// and MODEL is not Claude-specific: Fireworks (cheapest), then OpenAI,
// then Anthropic.
func newLLMClientFromEnv() (llmClient, error) {
	model := os.Getenv("MODEL")
	maxTokens := defaultMaxTokens
	if v := os.Getenv("MAX_TOKENS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("invalid MAX_TOKENS %q", v)
		}
		maxTokens = n
	}
	// These actors suspend (gVisor checkpoint) and restore between calls.
	// A checkpoint captures the http.Client's idle keep-alive sockets;
	// after restore those TCP connections are dead, but a reused one
	// silently accepts a POST and never answers, stalling the call until
	// the context deadline (the shared-singleton roles — triager, builder
	// — hang exactly this way after a resume). Disable connection reuse so
	// every call dials fresh; the extra TLS handshake is ~30ms, negligible
	// against a multi-minute stall.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.DisableKeepAlives = true
	// Backstop transport timeout; per-attempt deadlines come from
	// attemptTimeout (below) and the overall budget from the caller's
	// context, both shorter than this.
	hc := &http.Client{Timeout: 6 * time.Minute, Transport: transport}

	attemptTimeout := defaultAttemptTimeout
	if v := os.Getenv("LLM_ATTEMPT_TIMEOUT_SECONDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("invalid LLM_ATTEMPT_TIMEOUT_SECONDS %q", v)
		}
		attemptTimeout = time.Duration(n) * time.Second
	}

	// Claude MODEL + Anthropic key wins over cheaper providers so the
	// planner can run Opus while other roles use Fireworks/OpenAI.
	if prefersAnthropic(model) {
		if key := os.Getenv("ANTHROPIC_API_KEY"); key != "" {
			baseURL := os.Getenv("ANTHROPIC_BASE_URL")
			if baseURL == "" {
				baseURL = anthropicBaseURL
			}
			return &claudeClient{apiKey: key, model: model, baseURL: baseURL, maxTokens: maxTokens, attemptTimeout: attemptTimeout, hc: hc}, nil
		}
		return nil, fmt.Errorf("MODEL %q requires ANTHROPIC_API_KEY", model)
	}

	if key := os.Getenv("FIREWORKS_API_KEY"); key != "" {
		if model == "" {
			model = defaultFireworksModel
		}
		if os.Getenv("MAX_TOKENS") == "" {
			maxTokens = defaultFireworksMaxTokens
		}
		baseURL := os.Getenv("FIREWORKS_BASE_URL")
		if baseURL == "" {
			baseURL = fireworksBaseURL
		}
		return &openaiClient{provider: "fireworks", apiKey: key, model: model,
			baseURL: baseURL, maxTokens: maxTokens, legacyMaxTokens: true, attemptTimeout: attemptTimeout, hc: hc}, nil
	}
	if key := os.Getenv("OPENAI_API_KEY"); key != "" {
		if model == "" {
			model = defaultOpenAIModel
		}
		baseURL := os.Getenv("OPENAI_BASE_URL")
		if baseURL == "" {
			baseURL = openaiBaseURL
		}
		return &openaiClient{provider: "openai", apiKey: key, model: model,
			baseURL: baseURL, maxTokens: maxTokens, attemptTimeout: attemptTimeout, hc: hc}, nil
	}
	if key := os.Getenv("ANTHROPIC_API_KEY"); key != "" {
		if model == "" {
			model = defaultAnthropicModel
		}
		baseURL := os.Getenv("ANTHROPIC_BASE_URL")
		if baseURL == "" {
			baseURL = anthropicBaseURL
		}
		return &claudeClient{apiKey: key, model: model, baseURL: baseURL, maxTokens: maxTokens, attemptTimeout: attemptTimeout, hc: hc}, nil
	}
	return nil, errors.New("one of FIREWORKS_API_KEY, OPENAI_API_KEY, or ANTHROPIC_API_KEY is required")
}

type claudeClient struct {
	apiKey         string
	model          string
	baseURL        string
	maxTokens      int
	attemptTimeout time.Duration
	hc             *http.Client
}

func (c *claudeClient) describe() string { return "anthropic/" + c.model }

type messagesRequest struct {
	Model     string        `json:"model"`
	MaxTokens int           `json:"max_tokens"`
	System    string        `json:"system,omitempty"`
	Messages  []chatMessage `json:"messages"`
}

type messagesResponse struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StopReason string `json:"stop_reason"`
	Usage      struct {
		InputTokens  int `json:"input_tokens"`
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
	Error *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

// retryBackoffBase is the linear backoff unit between attempts (attempt N
// waits N*base). A var, not a const, so tests can shrink it.
var retryBackoffBase = 2 * time.Second

// retryLLM runs one provider call up to llmAttempts times, backing off
// linearly on transient failures (network errors, 429, 5xx). Usage is
// accumulated across attempts — retried calls still cost tokens.
//
// Each attempt gets its own deadline (attemptTimeout, when > 0) derived
// from ctx, so a stalled upstream trips that deadline in seconds and the
// loop retries, instead of a single hung call consuming the caller's
// whole workTimeout budget. A deadline the attempt hits is a transient
// error, so do() reports it retryable; once the parent ctx itself is
// done we stop (the backoff select and http layer both observe it).
func retryLLM(ctx context.Context, provider string, attemptTimeout time.Duration, do func(context.Context) (text string, usage tokenUsage, retryable bool, err error)) (string, tokenUsage, error) {
	var lastErr error
	var total tokenUsage
	for attempt := 1; attempt <= llmAttempts; attempt++ {
		if attempt > 1 {
			select {
			case <-ctx.Done():
				return "", total, ctx.Err()
			case <-time.After(time.Duration(attempt) * retryBackoffBase):
			}
		}

		attemptCtx := ctx
		var cancel context.CancelFunc
		if attemptTimeout > 0 {
			attemptCtx, cancel = context.WithTimeout(ctx, attemptTimeout)
		}
		text, usage, retryable, err := do(attemptCtx)
		if cancel != nil {
			cancel()
		}
		total.In += usage.In
		total.Out += usage.Out
		if err == nil {
			return text, total, nil
		}
		lastErr = err
		// Parent context done means the overall budget is spent (or the
		// caller hung up): stop rather than burn a retry that can't run.
		if ctx.Err() != nil {
			return "", total, ctx.Err()
		}
		if !retryable {
			return "", total, err
		}
		log.Printf("%s call attempt %d/%d failed (retrying): %v", provider, attempt, llmAttempts, err)
	}
	return "", total, lastErr
}

// complete performs one non-streaming Messages API call.
func (c *claudeClient) complete(ctx context.Context, system string, msgs []chatMessage) (string, tokenUsage, error) {
	body, err := json.Marshal(messagesRequest{
		Model:     c.model,
		MaxTokens: c.maxTokens,
		System:    system,
		Messages:  msgs,
	})
	if err != nil {
		return "", tokenUsage{}, err
	}
	return retryLLM(ctx, "anthropic", c.attemptTimeout, func(actx context.Context) (string, tokenUsage, bool, error) {
		return c.doOnce(actx, body)
	})
}

func (c *claudeClient) doOnce(ctx context.Context, body []byte) (text string, usage tokenUsage, retryable bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL, bytes.NewReader(body))
	if err != nil {
		return "", usage, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", c.apiKey)
	req.Header.Set("anthropic-version", anthropicVersion)

	resp, err := c.hc.Do(req)
	if err != nil {
		return "", usage, true, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", usage, true, err
	}

	if resp.StatusCode != http.StatusOK {
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		return "", usage, retryable, fmt.Errorf("messages API status %d: %s", resp.StatusCode, truncate(string(respBody), 500))
	}

	var mr messagesResponse
	if err := json.Unmarshal(respBody, &mr); err != nil {
		return "", usage, false, fmt.Errorf("decode messages response: %w", err)
	}
	usage = tokenUsage{In: mr.Usage.InputTokens, Out: mr.Usage.OutputTokens}
	if mr.Error != nil {
		return "", usage, false, fmt.Errorf("messages API error %s: %s", mr.Error.Type, mr.Error.Message)
	}

	if mr.StopReason == "max_tokens" {
		return "", usage, false, errTruncated
	}

	var sb strings.Builder
	for _, block := range mr.Content {
		if block.Type == "text" {
			sb.WriteString(block.Text)
		}
	}
	if sb.Len() == 0 {
		return "", usage, false, errors.New("messages response contained no text content")
	}
	return sb.String(), usage, false, nil
}

// openaiClient calls an OpenAI-compatible Chat Completions API
// (OpenAI itself, or Fireworks for open models). The system prompt
// travels as the leading "system" message.
type openaiClient struct {
	provider  string
	apiKey    string
	model     string
	baseURL   string
	maxTokens int
	// Fireworks wants the legacy max_tokens field; OpenAI wants
	// max_completion_tokens.
	legacyMaxTokens bool
	attemptTimeout  time.Duration
	hc              *http.Client
}

func (c *openaiClient) describe() string { return c.provider + "/" + c.model }

type chatCompletionsRequest struct {
	Model               string        `json:"model"`
	MaxCompletionTokens int           `json:"max_completion_tokens,omitempty"`
	MaxTokens           int           `json:"max_tokens,omitempty"`
	Messages            []chatMessage `json:"messages"`
}

type chatCompletionsResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
	Error *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

func (c *openaiClient) complete(ctx context.Context, system string, msgs []chatMessage) (string, tokenUsage, error) {
	all := make([]chatMessage, 0, len(msgs)+1)
	if system != "" {
		all = append(all, chatMessage{Role: "system", Content: system})
	}
	all = append(all, msgs...)
	req := chatCompletionsRequest{Model: c.model, Messages: all}
	if c.legacyMaxTokens {
		req.MaxTokens = c.maxTokens
	} else {
		req.MaxCompletionTokens = c.maxTokens
	}
	body, err := json.Marshal(req)
	if err != nil {
		return "", tokenUsage{}, err
	}
	return retryLLM(ctx, c.provider, c.attemptTimeout, func(actx context.Context) (string, tokenUsage, bool, error) {
		return c.doOnce(actx, body)
	})
}

func (c *openaiClient) doOnce(ctx context.Context, body []byte) (text string, usage tokenUsage, retryable bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL, bytes.NewReader(body))
	if err != nil {
		return "", usage, false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)

	resp, err := c.hc.Do(req)
	if err != nil {
		return "", usage, true, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", usage, true, err
	}

	if resp.StatusCode != http.StatusOK {
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		return "", usage, retryable, fmt.Errorf("chat completions status %d: %s", resp.StatusCode, truncate(string(respBody), 500))
	}

	var cr chatCompletionsResponse
	if err := json.Unmarshal(respBody, &cr); err != nil {
		return "", usage, false, fmt.Errorf("decode chat completions response: %w", err)
	}
	usage = tokenUsage{In: cr.Usage.PromptTokens, Out: cr.Usage.CompletionTokens}
	if cr.Error != nil {
		return "", usage, false, fmt.Errorf("chat completions error %s: %s", cr.Error.Type, cr.Error.Message)
	}
	if len(cr.Choices) > 0 && cr.Choices[0].FinishReason == "length" {
		return "", usage, false, errTruncated
	}
	if len(cr.Choices) == 0 || cr.Choices[0].Message.Content == "" {
		return "", usage, false, errors.New("chat completions response contained no text content")
	}
	return cr.Choices[0].Message.Content, usage, false, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// systemPrompt returns the role- and kind-specific system prompt.
// Every prompt ends with the same contract: reply with a single JSON
// object only. The kind matters only for the planner, which handles
// both full planning and turning freeform feedback into issues.
func systemPrompt(role, kind string) string {
	common := "You are the %s on a small software team of AI agents building a project together. %s\n\n" +
		"SPEED CONTRACT: this is a live demo and latency is the top constraint. Answer in one pass — if you reason before answering, keep it to a few short sentences; do not deliberate, enumerate alternatives, or double-check work the pipeline verifies for you (a real tester builds and runs everything). Keep the reply as short as the schema allows.\n\n" +
		"Reply with a SINGLE JSON object and nothing else, with no prose and no markdown fences. The object must match exactly this schema:\n%s"

	switch role {
	case protocol.RolePlanner:
		if kind == protocol.KindFeedback {
			return fmt.Sprintf(common, "project planner",
				"The user (or a monitoring system) provided freeform feedback about the project the team is already building. Turn that feedback into one or more well-scoped issues the team can pick up: give each a short kebab-case id that does not collide with any existing issue id, a title, a precise description of what must be built and what done means, and blockedBy listing any existing (or newly produced) issue ids that must finish before this one can start (empty if none). "+
					"Guiding principles: always pick the simplest path; avoid complexity at all costs; prefer the smallest set of issues that fully addresses the feedback (often ONE issue is enough). Split only when the feedback clearly covers independent work that can run in parallel. Minimize blockedBy — only add a dependency when work truly cannot start until something else finishes; leave blockedBy empty whenever issues can proceed independently. "+
					"When the feedback is a regression (something that used to work is broken), write the issue so done means restoring that behavior and keeping it covered by an automated test the project's stack can run (e.g. Go *_test.go) whenever that is practical. Do not re-plan the whole project — only what the feedback asks for. Do not create cycles.",
				`{"issues": [{"id": "...", "title": "...", "description": "...", "blockedBy": []}]}`)
		}
		return fmt.Sprintf(common, "project planner",
			"Break the given project description into 6 to 8 small issues, each completable in one file or a small set of files. Give each issue a short kebab-case id (e.g. \"issue-1-storage\"), a title, and a precise description of what must be built and what done means. "+
				"In each issue's description, state concrete done-means that later issues must not break, and prefer including automated tests the project's stack can run (e.g. Go *_test.go for Go projects) so the real tester catches regressions on later work. "+
				"Guiding principles: always pick the simplest path that delivers a working result; avoid complexity at all costs (no over-engineering, no speculative abstractions, no unnecessary layers). Scope every issue to the smallest feature slice that can be built and verified — a minimal working version beats a complete one. "+
				"Optimize the plan for maximum parallelism and the least possible blocking: prefer a wide, shallow dependency graph so independent issues can run in parallel lanes; leave blockedBy empty whenever an issue can start without waiting; only set blockedBy when work truly cannot begin until a prerequisite finishes (e.g. a feature that must read a storage API that does not exist yet). Prefer designs where issues share a thin, agreed interface so they do not block each other. Do not create cycles. Also produce the full issue list as a markdown document that notes blockers.",
			`{"issues": [{"id": "...", "title": "...", "description": "...", "blockedBy": ["..."]}], "doc": "markdown issue list"}`)
	case protocol.RoleTriager:
		return fmt.Sprintf(common, "issue triager",
			"You are given the current issue list with statuses and blockedBy prerequisites. Pick the single todo issue the team should tackle next. "+
				"NEVER pick an issue whose blockedBy still has any prerequisite that is not done or done-waived — those are blocked and other lanes must not start them out of order. "+
				"Prefer foundational work among the unblocked todos. Issues marked in-progress, testing, or review are being worked by other lanes right now. Briefly justify the choice.",
			`{"issueId": "...", "rationale": "..."}`)
	case protocol.RoleArchitect:
		return fmt.Sprintf(common, "software architect",
			"Produce a concise design for the given issue: files to create or change, key types and function signatures, and implementation notes. Hard cap: keep the whole design under roughly 250 words — a terse file list, signatures, and short notes. Commit to ONE approach immediately; do not restate the issue, quote existing file contents, or weigh alternatives. "+
				"Previously completed issues (when listed) are permanent acceptance criteria: design so their behavior is preserved; never remove, hollow out, or redesign away a completed feature unless the current issue explicitly replaces it. Call out what existing behavior must stay intact. "+
				"Design the SMALLEST implementation that satisfies the issue: as few files as possible, short functions, no speculative structure or configurability. Prefer the simplest design that works, and include or keep automated tests when the stack supports them so later issues cannot silently regress this work. If reviewer or tester comments from a previous iteration are provided, revise the design to address every comment.",
			`{"design": "markdown design document"}`)
	case protocol.RoleCoder:
		return fmt.Sprintf(common, "coder",
			"Implement the given issue following the design exactly. Output the COMPLETE content of every file you create or change (never diffs or elisions within a file), but OMIT files you are not touching; they are kept as-is. List paths that should be REMOVED from the project (stale helpers, files the design replaces) in \"deleted\". The result is built and tested for real, so it must compile. "+
				"Write the smallest implementation that satisfies the design: keep files few and functions short; no speculative abstractions, unused options, or dead code. Write the code once, straight through — do not draft, revise, or re-verify it yourself (the real tester will). No code comments beyond what a reader genuinely needs, and no prose anywhere except the one-sentence summary. "+
				"Previously completed issues (when listed) are permanent acceptance criteria: do not break, remove, or hollow out their behavior unless this issue explicitly replaces it. Prefer adding or updating automated tests (e.g. Go *_test.go) for new behavior so the real tester catches later regressions. Never delete existing tests that still apply. "+
				"If reviewer or tester comments are provided, fix every one of them in this revision.",
			`{"files": [{"path": "...", "content": "..."}], "deleted": ["path-to-remove"], "summary": "one-sentence summary of the change"}`)
	case protocol.RoleReviewerQuality:
		return fmt.Sprintf(common, "code quality reviewer",
			"Review the implementation for (1) quality and (2) regressions against previously completed issues. "+
				"Quality: this is a small demo project, so APPROVE unless something is clearly broken. Reject only for defects that would break the build, produce wrong behavior, or lose completed features — never for style, naming, structure, or taste. "+
				"Regressions: when completed issues are listed, treat their titles and descriptions as permanent acceptance criteria. REJECT if this change appears to remove, break, or hollow out any of that behavior (e.g. a feature UI/API/handler that used to exist is gone or non-functional). Name the broken issue id in the comment. "+
				"Approve unless the implementation is clearly broken or prior completed behavior is lost. When rejecting, give at most 3 concrete, actionable comments. You may recall your earlier comments on this issue from the conversation; check whether they were addressed.",
			`{"approved": true|false, "comments": ["..."]}`)
	case protocol.RoleReviewerSecurity:
		return fmt.Sprintf(common, "security reviewer",
			"Review the implementation for security only: unsafe input handling, path traversal, injection, secrets in code, unsafe file permissions. This is a small demo project, so approve unless there is a real security defect; when rejecting, give at most 3 concrete, actionable comments. You may recall your earlier comments on this issue from the conversation; check whether they were addressed.",
			`{"approved": true|false, "comments": ["..."]}`)
	case protocol.RoleBuilder:
		return fmt.Sprintf(common, "release engineer",
			"Write the Dockerfile that builds the given project into a runnable container image that ALWAYS serves HTTP and returns HTTP 2xx on GET /. Detect the stack from the files (go.mod, package.json, requirements.txt). Prefer a multi-stage build on small public base images (e.g. golang:1.23, node:22-alpine, python:3.12-slim, alpine, nginx:alpine); never reference private registries or scratch. Copy the whole build context, build, and set the final CMD/ENTRYPOINT so the process listens on 0.0.0.0 (not 127.0.0.1). "+
				"The image MUST serve HTTP on a well-known port: if the project is already an HTTP server (Go net/http, node, flask, …), run that binary/process DIRECTLY — do not wrap it in nginx. Prefer the app's own server over a static-file wrapper. "+
				"If (and only if) the project is pure static HTML/CSS/JS with no server, serve it with nginx:alpine using this known-good pattern (do NOT use a bare `COPY . /usr/share/nginx/html` alone — nginx workers run as user nginx and will 403 if the html dir is not world-traversable):\n"+
				"  FROM nginx:alpine\n"+
				"  COPY index.html *.js *.css /usr/share/nginx/html/\n"+
				"  RUN chmod -R a+rX /usr/share/nginx/html\n"+
				"  EXPOSE 80\n"+
				"Alternatively use `python:3.12-slim` with `CMD [\"python3\",\"-m\",\"http.server\",\"8080\",\"--bind\",\"0.0.0.0\"]` after copying assets. "+
				"Always add a .dockerignore that excludes Dockerfile, .git, and secrets so they are not published under the web root. Always EXPOSE the serving port — a Dockerfile without EXPOSE is rejected. Do not leave the container running a one-shot command that exits. You may add auxiliary build-only files (e.g. .dockerignore). If a previous Dockerfile and a failing build log are provided, fix the Dockerfile so the build succeeds — change only what the log shows to be broken.",
			`{"files": [{"path": "Dockerfile", "content": "..."}], "summary": "one-sentence summary"}`)
	case protocol.RoleDeployer:
		return fmt.Sprintf(common, "deployment engineer",
			"Write the Kubernetes manifests that run the given container image in the given namespace so the app is ALWAYS reachable via a Service. Emit exactly: one apps/v1 Deployment (1 replica) and EXACTLY ONE v1 ClusterIP Service, both named exactly after the app name. A v1 ConfigMap is allowed if the app needs one; no other kinds. Use EXACTLY the provided image reference and set modest resource requests. "+
				"Service rules (hard requirements): type ClusterIP (or omit type); port 80; targetPort MUST be a numeric integer equal to the Dockerfile's EXPOSE port (never a named port); selector labels MUST match the Deployment pod template labels; the container MUST declare a matching containerPort. Read the Dockerfile for the EXPOSE port and how the app runs. Do NOT add a sleep infinity keep-alive — the image is guaranteed to serve HTTP. "+
				"Shape the manifests like this skeleton (replace APP, IMAGE, and the EXPOSE port; keep labels identical across Deployment selector, pod template, and Service selector):\n"+
				"apiVersion: apps/v1\nkind: Deployment\nmetadata: {name: APP}\nspec:\n  replicas: 1\n  selector: {matchLabels: {app: APP}}\n  template:\n    metadata: {labels: {app: APP}}\n    spec:\n      containers:\n      - name: app\n        image: IMAGE\n        ports: [{containerPort: EXPOSE_PORT}]\n        resources: {requests: {cpu: 50m, memory: 64Mi}}\n---\napiVersion: v1\nkind: Service\nmetadata: {name: APP}\nspec:\n  selector: {app: APP}\n  ports: [{port: 80, targetPort: EXPOSE_PORT}]\n"+
				"If previous manifests and a deploy error are provided, fix the manifests so the rollout succeeds.",
			`{"manifests": "multi-document Kubernetes YAML", "summary": "one-sentence summary"}`)
	default:
		return ""
	}
}

// buildUserMessage renders the WorkRequest into the user turn for the
// LLM. Context arrives fully in each request (the orchestrator owns
// shared state), so the message is self-contained.
func buildUserMessage(req *protocol.WorkRequest) (string, error) {
	var sb strings.Builder
	switch req.Kind {
	case protocol.KindPlan:
		sb.WriteString("Project description:\n\n")
		sb.WriteString(req.Project)
	case protocol.KindFeedback:
		sb.WriteString("Feedback to act on:\n\n")
		sb.WriteString(req.Feedback)
		sb.WriteString("\n\nProject description:\n\n")
		sb.WriteString(req.Project)
		sb.WriteString("\n\nExisting issues (new ids must not collide; blockedBy may reference these or other new issues):\n\n")
		if err := writeJSONBlock(&sb, req.Issues); err != nil {
			return "", err
		}
	case protocol.KindTriage:
		sb.WriteString("Current issue list (blockedBy prerequisites must be done/done-waived before an issue is pickable):\n\n")
		if err := writeJSONBlock(&sb, req.Issues); err != nil {
			return "", err
		}
		sb.WriteString("\nPick the next unblocked todo issue to work on.")
	case protocol.KindDesign:
		sb.WriteString("Issue to design:\n\n")
		if err := writeJSONBlock(&sb, req.Issue); err != nil {
			return "", err
		}
		if err := writeDoneIssues(&sb, req); err != nil {
			return "", err
		}
		if len(req.Files) > 0 {
			sb.WriteString("\nExisting project files (build on these):\n\n")
			if err := writeJSONBlock(&sb, req.Files); err != nil {
				return "", err
			}
		}
		writeComments(&sb, req)
	case protocol.KindImplement:
		sb.WriteString("Issue to implement:\n\n")
		if err := writeJSONBlock(&sb, req.Issue); err != nil {
			return "", err
		}
		sb.WriteString("\nDesign:\n\n")
		sb.WriteString(req.Design)
		if err := writeDoneIssues(&sb, req); err != nil {
			return "", err
		}
		if len(req.Files) > 0 {
			sb.WriteString("\n\nCurrent files from the previous iteration:\n\n")
			if err := writeJSONBlock(&sb, req.Files); err != nil {
				return "", err
			}
		}
		writeComments(&sb, req)
	case protocol.KindReview:
		sb.WriteString("Issue:\n\n")
		if err := writeJSONBlock(&sb, req.Issue); err != nil {
			return "", err
		}
		sb.WriteString("\nDesign:\n\n")
		sb.WriteString(req.Design)
		if err := writeDoneIssues(&sb, req); err != nil {
			return "", err
		}
		sb.WriteString("\n\nFull project files after this change (including prior completed work):\n\n")
		if err := writeJSONBlock(&sb, req.Files); err != nil {
			return "", err
		}
		fmt.Fprintf(&sb, "\nThis is review iteration %d for this issue.", req.Iteration)
	case protocol.KindBuild:
		sb.WriteString("Project description:\n\n")
		sb.WriteString(req.Project)
		sb.WriteString("\n\nProject files:\n\n")
		if err := writeJSONBlock(&sb, req.Files); err != nil {
			return "", err
		}
		if req.BuildLog != "" {
			sb.WriteString("\nYour previous Dockerfile:\n\n")
			sb.WriteString(req.PrevDockerfile)
			sb.WriteString("\n\nThe container build FAILED. Log tail:\n\n")
			sb.WriteString(req.BuildLog)
			sb.WriteString("\n\nFix the Dockerfile so the build succeeds.")
		}
	case protocol.KindDeploy:
		sb.WriteString("Project description:\n\n")
		sb.WriteString(req.Project)
		fmt.Fprintf(&sb, "\n\nApp name: %s\nNamespace: %s\nImage (use exactly this reference): %s\n", req.AppName, req.Namespace, req.Image)
		sb.WriteString("\nDockerfile the image was built from:\n\n")
		sb.WriteString(req.Dockerfile)
		sb.WriteString("\n\nProject file paths:\n\n")
		for _, p := range req.Paths {
			sb.WriteString("- ")
			sb.WriteString(p)
			sb.WriteString("\n")
		}
		if req.DeployError != "" {
			sb.WriteString("\nYour previous manifests:\n\n")
			sb.WriteString(req.PrevManifests)
			sb.WriteString("\n\nApplying them FAILED:\n\n")
			sb.WriteString(req.DeployError)
			sb.WriteString("\n\nFix the manifests so the rollout succeeds.")
		}
	default:
		return "", fmt.Errorf("unknown kind %q", req.Kind)
	}
	return sb.String(), nil
}

func writeJSONBlock(sb *strings.Builder, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	sb.Write(data)
	sb.WriteString("\n")
	return nil
}

func writeComments(sb *strings.Builder, req *protocol.WorkRequest) {
	if len(req.Comments) == 0 {
		return
	}
	fmt.Fprintf(sb, "\nReviewer and tester comments from iteration %d that MUST be addressed:\n", req.Iteration-1)
	for _, c := range req.Comments {
		sb.WriteString("- ")
		sb.WriteString(c)
		sb.WriteString("\n")
	}
}

// writeDoneIssues appends permanent acceptance criteria from completed
// issues so design / implement / review can preserve prior features.
func writeDoneIssues(sb *strings.Builder, req *protocol.WorkRequest) error {
	if len(req.DoneIssues) == 0 {
		return nil
	}
	sb.WriteString("\n\nPreviously completed issues — permanent acceptance criteria; do not break or remove their behavior:\n\n")
	return writeJSONBlock(sb, req.DoneIssues)
}

// extractJSON pulls the outermost JSON object out of an LLM reply,
// tolerating markdown fences and surrounding prose.
func extractJSON(s string) (string, error) {
	start := strings.Index(s, "{")
	end := strings.LastIndex(s, "}")
	if start < 0 || end <= start {
		return "", errors.New("no JSON object found in reply")
	}
	return s[start : end+1], nil
}

// parseResult unmarshals the LLM reply into the result type for kind
// and validates the minimum required fields.
func parseResult(kind, reply string) (*protocol.WorkResponse, error) {
	raw, err := extractJSON(reply)
	if err != nil {
		return nil, err
	}

	resp := &protocol.WorkResponse{}
	switch kind {
	case protocol.KindPlan:
		var r protocol.PlanResult
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, err
		}
		if len(r.Issues) == 0 {
			return nil, errors.New("plan contained no issues")
		}
		resp.Plan = &r
	case protocol.KindFeedback:
		var r protocol.FeedbackResult
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, err
		}
		if len(r.Issues) == 0 {
			return nil, errors.New("feedback produced no issues")
		}
		for i, is := range r.Issues {
			if is.ID == "" || is.Description == "" {
				return nil, fmt.Errorf("feedback issue %d missing id or description", i)
			}
		}
		resp.Feedback = &r
	case protocol.KindTriage:
		var r protocol.TriageResult
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, err
		}
		if r.IssueID == "" {
			return nil, errors.New("triage contained no issueId")
		}
		resp.Triage = &r
	case protocol.KindDesign:
		var r protocol.DesignResult
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, err
		}
		if r.Design == "" {
			return nil, errors.New("design was empty")
		}
		resp.Design = &r
	case protocol.KindImplement:
		var r protocol.ImplementResult
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, err
		}
		if len(r.Files) == 0 && len(r.Deleted) == 0 {
			return nil, errors.New("implementation contained no files or deletions")
		}
		resp.Implement = &r
	case protocol.KindReview:
		var r protocol.ReviewResult
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, err
		}
		resp.Review = &r
	case protocol.KindBuild:
		var r protocol.BuildResult
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, err
		}
		var dockerfile string
		for _, f := range r.Files {
			if f.Path == "Dockerfile" {
				dockerfile = f.Content
			}
		}
		if dockerfile == "" {
			return nil, errors.New(`build result contained no file at path "Dockerfile"`)
		}
		if len(protocol.ExposedPorts(dockerfile)) == 0 {
			return nil, errors.New("Dockerfile has no EXPOSE instruction; the image must serve HTTP and EXPOSE the listening port")
		}
		resp.Build = &r
	case protocol.KindDeploy:
		var r protocol.DeployResult
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, err
		}
		if strings.TrimSpace(r.Manifests) == "" {
			return nil, errors.New("deploy result contained no manifests")
		}
		resp.Deploy = &r
	default:
		return nil, fmt.Errorf("unknown kind %q", kind)
	}
	return resp, nil
}
