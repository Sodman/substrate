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
	maxTokens        = 8192
	llmAttempts      = 3
)

// Default models per provider, overridable via the MODEL env var.
const (
	defaultAnthropicModel = "claude-opus-4-8"
	defaultOpenAIModel    = "gpt-5.1"
)

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// llmClient is one round-trip to a chat model: system prompt plus the
// conversation so far in, assistant text out.
type llmClient interface {
	complete(ctx context.Context, system string, msgs []chatMessage) (string, error)
	describe() string
}

// newLLMClientFromEnv picks the provider from which API key is set,
// preferring OpenAI when both are present.
func newLLMClientFromEnv() (llmClient, error) {
	model := os.Getenv("MODEL")
	// Backstop transport timeout; per-request deadlines come from the
	// caller's context.
	hc := &http.Client{Timeout: 3 * time.Minute}

	if key := os.Getenv("OPENAI_API_KEY"); key != "" {
		if model == "" {
			model = defaultOpenAIModel
		}
		baseURL := os.Getenv("OPENAI_BASE_URL")
		if baseURL == "" {
			baseURL = openaiBaseURL
		}
		return &openaiClient{apiKey: key, model: model, baseURL: baseURL, hc: hc}, nil
	}
	if key := os.Getenv("ANTHROPIC_API_KEY"); key != "" {
		if model == "" {
			model = defaultAnthropicModel
		}
		baseURL := os.Getenv("ANTHROPIC_BASE_URL")
		if baseURL == "" {
			baseURL = anthropicBaseURL
		}
		return &claudeClient{apiKey: key, model: model, baseURL: baseURL, hc: hc}, nil
	}
	return nil, errors.New("one of OPENAI_API_KEY or ANTHROPIC_API_KEY is required")
}

type claudeClient struct {
	apiKey  string
	model   string
	baseURL string
	hc      *http.Client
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
	Error *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

// retryLLM runs one provider call up to llmAttempts times, backing off
// linearly on transient failures (network errors, 429, 5xx).
func retryLLM(ctx context.Context, provider string, do func() (text string, retryable bool, err error)) (string, error) {
	var lastErr error
	for attempt := 1; attempt <= llmAttempts; attempt++ {
		if attempt > 1 {
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case <-time.After(time.Duration(attempt) * 2 * time.Second):
			}
		}

		text, retryable, err := do()
		if err == nil {
			return text, nil
		}
		lastErr = err
		if !retryable {
			return "", err
		}
		log.Printf("%s call attempt %d/%d failed (retrying): %v", provider, attempt, llmAttempts, err)
	}
	return "", lastErr
}

// complete performs one non-streaming Messages API call.
func (c *claudeClient) complete(ctx context.Context, system string, msgs []chatMessage) (string, error) {
	body, err := json.Marshal(messagesRequest{
		Model:     c.model,
		MaxTokens: maxTokens,
		System:    system,
		Messages:  msgs,
	})
	if err != nil {
		return "", err
	}
	return retryLLM(ctx, "anthropic", func() (string, bool, error) {
		return c.doOnce(ctx, body)
	})
}

func (c *claudeClient) doOnce(ctx context.Context, body []byte) (text string, retryable bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL, bytes.NewReader(body))
	if err != nil {
		return "", false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", c.apiKey)
	req.Header.Set("anthropic-version", anthropicVersion)

	resp, err := c.hc.Do(req)
	if err != nil {
		return "", true, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", true, err
	}

	if resp.StatusCode != http.StatusOK {
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		return "", retryable, fmt.Errorf("messages API status %d: %s", resp.StatusCode, truncate(string(respBody), 500))
	}

	var mr messagesResponse
	if err := json.Unmarshal(respBody, &mr); err != nil {
		return "", false, fmt.Errorf("decode messages response: %w", err)
	}
	if mr.Error != nil {
		return "", false, fmt.Errorf("messages API error %s: %s", mr.Error.Type, mr.Error.Message)
	}

	var sb strings.Builder
	for _, block := range mr.Content {
		if block.Type == "text" {
			sb.WriteString(block.Text)
		}
	}
	if sb.Len() == 0 {
		return "", false, errors.New("messages response contained no text content")
	}
	return sb.String(), false, nil
}

// openaiClient calls the OpenAI Chat Completions API. The system
// prompt travels as the leading "system" message.
type openaiClient struct {
	apiKey  string
	model   string
	baseURL string
	hc      *http.Client
}

func (c *openaiClient) describe() string { return "openai/" + c.model }

type chatCompletionsRequest struct {
	Model               string        `json:"model"`
	MaxCompletionTokens int           `json:"max_completion_tokens"`
	Messages            []chatMessage `json:"messages"`
}

type chatCompletionsResponse struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
	Error *struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

func (c *openaiClient) complete(ctx context.Context, system string, msgs []chatMessage) (string, error) {
	all := make([]chatMessage, 0, len(msgs)+1)
	if system != "" {
		all = append(all, chatMessage{Role: "system", Content: system})
	}
	all = append(all, msgs...)
	body, err := json.Marshal(chatCompletionsRequest{
		Model:               c.model,
		MaxCompletionTokens: maxTokens,
		Messages:            all,
	})
	if err != nil {
		return "", err
	}
	return retryLLM(ctx, "openai", func() (string, bool, error) {
		return c.doOnce(ctx, body)
	})
}

func (c *openaiClient) doOnce(ctx context.Context, body []byte) (text string, retryable bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL, bytes.NewReader(body))
	if err != nil {
		return "", false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)

	resp, err := c.hc.Do(req)
	if err != nil {
		return "", true, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", true, err
	}

	if resp.StatusCode != http.StatusOK {
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		return "", retryable, fmt.Errorf("chat completions status %d: %s", resp.StatusCode, truncate(string(respBody), 500))
	}

	var cr chatCompletionsResponse
	if err := json.Unmarshal(respBody, &cr); err != nil {
		return "", false, fmt.Errorf("decode chat completions response: %w", err)
	}
	if cr.Error != nil {
		return "", false, fmt.Errorf("chat completions error %s: %s", cr.Error.Type, cr.Error.Message)
	}
	if len(cr.Choices) == 0 || cr.Choices[0].Message.Content == "" {
		return "", false, errors.New("chat completions response contained no text content")
	}
	return cr.Choices[0].Message.Content, false, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// systemPrompt returns the role-specific system prompt. Every prompt
// ends with the same contract: reply with a single JSON object only.
func systemPrompt(role string) string {
	common := "You are the %s on a small software team of AI agents building a project together. %s\n\n" +
		"Reply with a SINGLE JSON object and nothing else — no prose, no markdown fences. The object must match exactly this schema:\n%s"

	switch role {
	case protocol.RolePlanner:
		return fmt.Sprintf(common, "project planner",
			"Break the given project description into 4 to 8 small, independently implementable issues, each completable in one file or a small set of files. Give each issue a short kebab-case id (e.g. \"issue-1-storage\"), a title, and a precise description of what must be built and what done means. Also produce the full issue list as a markdown document.",
			`{"issues": [{"id": "...", "title": "...", "description": "..."}], "doc": "markdown issue list"}`)
	case protocol.RoleTriager:
		return fmt.Sprintf(common, "issue triager",
			"You are given the current issue list with statuses. Pick the single todo issue the team should tackle next, preferring foundational work (storage, data model) before features that depend on it. Briefly justify the choice.",
			`{"issueId": "...", "rationale": "..."}`)
	case protocol.RoleArchitect:
		return fmt.Sprintf(common, "software architect",
			"Produce a concise design for the given issue: files to create or change, key types and function signatures, and implementation notes. If reviewer comments from a previous iteration are provided, revise the design to address every comment.",
			`{"design": "markdown design document"}`)
	case protocol.RoleCoder:
		return fmt.Sprintf(common, "coder",
			"Implement the given issue following the design exactly. Output the COMPLETE content of every file you create or change (never diffs or elisions). If reviewer comments are provided, fix every one of them in this revision.",
			`{"files": [{"path": "...", "content": "..."}], "summary": "one-sentence summary of the change"}`)
	case protocol.RoleReviewerQuality:
		return fmt.Sprintf(common, "code quality reviewer",
			"Review the implementation for quality only: idiomatic style for the language, clear naming, no needless duplication, and consistency with the other files. Approve unless you find substantive quality problems; when rejecting, give at most 3 concrete, actionable comments. You may recall your earlier comments on this issue from the conversation — check whether they were addressed.",
			`{"approved": true|false, "comments": ["..."]}`)
	case protocol.RoleReviewerCompleteness:
		return fmt.Sprintf(common, "completeness reviewer",
			"Review the implementation for completeness only: does the code fully do what the issue and design intend, including stated edge cases? Approve unless intent is unmet; when rejecting, give at most 3 concrete, actionable comments. You may recall your earlier comments on this issue from the conversation — check whether they were addressed.",
			`{"approved": true|false, "comments": ["..."]}`)
	case protocol.RoleReviewerSecurity:
		return fmt.Sprintf(common, "security reviewer",
			"Review the implementation for security only: unsafe input handling, path traversal, injection, secrets in code, unsafe file permissions. This is a small demo project — approve unless there is a real security defect; when rejecting, give at most 3 concrete, actionable comments. You may recall your earlier comments on this issue from the conversation — check whether they were addressed.",
			`{"approved": true|false, "comments": ["..."]}`)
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
	case protocol.KindTriage:
		sb.WriteString("Current issue list:\n\n")
		if err := writeJSONBlock(&sb, req.Issues); err != nil {
			return "", err
		}
		sb.WriteString("\nPick the next todo issue to work on.")
	case protocol.KindDesign:
		sb.WriteString("Issue to design:\n\n")
		if err := writeJSONBlock(&sb, req.Issue); err != nil {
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
		sb.WriteString("\n\nImplementation files:\n\n")
		if err := writeJSONBlock(&sb, req.Files); err != nil {
			return "", err
		}
		fmt.Fprintf(&sb, "\nThis is review iteration %d for this issue.", req.Iteration)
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
	fmt.Fprintf(sb, "\nReviewer comments from iteration %d that MUST be addressed:\n", req.Iteration-1)
	for _, c := range req.Comments {
		sb.WriteString("- ")
		sb.WriteString(c)
		sb.WriteString("\n")
	}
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
		if len(r.Files) == 0 {
			return nil, errors.New("implementation contained no files")
		}
		resp.Implement = &r
	case protocol.KindReview:
		var r protocol.ReviewResult
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			return nil, err
		}
		resp.Review = &r
	default:
		return nil, fmt.Errorf("unknown kind %q", kind)
	}
	return resp, nil
}
