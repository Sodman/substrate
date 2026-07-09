#!/usr/bin/env bash

# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# This is sourced as part of install-ate.sh. Do not run directly.

ATE_DEMOS+=(demo-agent-team) # register demo-agent-team

demo-agent-team_cmdline() {
  case "${1}" in
    --deploy-demo-agent-team) demo-agent-team_deploy ;;
    --delete-demo-agent-team) demo-agent-team_delete ;;
    *)
      return 1
      ;;
  esac
  return 0
}

# The agents speak either the OpenAI or Anthropic API, chosen by which
# key env var reaches them. OPENAI_API_KEY wins when both are set,
# matching the agent binary's own preference order.
demo-agent-team_llm_env() {
  if [[ -n "${OPENAI_API_KEY:-}" ]]; then
    LLM_KEY_ENV=OPENAI_API_KEY
    LLM_API_KEY="${OPENAI_API_KEY}"
    LLM_DEFAULT_MODEL=gpt-5.1
  elif [[ -n "${ANTHROPIC_API_KEY:-}" ]]; then
    LLM_KEY_ENV=ANTHROPIC_API_KEY
    LLM_API_KEY="${ANTHROPIC_API_KEY}"
    LLM_DEFAULT_MODEL=claude-opus-4-8
  else
    return 1
  fi
}

demo-agent-team_deploy() {
  log_step "demo-agent-team_deploy"
  if ! demo-agent-team_llm_env; then
    echo "one of OPENAI_API_KEY or ANTHROPIC_API_KEY must be set" >&2
    return 1
  fi
  if [[ -z "${BUCKET_NAME:-}" ]]; then
    echo "BUCKET_NAME must be set" >&2
    return 1
  fi
  ensure_crds
  sed -e "s|\${BUCKET_NAME}|${BUCKET_NAME}|g" \
      -e "s|\${LLM_KEY_ENV}|${LLM_KEY_ENV}|g" \
      -e "s|\${LLM_API_KEY}|${LLM_API_KEY}|g" \
      -e "s|\${AGENT_MODEL}|${AGENT_MODEL:-${LLM_DEFAULT_MODEL}}|g" \
      demos/agent-team/agent-team.yaml.tmpl \
    | run_ko apply -f -
}

demo-agent-team_delete() {
  log_step "demo-agent-team_delete"
  delete_demo_actors \
    agent-team-demo planner \
    agent-team-demo triager \
    agent-team-demo architect \
    agent-team-demo coder \
    agent-team-demo reviewer-quality \
    agent-team-demo reviewer-completeness \
    agent-team-demo reviewer-security
  # Delete-time substitution doesn't need real values — k8s identifies
  # resources by metadata, not container spec.
  sed -e "s|\${BUCKET_NAME}|${BUCKET_NAME:-placeholder}|g" \
      -e "s|\${LLM_KEY_ENV}|LLM_API_KEY|g" \
      -e "s|\${LLM_API_KEY}|placeholder|g" \
      -e "s|\${AGENT_MODEL}|${AGENT_MODEL:-placeholder}|g" \
      demos/agent-team/agent-team.yaml.tmpl \
    | run_kubectl delete --ignore-not-found -f -
}

demo-agent-team_usage() {
  echo ""
  echo "  Required env: OPENAI_API_KEY or ANTHROPIC_API_KEY, plus BUCKET_NAME"
  echo "  Optional env: AGENT_MODEL (default gpt-5.1 / claude-opus-4-8)"
  echo "  See demos/agent-team/README.md for the walkthrough."
}
