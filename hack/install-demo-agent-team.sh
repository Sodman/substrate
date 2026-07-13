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

# The agents speak the Fireworks, OpenAI, or Anthropic API. Every key
# that is set is mounted into every LLM agent; the agent binary picks a
# provider from MODEL (Claude models → Anthropic) or from key presence.
# Default role models use the "primary" provider (cheapest key present):
# Fireworks > OpenAI > Anthropic.
#
# Role exceptions when specialized keys are available (even if another
# provider is primary for other roles):
#   - planner  → Claude Opus 4.8 when ANTHROPIC_API_KEY is set
#   - architect → Kimi K2.7 Code when FIREWORKS_API_KEY is set
#
# Per-role models: AGENT_MODEL is the default for every LLM role.
# Optional overrides: AGENT_MODEL_PLANNER, AGENT_MODEL_ARCHITECT,
# AGENT_MODEL_BUILDER, AGENT_MODEL_DEPLOYER.
demo-agent-team_llm_env() {
  # Always capture every supplied key for the multi-key Secret (empty
  # string when unset so the template substitutes cleanly).
  FIREWORKS_API_KEY_VALUE="${FIREWORKS_API_KEY:-}"
  OPENAI_API_KEY_VALUE="${OPENAI_API_KEY:-}"
  ANTHROPIC_API_KEY_VALUE="${ANTHROPIC_API_KEY:-}"

  if [[ -n "${FIREWORKS_API_KEY:-}" ]]; then
    LLM_DEFAULT_MODEL=accounts/fireworks/models/kimi-k2p6
    LLM_PLANNER_MODEL=accounts/fireworks/models/kimi-k2p7-code
    LLM_ARCHITECT_MODEL=accounts/fireworks/models/kimi-k2p7-code
    LLM_BUILDER_MODEL=accounts/fireworks/models/glm-5p2
    LLM_DEPLOYER_MODEL=accounts/fireworks/models/glm-5p2
  elif [[ -n "${OPENAI_API_KEY:-}" ]]; then
    LLM_DEFAULT_MODEL=gpt-5.1
    LLM_PLANNER_MODEL="${LLM_DEFAULT_MODEL}"
    LLM_ARCHITECT_MODEL="${LLM_DEFAULT_MODEL}"
    LLM_BUILDER_MODEL="${LLM_DEFAULT_MODEL}"
    LLM_DEPLOYER_MODEL="${LLM_DEFAULT_MODEL}"
  elif [[ -n "${ANTHROPIC_API_KEY:-}" ]]; then
    LLM_DEFAULT_MODEL=claude-opus-4-8
    LLM_PLANNER_MODEL="${LLM_DEFAULT_MODEL}"
    LLM_ARCHITECT_MODEL="${LLM_DEFAULT_MODEL}"
    LLM_BUILDER_MODEL="${LLM_DEFAULT_MODEL}"
    LLM_DEPLOYER_MODEL="${LLM_DEFAULT_MODEL}"
  else
    return 1
  fi

  # Prefer Opus for planning whenever Anthropic is available.
  if [[ -n "${ANTHROPIC_API_KEY:-}" ]]; then
    LLM_PLANNER_MODEL=claude-opus-4-8
  fi
  # Prefer Kimi K2.7 Code for architecture whenever Fireworks is available.
  if [[ -n "${FIREWORKS_API_KEY:-}" ]]; then
    LLM_ARCHITECT_MODEL=accounts/fireworks/models/kimi-k2p7-code
  fi
}

# Build the tester workload image and echo the digest-pinned reference.
# The tester runs generated code with real toolchains, so its image is
# Dockerfile-based (golang:alpine + node + python) rather than ko-built;
# the Go binary is cross-compiled on the host and copied in. Built with
# the classic docker driver and pushed from the host daemon — buildx's
# container driver can't reach the kind cluster's localhost registry.
demo-agent-team_build_tester() {
  local repo="${KO_DOCKER_REPO}/agent-team-tester"
  # shellcheck disable=SC2155 # safe initialization
  local stage_tag="${repo}:build-$(date +%s)"
  mkdir -p demos/agent-team/tester/bin
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -o demos/agent-team/tester/bin/tester ./demos/agent-team/tester >&2
  docker build --platform=linux/amd64 -t "${stage_tag}" demos/agent-team/tester >&2
  docker push "${stage_tag}" >&2
  local digest
  digest=$(docker inspect --format='{{index .RepoDigests 0}}' "${stage_tag}" 2>/dev/null \
             | awk -F'@' '{print $2}')
  if [[ -z "${digest}" ]]; then
    echo "Failed to resolve tester image digest from ${stage_tag}" >&2
    return 1
  fi
  echo "${repo}@${digest}"
}

demo-agent-team_deploy() {
  log_step "demo-agent-team_deploy"
  if ! demo-agent-team_llm_env; then
    echo "one of FIREWORKS_API_KEY, OPENAI_API_KEY, or ANTHROPIC_API_KEY must be set" >&2
    return 1
  fi
  if [[ -z "${BUCKET_NAME:-}" ]]; then
    echo "BUCKET_NAME must be set" >&2
    return 1
  fi
  if [[ -z "${KO_DOCKER_REPO:-}" ]]; then
    echo "KO_DOCKER_REPO must be set (see hack/ate-dev-env.sh.example)" >&2
    return 1
  fi

  local tester_image
  tester_image=$(demo-agent-team_build_tester)
  if [[ -z "${tester_image}" ]]; then
    return 1
  fi
  log_step "  tester image: ${tester_image}"

  ensure_crds
  # CD registry defaults match the kind local registry (see
  # hack/create-kind-cluster.sh): kaniko Jobs push over the docker
  # network name, the kubelet pulls via the containerd mirror name.
  # Override both for other clusters (e.g. an Artifact Registry repo,
  # the same value for push and pull).
  local default_model="${AGENT_MODEL:-${LLM_DEFAULT_MODEL}}"
  local planner_model="${AGENT_MODEL_PLANNER:-${LLM_PLANNER_MODEL:-${default_model}}}"
  local architect_model="${AGENT_MODEL_ARCHITECT:-${LLM_ARCHITECT_MODEL:-${default_model}}}"
  local builder_model="${AGENT_MODEL_BUILDER:-${LLM_BUILDER_MODEL:-${default_model}}}"
  local deployer_model="${AGENT_MODEL_DEPLOYER:-${LLM_DEPLOYER_MODEL:-${default_model}}}"
  log_step "  models: default=${default_model}"
  log_step "          planner=${planner_model} architect=${architect_model}"
  log_step "          builder=${builder_model} deployer=${deployer_model}"

  sed -e "s|\${BUCKET_NAME}|${BUCKET_NAME}|g" \
      -e "s|\${FIREWORKS_API_KEY_VALUE}|${FIREWORKS_API_KEY_VALUE}|g" \
      -e "s|\${OPENAI_API_KEY_VALUE}|${OPENAI_API_KEY_VALUE}|g" \
      -e "s|\${ANTHROPIC_API_KEY_VALUE}|${ANTHROPIC_API_KEY_VALUE}|g" \
      -e "s|\${AGENT_MODEL_PLANNER}|${planner_model}|g" \
      -e "s|\${AGENT_MODEL_ARCHITECT}|${architect_model}|g" \
      -e "s|\${AGENT_MODEL_BUILDER}|${builder_model}|g" \
      -e "s|\${AGENT_MODEL_DEPLOYER}|${deployer_model}|g" \
      -e "s|\${AGENT_MODEL}|${default_model}|g" \
      -e "s|\${TESTER_IMAGE}|${tester_image}|g" \
      -e "s|\${CD_REGISTRY_PUSH}|${CD_REGISTRY_PUSH:-kind-registry:5000/agent-team-app}|g" \
      -e "s|\${CD_REGISTRY_PULL}|${CD_REGISTRY_PULL:-localhost:5001/agent-team-app}|g" \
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
    agent-team-demo tester \
    agent-team-demo reviewer-quality \
    agent-team-demo reviewer-security \
    agent-team-demo builder \
    agent-team-demo deployer
  # Delete-time substitution doesn't need real values — k8s identifies
  # resources by metadata, not container spec.
  sed -e "s|\${BUCKET_NAME}|${BUCKET_NAME:-placeholder}|g" \
      -e "s|\${FIREWORKS_API_KEY_VALUE}|placeholder|g" \
      -e "s|\${OPENAI_API_KEY_VALUE}|placeholder|g" \
      -e "s|\${ANTHROPIC_API_KEY_VALUE}|placeholder|g" \
      -e "s|\${AGENT_MODEL_PLANNER}|placeholder|g" \
      -e "s|\${AGENT_MODEL_ARCHITECT}|placeholder|g" \
      -e "s|\${AGENT_MODEL_BUILDER}|placeholder|g" \
      -e "s|\${AGENT_MODEL_DEPLOYER}|placeholder|g" \
      -e "s|\${AGENT_MODEL}|${AGENT_MODEL:-placeholder}|g" \
      -e "s|\${TESTER_IMAGE}|placeholder|g" \
      -e "s|\${CD_REGISTRY_PUSH}|placeholder|g" \
      -e "s|\${CD_REGISTRY_PULL}|placeholder|g" \
      demos/agent-team/agent-team.yaml.tmpl \
    | run_kubectl delete --ignore-not-found -f -
}

demo-agent-team_usage() {
  echo ""
  echo "  Required env: FIREWORKS_API_KEY, OPENAI_API_KEY, or ANTHROPIC_API_KEY, plus BUCKET_NAME"
  echo "                (all keys that are set are mounted; primary provider is Fireworks > OpenAI > Anthropic)"
  echo "  Optional env: AGENT_MODEL (default for most roles;"
  echo "                  Fireworks: kimi-k2p6, OpenAI: gpt-5.1, Anthropic: claude-opus-4-8)"
  echo "                AGENT_MODEL_PLANNER / AGENT_MODEL_ARCHITECT / AGENT_MODEL_BUILDER / AGENT_MODEL_DEPLOYER"
  echo "                  (planner → claude-opus-4-8 when ANTHROPIC_API_KEY is set;"
  echo "                   architect → kimi-k2p7-code when FIREWORKS_API_KEY is set;"
  echo "                   builder/deployer Fireworks defaults: glm-5p2)"
  echo "                CD_REGISTRY_PUSH / CD_REGISTRY_PULL (image repo for the CD stage;"
  echo "                defaults target the kind local registry)"
  echo "  See demos/agent-team/README.md for the walkthrough."
}
