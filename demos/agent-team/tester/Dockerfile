# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The tester actor's image carries real toolchains so it can execute
# the LLM-generated code (go vet/build/test, node syntax checks, python
# compilation) inside its gVisor sandbox. Far heavier than the LLM
# agents' distroless image — and substrate still suspends it to a
# snapshot whenever it is idle.
#
# The tester binary is cross-compiled on the host by
# hack/install-demo-agent-team.sh and copied in (see
# demo-agent-team_build_tester).

FROM golang:alpine

RUN apk add --no-cache nodejs python3

COPY bin/tester /usr/local/bin/tester

ENTRYPOINT ["/usr/local/bin/tester"]
