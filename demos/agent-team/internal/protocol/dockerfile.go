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

package protocol

import (
	"strconv"
	"strings"
)

// ExposedPorts returns ports named by EXPOSE instructions, in order,
// deduped. /udp ports and unresolved variables ($PORT) are skipped.
// Both the agent (parse-time validation) and the orchestrator
// (sanitizer + probe) share this so the EXPOSE contract stays one
// place.
func ExposedPorts(dockerfile string) []int32 {
	var ports []int32
	seen := map[int32]bool{}
	for _, line := range strings.Split(dockerfile, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// Dockerfile instructions are case-insensitive.
		fields := strings.Fields(line)
		if len(fields) < 2 || !strings.EqualFold(fields[0], "EXPOSE") {
			continue
		}
		for _, f := range fields[1:] {
			// EXPOSE 8080/tcp  or  EXPOSE 8080
			portStr, proto, _ := strings.Cut(f, "/")
			if proto != "" && !strings.EqualFold(proto, "tcp") {
				continue
			}
			// Skip build-arg style variables that we cannot resolve.
			if strings.ContainsAny(portStr, "$") {
				continue
			}
			n, err := strconv.ParseInt(portStr, 10, 32)
			if err != nil || n <= 0 || n > 65535 {
				continue
			}
			p := int32(n)
			if seen[p] {
				continue
			}
			seen[p] = true
			ports = append(ports, p)
		}
	}
	return ports
}
