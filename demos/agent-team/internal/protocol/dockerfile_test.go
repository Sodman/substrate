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
	"reflect"
	"testing"
)

func TestExposedPorts(t *testing.T) {
	cases := []struct {
		name string
		df   string
		want []int32
	}{
		{"single", "FROM alpine\nEXPOSE 8080\nCMD [\"app\"]", []int32{8080}},
		{"multi on one line", "EXPOSE 80 443 8080", []int32{80, 443, 8080}},
		{"multi lines", "EXPOSE 80\nEXPOSE 8080", []int32{80, 8080}},
		{"tcp suffix", "EXPOSE 8080/tcp", []int32{8080}},
		{"udp skipped", "EXPOSE 53/udp 8080/tcp", []int32{8080}},
		{"lowercase", "expose 3000", []int32{3000}},
		{"variable skipped", "EXPOSE $PORT 8080", []int32{8080}},
		{"comments ignored", "# EXPOSE 9999\nEXPOSE 8080", []int32{8080}},
		{"dedupe", "EXPOSE 8080\nEXPOSE 8080/tcp", []int32{8080}},
		{"none", "FROM alpine\nCMD [\"true\"]", nil},
		{"empty", "", nil},
		{"invalid port", "EXPOSE abc 0 70000 8080", []int32{8080}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ExposedPorts(tc.df)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("ExposedPorts() = %v, want %v", got, tc.want)
			}
		})
	}
}
