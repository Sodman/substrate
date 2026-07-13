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
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
)

func TestIsPreviewHost(t *testing.T) {
	cases := []struct {
		host string
		want bool
	}{
		{"preview.localhost", true},
		{"preview.localhost:8090", true},
		{"PREVIEW.LOCALHOST:8090", true},
		{"preview.127.0.0.1", true},
		{"preview.127.0.0.1:8090", true},
		{"localhost", false},
		{"localhost:8090", false},
		{"127.0.0.1:8090", false},
		{"preview.example.com", false},
		{"notpreview.localhost", false},
	}
	for _, tc := range cases {
		if got := isPreviewHost(tc.host); got != tc.want {
			t.Errorf("isPreviewHost(%q) = %v, want %v", tc.host, got, tc.want)
		}
	}
}

func TestPreviewProxyNotReady(t *testing.T) {
	// No deploy manager.
	p := newPreviewProxy(nil, testNS)
	rec := httptest.NewRecorder()
	p.handlePath(rec, httptest.NewRequest(http.MethodGet, "/preview/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("nil dm: status %d, want 503", rec.Code)
	}

	// Idle CD state.
	dm := &deployManager{st: deployStatus{Phase: cdIdle}}
	p = newPreviewProxy(dm, testNS)
	rec = httptest.NewRecorder()
	p.handlePath(rec, httptest.NewRequest(http.MethodGet, "/preview/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("idle: status %d, want 503", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "not deployed") {
		t.Errorf("idle body = %q", rec.Body.String())
	}

	// Building.
	dm.st.Phase = cdBuilding
	rec = httptest.NewRecorder()
	p.handlePath(rec, httptest.NewRequest(http.MethodGet, "/preview/", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("building: status %d, want 503", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "building") {
		t.Errorf("building body = %q", rec.Body.String())
	}
}

func TestPreviewProxyRedirectAndStrip(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Echo path and a query so we can assert rewrite.
		_, _ = io.WriteString(w, "PATH="+r.URL.Path+"|Q="+r.URL.RawQuery+"|HOST="+r.Host)
	}))
	t.Cleanup(backend.Close)
	bu, err := url.Parse(backend.URL)
	if err != nil {
		t.Fatal(err)
	}

	dm := &deployManager{st: deployStatus{
		Phase:   cdDeployed,
		Service: testAppName,
		Port:    80,
	}}
	p := newPreviewProxy(dm, testNS)
	p.resolve = func(svc string, port int32) *url.URL {
		if svc != testAppName || port != 80 {
			t.Errorf("resolve(%q, %d)", svc, port)
		}
		return bu
	}

	// /preview → redirect to /preview/
	rec := httptest.NewRecorder()
	p.handlePath(rec, httptest.NewRequest(http.MethodGet, "/preview", nil))
	if rec.Code != http.StatusTemporaryRedirect {
		t.Fatalf("redirect status %d, want %d", rec.Code, http.StatusTemporaryRedirect)
	}
	if loc := rec.Header().Get("Location"); loc != "/preview/" {
		t.Errorf("Location = %q, want /preview/", loc)
	}

	// /preview/api/todos?x=1 → backend sees /api/todos?x=1
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/preview/api/todos?x=1", nil)
	p.handlePath(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("proxy status %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if !strings.Contains(body, "PATH=/api/todos") {
		t.Errorf("path rewrite: body %q", body)
	}
	if !strings.Contains(body, "Q=x=1") {
		t.Errorf("query preserved: body %q", body)
	}
}

func TestPreviewProxyHostBased(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok:"+r.URL.Path)
	}))
	t.Cleanup(backend.Close)
	bu, _ := url.Parse(backend.URL)

	dm := &deployManager{st: deployStatus{
		Phase:   cdDeployed,
		Service: testAppName,
		Port:    80,
	}}
	p := newPreviewProxy(dm, testNS)
	p.resolve = func(string, int32) *url.URL { return bu }

	dash := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "dashboard")
	})
	h := wrapPreviewHost(dash, p)

	// Normal host → dashboard.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://localhost:8090/", nil)
	req.Host = "localhost:8090"
	h.ServeHTTP(rec, req)
	if rec.Body.String() != "dashboard" {
		t.Errorf("localhost → %q", rec.Body.String())
	}

	// Preview host → app at root.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "http://preview.localhost:8090/api/todos", nil)
	req.Host = "preview.localhost:8090"
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("preview host status %d: %s", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != "ok:/api/todos" {
		t.Errorf("preview host body = %q", got)
	}
}

func TestPreviewProxyBackendUnreachable(t *testing.T) {
	dm := &deployManager{st: deployStatus{
		Phase:   cdDeployed,
		Service: testAppName,
		Port:    80,
	}}
	p := newPreviewProxy(dm, testNS)
	p.resolve = func(string, int32) *url.URL {
		return &url.URL{Scheme: "http", Host: "127.0.0.1:1"} // nothing listens
	}
	rec := httptest.NewRecorder()
	p.handlePath(rec, httptest.NewRequest(http.MethodGet, "/preview/", nil))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status %d, want 502; body %q", rec.Code, rec.Body.String())
	}
}
