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
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
)

// previewProxy reverse-proxies the continuous-deployment app onto the
// orchestrator listen port so a single dashboard port-forward is enough
// to open the live app in a browser.
//
// Two entry points:
//
//   - Host-based: Host preview.localhost (or preview.127.0.0.1) proxies
//     at URL root. Absolute paths in the app (/api/..., /static/...) work.
//     Modern browsers resolve *.localhost to 127.0.0.1, so the existing
//     kubectl port-forward to the dashboard Service reaches this host.
//
//   - Path-based: /preview/* strips the prefix and proxies. Convenient
//     fallback link; breaks apps that hard-code root-absolute URLs.
type previewProxy struct {
	dm        *deployManager
	namespace string

	// resolve builds the upstream URL. Nil uses in-cluster Service DNS.
	// Tests inject a URL pointing at an httptest.Server.
	resolve func(svc string, port int32) *url.URL
}

func newPreviewProxy(dm *deployManager, namespace string) *previewProxy {
	return &previewProxy{dm: dm, namespace: namespace}
}

// isPreviewHost reports whether the request Host is the live-app vhost.
func isPreviewHost(host string) bool {
	h := host
	if name, _, err := net.SplitHostPort(host); err == nil {
		h = name
	}
	switch strings.ToLower(h) {
	case "preview.localhost", "preview.127.0.0.1":
		return true
	default:
		return false
	}
}

// wrapPreviewHost routes preview.* Host headers to the proxy and
// everything else to next (the dashboard mux).
func wrapPreviewHost(next http.Handler, p *previewProxy) http.Handler {
	if p == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isPreviewHost(r.Host) {
			p.serve(w, r, r.URL.Path)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// handlePath serves /preview and /preview/* with the prefix stripped.
func (p *previewProxy) handlePath(w http.ResponseWriter, r *http.Request) {
	if p == nil {
		http.Error(w, "preview is unavailable (continuous deployment disabled)", http.StatusServiceUnavailable)
		return
	}
	path := r.URL.Path
	const prefix = "/preview"
	switch {
	case path == prefix:
		// Canonicalize so relative links inside the app resolve under /preview/.
		http.Redirect(w, r, prefix+"/", http.StatusTemporaryRedirect)
		return
	case strings.HasPrefix(path, prefix+"/"):
		path = strings.TrimPrefix(path, prefix)
		if path == "" {
			path = "/"
		}
	default:
		http.NotFound(w, r)
		return
	}
	p.serve(w, r, path)
}

// backend returns the current CD Service target, or ok=false with the
// phase string for error messages.
func (p *previewProxy) backend() (svc string, port int32, phase string, ok bool) {
	if p == nil || p.dm == nil {
		return "", 0, "disabled", false
	}
	st := p.dm.status()
	if st.Phase != cdDeployed || st.Service == "" || st.Port <= 0 {
		return "", 0, st.Phase, false
	}
	return st.Service, st.Port, st.Phase, true
}

func (p *previewProxy) upstream(svc string, port int32) *url.URL {
	if p.resolve != nil {
		return p.resolve(svc, port)
	}
	host := fmt.Sprintf("%s.%s.svc.cluster.local", svc, p.namespace)
	return &url.URL{
		Scheme: "http",
		Host:   net.JoinHostPort(host, strconv.Itoa(int(port))),
	}
}

// serve reverse-proxies the request to the deployed app, rewriting the
// path to path (already strip-prefixed for /preview/*).
func (p *previewProxy) serve(w http.ResponseWriter, r *http.Request, path string) {
	svc, port, phase, ok := p.backend()
	if !ok {
		msg := "app not deployed yet"
		switch phase {
		case "disabled", "":
			msg = "preview is unavailable (continuous deployment disabled)"
		case cdIdle:
			msg = "app not deployed yet (no successful deploy this run)"
		default:
			msg = fmt.Sprintf("app not deployed yet (phase: %s)", phase)
		}
		http.Error(w, msg, http.StatusServiceUnavailable)
		return
	}
	target := p.upstream(svc, port)
	if path == "" {
		path = "/"
	}
	proxy := httputil.NewSingleHostReverseProxy(target)
	origDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		origDirector(req)
		req.URL.Path = path
		req.URL.RawPath = ""
		// Preserve the query string from the original request.
		req.URL.RawQuery = r.URL.RawQuery
		req.Host = target.Host
	}
	proxy.ErrorHandler = func(rw http.ResponseWriter, _ *http.Request, err error) {
		log.Printf("preview proxy → %s: %v", target.Host, err)
		http.Error(rw, "preview backend unreachable: "+err.Error(), http.StatusBadGateway)
	}
	// Avoid buffering the whole body for large uploads; demos rarely
	// need this but it's the safe default for a reverse proxy.
	proxy.FlushInterval = -1
	proxy.ServeHTTP(w, r)
}
