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

package web

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/auto-optimizer/pkg/goals"
	"github.com/gke-labs/auto-optimizer/pkg/session"
	"github.com/gke-labs/auto-optimizer/pkg/state"
	"github.com/gke-labs/auto-optimizer/pkg/web/auth"
)

var wantCSPDirectives = []string{
	"default-src 'none'",
	"script-src 'self'",
	"style-src 'self'",
	"img-src 'self'",
	"connect-src 'self'",
	"base-uri 'none'",
	"frame-ancestors 'none'",
}

func assertSecurityHeaders(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	for name, want := range map[string]string{
		"X-Content-Type-Options": "nosniff",
		"X-Frame-Options":        "DENY",
		"Referrer-Policy":        "no-referrer",
	} {
		if vals := rec.Header().Values(name); len(vals) != 1 || vals[0] != want {
			t.Errorf("%s = %q, want single value %q", name, vals, want)
		}
	}
	cspVals := rec.Header().Values("Content-Security-Policy")
	if len(cspVals) != 1 {
		t.Fatalf("Content-Security-Policy = %q, want single header value", cspVals)
	}
	csp := cspVals[0]
	if strings.Contains(csp, "'unsafe-inline'") || strings.Contains(csp, "'unsafe-eval'") {
		t.Errorf("Content-Security-Policy must not allow unsafe-inline or unsafe-eval: %q", csp)
	}
	for _, dir := range wantCSPDirectives {
		if !strings.Contains(csp, dir) {
			t.Errorf("Content-Security-Policy %q missing directive %q", csp, dir)
		}
	}
}

func TestServer_SecurityHeaders(t *testing.T) {
	repoKey := state.RepoKey{Host: "github.com", Owner: "gke-labs", Name: "auto-optimizer"}
	runID := "20261030T120000Z-beef"

	store := state.NewFileStore(t.TempDir())
	if err := store.PutRepo(t.Context(), &state.Repo{
		Host: repoKey.Host, Owner: repoKey.Owner, Name: repoKey.Name, DefaultBranch: "main",
	}); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}
	kubeClient := setupFakeKubeClient(t)
	if err := createHeroRun(t.Context(), kubeClient, &state.Run{
		ID:       runID,
		Repo:     repoKey,
		GoalName: "bench",
		Phase:    state.PhaseWorking,
		Goal: &goals.Goal{
			Name:     "bench",
			Schedule: "daily",
			Verify:   "go test ./...",
			Body:     "# Bench\nImprove throughput.\n",
		},
	}, ""); err != nil {
		t.Fatalf("createHeroRun: %v", err)
	}

	tests := []struct {
		name         string
		svc          *fakeSessionService
		method       string
		path         string
		withCSRF     bool
		form         url.Values
		wantStatus   int
		wantBodyPart string
		checkHTML    bool
	}{
		{name: "repos page", svc: &fakeSessionService{}, method: http.MethodGet, path: "/", wantStatus: http.StatusOK, checkHTML: true},
		{name: "run page with frozen goal", svc: &fakeSessionService{}, method: http.MethodGet, path: "/runs/" + runID, wantStatus: http.StatusOK, wantBodyPart: "Frozen Goal: bench", checkHTML: true},
		{name: "static css", svc: &fakeSessionService{}, method: http.MethodGet, path: "/static/style.css", wantStatus: http.StatusOK},
		{name: "static js", svc: &fakeSessionService{}, method: http.MethodGet, path: "/static/ui.js", wantStatus: http.StatusOK},
		{name: "healthz", svc: &fakeSessionService{}, method: http.MethodGet, path: "/healthz", wantStatus: http.StatusOK},
		{name: "not found", svc: &fakeSessionService{}, method: http.MethodGet, path: "/does-not-exist", wantStatus: http.StatusNotFound, checkHTML: true},
		{name: "csrf rejected", svc: &fakeSessionService{}, method: http.MethodPost, path: "/sessions", form: url.Values{"name": {"alpha"}}, wantStatus: http.StatusForbidden},
		{name: "post redirect", svc: &fakeSessionService{}, method: http.MethodPost, path: "/sessions", withCSRF: true, form: url.Values{"name": {"alpha"}}, wantStatus: http.StatusSeeOther},
		{name: "internal error", svc: &fakeSessionService{listErr: errors.New("backend failure")}, method: http.MethodGet, path: "/sessions", wantStatus: http.StatusInternalServerError},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := NewServer(tc.svc, store, nil, ServerOptions{
				KubeClient: kubeClient,
				Namespace:  session.DefaultNamespace,
			})
			if err != nil {
				t.Fatalf("NewServer: %v", err)
			}

			var req *http.Request
			if tc.method == http.MethodPost {
				form := url.Values{}
				for k, v := range tc.form {
					form[k] = v
				}
				if tc.withCSRF {
					form.Set(auth.CSRFFormField, "valid-csrf")
				}
				req = httptest.NewRequest(tc.method, tc.path, strings.NewReader(form.Encode()))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				if tc.withCSRF {
					req.AddCookie(&http.Cookie{Name: csrfCookieName, Value: "valid-csrf"})
				}
			} else {
				req = httptest.NewRequest(tc.method, tc.path, nil)
			}

			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%q)", rec.Code, tc.wantStatus, rec.Body.String())
			}

			assertSecurityHeaders(t, rec)

			body := rec.Body.String()
			if tc.wantBodyPart != "" && !strings.Contains(body, tc.wantBodyPart) {
				t.Errorf("body missing %q:\n%s", tc.wantBodyPart, body)
			}
			if tc.checkHTML {
				if strings.Contains(body, "style=") {
					t.Errorf("rendered HTML contains inline style attribute incompatible with style-src 'self':\n%s", body)
				}
				if strings.Contains(body, "<script>") {
					t.Errorf("rendered HTML contains inline script incompatible with script-src 'self':\n%s", body)
				}
			}
		})
	}
}

func TestWithSecurityHeaders_AuthResponses(t *testing.T) {
	sessionKey := []byte("0123456789abcdef0123456789abcdef")
	fixedNow := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	fakeGitHub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/login/oauth/access_token":
			_, _ = w.Write([]byte(`{"access_token":"tok-` + r.FormValue("code") + `"}`))
		case "/user":
			login := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer tok-")
			_, _ = w.Write([]byte(`{"login":"` + login + `"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer fakeGitHub.Close()

	srv, err := NewServer(&fakeSessionService{}, state.NewFileStore(t.TempDir()), nil, ServerOptions{
		RequireSignIn: true,
		SessionKey:    sessionKey,
		KubeClient:    setupFakeKubeClient(t),
		Namespace:     session.DefaultNamespace,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	authHandler, err := auth.NewGitHubHandler(auth.GitHubOptions{
		ClientID:     "client-id",
		ClientSecret: "client-secret",
		PublicURL:    "https://ao.example.com",
		AllowedUsers: []string{"octocat"},
		BaseURL:      fakeGitHub.URL,
		APIURL:       fakeGitHub.URL,
	}, sessionKey, func() time.Time { return fixedNow }, srv)
	if err != nil {
		t.Fatalf("NewGitHubHandler: %v", err)
	}
	handler := WithSecurityHeaders(authHandler)

	sessionVal, err := auth.Session{Login: "octocat", Expires: fixedNow.Add(time.Hour)}.Encode(sessionKey)
	if err != nil {
		t.Fatalf("Session.Encode: %v", err)
	}
	reqWith := func(method, target, body, accept string, cookies ...*http.Cookie) *http.Request {
		req := httptest.NewRequest(method, target, strings.NewReader(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		for _, c := range cookies {
			req.AddCookie(c)
		}
		return req
	}

	stateCookie := &http.Cookie{Name: auth.OAuthStateCookieName, Value: "s1"}
	sessionCookie := &http.Cookie{Name: auth.CookieName, Value: sessionVal}
	logoutForm := url.Values{"csrf": {auth.CSRFToken(sessionVal, sessionKey)}}.Encode()

	for _, tc := range []struct {
		name       string
		req        *http.Request
		wantStatus int
		checkHTML  bool
	}{
		{"login redirect", reqWith(http.MethodGet, "/login", "", ""), http.StatusFound, false},
		{"callback missing state", reqWith(http.MethodGet, "/auth/github/callback?code=octocat&state=s1", "", ""), http.StatusBadRequest, false},
		{"callback forbidden html", reqWith(http.MethodGet, "/auth/github/callback?code=intruder&state=s1", "", "", stateCookie), http.StatusForbidden, true},
		{"callback allowed redirect", reqWith(http.MethodGet, "/auth/github/callback?code=octocat&state=s1", "", "", stateCookie), http.StatusSeeOther, false},
		{"logout csrf rejected", reqWith(http.MethodPost, "/logout", "", ""), http.StatusForbidden, false},
		{"logout redirect", reqWith(http.MethodPost, "/logout", logoutForm, "", sessionCookie), http.StatusSeeOther, false},
		{"unauthenticated html redirect", reqWith(http.MethodGet, "/", "", "text/html"), http.StatusSeeOther, false},
		{"unauthenticated api request", reqWith(http.MethodPost, "/sessions", "", ""), http.StatusUnauthorized, false},
		{"authenticated page single headers", reqWith(http.MethodGet, "/", "", "", sessionCookie), http.StatusOK, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, tc.req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%q)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			assertSecurityHeaders(t, rec)
			if tc.checkHTML {
				if body := rec.Body.String(); strings.Contains(body, "style=") || strings.Contains(body, "<script>") {
					t.Errorf("rendered HTML contains inline style or script:\n%s", body)
				}
			}
		})
	}

	t.Run("nil handler falls back to 404 with security headers", func(t *testing.T) {
		rec := httptest.NewRecorder()
		WithSecurityHeaders(nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("status = %d, want %d", rec.Code, http.StatusNotFound)
		}
		assertSecurityHeaders(t, rec)
	})
}
