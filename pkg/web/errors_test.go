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
	"sync"
	"testing"

	"github.com/go-logr/logr/funcr"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/gke-labs/auto-optimizer/pkg/scoped"
	"github.com/gke-labs/auto-optimizer/pkg/session"
	"github.com/gke-labs/auto-optimizer/pkg/sessionapi"
	"github.com/gke-labs/auto-optimizer/pkg/state"
	"github.com/gke-labs/auto-optimizer/pkg/web/auth"
)

func TestHandlers_HideInternalErrorsAndLogDiagnostics(t *testing.T) {
	const leak = "/var/lib/ao/secret-store/state.json"
	internalErr := errors.New("open " + leak + ": permission denied")

	repoKey := state.RepoKey{Host: "github.com", Owner: "gke-labs", Name: "auto-optimizer"}
	runID := "20261030T120000Z-abcd"

	store := state.NewFileStore(t.TempDir())
	if err := store.PutRepo(t.Context(), &state.Repo{
		Host: repoKey.Host, Owner: repoKey.Owner, Name: repoKey.Name, DefaultBranch: "main",
	}); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}
	kubeClient := setupFakeKubeClient(t)
	if err := createHeroRun(t.Context(), kubeClient, &state.Run{
		ID: runID, Repo: repoKey, GoalName: "bench", Phase: state.PhaseWorking,
	}, ""); err != nil {
		t.Fatalf("createHeroRun: %v", err)
	}
	runDetail := map[string]*sessionapi.SessionDetail{
		"runsess": {Summary: sessionapi.SessionSummary{Name: "runsess", RunID: runID, Repo: repoKey.String()}},
	}

	tests := []struct {
		name       string
		svc        *fakeSessionService
		starter    RunStarter
		orch       Orchestrator
		method     string
		path       string
		form       url.Values
		wantStatus int
		wantBody   string
		wantHidden string
		wantLogged string
	}{
		{name: "list sessions", svc: &fakeSessionService{listErr: internalErr}, method: http.MethodGet, path: "/sessions", wantStatus: http.StatusInternalServerError},
		{name: "get session", svc: &fakeSessionService{detailErr: internalErr}, method: http.MethodGet, path: "/sessions/alpha", wantStatus: http.StatusInternalServerError},
		{name: "get run sessions", svc: &fakeSessionService{runSessionsErr: internalErr}, method: http.MethodGet, path: "/runs/" + runID, wantStatus: http.StatusInternalServerError},
		{name: "create session invalid arg", svc: &fakeSessionService{createErr: status.Errorf(codes.InvalidArgument, "unknown toolset %s", leak)}, method: http.MethodPost, path: "/sessions", form: url.Values{"name": {"alpha"}, "toolset": {"custom"}}, wantStatus: http.StatusBadRequest, wantBody: "Invalid session parameters"},
		{name: "create session already exists", svc: &fakeSessionService{createErr: status.Errorf(codes.AlreadyExists, "cannot create: %v", internalErr)}, method: http.MethodPost, path: "/sessions", form: url.Values{"name": {"alpha"}}, wantStatus: http.StatusConflict, wantBody: "Unable to create session"},
		{name: "create session internal", svc: &fakeSessionService{createErr: internalErr}, method: http.MethodPost, path: "/sessions", form: url.Values{"name": {"alpha"}}, wantStatus: http.StatusInternalServerError},
		{name: "post message detail err", svc: &fakeSessionService{detailErr: internalErr}, method: http.MethodPost, path: "/sessions/alpha/messages", form: url.Values{"text": {"hi"}}, wantStatus: http.StatusInternalServerError},
		{name: "post message start turn err", svc: &fakeSessionService{startTurnErr: internalErr}, method: http.MethodPost, path: "/sessions/alpha/messages", form: url.Values{"text": {"hi"}}, wantStatus: http.StatusInternalServerError},
		{name: "post message orch err", svc: &fakeSessionService{details: runDetail}, orch: &fakeOrchestrator{postErr: internalErr}, method: http.MethodPost, path: "/sessions/runsess/messages", form: url.Values{"text": {"hi"}}, wantStatus: http.StatusInternalServerError},
		{name: "post message missing orch", svc: &fakeSessionService{details: runDetail}, method: http.MethodPost, path: "/sessions/runsess/messages", form: url.Values{"text": {"hi"}}, wantStatus: http.StatusInternalServerError, wantHidden: "orchestrator not configured", wantLogged: "orchestrator not configured"},
		{name: "start goal run err", svc: &fakeSessionService{}, starter: &failRunStarter{err: internalErr}, method: http.MethodPost, path: "/repos/github.com/gke-labs/auto-optimizer/goals/bench/run", form: url.Values{}, wantStatus: http.StatusInternalServerError},
		{name: "malformed form unknown field", svc: &fakeSessionService{}, method: http.MethodPost, path: "/sessions", form: url.Values{"name": {"alpha"}, "unexpected_field": {"1"}}, wantStatus: http.StatusBadRequest, wantBody: auth.ErrMalformedForm.Error(), wantHidden: "unexpected_field", wantLogged: "unexpected_field"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv, err := NewServer(tc.svc, store, tc.starter, ServerOptions{
				Orchestrator: tc.orch, KubeClient: kubeClient, Namespace: session.DefaultNamespace,
			})
			if err != nil {
				t.Fatalf("NewServer: %v", err)
			}

			var mu sync.Mutex
			var logs strings.Builder
			logger := funcr.New(func(prefix, args string) {
				mu.Lock()
				defer mu.Unlock()
				logs.WriteString(prefix + " " + args + "\n")
			}, funcr.Options{Verbosity: 4})

			var req *http.Request
			if tc.method == http.MethodPost {
				form := url.Values{auth.CSRFFormField: {"valid-csrf"}}
				for k, v := range tc.form {
					form[k] = v
				}
				req = httptest.NewRequest(tc.method, tc.path, strings.NewReader(form.Encode()))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				req.AddCookie(&http.Cookie{Name: csrfCookieName, Value: "valid-csrf"})
			} else {
				req = httptest.NewRequest(tc.method, tc.path, nil)
			}
			req = req.WithContext(scoped.WithLog(req.Context(), logger))

			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%q)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			wantBody := tc.wantBody
			if wantBody == "" {
				wantBody = http.StatusText(tc.wantStatus)
			}
			body := strings.TrimSpace(rec.Body.String())
			if body != wantBody {
				t.Errorf("body = %q, want %q", body, wantBody)
			}
			wantHidden, wantLogged := tc.wantHidden, tc.wantLogged
			if wantHidden == "" {
				wantHidden = leak
			}
			if wantLogged == "" {
				wantLogged = leak
			}
			if strings.Contains(body, wantHidden) {
				t.Errorf("response body leaked %q: %q", wantHidden, body)
			}
			mu.Lock()
			logged := logs.String()
			mu.Unlock()
			if !strings.Contains(logged, wantLogged) {
				t.Errorf("diagnostics log missing %q:\n%s", wantLogged, logged)
			}
		})
	}
}
