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
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/auto-optimizer/pkg/goals"
	"github.com/gke-labs/auto-optimizer/pkg/session"
	"github.com/gke-labs/auto-optimizer/pkg/state"
)

func TestGoalDetailPage(t *testing.T) {
	ctx := t.Context()
	stateStore := state.NewFileStore(t.TempDir())
	fakeClient := setupFakeKubeClient(t)

	repoKey := state.RepoKey{Host: "github.com", Owner: "gke-labs", Name: "auto-optimizer"}
	repo := &state.Repo{
		URL: "https://github.com/gke-labs/auto-optimizer", Host: repoKey.Host,
		Owner: repoKey.Owner, Name: repoKey.Name, DefaultBranch: "main", ForgeKind: "github",
	}
	if err := stateStore.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}
	for _, rec := range []*state.GoalRecord{
		{
			Goal: &goals.Goal{
				Name: "latency", Schedule: "daily", Eternal: true, Verify: "go test ./...",
				Metric: &goals.Metric{Command: "bench", Direction: "lower"},
				Body:   "# Reduce latency\nCut p99 latency by 10%.\n",
			},
			Hash: "hash1234567890", BaseCommit: "commit1234567890",
		},
		{Goal: &goals.Goal{Name: "cleanup", Body: "# Cleanup\n"}, Hash: "hash0000", BaseCommit: "commit1234567890"},
	} {
		if err := stateStore.PutGoal(ctx, repoKey, rec); err != nil {
			t.Fatalf("PutGoal(%s): %v", rec.Goal.Name, err)
		}
	}

	olderID, newerID, otherID := "20261027T100000Z-aaaa", "20261028T120000Z-bbbb", "20261028T130000Z-cccc"
	for _, r := range []*state.Run{
		{ID: olderID, Repo: repoKey, GoalName: "latency", Phase: state.PhaseFailed, BaseCommit: "oldbase123"},
		{
			ID: newerID, Repo: repoKey, GoalName: "latency", Phase: state.PhaseSucceeded,
			BaseCommit: "newbase456", PRURL: "https://github.com/gke-labs/auto-optimizer/pull/42", SessionID: "sess-latency-2",
			PhaseTimestamps: map[state.RunPhase]time.Time{state.PhasePending: time.Date(2026, 10, 28, 12, 0, 5, 0, time.UTC)},
		},
		{ID: otherID, Repo: repoKey, GoalName: "other", Phase: state.PhaseWorking},
	} {
		if err := createHeroRun(ctx, fakeClient, r, repo.URL); err != nil {
			t.Fatalf("createHeroRun(%s): %v", r.ID, err)
		}
	}

	nextRun := time.Date(2026, 10, 29, 12, 0, 0, 0, time.UTC)
	srv, err := NewServer(&fakeSessionService{}, stateStore, nil, ServerOptions{
		GoalStatus: fakeGoalStatusReader{
			repoKey.String() + "/latency": {
				Status: "waiting", Reason: "open PR #42",
				CheckedAt: time.Date(2026, 10, 28, 12, 5, 0, 0, time.UTC), NextRunAt: &nextRun,
			},
		},
		KubeClient: fakeClient,
		Namespace:  session.DefaultNamespace,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec
	}

	rec := get("/repos/github.com/gke-labs/auto-optimizer/goals/latency")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET goal status = %d, want 200\n%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		`<a href="/">Repositories</a>`,
		`<a href="/repos/github.com/gke-labs/auto-optimizer">github.com/gke-labs/auto-optimizer</a>`,
		`<span aria-current="page">latency</span>`,
		"kind: metric", "schedule: daily", "eternal", "verify: go test ./...",
		"baseCommit: commit1234567890", "hash: hash1234567890",
		"waiting", "open PR #42", "checked 2026-10-28 12:05:00 UTC", "next run 2026-10-29 12:00:00 UTC",
		`action="/repos/github.com/gke-labs/auto-optimizer/goals/latency/run"`,
		`data-pending-label="Starting..."`, "Run now",
		"Cut p99 latency by 10%.",
		"/runs/" + newerID, "/runs/" + olderID,
		"2026-10-28 12:00:05 UTC", "2026-10-27 10:00:00 UTC",
		"newbase456",
		`<a href="https://github.com/gke-labs/auto-optimizer/pull/42" target="_blank" rel="noopener noreferrer">PR</a>`,
		"/sessions/sess-latency-2",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("goal page missing %q", want)
		}
	}
	if strings.Contains(body, otherID) {
		t.Errorf("goal page should not list run %q from another goal", otherID)
	}
	if strings.Index(body, newerID) > strings.Index(body, olderID) {
		t.Errorf("runs not ordered newest first: %s after %s", newerID, olderID)
	}

	// Goal with no runs and no schedule defaults to on-change and renders the empty runs state.
	recCleanup := get("/repos/github.com/gke-labs/auto-optimizer/goals/cleanup")
	if recCleanup.Code != http.StatusOK {
		t.Fatalf("GET cleanup goal status = %d, want 200", recCleanup.Code)
	}
	for _, want := range []string{"schedule: on-change", "No runs recorded for this goal yet."} {
		if !strings.Contains(recCleanup.Body.String(), want) {
			t.Errorf("cleanup goal page missing %q", want)
		}
	}

	// Repo page and run page link to the goal detail page.
	goalHref := `href="/repos/github.com/gke-labs/auto-optimizer/goals/latency"`
	if repoBody := get("/repos/github.com/gke-labs/auto-optimizer").Body.String(); !strings.Contains(repoBody, goalHref) {
		t.Errorf("repo page missing goal link %s", goalHref)
	}
	if runBody := get("/runs/" + newerID).Body.String(); !strings.Contains(runBody, goalHref) {
		t.Errorf("run page missing goal link %s", goalHref)
	}

	for _, badPath := range []string{
		"/repos/github.com/missing/repo/goals/latency",
		"/repos/github.com/gke-labs/auto-optimizer/goals/missing",
		"/repos/github.com/gke-labs/auto-optimizer/goals/Bad_Goal",
	} {
		if r := get(badPath); r.Code != http.StatusNotFound {
			t.Errorf("GET %s status = %d, want 404", badPath, r.Code)
		}
	}
}

func TestRenderGoalPage_CancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := RenderGoalPage(ctx, httptest.NewRecorder(), GoalPageData{}); err == nil {
		t.Fatal("expected error for cancelled context, got nil")
	}
}
