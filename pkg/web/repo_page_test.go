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
	"github.com/gke-labs/auto-optimizer/pkg/run"
	"github.com/gke-labs/auto-optimizer/pkg/state"
)

func TestRenderRepoPage(t *testing.T) {
	rec := httptest.NewRecorder()
	repo := &state.Repo{
		URL:            "https://github.com/gke-labs/auto-optimizer",
		Host:           "github.com",
		Owner:          "gke-labs",
		Name:           "auto-optimizer",
		DefaultBranch:  "main",
		HeadCommit:     "abcdef1234567890",
		ForgeKind:      "github",
		RegisteredTime: time.Date(2026, 10, 27, 10, 0, 0, 0, time.UTC),
		LastChangeTime: time.Date(2026, 10, 28, 12, 0, 0, 0, time.UTC),
	}

	latestRun := &state.Run{
		ID:         "20261028T120000Z-abcd",
		Repo:       repo.Key(),
		GoalName:   "latency",
		Phase:      state.PhaseWorking,
		BaseCommit: "commit1234567890",
		Branch:     "ao/latency/run-1",
		PRURL:      "https://github.com/gke-labs/auto-optimizer/pull/1",
		SessionID:  "sess-latency-1",
		PhaseTimestamps: map[state.RunPhase]time.Time{
			state.PhasePending: time.Date(2026, 10, 28, 12, 0, 5, 0, time.UTC),
		},
	}

	data := RepoPageData{
		Repo: repo,
		Goals: []GoalEntry{
			{
				Record: &state.GoalRecord{
					Goal:       &goals.Goal{Name: "latency", Schedule: "daily", Eternal: true},
					Hash:       "hash1234567890",
					BaseCommit: "commit1234567890",
				},
				LatestRun: latestRun,
				ScheduleStatus: &run.GoalScheduleStatus{
					Status:    "waiting",
					Reason:    "open PR #123",
					CheckedAt: time.Date(2026, 10, 28, 12, 5, 0, 0, time.UTC),
				},
			},
			{
				Record: &state.GoalRecord{
					Goal:       &goals.Goal{Name: "cleanup"},
					Hash:       "hash0000000000",
					BaseCommit: "commit1234567890",
				},
			},
		},
		RecentRuns: []*state.Run{
			latestRun,
			{ID: "20261027T093000Z-1234", Repo: repo.Key(), GoalName: "cleanup", Phase: state.PhaseFailed},
		},
		ActionError: "goal already has an active run",
	}

	err := RenderRepoPage(t.Context(), rec, data)
	if err != nil {
		t.Fatalf("RenderRepoPage returned unexpected error: %v", err)
	}

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	if got := rec.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Errorf("Content-Type = %q, want %q", got, "text/html; charset=utf-8")
	}

	body := rec.Body.String()
	wantPRLink := `<a href="https://github.com/gke-labs/auto-optimizer/pull/1" target="_blank" rel="noopener noreferrer">PR</a>`
	for _, expected := range []string{
		`<nav class="breadcrumb" aria-label="Breadcrumb">`,
		`<a href="/">Repositories</a>`,
		`<span aria-current="page">github.com/gke-labs/auto-optimizer</span>`,
		"github.com/gke-labs/auto-optimizer",
		"latency",
		"daily",
		"eternal",
		"waiting",
		"open PR #123",
		"checked 2026-10-28 12:05:00 UTC",
		"on-change",
		"Working",
		"20261028T120000Z-abcd",
		"2026-10-28 12:00:05 UTC",
		"2026-10-27 09:30:00 UTC",
		"ao/latency/run-1",
		"sess-latency-1",
		wantPRLink,
		`action="/repos/github.com/gke-labs/auto-optimizer/goals/latency/run"`,
		`<div class="card error-banner" role="alert">`,
		`<h2>Cannot Start Run</h2>`,
		"goal already has an active run",
	} {
		if !strings.Contains(body, expected) {
			t.Errorf("expected body to contain %q, got:\n%s", expected, body)
		}
	}
	if got := strings.Count(body, wantPRLink); got != 2 {
		t.Errorf("PR link count = %d, want 2 (goals and recent runs tables)", got)
	}
}

func TestRenderRepoPage_CancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	rec := httptest.NewRecorder()
	err := RenderRepoPage(ctx, rec, RepoPageData{})
	if err == nil {
		t.Fatal("expected error for cancelled context, got nil")
	}
}
