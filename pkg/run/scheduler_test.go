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

package run

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	herorunv1alpha1 "github.com/gke-labs/auto-optimizer/api/herorun/v1alpha1"
	"github.com/gke-labs/auto-optimizer/pkg/forge"
	"github.com/gke-labs/auto-optimizer/pkg/goals"
	"github.com/gke-labs/auto-optimizer/pkg/state"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func newTestScheduler(t *testing.T, opts SchedulerOptions) *Scheduler {
	t.Helper()
	if opts.Orchestrator == nil {
		harness, _, _ := setupTestHarness(t, nil)
		scheme, err := NewScheme()
		if err != nil {
			t.Fatalf("NewScheme: %v", err)
		}
		fakeClient := newTestFakeClientBuilder(scheme).Build()
		orch := newTestOrchestrator(t, OrchestratorOptions{
			Store:      opts.Store,
			Harness:    harness,
			KubeClient: fakeClient,
		})
		if err := orch.Resume(t.Context()); err != nil {
			t.Fatalf("orch.Resume: %v", err)
		}
		opts.Orchestrator = orch
	}
	s, err := NewScheduler(opts)
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	return s
}

func saveTestHeroRun(t *testing.T, ctx context.Context, orch *Orchestrator, run *state.Run) {
	t.Helper()
	name := sandboxNameForRun(run.ID)
	var hr herorunv1alpha1.HeroRun
	if err := orch.kubeClient.Get(ctx, client.ObjectKey{Namespace: orch.namespace(), Name: name}, &hr); err != nil {
		t.Fatalf("getting HeroRun %s: %v", name, err)
	}
	if _, err := orch.saveHeroRun(ctx, &hr, run); err != nil {
		t.Fatalf("saving HeroRun %s: %v", name, err)
	}
}

func TestScheduler_NewGoalCreatesRun(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	store := state.NewFileStore(dir)

	repo := &state.Repo{
		URL:           "https://github.com/gke-labs/example-repo",
		Host:          "github.com",
		Owner:         "gke-labs",
		Name:          "example-repo",
		DefaultBranch: "main",
	}
	if err := store.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}

	goalRec := &state.GoalRecord{
		Goal: &goals.Goal{
			Name:     "optimize-latency",
			Body:     "Optimize latency below 50ms",
			Hash:     "hash-v1",
			Schedule: "on-change",
		},
		Hash:       "hash-v1",
		BaseCommit: "commit-aaa",
	}
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal: %v", err)
	}

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	scheduler := newTestScheduler(t, SchedulerOptions{
		Store: store,
		Clock: func() time.Time { return now },
	})

	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick: %v", err)
	}

	runs, err := scheduler.listRuns(ctx, repo)
	if err != nil {
		t.Fatalf("listRuns: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("expected 1 run, got %d", len(runs))
	}

	run := runs[0]
	if run.GoalName != "optimize-latency" {
		t.Errorf("expected goal name optimize-latency, got %q", run.GoalName)
	}
	if run.Phase != state.PhasePending {
		t.Errorf("expected phase %s, got %s", state.PhasePending, run.Phase)
	}
	if run.BaseCommit != "commit-aaa" {
		t.Errorf("expected BaseCommit commit-aaa, got %q", run.BaseCommit)
	}
	if run.Goal == nil || run.Goal.Hash != "hash-v1" {
		t.Errorf("expected frozen goal with hash hash-v1, got %+v", run.Goal)
	}

	events, err := store.ReadEvents(ctx, repo.Key(), run.ID)
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Phase != state.PhasePending {
		t.Errorf("expected event phase Pending, got %s", events[0].Phase)
	}
	if events[0].Data.(map[string]any)["reason"] != "new goal" {
		t.Errorf("expected reason 'new goal', got %v", events[0].Data)
	}
	if _, ok := events[0].Data.(map[string]any)["by"]; ok {
		t.Errorf("expected no 'by' for scheduler-created run, got %v", events[0].Data)
	}

	// Verify goal.json was NOT modified
	recAfter, err := store.GetGoal(ctx, repo.Key(), "optimize-latency")
	if err != nil {
		t.Fatalf("GetGoal: %v", err)
	}
	if recAfter.LastRunID != "" {
		t.Errorf("expected goal.json not to be touched; LastRunID = %q", recAfter.LastRunID)
	}
}

func TestScheduler_PublishesHeroRunOnRunCreation(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	store := state.NewFileStore(dir)

	repo := &state.Repo{
		URL:           "https://github.com/gke-labs/example-repo",
		Host:          "github.com",
		Owner:         "gke-labs",
		Name:          "example-repo",
		DefaultBranch: "main",
	}
	if err := store.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}

	goalRec := &state.GoalRecord{
		Goal: &goals.Goal{
			Name:     "optimize-latency",
			Body:     "Optimize latency below 50ms",
			Hash:     "hash-v1",
			Schedule: "on-change",
		},
		Hash:       "hash-v1",
		BaseCommit: "commit-aaa",
	}
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal: %v", err)
	}

	scheme, err := NewScheme()
	if err != nil {
		t.Fatalf("NewScheme: %v", err)
	}
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&herorunv1alpha1.HeroRun{}, &herorunv1alpha1.Session{}, &herorunv1alpha1.SessionMessage{}).
		Build()
	harness, _, _ := setupTestHarness(t, nil)

	orch := newTestOrchestrator(t, OrchestratorOptions{
		Store:      store,
		Harness:    harness,
		KubeClient: fakeClient,
	})

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	scheduler, err := NewScheduler(SchedulerOptions{
		Store:        store,
		Orchestrator: orch,
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick: %v", err)
	}

	runs, err := scheduler.listRuns(ctx, repo)
	if err != nil || len(runs) != 1 {
		t.Fatalf("expected 1 run, got %d (err: %v)", len(runs), err)
	}

	var hr herorunv1alpha1.HeroRun
	hrKey := client.ObjectKey{
		Namespace: harness.Namespace(),
		Name:      sandboxNameForRun(runs[0].ID),
	}
	if err := fakeClient.Get(ctx, hrKey, &hr); err != nil {
		t.Fatalf("expected HeroRun to be created on run creation, got: %v", err)
	}
	if hr.Spec.Repository != repo.URL {
		t.Errorf("expected Spec.Repository %q, got %q", repo.URL, hr.Spec.Repository)
	}
}

func TestScheduler_UnchangedGoalDoesNotCreateRun(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	store := state.NewFileStore(dir)

	repo := &state.Repo{
		URL:           "https://github.com/gke-labs/example-repo",
		Host:          "github.com",
		Owner:         "gke-labs",
		Name:          "example-repo",
		DefaultBranch: "main",
	}
	if err := store.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}

	goalRec := &state.GoalRecord{
		Goal: &goals.Goal{
			Name:     "optimize-latency",
			Body:     "Optimize latency below 50ms",
			Hash:     "hash-v1",
			Schedule: "on-change",
		},
		Hash:       "hash-v1",
		BaseCommit: "commit-aaa",
	}
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal: %v", err)
	}

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	scheduler := newTestScheduler(t, SchedulerOptions{
		Store: store,
		Clock: func() time.Time { return now },
	})

	// First tick creates run
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick 1: %v", err)
	}

	runs, err := scheduler.listRuns(ctx, repo)
	if err != nil {
		t.Fatalf("listRuns: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("expected 1 run, got %d", len(runs))
	}

	// Mark first run as terminal
	runs[0].SetPhase(state.PhaseSucceeded, now)
	saveTestHeroRun(t, ctx, scheduler.Orchestrator, runs[0])

	// Second tick with unchanged goal should NOT create a second run
	now = now.Add(time.Minute)
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick 2: %v", err)
	}

	runsAfter, err := scheduler.listRuns(ctx, repo)
	if err != nil {
		t.Fatalf("listRuns after: %v", err)
	}
	if len(runsAfter) != 1 {
		t.Fatalf("expected still 1 run for unchanged goal, got %d", len(runsAfter))
	}
}

func TestScheduler_ChangedHashCreatesSecondRunOnceFirstIsTerminal(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	store := state.NewFileStore(dir)

	repo := &state.Repo{
		URL:           "https://github.com/gke-labs/example-repo",
		Host:          "github.com",
		Owner:         "gke-labs",
		Name:          "example-repo",
		DefaultBranch: "main",
	}
	if err := store.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}

	goalRec := &state.GoalRecord{
		Goal: &goals.Goal{
			Name:     "optimize-latency",
			Body:     "Optimize latency below 50ms",
			Hash:     "hash-v1",
			Schedule: "on-change",
		},
		Hash:       "hash-v1",
		BaseCommit: "commit-aaa",
	}
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal: %v", err)
	}

	currentTime := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	scheduler := newTestScheduler(t, SchedulerOptions{
		Store: store,
		Clock: func() time.Time { return currentTime },
	})

	// First tick -> Run 1 (Pending)
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick 1: %v", err)
	}

	runs, err := scheduler.listRuns(ctx, repo)
	if err != nil {
		t.Fatalf("listRuns: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("expected 1 run, got %d", len(runs))
	}

	// Update goal with a new hash
	goalRec.Goal.Hash = "hash-v2"
	goalRec.Hash = "hash-v2"
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal v2: %v", err)
	}

	// First run is still Pending (non-terminal). Tick should NOT create a second run yet.
	currentTime = currentTime.Add(time.Minute)
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick with non-terminal: %v", err)
	}

	runs, err = scheduler.listRuns(ctx, repo)
	if err != nil {
		t.Fatalf("listRuns: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("expected non-terminal run to block new run, got %d runs", len(runs))
	}

	// Now mark first run terminal
	runs[0].SetPhase(state.PhaseSucceeded, currentTime)
	saveTestHeroRun(t, ctx, scheduler.Orchestrator, runs[0])

	// Tick again -> should create Run 2 because hash changed and Run 1 is terminal
	currentTime = currentTime.Add(time.Minute)
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick after terminal: %v", err)
	}

	runs, err = scheduler.listRuns(ctx, repo)
	if err != nil {
		t.Fatalf("listRuns: %v", err)
	}
	if len(runs) != 2 {
		t.Fatalf("expected 2 runs, got %d", len(runs))
	}

	secondRun := runs[1]
	if secondRun.Goal == nil || secondRun.Goal.Hash != "hash-v2" {
		t.Errorf("expected second run to have frozen goal hash-v2, got %+v", secondRun.Goal)
	}

	events, err := store.ReadEvents(ctx, repo.Key(), secondRun.ID)
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Data.(map[string]any)["reason"] != "hash changed" {
		t.Errorf("expected reason 'hash changed', got %v", events[0].Data)
	}
}

func TestScheduler_NonTerminalRunBlocksNewOne(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	store := state.NewFileStore(dir)

	repo := &state.Repo{
		URL:           "https://github.com/gke-labs/example-repo",
		Host:          "github.com",
		Owner:         "gke-labs",
		Name:          "example-repo",
		DefaultBranch: "main",
	}
	if err := store.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}

	goalRec := &state.GoalRecord{
		Goal: &goals.Goal{
			Name:     "task",
			Body:     "Task",
			Hash:     "hash-1",
			Schedule: "on-change",
		},
		Hash:       "hash-1",
		BaseCommit: "commit-1",
	}
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal: %v", err)
	}

	nonTerminalPhases := []state.RunPhase{
		state.PhasePending,
		state.PhasePreparing,
		state.PhaseWorking,
		state.PhaseSelecting,
		state.PhaseOpeningPR,
	}

	for _, phase := range nonTerminalPhases {
		t.Run(string(phase), func(t *testing.T) {
			subDir := t.TempDir()
			subStore := state.NewFileStore(subDir)
			if err := subStore.PutRepo(ctx, repo); err != nil {
				t.Fatalf("PutRepo: %v", err)
			}
			if err := subStore.PutGoal(ctx, repo.Key(), goalRec); err != nil {
				t.Fatalf("PutGoal: %v", err)
			}

			// Change the goal so it would otherwise trigger
			changedGoal := *goalRec
			changedGoal.Hash = "hash-different"
			changedGoal.Goal = &goals.Goal{
				Name:     "task",
				Body:     "Task",
				Hash:     "hash-different",
				Schedule: "on-change",
			}
			if err := subStore.PutGoal(ctx, repo.Key(), &changedGoal); err != nil {
				t.Fatalf("PutGoal: %v", err)
			}

			scheduler := newTestScheduler(t, SchedulerOptions{Store: subStore})

			// Pre-create a run in the non-terminal phase
			run := &state.Run{
				ID:         "20261030T100000Z-0001",
				Repo:       repo.Key(),
				GoalName:   "task",
				BaseCommit: "commit-1",
				Phase:      phase,
				Goal:       goalRec.Goal,
			}
			putTestRun(t, ctx, scheduler.Orchestrator, run)

			if err := scheduler.Tick(ctx); err != nil {
				t.Fatalf("Tick: %v", err)
			}

			runs, err := scheduler.listRuns(ctx, repo)
			if err != nil {
				t.Fatalf("listRuns: %v", err)
			}
			if len(runs) != 1 {
				t.Fatalf("expected non-terminal phase %s to block new run, got %d runs", phase, len(runs))
			}
		})
	}
}

func TestScheduler_ManualGoalNeverStarts(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	store := state.NewFileStore(dir)

	repo := &state.Repo{
		URL:           "https://github.com/gke-labs/example-repo",
		Host:          "github.com",
		Owner:         "gke-labs",
		Name:          "example-repo",
		DefaultBranch: "main",
	}
	if err := store.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}

	goalRec := &state.GoalRecord{
		Goal: &goals.Goal{
			Name:     "skipped-goal-manual",
			Body:     "Body",
			Hash:     "hash-1",
			Schedule: "manual",
		},
		Hash:       "hash-1",
		BaseCommit: "commit-1",
	}
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal: %v", err)
	}

	scheduler := newTestScheduler(t, SchedulerOptions{Store: store})
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick: %v", err)
	}

	runs, err := scheduler.listRuns(ctx, repo)
	if err != nil {
		t.Fatalf("listRuns: %v", err)
	}
	if len(runs) != 0 {
		t.Fatalf("manual goal should not have started, found %d runs", len(runs))
	}
}

func TestScheduler_PeriodicSchedule(t *testing.T) {
	cases := []struct {
		schedule string
		interval time.Duration
	}{
		{schedule: "daily", interval: 24 * time.Hour},
		{schedule: "weekly", interval: 7 * 24 * time.Hour},
	}

	for _, tc := range cases {
		t.Run(tc.schedule, func(t *testing.T) {
			ctx := t.Context()
			store := state.NewFileStore(t.TempDir())

			repo := &state.Repo{
				URL:           "https://github.com/gke-labs/example-repo",
				Host:          "github.com",
				Owner:         "gke-labs",
				Name:          "example-repo",
				DefaultBranch: "main",
			}
			if err := store.PutRepo(ctx, repo); err != nil {
				t.Fatalf("PutRepo: %v", err)
			}

			goalRec := &state.GoalRecord{
				Goal: &goals.Goal{
					Name:     "update-deps",
					Body:     "Update dependencies",
					Hash:     "hash-v1",
					Schedule: tc.schedule,
				},
				Hash:       "hash-v1",
				BaseCommit: "commit-aaa",
			}
			if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
				t.Fatalf("PutGoal: %v", err)
			}

			t0 := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
			now := t0
			fakeForge := forge.NewFake()
			scheduler := newTestScheduler(t, SchedulerOptions{
				Store:    store,
				Clock:    func() time.Time { return now },
				ForgeFor: func(string) (forge.Forge, error) { return fakeForge, nil },
			})

			assertReason := func(runID, want string) {
				t.Helper()
				events, err := store.ReadEvents(ctx, repo.Key(), runID)
				if err != nil || len(events) != 1 {
					t.Fatalf("ReadEvents(%s): got %d events, err=%v", runID, len(events), err)
				}
				if got := events[0].Data.(map[string]any)["reason"]; got != want {
					t.Errorf("run %s reason = %v, want %q", runID, got, want)
				}
			}

			tickRuns := func(step string, want int) []*state.Run {
				t.Helper()
				if err := scheduler.Tick(ctx); err != nil {
					t.Fatalf("%s: Tick: %v", step, err)
				}
				runs, err := scheduler.listRuns(ctx, repo)
				if err != nil || len(runs) != want {
					t.Fatalf("%s: got %d runs (err: %v), want %d", step, len(runs), err, want)
				}
				return runs
			}

			// First sighting triggers immediately.
			runs := tickRuns("first sighting", 1)
			assertReason(runs[0].ID, "new goal")

			// Complete run 1 and advance BaseCommit. The scheduler waits for the interval.
			now = t0.Add(10 * time.Minute)
			runs[0].SetPhase(state.PhaseSucceeded, now)
			delete(runs[0].PhaseTimestamps, state.PhasePending)
			saveTestHeroRun(t, ctx, scheduler.Orchestrator, runs[0])

			goalRec.BaseCommit = "commit-bbb"
			if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
				t.Fatalf("PutGoal bbb: %v", err)
			}

			now = t0.Add(tc.interval - time.Second)
			tickRuns("before interval", 1)

			// An open pull request blocks a new run even after the interval elapses.
			now = t0.Add(tc.interval)
			fakeForge.SetPullRequests(repo.URL, []forge.PullRequest{
				{Number: 1, Head: "auto-optimizer/update-deps/" + runs[0].ID, State: "open", URL: repo.URL + "/pull/1"},
			})
			tickRuns("with open PR", 1)

			// Clear the open pull request. The elapsed interval triggers run 2.
			fakeForge.SetPullRequests(repo.URL, nil)
			runs = tickRuns("at interval", 2)
			if runs[1].BaseCommit != "commit-bbb" {
				t.Errorf("run 2 BaseCommit = %q, want commit-bbb", runs[1].BaseCommit)
			}
			assertReason(runs[1].ID, "scheduled "+tc.schedule)

			// An active run blocks a new run even after the interval elapses.
			now = t0.Add(2 * tc.interval)
			tickRuns("with active run", 2)

			// Complete run 2 and change the goal hash. The hash change triggers run 3 immediately.
			now = t0.Add(tc.interval + time.Minute)
			runs[1].SetPhase(state.PhaseSucceeded, now)
			saveTestHeroRun(t, ctx, scheduler.Orchestrator, runs[1])

			goalRec.Goal.Hash = "hash-v2"
			goalRec.Hash = "hash-v2"
			if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
				t.Fatalf("PutGoal v2: %v", err)
			}

			now = t0.Add(tc.interval + 2*time.Minute)
			runs = tickRuns("after hash change", 3)
			if runs[2].Goal == nil || runs[2].Goal.Hash != "hash-v2" {
				t.Errorf("run 3 Goal.Hash = %+v, want hash-v2", runs[2].Goal)
			}
			assertReason(runs[2].ID, "hash changed")
		})
	}
}

func TestScheduler_BaseCommitChangedCreatesRun(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	store := state.NewFileStore(dir)

	repo := &state.Repo{
		URL:           "https://github.com/gke-labs/example-repo",
		Host:          "github.com",
		Owner:         "gke-labs",
		Name:          "example-repo",
		DefaultBranch: "main",
	}
	if err := store.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}

	goalRec := &state.GoalRecord{
		Goal: &goals.Goal{
			Name:     "task",
			Body:     "Task",
			Hash:     "hash-fixed",
			Schedule: "on-change",
		},
		Hash:       "hash-fixed",
		BaseCommit: "commit-old",
	}
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal: %v", err)
	}

	currTime := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	scheduler := newTestScheduler(t, SchedulerOptions{
		Store: store,
		Clock: func() time.Time { return currTime },
	})

	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick: %v", err)
	}

	runs, err := scheduler.listRuns(ctx, repo)
	if err != nil {
		t.Fatalf("listRuns: %v", err)
	}
	if len(runs) != 1 {
		t.Fatalf("expected 1 run, got %d", len(runs))
	}

	// Mark first run terminal
	runs[0].SetPhase(state.PhaseSucceeded, currTime)
	saveTestHeroRun(t, ctx, scheduler.Orchestrator, runs[0])

	// Update base commit on the goal record (e.g. main branch advanced), but keep hash the same
	goalRec.BaseCommit = "commit-new"
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal: %v", err)
	}

	currTime = currTime.Add(time.Minute)
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick 2: %v", err)
	}

	runs, err = scheduler.listRuns(ctx, repo)
	if err != nil {
		t.Fatalf("listRuns: %v", err)
	}
	if len(runs) != 2 {
		t.Fatalf("expected 2 runs after base commit changed, got %d", len(runs))
	}

	secondRun := runs[1]
	if secondRun.BaseCommit != "commit-new" {
		t.Errorf("expected BaseCommit commit-new, got %q", secondRun.BaseCommit)
	}

	events, err := store.ReadEvents(ctx, repo.Key(), secondRun.ID)
	if err != nil {
		t.Fatalf("ReadEvents: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("expected 1 event, got %d", len(events))
	}
	if events[0].Data.(map[string]any)["reason"] != "base commit changed" {
		t.Errorf("expected reason 'base commit changed', got %v", events[0].Data)
	}
}

func TestScheduler_OpenPullRequestSkipsGoal(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	store := state.NewFileStore(dir)

	repo := &state.Repo{
		URL:           "https://github.com/gke-labs/example-repo",
		Host:          "github.com",
		Owner:         "gke-labs",
		Name:          "example-repo",
		DefaultBranch: "main",
	}
	if err := store.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}

	goalRec := &state.GoalRecord{
		Goal: &goals.Goal{
			Name:     "optimize-latency",
			Body:     "Optimize latency below 50ms",
			Hash:     "hash-v1",
			Schedule: "on-change",
		},
		Hash:       "hash-v1",
		BaseCommit: "commit-aaa",
	}
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal: %v", err)
	}

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	fakeForge := forge.NewFake()
	scheduler := newTestScheduler(t, SchedulerOptions{
		Store:    store,
		Clock:    func() time.Time { return now },
		ForgeFor: func(repoURL string) (forge.Forge, error) { return fakeForge, nil },
	})

	// First tick creates Run 1
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick 1: %v", err)
	}
	runs, err := scheduler.listRuns(ctx, repo)
	if err != nil || len(runs) != 1 {
		t.Fatalf("expected 1 run, got %d (err: %v)", len(runs), err)
	}

	// Mark run 1 terminal
	runs[0].SetPhase(state.PhaseSucceeded, now)
	saveTestHeroRun(t, ctx, scheduler.Orchestrator, runs[0])

	// Update base commit so goal would trigger a new run
	goalRec.BaseCommit = "commit-bbb"
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal bbb: %v", err)
	}

	// 1. Open pull request for the goal prevents a new run even when base commit changed
	fakeForge.SetPullRequests(repo.URL, []forge.PullRequest{
		{
			Number: 1,
			Head:   "auto-optimizer/optimize-latency/20261030T120000Z-0001",
			Base:   "main",
			State:  "open",
			URL:    repo.URL + "/pull/1",
		},
	})

	now = now.Add(time.Minute)
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick with open PR: %v", err)
	}
	runs, err = scheduler.listRuns(ctx, repo)
	if err != nil || len(runs) != 1 {
		t.Fatalf("expected open PR to prevent new run, got %d runs", len(runs))
	}

	// 2. Closed or merged pull request does not prevent a new run
	expectedRuns := 1
	for _, stateVal := range []string{"closed", "merged"} {
		expectedRuns++
		fakeForge.SetPullRequests(repo.URL, []forge.PullRequest{
			{
				Number: 1,
				Head:   "auto-optimizer/optimize-latency/20261030T120000Z-0001",
				Base:   "main",
				State:  stateVal,
				URL:    repo.URL + "/pull/1",
			},
		})
		now = now.Add(time.Minute)
		if err := scheduler.Tick(ctx); err != nil {
			t.Fatalf("Tick with %s PR: %v", stateVal, err)
		}
		runs, err = scheduler.listRuns(ctx, repo)
		if err != nil || len(runs) != expectedRuns {
			t.Fatalf("expected %s PR not to prevent new run, got %d runs (wanted %d)", stateVal, len(runs), expectedRuns)
		}
		// Reset latest run to terminal for next subtest
		runs[len(runs)-1].SetPhase(state.PhaseSucceeded, now)
		saveTestHeroRun(t, ctx, scheduler.Orchestrator, runs[len(runs)-1])
		goalRec.BaseCommit = "commit-" + stateVal
		_ = store.PutGoal(ctx, repo.Key(), goalRec)
	}

	// 3. Open pull request for another goal does not prevent this goal's run
	expectedRuns++
	fakeForge.SetPullRequests(repo.URL, []forge.PullRequest{
		{
			Number: 2,
			Head:   "auto-optimizer/other-goal/20261030T120000Z-0002",
			Base:   "main",
			State:  "open",
			URL:    repo.URL + "/pull/2",
		},
	})
	now = now.Add(time.Minute)
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick with other goal PR: %v", err)
	}
	runs, err = scheduler.listRuns(ctx, repo)
	if err != nil || len(runs) != expectedRuns {
		t.Fatalf("expected other goal PR not to prevent new run, got %d runs (wanted %d)", len(runs), expectedRuns)
	}

	// Mark last run terminal and update base commit
	runs[len(runs)-1].SetPhase(state.PhaseSucceeded, now)
	saveTestHeroRun(t, ctx, scheduler.Orchestrator, runs[len(runs)-1])
	goalRec.BaseCommit = "commit-ddd"
	_ = store.PutGoal(ctx, repo.Key(), goalRec)

	// 4. A forge without ChangeRequestCreator (e.g. GitRemote) schedules as before
	expectedRuns++
	schedulerNoCR := newTestScheduler(t, SchedulerOptions{
		Store:        store,
		Orchestrator: scheduler.Orchestrator,
		Clock:        func() time.Time { return now },
		ForgeFor:     func(repoURL string) (forge.Forge, error) { return forge.NewGitRemote(), nil },
	})
	now = now.Add(time.Minute)
	if err := schedulerNoCR.Tick(ctx); err != nil {
		t.Fatalf("Tick with GitRemote: %v", err)
	}
	runs, err = schedulerNoCR.listRuns(ctx, repo)
	if err != nil || len(runs) != expectedRuns {
		t.Fatalf("expected forge without ChangeRequestCreator to schedule run, got %d runs (wanted %d)", len(runs), expectedRuns)
	}

	// Mark last run terminal and update base commit
	runs[len(runs)-1].SetPhase(state.PhaseSucceeded, now)
	saveTestHeroRun(t, ctx, schedulerNoCR.Orchestrator, runs[len(runs)-1])
	goalRec.BaseCommit = "commit-eee"
	_ = store.PutGoal(ctx, repo.Key(), goalRec)

	// 5. Flaky forge error on ListPullRequests does not block scheduling
	expectedRuns++
	fakeForge.SetPullRequests(repo.URL, []forge.PullRequest{
		{
			Number: 1,
			Head:   "auto-optimizer/optimize-latency/20261030T120000Z-0001",
			Base:   "main",
			State:  "open",
			URL:    repo.URL + "/pull/1",
		},
	})
	fakeForge.SetListPullRequestsError(errors.New("flaky forge network error"))
	now = now.Add(time.Minute)
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick with flaky forge error: %v", err)
	}
	runs, err = scheduler.listRuns(ctx, repo)
	if err != nil || len(runs) != expectedRuns {
		t.Fatalf("expected flaky forge error not to block run creation, got %d runs (wanted %d)", len(runs), expectedRuns)
	}

	// Mark last run terminal and update base commit
	runs[len(runs)-1].SetPhase(state.PhaseSucceeded, now)
	saveTestHeroRun(t, ctx, scheduler.Orchestrator, runs[len(runs)-1])
	goalRec.BaseCommit = "commit-fff"
	_ = store.PutGoal(ctx, repo.Key(), goalRec)

	// 6. Forge selection error does not block scheduling
	expectedRuns++
	schedulerErrForge := newTestScheduler(t, SchedulerOptions{
		Store:        store,
		Orchestrator: scheduler.Orchestrator,
		Clock:        func() time.Time { return now },
		ForgeFor:     func(repoURL string) (forge.Forge, error) { return nil, errors.New("forge lookup error") },
	})
	now = now.Add(time.Minute)
	if err := schedulerErrForge.Tick(ctx); err != nil {
		t.Fatalf("Tick with forge selection error: %v", err)
	}
	runs, err = schedulerErrForge.listRuns(ctx, repo)
	if err != nil || len(runs) != expectedRuns {
		t.Fatalf("expected forge selection error not to block run creation, got %d runs (wanted %d)", len(runs), expectedRuns)
	}
	now = now.Add(time.Minute)
	if err := schedulerErrForge.Tick(ctx); err != nil {
		t.Fatalf("Tick with forge selection error: %v", err)
	}
	runs, err = schedulerErrForge.listRuns(ctx, repo)
	if err != nil || len(runs) != expectedRuns {
		t.Fatalf("expected forge selection error not to block run creation, got %d runs (wanted %d)", len(runs), expectedRuns)
	}
}

func TestSchedulerOptions_Defaults(t *testing.T) {
	var opts SchedulerOptions
	opts.InitDefaults()

	if opts.Clock == nil {
		t.Fatal("expected Clock to be defaulted, got nil")
	}
	if time.Since(opts.Clock()) > time.Minute {
		t.Errorf("expected Clock to return current time, got %v", opts.Clock())
	}
	if opts.Interval != DefaultSchedulerInterval {
		t.Errorf("Interval = %v, want %v", opts.Interval, DefaultSchedulerInterval)
	}

	// Verify custom non-zero fields are not overwritten
	customTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	customOpts := SchedulerOptions{
		Clock:    func() time.Time { return customTime },
		Interval: 10 * time.Second,
	}
	customOpts.InitDefaults()
	if !customOpts.Clock().Equal(customTime) {
		t.Errorf("custom Clock was overwritten")
	}
	if customOpts.Interval != 10*time.Second {
		t.Errorf("custom Interval was overwritten: %v", customOpts.Interval)
	}
}

func TestSchedulerOptions_Validate(t *testing.T) {
	store := state.NewFileStore(t.TempDir())
	harness, _, _ := setupTestHarness(t, nil)
	scheme, _ := NewScheme()
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&herorunv1alpha1.HeroRun{}, &herorunv1alpha1.Session{}, &herorunv1alpha1.SessionMessage{}).Build()
	orch := newTestOrchestrator(t, OrchestratorOptions{
		Store:      store,
		Harness:    harness,
		KubeClient: fakeClient,
	})

	baseValid := func() SchedulerOptions {
		opts := SchedulerOptions{
			Store:        store,
			Orchestrator: orch,
		}
		opts.InitDefaults()
		return opts
	}

	base := baseValid()
	if err := base.Validate(); err != nil {
		t.Fatalf("expected valid options to pass, got: %v", err)
	}

	tests := []struct {
		name          string
		mutate        func(o *SchedulerOptions)
		wantErrSubstr string
	}{
		{
			name: "missing store",
			mutate: func(o *SchedulerOptions) {
				o.Store = nil
			},
			wantErrSubstr: "store",
		},
		{
			name: "missing orchestrator",
			mutate: func(o *SchedulerOptions) {
				o.Orchestrator = nil
			},
			wantErrSubstr: "orchestrator",
		},
		{
			name: "negative Interval",
			mutate: func(o *SchedulerOptions) {
				o.Interval = -1 * time.Second
			},
			wantErrSubstr: "Interval",
		},
		{
			name: "zero Interval",
			mutate: func(o *SchedulerOptions) {
				o.Interval = 0
			},
			wantErrSubstr: "Interval",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := baseValid()
			tc.mutate(&opts)
			err := opts.Validate()
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErrSubstr)
			}
			if !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Errorf("error %q does not contain expected substring %q", err.Error(), tc.wantErrSubstr)
			}
		})
	}

	t.Run("NewScheduler propagates validation error", func(t *testing.T) {
		_, err := NewScheduler(SchedulerOptions{
			Store:        store,
			Orchestrator: orch,
			Interval:     -1 * time.Second,
		})
		if err == nil || !strings.Contains(err.Error(), "Interval") {
			t.Fatalf("expected Interval error from NewScheduler, got: %v", err)
		}
	})
}

func TestScheduler_StartRun(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	store := state.NewFileStore(dir)

	repo := &state.Repo{
		URL:           "https://github.com/gke-labs/example-repo",
		Host:          "github.com",
		Owner:         "gke-labs",
		Name:          "example-repo",
		DefaultBranch: "main",
	}
	if err := store.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}

	goalRec := &state.GoalRecord{
		Goal: &goals.Goal{
			Name: "optimize-latency",
			Body: "Optimize latency",
		},
		BaseCommit: "commit-base1",
	}
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal: %v", err)
	}

	fakeForge := forge.NewFake()
	scheduler := newTestScheduler(t, SchedulerOptions{
		Store:    store,
		ForgeFor: func(repoURL string) (forge.Forge, error) { return fakeForge, nil },
	})

	// 1. Successful manual start
	run, err := scheduler.StartRun(ctx, repo, goalRec.Goal.Name, StartOptions{
		Reason:        "manual",
		StartedByUser: "alice",
	})
	if err != nil {
		t.Fatalf("StartRun: %v", err)
	}
	if run.GoalName != "optimize-latency" || run.Phase != state.PhasePending {
		t.Fatalf("unexpected run state: %+v", run)
	}
	events, err := store.ReadEvents(ctx, repo.Key(), run.ID)
	if err != nil || len(events) != 1 {
		t.Fatalf("expected 1 event, got %d (err: %v)", len(events), err)
	}
	if events[0].Data.(map[string]any)["reason"] != "manual" {
		t.Errorf("expected reason 'manual', got %v", events[0].Data)
	}
	if events[0].Data.(map[string]any)["by"] != "alice" {
		t.Errorf("expected by 'alice', got %v", events[0].Data)
	}

	// 2. Refuses when goal has an active run
	_, err = scheduler.StartRun(ctx, repo, goalRec.Goal.Name, StartOptions{Reason: "manual"})
	if !errors.Is(err, ErrActiveRun) {
		t.Fatalf("expected ErrActiveRun, got: %v", err)
	}

	// 3. Mark run terminal and add open PR -> refuses with ErrOpenPullRequest
	run.SetPhase(state.PhaseFailed, time.Now().UTC())
	saveTestHeroRun(t, ctx, scheduler.Orchestrator, run)

	fakeForge.SetPullRequests(repo.URL, []forge.PullRequest{
		{Number: 1, Head: "auto-optimizer/optimize-latency/run-1", State: "open", URL: repo.URL + "/pull/1"},
	})
	_, err = scheduler.StartRun(ctx, repo, goalRec.Goal.Name, StartOptions{Reason: "manual"})
	if !errors.Is(err, ErrOpenPullRequest) {
		t.Fatalf("expected ErrOpenPullRequest, got: %v", err)
	}

	// 4. Refuses when goal record is missing from repository
	_, err = scheduler.StartRun(ctx, repo, "missing-goal", StartOptions{Reason: "manual"})
	if !errors.Is(err, ErrGoalNotFound) {
		t.Fatalf("expected ErrGoalNotFound, got: %v", err)
	}

	// 5. StartRun without StartedByUser omits "by" from event data
	fakeForge.SetPullRequests(repo.URL, nil)
	run2, err := scheduler.StartRun(ctx, repo, goalRec.Goal.Name, StartOptions{Reason: "manual"})
	if err != nil {
		t.Fatalf("StartRun without StartedByUser: %v", err)
	}
	events2, err := store.ReadEvents(ctx, repo.Key(), run2.ID)
	if err != nil || len(events2) != 1 {
		t.Fatalf("expected 1 event for run2, got %d (err: %v)", len(events2), err)
	}
	if _, ok := events2[0].Data.(map[string]any)["by"]; ok {
		t.Errorf("expected no 'by' in event data, got %v", events2[0].Data)
	}
}

func TestScheduler_EternalGoal(t *testing.T) {
	ctx := t.Context()
	store := state.NewFileStore(t.TempDir())

	repo := &state.Repo{
		URL:           "https://github.com/gke-labs/example-repo",
		Host:          "github.com",
		Owner:         "gke-labs",
		Name:          "example-repo",
		DefaultBranch: "main",
	}
	if err := store.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}

	goalRec := &state.GoalRecord{
		Goal: &goals.Goal{
			Name:     "always-on",
			Body:     "Continuously improve repo",
			Hash:     "hash-v1",
			Schedule: "on-change",
			Eternal:  true,
		},
		Hash:       "hash-v1",
		BaseCommit: "commit-aaa",
	}
	if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
		t.Fatalf("PutGoal: %v", err)
	}

	fakeForge := forge.NewFake()

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	scheduler := newTestScheduler(t, SchedulerOptions{
		Store:    store,
		Clock:    func() time.Time { return now },
		ForgeFor: func(string) (forge.Forge, error) { return fakeForge, nil },
	})

	// 1. Initial tick creates a Pending run with nil Deadline when no PR is open.
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick 1: %v", err)
	}
	runs, err := scheduler.listRuns(ctx, repo)
	if err != nil || len(runs) != 1 {
		t.Fatalf("expected 1 run, got %d (err: %v)", len(runs), err)
	}
	if runs[0].Phase != state.PhasePending {
		t.Errorf("run 1 phase = %s, want Pending", runs[0].Phase)
	}
	if runs[0].Deadline != nil {
		t.Errorf("run 1 Deadline = %v, want nil", runs[0].Deadline)
	}
	if runs[0].Goal == nil || !runs[0].Goal.Eternal {
		t.Errorf("run 1 Goal.Eternal = false, want true")
	}

	// 2. While run 1 is active, another tick does not create a second run.
	now = now.Add(time.Minute)
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick 2: %v", err)
	}
	runs, err = scheduler.listRuns(ctx, repo)
	if err != nil || len(runs) != 1 {
		t.Fatalf("expected still 1 run while active, got %d (err: %v)", len(runs), err)
	}

	// 3. Once run 1 finishes while an open PR exists, the next tick immediately starts a replacement run.
	runs[0].SetPhase(state.PhaseSucceeded, now)
	saveTestHeroRun(t, ctx, scheduler.Orchestrator, runs[0])
	fakeForge.SetPullRequests(repo.URL, []forge.PullRequest{
		{Number: 1, Head: "auto-optimizer/always-on/" + runs[0].ID, State: "open", URL: repo.URL + "/pull/1"},
	})

	now = now.Add(time.Minute)
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick 3 with open PR: %v", err)
	}
	runs, err = scheduler.listRuns(ctx, repo)
	if err != nil || len(runs) != 2 {
		t.Fatalf("expected replacement eternal run with open PR, got %d runs (err: %v)", len(runs), err)
	}
	if runs[1].Phase != state.PhasePending || runs[1].Deadline != nil {
		t.Errorf("run 2 phase=%s deadline=%v, want Pending and nil", runs[1].Phase, runs[1].Deadline)
	}
	if got, ok := scheduler.GoalStatus(repo.Key(), goalRec.Goal.Name); !ok || got.Status != "scheduled" || got.Reason != "eternal goal" {
		t.Errorf("GoalStatus = %+v (ok=%v), want scheduled/eternal goal", got, ok)
	}
	if _, err := scheduler.StartRun(ctx, repo, goalRec.Goal.Name, StartOptions{Reason: "manual"}); !errors.Is(err, ErrActiveRun) {
		t.Fatalf("expected StartRun while active to return ErrActiveRun, got %v", err)
	}

	// 4. Once run 2 terminates while the PR is still open, StartRun starts a replacement run.
	runs[1].SetPhase(state.PhaseFailed, now)
	saveTestHeroRun(t, ctx, scheduler.Orchestrator, runs[1])

	now = now.Add(time.Minute)
	run3, err := scheduler.StartRun(ctx, repo, goalRec.Goal.Name, StartOptions{Reason: "manual"})
	if err != nil {
		t.Fatalf("StartRun with open PR for eternal goal: %v", err)
	}
	if run3.Phase != state.PhasePending || run3.Deadline != nil {
		t.Errorf("run 3 phase=%s deadline=%v, want Pending and nil", run3.Phase, run3.Deadline)
	}

	// 5. Once run 3 terminates and its PR is merged, the next tick starts another Pending run.
	run3.SetPhase(state.PhaseSucceeded, now)
	saveTestHeroRun(t, ctx, scheduler.Orchestrator, run3)
	fakeForge.SetPullRequests(repo.URL, []forge.PullRequest{
		{Number: 1, Head: "auto-optimizer/always-on/" + runs[0].ID, State: "merged", URL: repo.URL + "/pull/1"},
	})

	now = now.Add(time.Minute)
	if err := scheduler.Tick(ctx); err != nil {
		t.Fatalf("Tick 4 after PR merged: %v", err)
	}
	runs, err = scheduler.listRuns(ctx, repo)
	if err != nil || len(runs) != 4 {
		t.Fatalf("expected 4 runs after PR merged, got %d (err: %v)", len(runs), err)
	}
	if runs[3].Phase != state.PhasePending || runs[3].Deadline != nil {
		t.Errorf("run 4 phase=%s deadline=%v, want Pending and nil", runs[3].Phase, runs[3].Deadline)
	}
}

func TestScheduler_StartRunOpenPullRequest(t *testing.T) {
	cases := []struct {
		name    string
		eternal bool
		wantErr error
	}{
		{name: "non-eternal goal blocked by open PR", eternal: false, wantErr: ErrOpenPullRequest},
		{name: "eternal goal starts replacement run with open PR", eternal: true, wantErr: nil},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store := state.NewFileStore(t.TempDir())
			repo := &state.Repo{
				URL:           "https://github.com/gke-labs/example-repo",
				Host:          "github.com",
				Owner:         "gke-labs",
				Name:          "example-repo",
				DefaultBranch: "main",
			}
			if err := store.PutRepo(ctx, repo); err != nil {
				t.Fatalf("PutRepo: %v", err)
			}
			goalRec := &state.GoalRecord{
				Goal: &goals.Goal{
					Name:     "improve-reliability",
					Body:     "Improve reliability",
					Hash:     "hash-v1",
					Schedule: "on-change",
					Eternal:  tc.eternal,
				},
				Hash:       "hash-v1",
				BaseCommit: "commit-aaa",
			}
			if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
				t.Fatalf("PutGoal: %v", err)
			}

			fakeForge := forge.NewFake()
			fakeForge.SetPullRequests(repo.URL, []forge.PullRequest{
				{Number: 706, Head: "auto-optimizer/improve-reliability/20261030T110000Z-0001", State: "open", URL: repo.URL + "/pull/706"},
			})
			now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
			scheduler := newTestScheduler(t, SchedulerOptions{
				Store:    store,
				Clock:    func() time.Time { return now },
				ForgeFor: func(string) (forge.Forge, error) { return fakeForge, nil },
			})

			run, err := scheduler.StartRun(ctx, repo, goalRec.Goal.Name, StartOptions{Reason: "test"})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("StartRun error = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				if run != nil {
					t.Errorf("expected nil run on error, got %+v", run)
				}
				return
			}
			if run == nil || run.Phase != state.PhasePending {
				t.Fatalf("expected Pending run, got %+v", run)
			}
		})
	}
}

func TestScheduler_GoalStatus(t *testing.T) {
	ctx := t.Context()
	store := state.NewFileStore(t.TempDir())
	repo := &state.Repo{URL: "https://github.com/gke-labs/example-repo", Host: "github.com", Owner: "gke-labs", Name: "example-repo", DefaultBranch: "main"}
	if err := store.PutRepo(ctx, repo); err != nil {
		t.Fatalf("PutRepo: %v", err)
	}
	for name, sched := range map[string]string{"manual-goal": "manual", "bad-sched": "hourly", "daily-goal": "daily", "change-goal": "on-change"} {
		rec := &state.GoalRecord{Goal: &goals.Goal{Name: name, Schedule: sched, Hash: "h1", Body: "body"}, Hash: "h1", BaseCommit: "c1"}
		if err := store.PutGoal(ctx, repo.Key(), rec); err != nil {
			t.Fatalf("PutGoal(%s): %v", name, err)
		}
	}

	t0 := time.Date(2026, 12, 7, 14, 0, 0, 0, time.UTC)
	now := t0
	fakeForge := forge.NewFake()
	scheduler := newTestScheduler(t, SchedulerOptions{
		Store:    store,
		Clock:    func() time.Time { return now },
		ForgeFor: func(string) (forge.Forge, error) { return fakeForge, nil },
	})
	if _, ok := scheduler.GoalStatus(repo.Key(), "manual-goal"); ok {
		t.Fatal("expected no status before first tick")
	}

	tick := func(step string) {
		t.Helper()
		if err := scheduler.Tick(ctx); err != nil {
			t.Fatalf("%s: Tick: %v", step, err)
		}
	}
	check := func(goal, wantStatus, wantReason string, wantNext *time.Time) {
		t.Helper()
		got, ok := scheduler.GoalStatus(repo.Key(), goal)
		if !ok || got.Status != wantStatus || got.Reason != wantReason || !got.CheckedAt.Equal(now) {
			t.Fatalf("GoalStatus(%s) = %+v (ok=%v), want status=%q reason=%q checkedAt=%v", goal, got, ok, wantStatus, wantReason, now)
		}
		if (wantNext == nil) != (got.NextRunAt == nil) || (wantNext != nil && !got.NextRunAt.Equal(*wantNext)) {
			t.Errorf("GoalStatus(%s).NextRunAt = %v, want %v", goal, got.NextRunAt, wantNext)
		}
	}

	tick("initial")
	check("manual-goal", "skipped", "manual schedule", nil)
	check("bad-sched", "skipped", `unsupported schedule "hourly"`, nil)
	check("daily-goal", "scheduled", "new goal", nil)
	check("change-goal", "scheduled", "new goal", nil)

	runs, err := scheduler.listRuns(ctx, repo)
	if err != nil {
		t.Fatalf("listRuns: %v", err)
	}
	for _, r := range runs {
		r.SetPhase(state.PhaseSucceeded, t0.Add(time.Minute))
		saveTestHeroRun(t, ctx, scheduler.Orchestrator, r)
	}

	now = t0.Add(2 * time.Hour)
	tick("waiting")
	nextDaily := t0.Add(24 * time.Hour)
	check("daily-goal", "waiting", "next daily run at 2026-12-08 14:00 UTC", &nextDaily)
	check("change-goal", "waiting", "no changes since last run", nil)

	now = nextDaily
	fakeForge.SetPullRequests(repo.URL, []forge.PullRequest{
		{Number: 123, Head: "auto-optimizer/daily-goal/r1", State: "open", URL: repo.URL + "/pull/123"},
	})
	tick("open PR")
	check("daily-goal", "waiting", "open PR #123", nil)

	fakeForge.SetPullRequests(repo.URL, nil)
	now = nextDaily.Add(time.Minute)
	tick("daily due")
	check("daily-goal", "scheduled", "scheduled daily", nil)

	now = nextDaily.Add(2 * time.Minute)
	tick("active")
	if got, ok := scheduler.GoalStatus(repo.Key(), "daily-goal"); !ok || got.Status != "active" || !strings.Contains(got.Reason, "Pending") {
		t.Errorf("GoalStatus(daily-goal) while active = %+v (ok=%v), want active Pending", got, ok)
	}
}

func TestScheduler_EternalSessionWatchesOpenPR(t *testing.T) {
	repo := &state.Repo{
		URL: "https://github.com/gke-labs/example-repo", Host: "github.com",
		Owner: "gke-labs", Name: "example-repo", DefaultBranch: "main",
	}
	goalRec := &state.GoalRecord{
		Goal:       &goals.Goal{Name: "always-on", Body: "Continuously improve repo", Hash: "hash-v1", Schedule: "on-change", Eternal: true},
		Hash:       "hash-v1",
		BaseCommit: "commit-aaa",
	}

	cases := []struct {
		name      string
		phase     herorunv1alpha1.SessionPhase
		waitFor   *herorunv1alpha1.SessionWaitFor
		wantCount int
	}{
		{
			name:      "already waiting on open PR",
			phase:     herorunv1alpha1.SessionPhaseWaiting,
			waitFor:   &herorunv1alpha1.SessionWaitFor{Messages: true, PullRequests: []herorunv1alpha1.PullRequestWait{{Repository: repo.URL, Number: 42}}},
			wantCount: 0,
		},
		{
			name:      "waiting without open PR injects idempotent wake-up",
			phase:     herorunv1alpha1.SessionPhaseWaiting,
			waitFor:   &herorunv1alpha1.SessionWaitFor{Messages: true, PullRequests: []herorunv1alpha1.PullRequestWait{{Repository: repo.URL, Number: 7}}},
			wantCount: 1,
		},
		{
			name:      "running session receives no wake-up",
			phase:     herorunv1alpha1.SessionPhaseRunning,
			wantCount: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store := state.NewFileStore(t.TempDir())
			if err := store.PutRepo(ctx, repo); err != nil {
				t.Fatalf("PutRepo: %v", err)
			}
			if err := store.PutGoal(ctx, repo.Key(), goalRec); err != nil {
				t.Fatalf("PutGoal: %v", err)
			}

			fakeForge := forge.NewFake()
			fakeForge.SetPullRequests(repo.URL, []forge.PullRequest{
				{Number: 42, Head: "auto-optimizer/always-on/20261030T120000Z-0001", State: "open", URL: repo.URL + "/pull/42"},
			})
			scheduler := newTestScheduler(t, SchedulerOptions{
				Store:    store,
				ForgeFor: func(string) (forge.Forge, error) { return fakeForge, nil },
			})

			runID := "20261030T120000Z-0001"
			sessID := generateSessionID(runID)
			putTestRun(t, ctx, scheduler.Orchestrator, &state.Run{
				ID: runID, Repo: repo.Key(), GoalName: goalRec.Goal.Name, BaseCommit: goalRec.BaseCommit,
				Phase: state.PhaseWorking, SessionID: sessID, Goal: goalRec.Goal,
			})
			createTestSession(t, ctx, scheduler.Orchestrator.kubeClient, &herorunv1alpha1.Session{
				ObjectMeta: metav1.ObjectMeta{Name: sessID, Namespace: scheduler.Orchestrator.namespace(), UID: "sess-uid"},
				Spec:       herorunv1alpha1.SessionSpec{RunID: runID, Repository: repo.URL},
				Status:     herorunv1alpha1.SessionStatus{Phase: tc.phase, WaitFor: tc.waitFor},
			})

			// Tick twice to verify wake-up creation is idempotent.
			for i := range 2 {
				if err := scheduler.Tick(ctx); err != nil {
					t.Fatalf("Tick %d: %v", i+1, err)
				}
			}

			var msgs herorunv1alpha1.SessionMessageList
			if err := scheduler.Orchestrator.kubeClient.List(ctx, &msgs); err != nil {
				t.Fatalf("List SessionMessages: %v", err)
			}
			if len(msgs.Items) != tc.wantCount {
				t.Fatalf("got %d SessionMessages, want %d", len(msgs.Items), tc.wantCount)
			}
			if tc.wantCount == 0 {
				return
			}

			msg := msgs.Items[0]
			if msg.Name != watchPRMessageName(sessID, 42) || msg.Spec.SessionName != sessID || msg.Spec.RunID != runID {
				t.Errorf("unexpected SessionMessage identity: name=%q spec=%+v", msg.Name, msg.Spec)
			}
			if len(msg.OwnerReferences) != 1 || msg.OwnerReferences[0].UID != "sess-uid" {
				t.Errorf("unexpected OwnerReferences: %+v", msg.OwnerReferences)
			}
			for _, want := range []string{"#42", "wait", "pull_requests"} {
				if !strings.Contains(msg.Spec.Text, want) {
					t.Errorf("wake-up message %q missing %q", msg.Spec.Text, want)
				}
			}
		})
	}
}
