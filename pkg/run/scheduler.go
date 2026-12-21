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

// Package run schedules and orchestrates runs for registered goals.
//
// [Scheduler] evaluates goals in registered repositories and creates pending
// runs when a goal changes or meets its schedule. [Orchestrator] reconciles
// HeroRun custom resources in Kubernetes through sandbox preparation, agent
// sessions, verification, branch pushing, and pull request creation.
package run

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	herorunv1alpha1 "github.com/gke-labs/auto-optimizer/api/herorun/v1alpha1"
	"github.com/gke-labs/auto-optimizer/pkg/forge"
	"github.com/gke-labs/auto-optimizer/pkg/goals"
	"github.com/gke-labs/auto-optimizer/pkg/scoped"
	"github.com/gke-labs/auto-optimizer/pkg/state"
)

// GoalScheduleStatus records the scheduler's most recent decision for a goal.
type GoalScheduleStatus struct {
	// Status holds the scheduling outcome, such as "scheduled", "active", "waiting", "skipped", or "error".
	Status string

	// Reason explains why the scheduler reached Status.
	Reason string

	// CheckedAt is the timestamp when the scheduler evaluated the goal.
	CheckedAt time.Time

	// NextRunAt is the UTC time when a waiting periodic goal becomes eligible for its next run.
	// It is nil when no next run time applies.
	NextRunAt *time.Time
}

type goalStatusKey struct {
	repo state.RepoKey
	goal string
}

type openPullRequestError struct {
	goalName string
	pr       *forge.PullRequest
}

func (e *openPullRequestError) Error() string {
	return fmt.Sprintf("%s: goal %q has pull request %s", ErrOpenPullRequest, e.goalName, e.pr.URL)
}

func (e *openPullRequestError) Unwrap() error { return ErrOpenPullRequest }

// ErrActiveRun reports that [Scheduler.StartRun] refused to start a run because the goal already has an active run.
var ErrActiveRun = errors.New("goal already has an active run")

// ErrOpenPullRequest reports that [Scheduler.StartRun] refused to start a run because a non-eternal goal already has an open pull request.
var ErrOpenPullRequest = errors.New("goal already has an open pull request")

// ErrGoalNotFound reports that [Scheduler.StartRun] could not find the goal in the repository state.
var ErrGoalNotFound = errors.New("goal is no longer in the repository")

// DefaultSchedulerInterval is the default polling interval for the scheduler loop.
const DefaultSchedulerInterval = 60 * time.Second

// SchedulerOptions configures a [Scheduler].
type SchedulerOptions struct {
	// Store reads repositories and goals and writes run snapshots and events.
	Store state.Store
	// Orchestrator provides the Kubernetes client and receives notifications for new runs.
	Orchestrator *Orchestrator
	// Clock returns the current time.
	// Nil defaults to UTC [time.Now].
	Clock func() time.Time
	// Interval sets how often [Scheduler.Run] ticks.
	// Zero defaults to [DefaultSchedulerInterval].
	// Negative values fail [SchedulerOptions.Validate].
	Interval time.Duration
	// ForgeFor selects the [forge.Forge] for a repository URL to check for open pull requests.
	// When ForgeFor is nil, the scheduler skips open pull request checks.
	ForgeFor func(repoURL string) (forge.Forge, error)
}

// InitDefaults populates zero-valued defaulted fields in o and leaves already-populated fields unchanged.
// It does nothing when o is nil.
func (o *SchedulerOptions) InitDefaults() {
	if o == nil {
		return
	}
	if o.Clock == nil {
		o.Clock = func() time.Time { return time.Now().UTC() }
	}
	if o.Interval == 0 {
		o.Interval = DefaultSchedulerInterval
	}
}

// Validate reports any missing required dependencies or invalid option values in o.
func (o *SchedulerOptions) Validate() error {
	if o == nil {
		return errors.New("options are required")
	}
	if o.Store == nil {
		return errors.New("state store is required")
	}
	if o.Orchestrator == nil {
		return errors.New("orchestrator is required")
	}
	if o.Interval <= 0 {
		return errors.New("Interval must be positive")
	}
	return nil
}

// Scheduler evaluates goals in registered repositories and creates pending runs when goals qualify.
type Scheduler struct {
	// Store reads repositories and goals and writes run snapshots and events.
	Store state.Store
	// Orchestrator provides the Kubernetes client and receives notifications for new runs.
	Orchestrator *Orchestrator
	// Clock returns the current time.
	// When Clock is nil, the scheduler uses UTC [time.Now].
	Clock func() time.Time
	// Interval sets the tick interval for [Scheduler.Run].
	// Non-positive values fall back to [DefaultSchedulerInterval].
	Interval time.Duration
	// ForgeFor selects the [forge.Forge] for a repository URL to check for open pull requests.
	// When ForgeFor is nil, the scheduler skips open pull request checks.
	ForgeFor func(repoURL string) (forge.Forge, error)

	mu       sync.RWMutex
	statuses map[goalStatusKey]GoalScheduleStatus
}

// NewScheduler applies defaults to opts, validates opts, and returns a configured [Scheduler].
func NewScheduler(opts SchedulerOptions) (*Scheduler, error) {
	opts.InitDefaults()
	if err := opts.Validate(); err != nil {
		return nil, err
	}

	return &Scheduler{
		Store:        opts.Store,
		Orchestrator: opts.Orchestrator,
		Clock:        opts.Clock,
		Interval:     opts.Interval,
		ForgeFor:     opts.ForgeFor,
	}, nil
}

// GoalStatus returns the scheduler's most recent decision for goalName in repo.
// The boolean result is false when the scheduler has not yet evaluated that goal.
// GoalStatus copies NextRunAt so callers cannot mutate the stored timestamp.
func (s *Scheduler) GoalStatus(repo state.RepoKey, goalName string) (GoalScheduleStatus, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st, ok := s.statuses[goalStatusKey{repo: repo, goal: goalName}]
	if ok && st.NextRunAt != nil {
		t := *st.NextRunAt
		st.NextRunAt = &t
	}
	return st, ok
}

func (s *Scheduler) setGoalStatus(repo state.RepoKey, goalName string, st GoalScheduleStatus) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.statuses == nil {
		s.statuses = make(map[goalStatusKey]GoalScheduleStatus)
	}
	s.statuses[goalStatusKey{repo: repo, goal: goalName}] = st
}

func (s *Scheduler) now() time.Time {
	if s.Clock != nil {
		return s.Clock()
	}
	return time.Now().UTC()
}

func (s *Scheduler) interval() time.Duration {
	if s.Interval > 0 {
		return s.Interval
	}
	return DefaultSchedulerInterval
}

// Run executes an immediate tick and then ticks on the configured interval until ctx ends.
// It returns the context error when ctx is canceled or its deadline expires.
func (s *Scheduler) Run(ctx context.Context) error {
	log := scoped.Log(ctx)
	interval := s.interval()
	log.Info("starting scheduler loop", "interval", interval)

	// Perform initial tick immediately
	if err := s.Tick(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.Error(err, "initial scheduler tick encountered errors")
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Info("scheduler stopped")
			return ctx.Err()
		case <-ticker.C:
			if err := s.Tick(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.Error(err, "periodic scheduler tick encountered errors")
			}
		}
	}
}

// Tick inspects all registered repositories and starts pending runs for eligible goals.
// It records the latest [GoalScheduleStatus] for each evaluated goal.
// For an active eternal run in the working phase, Tick sends a wake-up message when the waiting root session does not watch an open pull request.
func (s *Scheduler) Tick(ctx context.Context) error {
	if s.Store == nil {
		return errors.New("state store is required")
	}

	repos, err := s.Store.ListRepos(ctx)
	if err != nil {
		return fmt.Errorf("listing repositories: %w", err)
	}

	var errs []error
	for _, repo := range repos {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := s.tickRepo(ctx, repo); err != nil {
			errs = append(errs, fmt.Errorf("scheduling repo %s: %w", repo.URL, err))
		}
	}

	return errors.Join(errs...)
}

func (s *Scheduler) tickRepo(ctx context.Context, repo *state.Repo) error {
	log := scoped.Log(ctx)
	key := repo.Key()

	goalsList, err := s.Store.ListGoals(ctx, key)
	if err != nil {
		return fmt.Errorf("listing goals: %w", err)
	}

	runs, err := s.listRuns(ctx, repo)
	if err != nil {
		return fmt.Errorf("listing runs: %w", err)
	}

	var errs []error
	for _, goalRec := range goalsList {
		if goalRec == nil || goalRec.Goal == nil {
			continue
		}
		g := goalRec.Goal
		if g.Name == "" {
			continue
		}

		now := s.now()
		record := func(status, reason string, next *time.Time) {
			s.setGoalStatus(key, g.Name, GoalScheduleStatus{Status: status, Reason: reason, CheckedAt: now, NextRunAt: next})
		}
		sched := g.Schedule
		if sched == "" {
			sched = "on-change"
		}

		var periodicInterval time.Duration
		switch sched {
		case "on-change":
			// Evaluated below
		case "daily":
			periodicInterval = 24 * time.Hour
		case "weekly":
			periodicInterval = 7 * 24 * time.Hour
		case "manual":
			log.Info("skipping goal: manual schedule goals are not triggered automatically", "repo", repo.URL, "goal", g.Name, "schedule", sched)
			record("skipped", "manual schedule", nil)
			continue
		default:
			log.Info("skipping goal: unsupported schedule", "repo", repo.URL, "goal", g.Name, "schedule", sched)
			record("skipped", fmt.Sprintf("unsupported schedule %q", sched), nil)
			continue
		}

		// Look at the goal's most recent run (ListRuns filtered by goal name, newest first)
		latestRun := latestRunForGoal(runs, g.Name)

		// One active run per goal: if the latest run is not in a terminal phase, do nothing.
		if latestRun != nil && !latestRun.Phase.IsTerminal() {
			if g.Eternal && latestRun.Phase == state.PhaseWorking {
				if err := s.ensureEternalSessionWatchesOpenPR(ctx, repo, g.Name, latestRun); err != nil {
					errs = append(errs, fmt.Errorf("checking open pull request wait for goal %s: %w", g.Name, err))
				}
			}
			log.V(2).Info("goal already has an active run; doing nothing", "repo", repo.URL, "goal", g.Name, "run", latestRun.ID, "phase", latestRun.Phase)
			record("active", fmt.Sprintf("run %s is %s", latestRun.ID, latestRun.Phase), nil)
			continue
		}

		// Create a new run when there is no run yet, for eternal goals, or when the schedule condition is met.
		var reason string
		var nextRunAt *time.Time
		if latestRun == nil {
			reason = "new goal"
		} else if g.Eternal {
			reason = "eternal goal"
		} else {
			var latestGoalHash string
			if latestRun.Goal != nil {
				latestGoalHash = latestRun.Goal.Hash
			}
			if goalRec.Hash != latestGoalHash {
				reason = "hash changed"
			} else if periodicInterval > 0 {
				if createdAt := runCreatedAt(latestRun); !createdAt.IsZero() {
					due := createdAt.Add(periodicInterval).UTC()
					if !now.Before(due) {
						reason = "scheduled " + sched
					} else {
						nextRunAt = &due
					}
				}
			} else if goalRec.BaseCommit != latestRun.BaseCommit {
				reason = "base commit changed"
			}
		}

		if reason == "" {
			if nextRunAt != nil {
				record("waiting", fmt.Sprintf("next %s run at %s", sched, nextRunAt.Format("2006-01-02 15:04 UTC")), nextRunAt)
			} else {
				record("waiting", "no changes since last run", nil)
			}
			continue
		}

		run, err := s.StartRun(ctx, repo, g.Name, StartOptions{Reason: reason})
		if err != nil {
			if errors.Is(err, ErrOpenPullRequest) {
				log.V(2).Info("goal already has an open pull request; doing nothing", "repo", repo.URL, "goal", g.Name, "error", err)
				prReason := "open pull request"
				var prErr *openPullRequestError
				if errors.As(err, &prErr) && prErr.pr != nil {
					if prErr.pr.Number > 0 {
						prReason = fmt.Sprintf("open PR #%d", prErr.pr.Number)
					} else if prErr.pr.URL != "" {
						prReason = "open PR " + prErr.pr.URL
					}
				}
				record("waiting", prReason, nil)
				continue
			}
			if errors.Is(err, ErrActiveRun) {
				log.V(2).Info("goal already has an active run; doing nothing", "repo", repo.URL, "goal", g.Name, "error", err)
				record("active", "active run in progress", nil)
				continue
			}
			record("error", err.Error(), nil)
			errs = append(errs, fmt.Errorf("starting run for goal %s: %w", g.Name, err))
			continue
		}
		record("scheduled", reason, nil)
		runs = append(runs, run)
	}

	return errors.Join(errs...)
}

// StartOptions configures metadata for a run created by [Scheduler.StartRun].
type StartOptions struct {
	// Reason describes why the caller or scheduler started the run.
	Reason string

	// StartedByUser identifies the user login that triggered the run manually.
	StartedByUser string
}

// StartRun validates goalName in repo, creates a pending HeroRun, records a created event, and notifies the orchestrator.
// It returns [ErrGoalNotFound] or [ErrActiveRun] when the goal is missing or already has an active run.
// For non-eternal goals, it also returns [ErrOpenPullRequest] when the goal already has an open pull request.
func (s *Scheduler) StartRun(ctx context.Context, repo *state.Repo, goalName string, opts StartOptions) (*state.Run, error) {
	if s.Store == nil {
		return nil, errors.New("state store is required")
	}
	if repo == nil {
		return nil, errors.New("repo is required")
	}
	if goalName == "" {
		return nil, errors.New("goal name is required")
	}

	key := repo.Key()
	goalRec, err := s.Store.GetGoal(ctx, key, goalName)
	if err != nil {
		if errors.Is(err, state.ErrNotFound) {
			return nil, fmt.Errorf("goal %q is no longer in the repository: %w", goalName, ErrGoalNotFound)
		}
		return nil, fmt.Errorf("getting goal %s: %w", goalName, err)
	}
	if goalRec == nil || goalRec.Goal == nil {
		return nil, fmt.Errorf("goal %q is no longer in the repository: %w", goalName, ErrGoalNotFound)
	}
	if goalRec.BaseCommit == "" {
		return nil, fmt.Errorf("goal %q has no base commit", goalName)
	}

	runs, err := s.listRuns(ctx, repo)
	if err != nil {
		return nil, fmt.Errorf("listing runs: %w", err)
	}
	latestRun := latestRunForGoal(runs, goalName)
	if latestRun != nil && !latestRun.Phase.IsTerminal() {
		return nil, fmt.Errorf("%w: goal %q has run %s in phase %s", ErrActiveRun, goalName, latestRun.ID, latestRun.Phase)
	}

	if !goalRec.Goal.Eternal {
		openPR, err := s.findOpenPullRequest(ctx, repo, goalName)
		if err != nil {
			scoped.Log(ctx).Error(err, "listing pull requests; continuing", "repo", repo.URL, "goal", goalName)
		} else if openPR != nil {
			return nil, &openPullRequestError{goalName: goalName, pr: openPR}
		}
	}

	now := s.now()
	runID, err := state.NewRunIDAt(now)
	if err != nil {
		return nil, fmt.Errorf("generating run id for goal %s: %w", goalName, err)
	}

	frozenGoal := cloneGoal(goalRec.Goal)
	var deadline *time.Time
	if frozenGoal == nil || !frozenGoal.Eternal {
		runDeadline := now.Add(DefaultMaxDuration)
		if frozenGoal != nil && frozenGoal.Budget != nil && frozenGoal.Budget.MaxDuration != "" {
			d, err := time.ParseDuration(frozenGoal.Budget.MaxDuration)
			if err != nil || d <= 0 {
				msg := fmt.Sprintf("invalid budget.maxDuration %q: %v", frozenGoal.Budget.MaxDuration, err)
				if err == nil {
					msg = fmt.Sprintf("invalid budget.maxDuration %q: duration must be positive", frozenGoal.Budget.MaxDuration)
				}
				return nil, errors.New(msg)
			}
			runDeadline = now.Add(d)
		} else if s.Orchestrator.defaultMaxDuration > 0 {
			runDeadline = now.Add(s.Orchestrator.defaultMaxDuration)
		}
		deadline = &runDeadline
	}

	run := &state.Run{
		ID:         runID,
		Repo:       key,
		GoalName:   goalName,
		BaseCommit: goalRec.BaseCommit,
		Deadline:   deadline,
		Goal:       frozenGoal,
	}
	run.SetPhase(state.PhasePending, now)

	hr := HeroRunFromRun(run)
	hr.Namespace = s.Orchestrator.namespace()
	hr.Spec.Repository = repo.URL
	if err := s.Orchestrator.kubeClient.Create(ctx, hr); err != nil {
		return nil, fmt.Errorf("creating HeroRun %s: %w", hr.Name, err)
	}

	if err := s.Store.PutRun(ctx, run); err != nil {
		scoped.Log(ctx).V(2).Info("exporting run.json failed", "run", runID, "error", err)
	}

	eventData := map[string]any{"reason": opts.Reason}
	if opts.StartedByUser != "" {
		eventData["by"] = opts.StartedByUser
	}
	event := state.Event{
		Time:    now,
		Phase:   state.PhasePending,
		Kind:    "created",
		Message: fmt.Sprintf("Run created: %s", opts.Reason),
		Data:    eventData,
	}
	if err := s.Store.AppendEvent(ctx, key, runID, event); err != nil {
		return nil, fmt.Errorf("appending event for run %s: %w", runID, err)
	}

	scoped.Log(ctx).Info("created pending run", "repo", repo.URL, "goal", goalName, "run", runID, "reason", opts.Reason)
	s.Orchestrator.Notify(key, runID)

	return run, nil
}

func (s *Scheduler) listRuns(ctx context.Context, repo *state.Repo) ([]*state.Run, error) {
	return ListRuns(ctx, s.Orchestrator.kubeClient, s.Orchestrator.namespace(), repo.Key())
}

func (s *Scheduler) findOpenPullRequest(ctx context.Context, repo *state.Repo, goalName string) (*forge.PullRequest, error) {
	if s.ForgeFor == nil {
		return nil, nil
	}
	f, err := s.ForgeFor(repo.URL)
	if err != nil {
		return nil, nil
	}
	cr, ok := f.(forge.ChangeRequestCreator)
	if !ok {
		return nil, nil
	}
	prs, err := cr.ListPullRequests(ctx, repo.URL, "auto-optimizer/"+goalName+"/")
	if err != nil {
		return nil, err
	}
	for i := range prs {
		if prs[i].State == "open" {
			return &prs[i], nil
		}
	}
	return nil, nil
}

func watchPRMessageName(sessionName string, prNumber int) string {
	return fmt.Sprintf("%s-watch-pr-%d", sessionName, prNumber)
}

func watchPRMessageText(pr *forge.PullRequest) string {
	return fmt.Sprintf("Pull request #%d is open for this goal, and this session is not waiting on it. "+
		"Check PR #%d for review feedback or status updates, then call the wait tool with pull_requests: [%d] to wait for updates or merge.",
		pr.Number, pr.Number, pr.Number)
}

func sessionWatchesPullRequest(sess *herorunv1alpha1.Session, repoURL string, prNumber int) bool {
	if sess == nil || sess.Status.WaitFor == nil {
		return false
	}
	return slices.ContainsFunc(sess.Status.WaitFor.PullRequests, func(pr herorunv1alpha1.PullRequestWait) bool {
		return pr.Number == prNumber && (pr.Repository == "" || pr.Repository == repoURL)
	})
}

// ensureEternalSessionWatchesOpenPR checks that a Waiting root Session for an active
// eternal run watches the goal's open pull request. If not, it creates an idempotent
// SessionMessage to wake the session.
func (s *Scheduler) ensureEternalSessionWatchesOpenPR(ctx context.Context, repo *state.Repo, goalName string, run *state.Run) error {
	if s.ForgeFor == nil {
		return nil
	}
	sessionID := topLevelSessionID(run.ID, run.SessionID)
	var sess herorunv1alpha1.Session
	if err := s.Orchestrator.kubeClient.Get(ctx, client.ObjectKey{Namespace: s.Orchestrator.namespace(), Name: sessionID}, &sess); err != nil {
		if k8serrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("getting session %s: %w", sessionID, err)
	}
	if (sess.Spec.RunID != "" && sess.Spec.RunID != run.ID) || sess.Status.Phase != herorunv1alpha1.SessionPhaseWaiting || sess.DeletionTimestamp != nil {
		return nil
	}

	openPR, err := s.findOpenPullRequest(ctx, repo, goalName)
	if err != nil {
		scoped.Log(ctx).Error(err, "listing pull requests; continuing", "repo", repo.URL, "goal", goalName)
		return nil
	}
	if openPR == nil || openPR.Number <= 0 || sessionWatchesPullRequest(&sess, repo.URL, openPR.Number) {
		return nil
	}

	name := watchPRMessageName(sess.Name, openPR.Number)
	if err := s.Orchestrator.createNamedSessionMessage(ctx, &sess, name, run.ID, watchPRMessageText(openPR)); err != nil {
		if k8serrors.IsAlreadyExists(err) {
			return nil
		}
		return fmt.Errorf("creating watch-pr message %s: %w", name, err)
	}
	scoped.Log(ctx).Info("injected wake-up message for eternal session not watching open pull request",
		"repo", repo.URL, "goal", goalName, "run", run.ID, "session", sess.Name, "pr", openPR.Number, "message", name)
	return nil
}

func latestRunForGoal(runs []*state.Run, goalName string) *state.Run {
	var goalRuns []*state.Run
	for _, r := range runs {
		if r.GoalName == goalName {
			goalRuns = append(goalRuns, r)
		}
	}
	if len(goalRuns) == 0 {
		return nil
	}
	slices.SortFunc(goalRuns, func(a, b *state.Run) int {
		return strings.Compare(b.ID, a.ID)
	})
	return goalRuns[0]
}

func runCreatedAt(run *state.Run) time.Time {
	if run == nil {
		return time.Time{}
	}
	if t, ok := run.PhaseTimestamps[state.PhasePending]; ok && !t.IsZero() {
		return t
	}
	if t, err := state.ParseRunIDTime(run.ID); err == nil && !t.IsZero() {
		return t
	}
	return runStartTime(run)
}

func cloneGoal(g *goals.Goal) *goals.Goal {
	if g == nil {
		return nil
	}
	clone := *g
	if g.Metric != nil {
		m := *g.Metric
		clone.Metric = &m
	}
	if g.Budget != nil {
		b := *g.Budget
		clone.Budget = &b
	}
	if g.Agents != nil {
		clone.Agents = slices.Clone(g.Agents)
	}
	return &clone
}
