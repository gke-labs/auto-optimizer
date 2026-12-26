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

// Package sessioncontroller implements the Kubernetes controller that reconciles
// Session custom resources.
//
// The controller runs an LLM agent loop for each session using a transcript
// store and an optional sandbox. It coordinates child sessions, inter-session
// messages, shared turn budgets, pull request operations, and pull request
// waits across a run.
package sessioncontroller

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	herorunv1alpha1 "github.com/gke-labs/auto-optimizer/api/herorun/v1alpha1"
	"github.com/gke-labs/auto-optimizer/pkg/forge"
	"github.com/gke-labs/auto-optimizer/pkg/llm"
	"github.com/gke-labs/auto-optimizer/pkg/scoped"
	"github.com/gke-labs/auto-optimizer/pkg/session"
	"github.com/gke-labs/auto-optimizer/pkg/state"
	"github.com/gke-labs/auto-optimizer/pkg/tools"
	"github.com/gke-labs/auto-optimizer/pkg/toolsets/ao"
)

const (
	defaultMaxConcurrent  = 4
	defaultMaxDepth       = 3
	defaultPRPollInterval = forge.DefaultPRPollInterval
	defaultVerifyTimeout  = 10 * time.Minute
	markDeliveredTimeout  = 10 * time.Second
	cancelRequeueDelay    = time.Second
	prEventsBufferSize    = 256
	llmRetryInitialDelay  = 15 * time.Second
	llmRetryMaxDelay      = 5 * time.Minute
	llmRetryWindow        = 2 * time.Hour
	managedPRHeadPrefix   = "auto-optimizer/"
)

// Options configures a [Reconciler] for Session custom resources.
type Options struct {
	// Client reads and updates Session and SessionMessage custom resources.
	// It also reads HeroRun custom resources when updating pull requests.
	// [NewReconciler] requires a non-nil Client.
	Client client.Client

	// SessionStore persists and loads session transcripts and metadata.
	// [NewReconciler] requires a non-nil SessionStore.
	SessionStore session.Store

	// StateStore verifies repository registration for runs, stores verification
	// logs, and appends run events.
	// Appended events record child session starts as session_started,
	// verification outcomes as verify_passed or verify_failed, branch pushes
	// as branch_pushed, and pull request updates as pull_request_updated.
	// Leave StateStore nil to skip repository checks, verification log storage,
	// and event logging.
	StateStore state.Store

	// HarnessFactory constructs a session harness for the requested toolset name.
	// [NewReconciler] requires a non-nil HarnessFactory.
	HarnessFactory func(toolset string) (*session.Harness, error)

	// SandboxOwnerFor returns the shared sandbox owner for a session belonging
	// to a run.
	// When SandboxOwnerFor is nil or returns nil, the reconciler uses the
	// sandbox fields on the Session spec.
	SandboxOwnerFor func(ctx context.Context, obj *herorunv1alpha1.Session) (*session.SandboxOwner, error)

	// OpenPullRequest opens a pull request inline for run sessions that allow
	// pull requests while keeping the session running.
	// When OpenPullRequest is nil or the session has no RunID,
	// open_pull_request ends the session with
	// [session.ErrPullRequestRequested].
	OpenPullRequest func(ctx context.Context, obj *herorunv1alpha1.Session, req ao.OpenPullRequestRequest) (*ao.OpenPullRequestResult, error)

	// ForgeFor resolves the [forge.Forge] for a repository URL.
	// When ForgeFor is non-nil, the reconciler enables pull request inspection
	// and commenting tools for run sessions.
	// It also enables the pull request update tool when AllowPullRequest is
	// true on the Session spec.
	ForgeFor func(repoURL string) (forge.Forge, error)

	// PRPoller polls the forge for pull request updates and wakes waiting
	// sessions.
	// Leave PRPoller nil to skip watching pull requests for waiting sessions.
	PRPoller *forge.PRPoller

	// PRPollInterval sets the fallback requeue interval for sessions waiting on
	// pull requests.
	// Non-positive values default to [forge.PRPoller.PollInterval] when PRPoller
	// is non-nil or to [forge.DefaultPRPollInterval] otherwise.
	PRPollInterval time.Duration

	// DefaultToolset names the toolset to use when a Session spec leaves Toolset
	// empty.
	DefaultToolset string

	// DefaultMaxTurns sets the turn limit when a Session spec leaves MaxTurns
	// zero.
	// Zero defers to the harness default.
	// Negative values disable the turn limit.
	DefaultMaxTurns int

	// DefaultMaxDepth limits child session nesting when a Session spec leaves
	// MaxDepth non-positive.
	// Non-positive values default to 3.
	DefaultMaxDepth int

	// SessionRotationTokens populates the rotation token ceiling in
	// get_context_size and list_sessions tool results.
	// Non-positive values omit the rotation ceiling from those results.
	SessionRotationTokens int64

	// MaxConcurrent sets the maximum number of concurrent reconciliations.
	// Non-positive values default to 4.
	MaxConcurrent int

	// GitAuthor names the expected git identity for verifying commit authors
	// and committers when exporting pull request updates.
	// Leave GitAuthor empty to skip author verification.
	GitAuthor string

	// VerifyTimeout bounds goal verify commands during pull request updates.
	// Non-positive values default to 10 minutes.
	VerifyTimeout time.Duration

	// Clock returns the current time for timestamps, deadlines, wait schedules,
	// and retry windows.
	// A nil Clock defaults to [time.Now].
	Clock func() time.Time

	// EstimateCost estimates the LLM spend in USD for a session transcript.
	// Leave EstimateCost nil to skip cost reporting on Session status.
	EstimateCost func(model string, messages []llm.Message) float64
}

type prWatchKey struct {
	repoURL string
	number  int
}

type llmRetryState struct {
	attempts     int
	firstFailure time.Time
}

// Reconciler reconciles Session custom resources and drives each session's LLM loop.
// It manages lifecycle transitions, delivers inter-session messages, and enforces
// shared run turn budgets.
// It also retries transient LLM errors and cancels descendant sessions when a
// parent terminates.
type Reconciler struct {
	opts Options

	runBudgetsMu sync.Mutex
	runBudgets   map[string]*session.TurnBudget
	msgSeq       atomic.Uint64

	handlesMu sync.Mutex
	active    map[types.NamespacedName]*context.CancelFunc

	prEvents chan event.GenericEvent

	prWaitMu  sync.Mutex
	prWaiters map[prWatchKey]map[types.NamespacedName]struct{}

	llmRetriesMu sync.Mutex
	llmRetries   map[types.NamespacedName]llmRetryState
}

type runState int

const (
	runTerminal runState = iota
	runCanceled
	runWaiting
	runRetry
)

// NewReconciler validates opts, applies defaults, and constructs a [Reconciler].
// It returns an error when Client, SessionStore, or HarnessFactory is nil.
// When opts.PRPoller is non-nil, NewReconciler subscribes to pull request updates
// so waiting sessions wake promptly.
func NewReconciler(opts Options) (*Reconciler, error) {
	if opts.Client == nil || opts.SessionStore == nil || opts.HarnessFactory == nil {
		return nil, errors.New("client, session store, and harness factory are required")
	}
	if opts.MaxConcurrent <= 0 {
		opts.MaxConcurrent = defaultMaxConcurrent
	}
	if opts.DefaultMaxDepth <= 0 {
		opts.DefaultMaxDepth = defaultMaxDepth
	}
	if opts.PRPollInterval <= 0 {
		if opts.PRPoller != nil {
			opts.PRPollInterval = opts.PRPoller.PollInterval()
		} else {
			opts.PRPollInterval = defaultPRPollInterval
		}
	}
	if opts.VerifyTimeout <= 0 {
		opts.VerifyTimeout = defaultVerifyTimeout
	}
	if opts.Clock == nil {
		opts.Clock = time.Now
	}
	r := &Reconciler{
		opts:       opts,
		runBudgets: make(map[string]*session.TurnBudget),
		active:     make(map[types.NamespacedName]*context.CancelFunc),
		prEvents:   make(chan event.GenericEvent, prEventsBufferSize),
		prWaiters:  make(map[prWatchKey]map[types.NamespacedName]struct{}),
		llmRetries: make(map[types.NamespacedName]llmRetryState),
	}
	if r.opts.PRPoller != nil {
		r.opts.PRPoller.Subscribe(r.onPRUpdate)
	}
	return r, nil
}

// SetupWithManager registers the reconciler and its resource watches with mgr.
// It watches Session resources, owned child Session terminal transitions and
// deletions, owned SessionMessage resources, and pull request update events
// from PRPoller.
// It configures controller concurrency from [Options.MaxConcurrent].
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&herorunv1alpha1.Session{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&herorunv1alpha1.Session{}, builder.WithPredicates(r.childSessionPredicate())).
		Owns(&herorunv1alpha1.SessionMessage{}, builder.WithPredicates(r.sessionMessagePredicate())).
		WatchesRawSource(source.Channel(r.prEvents, &handler.EnqueueRequestForObject{})).
		WithOptions(controller.Options{MaxConcurrentReconciles: r.opts.MaxConcurrent}).
		Complete(r)
}

func (r *Reconciler) childSessionPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			next, ok := e.ObjectNew.(*herorunv1alpha1.Session)
			if !ok || !next.Status.Phase.IsTerminal() {
				return false
			}
			if prev, ok := e.ObjectOld.(*herorunv1alpha1.Session); ok && prev.Status.Phase.IsTerminal() {
				return false
			}
			return true
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			s, ok := e.Object.(*herorunv1alpha1.Session)
			return ok && s.Spec.Parent != ""
		},
	}
}

func (r *Reconciler) sessionMessagePredicate() predicate.Predicate {
	return predicate.GenerationChangedPredicate{}
}

// Reconcile drives a Session resource from Pending through Running to a terminal status.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var obj herorunv1alpha1.Session
	if err := r.opts.Client.Get(ctx, req.NamespacedName, &obj); err != nil {
		if k8serrors.IsNotFound(err) {
			r.clearPRWaiters(req.NamespacedName)
			r.clearLLMRetry(req.NamespacedName)
		}
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	if r.opts.StateStore != nil && obj.Spec.RunID != "" && obj.Spec.Repository != "" {
		repoKey, err := state.ParseRepoURL(obj.Spec.Repository)
		if err != nil {
			return reconcile.Result{}, fmt.Errorf("parsing repository %q: %w", obj.Spec.Repository, err)
		}
		if _, err := r.opts.StateStore.GetRepo(ctx, repoKey); err != nil {
			if errors.Is(err, state.ErrNotFound) {
				return reconcile.Result{}, nil
			}
			return reconcile.Result{}, fmt.Errorf("getting repo %s: %w", repoKey, err)
		}
	}
	if obj.Status.Phase.IsTerminal() {
		return reconcile.Result{}, r.handleTerminal(ctx, &obj)
	}
	if ctx.Err() != nil {
		return reconcile.Result{}, nil
	}
	if obj.Spec.Parent != "" {
		var parent herorunv1alpha1.Session
		err := r.opts.Client.Get(ctx, client.ObjectKey{Namespace: obj.Namespace, Name: obj.Spec.Parent}, &parent)
		if err == nil && parent.Status.Phase.IsTerminal() {
			if err := r.markCanceled(ctx, &obj); err != nil {
				return reconcile.Result{}, err
			}
			return reconcile.Result{}, r.handleTerminal(ctx, &obj)
		} else if err != nil && !k8serrors.IsNotFound(err) {
			return reconcile.Result{}, err
		}
	}
	if r.deadlinePassed(&obj) {
		err := r.updateStatus(ctx, &obj, func(st *herorunv1alpha1.SessionStatus, now metav1.Time) {
			st.Phase, st.Outcome, st.Error = herorunv1alpha1.SessionPhaseFailed, herorunv1alpha1.SessionOutcomeDeadlineExceeded, "deadline exceeded"
			st.WaitingUntil, st.WaitFor, st.FinishedAt = nil, nil, &now
		})
		if err != nil {
			return reconcile.Result{}, err
		}
		return reconcile.Result{}, r.handleTerminal(ctx, &obj)
	}
	if obj.Status.Phase == herorunv1alpha1.SessionPhaseWaiting && obj.Status.WaitFor != nil {
		resume, res, err := r.checkOrResumeWait(ctx, &obj)
		if err != nil || !resume {
			return res, err
		}
	}
	if obj.Status.Phase != herorunv1alpha1.SessionPhaseRunning || obj.Status.StartedAt == nil {
		if err := r.updateStatus(ctx, &obj, func(st *herorunv1alpha1.SessionStatus, now metav1.Time) {
			st.Phase, st.WaitingUntil, st.WaitFor = herorunv1alpha1.SessionPhaseRunning, nil, nil
			if st.StartedAt == nil {
				st.StartedAt = &now
			}
		}); err != nil {
			return reconcile.Result{}, err
		}
		if obj.Status.Phase.IsTerminal() {
			return reconcile.Result{}, r.handleTerminal(ctx, &obj)
		}
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()
	defer r.trackActive(req.NamespacedName, cancelRun)()

	applyTerminal, state, retryDelay := r.runSession(runCtx, &obj)
	if ctx.Err() != nil {
		return reconcile.Result{}, nil
	}
	switch state {
	case runWaiting:
		r.clearLLMRetry(req.NamespacedName)
		if obj.Status.Phase.IsTerminal() {
			return reconcile.Result{}, r.handleTerminal(ctx, &obj)
		}
		return r.waitRequeueResult(&obj), nil
	case runRetry, runCanceled:
		var latest herorunv1alpha1.Session
		if err := r.opts.Client.Get(ctx, req.NamespacedName, &latest); err != nil {
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}
		if latest.Status.Phase.IsTerminal() {
			return reconcile.Result{}, r.handleTerminal(ctx, &latest)
		}
		delay := retryDelay
		if state == runCanceled {
			delay = cancelRequeueDelay
			if obj.Spec.Deadline != nil {
				if rem := obj.Spec.Deadline.Time.Sub(r.opts.Clock().UTC()); rem < delay {
					delay = max(rem, time.Millisecond)
				}
			}
		}
		return reconcile.Result{RequeueAfter: delay}, nil
	}
	err := r.updateStatus(ctx, &obj, func(st *herorunv1alpha1.SessionStatus, now metav1.Time) {
		applyTerminal(st)
		st.WaitingUntil, st.WaitFor, st.FinishedAt = nil, nil, &now
	})
	if err != nil {
		return reconcile.Result{}, err
	}
	return reconcile.Result{}, r.handleTerminal(ctx, &obj)
}

func (r *Reconciler) runSession(ctx context.Context, obj *herorunv1alpha1.Session) (func(*herorunv1alpha1.SessionStatus), runState, time.Duration) {
	fail := func(err error) (func(*herorunv1alpha1.SessionStatus), runState, time.Duration) {
		deadlineExceeded := r.deadlinePassed(obj)
		if !deadlineExceeded && isCanceled(err) {
			scoped.Log(ctx).V(1).Info("session interrupted by cancellation; will resume", "session", obj.Name, "error", err)
			return nil, runCanceled, 0
		}
		return func(st *herorunv1alpha1.SessionStatus) { applyOutcome(st, err, nil, "", deadlineExceeded) }, runTerminal, 0
	}
	toolset := cmp.Or(obj.Spec.Toolset, r.opts.DefaultToolset)
	harness, err := r.opts.HarnessFactory(toolset)
	if err != nil {
		return fail(err)
	}
	if obj.Spec.Model != "" {
		harness = harness.WithModel(obj.Spec.Model)
	}
	sess, err := harness.LoadSession(ctx, r.opts.SessionStore, obj.Name)
	if errors.Is(err, session.ErrNotFound) {
		sess, err = harness.NewSession(ctx, r.opts.SessionStore, obj.Name, session.Metadata{
			Ancestors: slices.Clone(obj.Spec.Ancestors),
			Parent:    obj.Spec.Parent,
			Toolset:   toolset,
			Repo:      normalizeRepoMetadata(ctx, obj.Spec.Repository),
			RunID:     obj.Spec.RunID,
			CreatedAt: r.opts.Clock().UTC(),
		})
	}
	if err != nil {
		return fail(err)
	}
	sess.SetTokenUsage(session.TokenUsage{
		LastPromptTokens:      obj.Status.LastPromptTokens,
		TotalPromptTokens:     obj.Status.TotalPromptTokens,
		TotalCompletionTokens: obj.Status.TotalCompletionTokens,
	})
	if err := r.attachSandbox(ctx, obj, harness, sess); err != nil {
		return fail(err)
	}
	if len(sess.Messages()) == 0 {
		if obj.Spec.SystemPrompt != "" {
			p := obj.Spec.SystemPrompt
			err = sess.AddMessages(ctx, llm.Message{Role: "system", Content: &p})
		} else {
			err = harness.EnsureSystemPrompt(ctx, sess)
		}
		if err != nil {
			return fail(err)
		}
	}

	var (
		finishSummary string
		prRequest     *ao.OpenPullRequestRequest
	)
	extra := []tools.Tool{
		ao.NewFinishTool(),
		ao.NewGetContextSizeTool(func(context.Context) (ao.ContextSize, error) {
			return r.contextSizeFor(sess), nil
		}),
	}
	if obj.Spec.AllowPullRequest {
		prTool := ao.NewOpenPullRequestTool(ao.OpenPullRequestExpectation{Repository: obj.Spec.Repository, Branch: obj.Spec.Branch})
		if obj.Spec.RunID != "" && r.opts.OpenPullRequest != nil {
			prTool = prTool.WithOpener(func(toolCtx context.Context, req ao.OpenPullRequestRequest) (*ao.OpenPullRequestResult, error) {
				return r.opts.OpenPullRequest(toolCtx, obj, req)
			})
		}
		extra = append(extra, prTool)
	}
	if obj.Spec.RunID != "" {
		extra = append(extra,
			ao.NewStartSessionTool(func(toolCtx context.Context, task string) (string, error) {
				return r.startChildSession(toolCtx, obj, task)
			}),
			ao.NewListSessionsTool(func(toolCtx context.Context) ([]ao.SessionInfo, error) {
				return r.listRunSessions(toolCtx, obj, sess)
			}),
			ao.NewSendMessageTool(func(toolCtx context.Context, recipient, message string) error {
				return r.sendMessage(toolCtx, obj, recipient, message)
			}),
			ao.NewWaitTool(func(toolCtx context.Context, req ao.WaitRequest) (string, error) {
				return r.waitForEvent(toolCtx, obj, sess, req)
			}),
		)
		if r.opts.ForgeFor != nil {
			extra = append(extra,
				ao.NewGetPullRequestTool(func(toolCtx context.Context, number int) (*forge.PullRequestDetails, error) {
					return r.getPullRequest(toolCtx, obj, number)
				}),
				ao.NewListPullRequestsTool(func(toolCtx context.Context, headPrefix string) ([]forge.PullRequest, error) {
					return r.listPullRequests(toolCtx, obj, headPrefix)
				}),
				ao.NewCreatePullRequestCommentTool(func(toolCtx context.Context, number int, body string, replyTo int64) (*forge.PullRequestComment, error) {
					return r.createPullRequestComment(toolCtx, obj, number, body, replyTo)
				}),
			)
			if obj.Spec.AllowPullRequest {
				extra = append(extra, ao.NewUpdatePullRequestTool(func(toolCtx context.Context, sb tools.Sandbox, req ao.UpdatePullRequestRequest) (*ao.UpdatePullRequestResult, error) {
					return r.updatePullRequest(toolCtx, obj, sb, req)
				}))
			}
		}
		harness = harness.WithMessageSource(func(msgCtx context.Context, s *session.Session) error {
			return r.deliverPendingMessages(msgCtx, obj, s)
		})
	}
	harness = harness.WithExtraTools(extra...).WithExtraToolHook(func(_ context.Context, tool tools.Tool, toolErr error) {
		switch t := tool.(type) {
		case *ao.FinishTool:
			if errors.Is(toolErr, session.ErrSessionFinished) {
				finishSummary = t.Summary
			}
		case *ao.OpenPullRequestTool:
			if errors.Is(toolErr, session.ErrPullRequestRequested) {
				prRequest = &ao.OpenPullRequestRequest{
					Repository: t.Repository,
					Branch:     t.Branch,
					Title:      t.Title,
					Body:       t.Body,
				}
			}
		}
	})
	maxTurns := cmp.Or(obj.Spec.MaxTurns, r.opts.DefaultMaxTurns, harness.RunOptions().MaxTurns)
	if maxTurns < 0 {
		harness = harness.WithTurnBudget(session.NewTurnBudget(0))
	} else {
		budget, err := r.turnBudgetFor(ctx, obj, sess, maxTurns)
		if err != nil {
			return fail(err)
		}
		if budget != nil {
			harness = harness.WithTurnBudget(budget)
		}
	}

	turnCtx := ctx
	if obj.Spec.Deadline != nil {
		var cancel context.CancelFunc
		turnCtx, cancel = context.WithTimeout(ctx, obj.Spec.Deadline.Time.Sub(r.opts.Clock().UTC()))
		defer cancel()
	}

	model := harness.RunOptions().ModelName
	events := turnEvents(func(evCtx context.Context) {
		r.clearLLMRetry(client.ObjectKeyFromObject(obj))
		if ctx.Err() != nil {
			return
		}
		if err := r.updateStatus(ctx, obj, func(st *herorunv1alpha1.SessionStatus, _ metav1.Time) {
			r.recordMetrics(st, sess, model)
		}); err != nil {
			scoped.Log(evCtx).V(1).Info("failed to update Session progress status", "session", obj.Name, "error", err)
		}
	})
	firstTurn := true
	for {
		if firstTurn {
			firstTurn = false
			if slices.ContainsFunc(sess.Messages(), func(m llm.Message) bool { return m.Role == "user" }) || obj.Spec.InitialPrompt == "" {
				err = harness.ContinueTurn(turnCtx, sess, events)
			} else {
				err = harness.RunTurn(turnCtx, sess, obj.Spec.InitialPrompt, events)
			}
		} else {
			err = harness.ContinueTurn(turnCtx, sess, events)
		}
		if err != nil || obj.Spec.RunID == "" {
			break
		}
		pending, listErr := r.listPendingMessages(turnCtx, obj)
		if listErr != nil {
			err = listErr
			break
		}
		if len(pending) == 0 {
			break
		}
		if r.deadlinePassed(obj) {
			err = context.DeadlineExceeded
			break
		}
	}
	if errors.Is(err, session.ErrSessionWaiting) {
		return nil, runWaiting, 0
	}
	deadlineExceeded := err != nil && (errors.Is(turnCtx.Err(), context.DeadlineExceeded) ||
		r.deadlinePassed(obj))
	if err != nil && !deadlineExceeded && isCanceled(err) {
		scoped.Log(ctx).V(1).Info("session turn interrupted by cancellation; will resume", "session", obj.Name, "error", err)
		return nil, runCanceled, 0
	}
	if err != nil && !deadlineExceeded && llm.IsRetryable(err) {
		if attempt, delay, ok := r.nextLLMRetryDelay(client.ObjectKeyFromObject(obj), obj, err); ok {
			scoped.Log(ctx).Info("retrying session after transient LLM error", "session", obj.Name, "attempt", attempt, "retryAfter", delay, "error", err)
			return nil, runRetry, delay
		}
	}
	return func(st *herorunv1alpha1.SessionStatus) {
		r.recordMetrics(st, sess, model)
		applyOutcome(st, err, prRequest, finishSummary, deadlineExceeded)
	}, runTerminal, 0
}

func (r *Reconciler) deliverPendingMessages(ctx context.Context, obj *herorunv1alpha1.Session, sess *session.Session) error {
	pending, err := r.listPendingMessages(ctx, obj)
	if err != nil {
		return err
	}
	for i := range pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		text := formatSessionMessage(pending[i].Spec)
		if err := sess.AddMessages(ctx, llm.Message{Role: "user", Content: &text}); err != nil {
			return fmt.Errorf("adding pending message %s to session: %w", pending[i].Name, err)
		}
		if err := r.markMessageDelivered(ctx, &pending[i]); err != nil {
			scoped.Log(ctx).Error(err, "failed to mark persisted session message delivered", "session", obj.Name, "message", pending[i].Name)
			return fmt.Errorf("marking session message %s delivered: %w", pending[i].Name, err)
		}
	}
	return ctx.Err()
}

func (r *Reconciler) listPendingMessages(ctx context.Context, obj *herorunv1alpha1.Session) ([]herorunv1alpha1.SessionMessage, error) {
	var list herorunv1alpha1.SessionMessageList
	if err := r.opts.Client.List(ctx, &list,
		client.InNamespace(obj.Namespace),
		client.MatchingLabels{herorunv1alpha1.LabelSession: obj.Name},
	); err != nil {
		return nil, fmt.Errorf("listing session messages: %w", err)
	}
	var pending []herorunv1alpha1.SessionMessage
	for i := range list.Items {
		msg := list.Items[i]
		if msg.IsDelivered() || msg.DeletionTimestamp != nil {
			continue
		}
		if msg.Spec.SessionName != "" && msg.Spec.SessionName != obj.Name {
			continue
		}
		pending = append(pending, msg)
	}
	slices.SortFunc(pending, func(a, b herorunv1alpha1.SessionMessage) int {
		if c := a.CreationTimestamp.Time.Compare(b.CreationTimestamp.Time); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return pending, nil
}

func (r *Reconciler) markMessageDelivered(ctx context.Context, msg *herorunv1alpha1.SessionMessage) error {
	// Detach from caller cancellation because the session transcript already holds
	// the message. Bound the status update so a stalled API server cannot block
	// shutdown.
	markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), markDeliveredTimeout)
	defer cancel()

	key := client.ObjectKeyFromObject(msg)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current herorunv1alpha1.SessionMessage
		if err := r.opts.Client.Get(markCtx, key, &current); err != nil {
			if k8serrors.IsNotFound(err) {
				return nil
			}
			return err
		}
		if current.IsDelivered() {
			return nil
		}
		now := metav1.NewTime(r.opts.Clock().UTC())
		current.Status.DeliveredAt = &now
		return r.opts.Client.Status().Update(markCtx, &current)
	})
}

func formatSessionMessage(spec herorunv1alpha1.SessionMessageSpec) string {
	if spec.From != "" {
		return fmt.Sprintf("Message from %s: %s", spec.From, spec.Text)
	}
	return spec.Text
}

func (r *Reconciler) sendMessage(ctx context.Context, sender *herorunv1alpha1.Session, recipient, message string) error {
	if sender.Spec.RunID == "" {
		return errors.New("cannot call send_message: session belongs to no run")
	}
	if recipient == sender.Name {
		return errors.New("cannot send message to self")
	}
	var target herorunv1alpha1.Session
	if err := r.opts.Client.Get(ctx, client.ObjectKey{Namespace: sender.Namespace, Name: recipient}, &target); err != nil {
		if k8serrors.IsNotFound(err) {
			return fmt.Errorf("recipient session %q not found", recipient)
		}
		return fmt.Errorf("getting recipient session %q: %w", recipient, err)
	}
	if target.Spec.RunID != sender.Spec.RunID {
		return fmt.Errorf("cannot send message to session %q: not in the same run", recipient)
	}
	if target.Status.Phase.IsTerminal() || target.DeletionTimestamp != nil {
		return fmt.Errorf("recipient session %q is not running (phase %s)", recipient, target.Status.Phase)
	}

	name, err := r.newSessionMessageName(target.Name)
	if err != nil {
		return err
	}
	spec := herorunv1alpha1.SessionMessageSpec{
		SessionName: target.Name,
		RunID:       target.Spec.RunID,
		From:        sender.Name,
		Text:        message,
	}
	msg := &herorunv1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: target.Namespace,
			Labels:    spec.Labels(),
		},
		Spec: spec,
	}
	if err := controllerutil.SetControllerReference(&target, msg, r.opts.Client.Scheme()); err != nil {
		return fmt.Errorf("setting owner reference on session message: %w", err)
	}
	if err := r.opts.Client.Create(ctx, msg); err != nil {
		return fmt.Errorf("creating session message: %w", err)
	}
	return nil
}

func (r *Reconciler) startChildSession(ctx context.Context, parent *herorunv1alpha1.Session, task string) (string, error) {
	if parent.Spec.RunID == "" {
		return "", errors.New("cannot call start_session: session belongs to no run")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	maxDepth := parent.Spec.MaxDepth
	if maxDepth <= 0 {
		maxDepth = r.opts.DefaultMaxDepth
	}
	if parent.Spec.Depth() >= maxDepth {
		return "", fmt.Errorf("depth limit of %d reached; cannot start child session", maxDepth)
	}
	var suffix [4]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", fmt.Errorf("generating child session name: %w", err)
	}
	childName := fmt.Sprintf("%sc%x", parent.Name[:min(len(parent.Name), 28)], suffix)

	ancestors := slices.Clone(parent.Spec.Ancestors)
	if len(ancestors) == 0 && parent.Spec.Parent != "" {
		ancestors = []string{parent.Spec.Parent}
	}
	childSpec := *parent.Spec.DeepCopy()
	childSpec.Parent, childSpec.Ancestors = parent.Name, append(ancestors, parent.Name)
	childSpec.InitialPrompt, childSpec.AllowPullRequest = task, false

	child := &herorunv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      childName,
			Namespace: parent.Namespace,
			Labels:    map[string]string{herorunv1alpha1.LabelRun: parent.Spec.RunID},
		},
		Spec: childSpec,
	}
	if err := controllerutil.SetControllerReference(parent, child, r.opts.Client.Scheme()); err != nil {
		return "", fmt.Errorf("setting owner reference on child session: %w", err)
	}
	if err := r.opts.Client.Create(ctx, child); err != nil {
		return "", fmt.Errorf("creating child session: %w", err)
	}
	if r.opts.StateStore != nil && parent.Spec.Repository != "" {
		if repoKey, err := state.ParseRepoURL(parent.Spec.Repository); err != nil {
			scoped.Log(ctx).Error(err, "failed to parse repository for session_started event", "run", parent.Spec.RunID, "session", childName)
		} else if err := r.opts.StateStore.AppendEvent(ctx, repoKey, parent.Spec.RunID, state.Event{
			Time: r.opts.Clock().UTC(), Phase: state.PhaseWorking, Kind: "session_started",
			Message: fmt.Sprintf("Started session %s", childName),
			Data:    map[string]any{"session_id": childName, "parent": parent.Name},
		}); err != nil {
			scoped.Log(ctx).Error(err, "failed to append session_started event", "run", parent.Spec.RunID, "session", childName)
		}
	}
	return childName, nil
}

func (r *Reconciler) contextSizeFor(sess *session.Session) ao.ContextSize {
	usage := sess.TokenUsage()
	info := ao.ContextSize{
		PromptTokens:          usage.LastPromptTokens,
		TotalPromptTokens:     usage.TotalPromptTokens,
		TotalCompletionTokens: usage.TotalCompletionTokens,
	}
	if r.opts.SessionRotationTokens > 0 {
		info.RotationTokens = r.opts.SessionRotationTokens
	}
	return info
}

func (r *Reconciler) listRunSessions(ctx context.Context, obj *herorunv1alpha1.Session, sess *session.Session) ([]ao.SessionInfo, error) {
	if obj.Spec.RunID == "" {
		return nil, errors.New("cannot call list_sessions: session belongs to no run")
	}
	var list herorunv1alpha1.SessionList
	if err := r.opts.Client.List(ctx, &list, client.InNamespace(obj.Namespace)); err != nil {
		return nil, fmt.Errorf("listing sessions: %w", err)
	}
	var sessions []herorunv1alpha1.Session
	for i := range list.Items {
		if list.Items[i].Spec.RunID == obj.Spec.RunID {
			sessions = append(sessions, list.Items[i])
		}
	}
	slices.SortFunc(sessions, func(a, b herorunv1alpha1.Session) int {
		return cmp.Or(cmp.Compare(a.Spec.Depth(), b.Spec.Depth()), a.CreationTimestamp.Time.Compare(b.CreationTimestamp.Time), cmp.Compare(a.Name, b.Name))
	})
	result := make([]ao.SessionInfo, len(sessions))
	for i := range sessions {
		s := &sessions[i]
		st := "running"
		if s.Status.Phase.IsTerminal() || s.DeletionTimestamp != nil {
			st = "stopped"
		}
		promptTokens := s.Status.LastPromptTokens
		if s.Name == obj.Name && sess != nil {
			if live := sess.TokenUsage().LastPromptTokens; live > 0 {
				promptTokens = live
			}
		}
		info := ao.SessionInfo{
			Name:         s.Name,
			Parent:       s.Spec.Parent,
			State:        st,
			PromptTokens: promptTokens,
		}
		if r.opts.SessionRotationTokens > 0 {
			info.RotationTokens = r.opts.SessionRotationTokens
		}
		result[i] = info
	}
	return result, nil
}

func (r *Reconciler) forgeForSession(obj *herorunv1alpha1.Session, toolName string) (forge.Forge, error) {
	if obj.Spec.RunID == "" {
		return nil, fmt.Errorf("cannot call %s: session belongs to no run", toolName)
	}
	if obj.Spec.Repository == "" {
		return nil, fmt.Errorf("cannot call %s: session has no repository", toolName)
	}
	if r.opts.ForgeFor == nil {
		return nil, fmt.Errorf("cannot call %s: no forge configured", toolName)
	}
	f, err := r.opts.ForgeFor(obj.Spec.Repository)
	if err != nil {
		return nil, fmt.Errorf("resolving forge for %s: %w", obj.Spec.Repository, err)
	}
	return f, nil
}

func (r *Reconciler) getPullRequest(ctx context.Context, obj *herorunv1alpha1.Session, number int) (*forge.PullRequestDetails, error) {
	f, err := r.forgeForSession(obj, "get_pull_request")
	if err != nil {
		return nil, err
	}
	reader, ok := f.(forge.PullRequestReader)
	if !ok {
		return nil, fmt.Errorf("forge for %s does not support reading pull requests", obj.Spec.Repository)
	}
	return reader.GetPullRequest(ctx, obj.Spec.Repository, number)
}

func (r *Reconciler) listPullRequests(ctx context.Context, obj *herorunv1alpha1.Session, headPrefix string) ([]forge.PullRequest, error) {
	f, err := r.forgeForSession(obj, "list_pull_requests")
	if err != nil {
		return nil, err
	}
	creator, ok := f.(forge.ChangeRequestCreator)
	if !ok {
		return nil, fmt.Errorf("forge for %s does not support listing pull requests", obj.Spec.Repository)
	}
	return creator.ListPullRequests(ctx, obj.Spec.Repository, headPrefix)
}

func (r *Reconciler) createPullRequestComment(ctx context.Context, obj *herorunv1alpha1.Session, number int, body string, replyTo int64) (*forge.PullRequestComment, error) {
	f, err := r.forgeForSession(obj, "create_pull_request_comment")
	if err != nil {
		return nil, err
	}
	commenter, ok := f.(forge.PullRequestCommenter)
	if !ok {
		return nil, fmt.Errorf("forge for %s does not support commenting on pull requests", obj.Spec.Repository)
	}
	reader, ok := f.(forge.PullRequestReader)
	if !ok {
		return nil, fmt.Errorf("forge for %s does not support reading pull requests", obj.Spec.Repository)
	}
	details, err := reader.GetPullRequest(ctx, obj.Spec.Repository, number)
	if err != nil {
		return nil, err
	}
	if details == nil {
		return nil, fmt.Errorf("pull request #%d returned no details", number)
	}
	if !strings.HasPrefix(details.Head, managedPRHeadPrefix) {
		return nil, fmt.Errorf("refusing to comment on pull request #%d: head branch %q does not start with %q", number, details.Head, managedPRHeadPrefix)
	}
	return commenter.CreatePullRequestComment(ctx, obj.Spec.Repository, number, body, replyTo)
}

func (r *Reconciler) updatePullRequest(ctx context.Context, obj *herorunv1alpha1.Session, sb tools.Sandbox, req ao.UpdatePullRequestRequest) (*ao.UpdatePullRequestResult, error) {
	if !obj.Spec.AllowPullRequest {
		return nil, errors.New("cannot call update_pull_request: pull requests are not enabled for this session")
	}
	f, err := r.forgeForSession(obj, "update_pull_request")
	if err != nil {
		return nil, err
	}
	reader, ok := f.(forge.PullRequestReader)
	if !ok {
		return nil, fmt.Errorf("forge for %s does not support reading pull requests", obj.Spec.Repository)
	}
	var updater forge.PullRequestUpdater
	if req.Title != nil || req.Body != nil {
		updater, ok = f.(forge.PullRequestUpdater)
		if !ok {
			return nil, fmt.Errorf("forge for %s does not support updating pull requests", obj.Spec.Repository)
		}
	}
	details, err := reader.GetPullRequest(ctx, obj.Spec.Repository, req.Number)
	if err != nil {
		return nil, err
	}
	if details == nil {
		return nil, fmt.Errorf("pull request #%d returned no details", req.Number)
	}
	if !strings.EqualFold(strings.TrimSpace(details.State), "open") {
		return nil, fmt.Errorf("refusing to update pull request #%d: state is %q, want \"open\"", req.Number, details.State)
	}
	if !strings.HasPrefix(details.Head, managedPRHeadPrefix) {
		return nil, fmt.Errorf("refusing to update pull request #%d: head branch %q does not start with %q", req.Number, details.Head, managedPRHeadPrefix)
	}

	hr, err := r.getHeroRunForSession(ctx, obj)
	if err != nil {
		return nil, err
	}
	if hr.Spec.GoalDefinition != nil && hr.Spec.GoalDefinition.Verify != "" {
		if err := r.runGoalVerify(ctx, obj, sb, hr.Spec.GoalDefinition.Verify); err != nil {
			return nil, err
		}
	}

	tip, err := r.exportAndPushUpdate(ctx, obj, sb, f, details.Head, details.Base, hr, req.Number)
	if err != nil {
		return nil, err
	}
	r.appendRunEvent(ctx, obj, "branch_pushed", fmt.Sprintf("Pushed branch %s with tip %s", details.Head, tip), map[string]any{
		"branch": details.Head, "tip": tip, "number": req.Number,
	})

	prURL := details.URL
	if updater != nil {
		updated, err := updater.UpdatePullRequest(ctx, obj.Spec.Repository, req.Number, req.Title, req.Body)
		if err != nil {
			return nil, fmt.Errorf("branch %s was pushed at %s, but updating pull request #%d metadata failed (retrying update_pull_request is safe): %w", details.Head, tip, req.Number, err)
		}
		if updated != nil && updated.URL != "" {
			prURL = updated.URL
		}
	}

	updateMsg := fmt.Sprintf("Updated pull request #%d", req.Number)
	if prURL != "" {
		updateMsg = fmt.Sprintf("Updated pull request #%d (%s)", req.Number, prURL)
	}
	r.appendRunEvent(ctx, obj, "pull_request_updated", updateMsg, map[string]any{
		"number": req.Number, "url": prURL, "branch": details.Head, "tip": tip,
	})
	return &ao.UpdatePullRequestResult{Number: req.Number, URL: prURL, Branch: details.Head, HeadSHA: tip}, nil
}

func (r *Reconciler) runGoalVerify(ctx context.Context, obj *herorunv1alpha1.Session, sb tools.Sandbox, verifyCmd string) error {
	var (
		logName string
		logFile io.WriteCloser
		logOut  io.Writer
	)
	if r.opts.StateStore != nil && obj.Spec.RunID != "" && obj.Spec.Repository != "" {
		if repoKey, err := state.ParseRepoURL(obj.Spec.Repository); err != nil {
			scoped.Log(ctx).Error(err, "failed to parse repository for verify log", "run", obj.Spec.RunID)
		} else if name, f, err := state.CreateUniqueRunLog(ctx, r.opts.StateStore, repoKey, obj.Spec.RunID, "verify", r.opts.Clock().UTC()); err != nil {
			scoped.Log(ctx).Error(err, "failed to create verify output log", "run", obj.Spec.RunID)
		} else {
			logName, logFile, logOut = name, f, f
		}
	}

	verifyCtx, cancel := context.WithTimeout(ctx, r.opts.VerifyTimeout)
	res, err := session.RunVerifyTo(verifyCtx, sb, "/workspace/repo", verifyCmd, 50, logOut)
	timedOut := errors.Is(err, context.DeadlineExceeded) || verifyCtx.Err() == context.DeadlineExceeded || status.Code(err) == codes.DeadlineExceeded
	cancel()

	if closeErr := state.CloseRunLog(logFile); closeErr != nil {
		scoped.Log(ctx).Error(closeErr, "failed to close verify output log", "run", obj.Spec.RunID, "logFile", logName)
		logName = ""
	}

	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if timedOut {
			msg := fmt.Sprintf("verify command timed out after %s", r.opts.VerifyTimeout)
			r.appendRunEvent(ctx, obj, "verify_failed", msg, session.VerifyEventData(res, false, logName))
			if res != nil && res.Tail != "" {
				return fmt.Errorf("%s:\n%s", msg, res.Tail)
			}
			return errors.New(msg)
		}
		return fmt.Errorf("running verify command: %w", err)
	}
	if res.ExitCode != 0 {
		msg := fmt.Sprintf("verify command failed with exit code %d", res.ExitCode)
		r.appendRunEvent(ctx, obj, "verify_failed", msg, session.VerifyEventData(res, true, logName))
		if res.Tail != "" {
			return fmt.Errorf("%s:\n%s", msg, res.Tail)
		}
		return errors.New(msg)
	}
	r.appendRunEvent(ctx, obj, "verify_passed", "Verify command passed", session.VerifyEventData(res, true, logName))
	return nil
}

func (r *Reconciler) exportAndPushUpdate(ctx context.Context, obj *herorunv1alpha1.Session, sb tools.Sandbox, f forge.Forge, branch, prBase string, hr *herorunv1alpha1.HeroRun, prNumber int) (string, error) {
	baseCommit := resolveUpdateBaseCommit(ctx, sb, f, obj.Spec.Repository, prBase, hr.Spec.BaseCommit)
	destDir, err := os.MkdirTemp("", "ao-export-*")
	if err != nil {
		return "", fmt.Errorf("creating temp dir for export: %w", err)
	}
	defer func() {
		if rmErr := os.RemoveAll(destDir); rmErr != nil {
			scoped.Log(ctx).V(2).Info("failed to remove temp export dir", "dir", destDir, "error", rmErr)
		}
	}()

	allowGoalEdits := hr.Spec.GoalDefinition != nil && hr.Spec.GoalDefinition.AllowGoalEdits
	exportRes, err := session.ExportCommits(ctx, sb, session.ExportOptions{
		RepoDir:        "/workspace/repo",
		Base:           baseCommit,
		DestDir:        destDir,
		ExpectedAuthor: r.opts.GitAuthor,
		AllowGoalEdits: allowGoalEdits,
		GoalName:       hr.Spec.Goal,
	})
	if err != nil {
		return "", err
	}

	packFile, err := os.Open(exportRes.PackfilePath)
	if err != nil {
		return "", fmt.Errorf("opening packfile: %w", err)
	}
	defer func() {
		if closeErr := packFile.Close(); closeErr != nil {
			scoped.Log(ctx).V(2).Info("failed to close packfile", "error", closeErr)
		}
	}()

	var creds forge.PushCredentialer
	if c, ok := f.(forge.PushCredentialer); ok {
		creds = c
	}
	if pushErr := forge.PushPackfile(ctx, forge.PushPackfileOptions{
		RemoteURL:      obj.Spec.Repository,
		Branch:         branch,
		Tip:            plumbing.NewHash(exportRes.Tip),
		Base:           plumbing.NewHash(baseCommit),
		Packfile:       packFile,
		Credentials:    creds,
		ForceWithLease: true,
	}); pushErr != nil {
		if errors.Is(pushErr, forge.ErrBranchMoved) {
			return "", fmt.Errorf("pull request #%d branch %q moved concurrently on remote; fetch and rebase before retrying: %w", prNumber, branch, pushErr)
		}
		return "", fmt.Errorf("pushing branch %s: %w", branch, pushErr)
	}
	return exportRes.Tip, nil
}

func (r *Reconciler) getHeroRunForSession(ctx context.Context, obj *herorunv1alpha1.Session) (*herorunv1alpha1.HeroRun, error) {
	hrName := cmp.Or(obj.Spec.HeroRunName, fmt.Sprintf("run-%s", strings.ToLower(obj.Spec.RunID)))
	var hr herorunv1alpha1.HeroRun
	if err := r.opts.Client.Get(ctx, client.ObjectKey{Namespace: obj.Namespace, Name: hrName}, &hr); err != nil {
		return nil, fmt.Errorf("getting HeroRun %s: %w", hrName, err)
	}
	return &hr, nil
}

var validCommitSHA = regexp.MustCompile(`^[0-9a-f]{7,64}$`)

// resolveUpdateBaseCommit computes the merge-base against the remote tip of
// prBase known to the control plane, falling back to runBase when lookup or
// validation fails. It ignores mutable sandbox refs such as main,
// origin/<prBase>, and refs/replace/.
func resolveUpdateBaseCommit(ctx context.Context, sb tools.Sandbox, f forge.Forge, repoURL, prBase, runBase string) string {
	if prBase == "" {
		return runBase
	}
	refs, err := f.ListRefs(ctx, repoURL)
	if err != nil {
		scoped.Log(ctx).V(2).Info("listing remote refs failed; falling back to run base commit", "repo", repoURL, "error", err)
		return runBase
	}
	sha := refs["refs/heads/"+prBase]
	if sha == "" {
		return runBase
	}
	if !validCommitSHA.MatchString(sha) {
		scoped.Log(ctx).V(2).Info("ignoring invalid remote base commit SHA, falling back to run base commit", "base", prBase, "ref", sha)
		return runBase
	}
	res, err := session.NewGit(sb, "/workspace/repo").Run(ctx, "--no-replace-objects", "merge-base", sha, "HEAD")
	if err != nil {
		scoped.Log(ctx).V(2).Info("git merge-base against remote base failed; falling back to run base commit", "ref", sha, "error", err)
		return runBase
	}
	mb := strings.TrimSpace(res.Stdout)
	if !validCommitSHA.MatchString(mb) {
		scoped.Log(ctx).V(2).Info("ignoring invalid merge-base commit SHA from sandbox, falling back to run base commit", "ref", sha, "output", mb)
		return runBase
	}
	return mb
}

func (r *Reconciler) appendRunEvent(ctx context.Context, obj *herorunv1alpha1.Session, kind, message string, data any) {
	if r.opts.StateStore == nil || obj.Spec.RunID == "" || obj.Spec.Repository == "" {
		return
	}
	repoKey, err := state.ParseRepoURL(obj.Spec.Repository)
	if err != nil {
		scoped.Log(ctx).Error(err, "failed to parse repository for run event", "run", obj.Spec.RunID, "kind", kind)
		return
	}
	if err := r.opts.StateStore.AppendEvent(ctx, repoKey, obj.Spec.RunID, state.Event{
		Time:    r.opts.Clock().UTC(),
		Phase:   state.PhaseWorking,
		Kind:    kind,
		Message: message,
		Data:    data,
	}); err != nil {
		scoped.Log(ctx).Error(err, "failed to append run event", "run", obj.Spec.RunID, "kind", kind)
	}
}

func buildWaitFor(now time.Time, obj *herorunv1alpha1.Session, req ao.WaitRequest) (*herorunv1alpha1.SessionWaitFor, bool, error) {
	var wakeAt time.Time
	hasWake := false
	consider := func(t time.Time) {
		if !hasWake || t.Before(wakeAt) {
			wakeAt, hasWake = t, true
		}
	}
	if req.Timeout > 0 {
		consider(now.Add(req.Timeout))
	}
	if !req.Until.IsZero() {
		consider(req.Until.UTC())
	}
	if req.Cron != "" {
		next, err := ao.NextTime(req.Cron, now)
		if err != nil {
			return nil, false, fmt.Errorf("computing next cron time for %q: %w", req.Cron, err)
		}
		consider(next)
	}
	if !hasWake && len(req.PullRequests) == 0 {
		consider(now.Add(ao.DefaultWaitTimeout))
	}
	cappedByDeadline := false
	if obj.Spec.Deadline != nil {
		dl := obj.Spec.Deadline.Time.UTC()
		if !hasWake || dl.Before(wakeAt) {
			wakeAt, hasWake, cappedByDeadline = dl, true, true
		}
	}

	wf := &herorunv1alpha1.SessionWaitFor{
		Cron:          req.Cron,
		Messages:      true,
		ChildSessions: true,
	}
	if hasWake {
		t := metav1.NewTime(wakeAt)
		wf.WakeAt = &t
	}
	if len(req.PullRequests) > 0 {
		wf.PullRequests = make([]herorunv1alpha1.PullRequestWait, len(req.PullRequests))
		for i, num := range req.PullRequests {
			wf.PullRequests[i] = herorunv1alpha1.PullRequestWait{
				Repository: obj.Spec.Repository,
				Number:     num,
			}
		}
	}
	return wf, cappedByDeadline, nil
}

func (r *Reconciler) waitForEvent(ctx context.Context, obj *herorunv1alpha1.Session, sess *session.Session, req ao.WaitRequest) (string, error) {
	if obj.Spec.RunID == "" {
		return "", errors.New("cannot call wait: session belongs to no run")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	now := r.opts.Clock().UTC()
	if obj.Spec.Deadline != nil && !obj.Spec.Deadline.Time.After(now) {
		return "Wait ended: run deadline passed.", nil
	}
	wf, cappedByDeadline, err := buildWaitFor(now, obj, req)
	if err != nil {
		return "", err
	}
	if wf.WakeAt != nil && !wf.WakeAt.Time.After(now) {
		if cappedByDeadline {
			return "Wait ended: run deadline passed.", nil
		}
		return fmt.Sprintf("Wait ended: wakeup time %s already passed.", wf.WakeAt.UTC().Format(time.RFC3339)), nil
	}
	msg, ready, err := r.checkWaitEvents(ctx, obj, wf, seenStoppedChildren(sess.Messages()))
	if err != nil || ready {
		return msg, err
	}
	r.registerPRWaiters(obj, wf)
	r.populateObservedPullRequests(obj, wf)
	if err := r.updateStatus(ctx, obj, func(st *herorunv1alpha1.SessionStatus, _ metav1.Time) {
		st.Phase, st.WaitFor = herorunv1alpha1.SessionPhaseWaiting, wf.DeepCopy()
		st.WaitingUntil = wf.WakeAt.DeepCopy()
	}); err != nil {
		r.clearPRWaiters(client.ObjectKeyFromObject(obj))
		return "", fmt.Errorf("updating Session wait status: %w", err)
	}
	return "", session.ErrSessionWaiting
}

func (r *Reconciler) checkOrResumeWait(ctx context.Context, obj *herorunv1alpha1.Session) (bool, reconcile.Result, error) {
	msgs, _, err := r.opts.SessionStore.LoadSession(ctx, obj.Name)
	if err != nil && !errors.Is(err, session.ErrNotFound) {
		return false, reconcile.Result{}, fmt.Errorf("loading session transcript: %w", err)
	}
	wf := obj.Status.WaitFor
	r.registerPRWaiters(obj, wf)
	wakeMsg, ready, err := r.checkWaitEvents(ctx, obj, wf, seenStoppedChildren(msgs))
	if err != nil {
		return false, reconcile.Result{}, err
	}
	if !ready {
		now := r.opts.Clock().UTC()
		if wf.WakeAt != nil && !wf.WakeAt.Time.After(now) {
			wakeMsg = fmt.Sprintf("Timed out at %s with no new messages or stopped child sessions.", wf.WakeAt.UTC().Format(time.RFC3339))
			ready = true
		}
	}
	if !ready {
		if r.populateObservedPullRequests(obj, wf) {
			if err := r.updateStatus(ctx, obj, func(st *herorunv1alpha1.SessionStatus, _ metav1.Time) {
				if st.WaitFor != nil {
					st.WaitFor.PullRequests = append([]herorunv1alpha1.PullRequestWait(nil), wf.PullRequests...)
				}
			}); err != nil {
				return false, reconcile.Result{}, fmt.Errorf("updating observed pull request versions: %w", err)
			}
		}
		return false, r.waitRequeueResult(obj), nil
	}
	r.clearPRWaiters(client.ObjectKeyFromObject(obj))
	if callID := pendingWaitToolCallID(msgs); callID != "" {
		msg := llm.Message{Role: "tool", ToolCallID: callID, Content: &wakeMsg}
		if err := r.opts.SessionStore.AppendMessages(ctx, obj.Name, msg); err != nil {
			return false, reconcile.Result{}, fmt.Errorf("appending wait tool result: %w", err)
		}
	}
	return true, reconcile.Result{}, nil
}

func (r *Reconciler) registerPRWaiters(obj *herorunv1alpha1.Session, wf *herorunv1alpha1.SessionWaitFor) {
	if r.opts.PRPoller == nil {
		return
	}
	sessionKey := client.ObjectKeyFromObject(obj)
	r.prWaitMu.Lock()
	defer r.prWaitMu.Unlock()
	r.clearPRWaitersLocked(sessionKey)
	if wf == nil {
		return
	}
	for _, pr := range wf.PullRequests {
		repoURL := cmp.Or(pr.Repository, obj.Spec.Repository)
		if repoURL == "" || pr.Number <= 0 {
			continue
		}
		k := prWatchKey{repoURL: repoURL, number: pr.Number}
		if r.prWaiters[k] == nil {
			r.prWaiters[k] = make(map[types.NamespacedName]struct{})
		}
		r.prWaiters[k][sessionKey] = struct{}{}
	}
}

func (r *Reconciler) clearPRWaiters(sessionKey types.NamespacedName) {
	r.prWaitMu.Lock()
	defer r.prWaitMu.Unlock()
	r.clearPRWaitersLocked(sessionKey)
}

func (r *Reconciler) clearPRWaitersLocked(sessionKey types.NamespacedName) {
	for k, waiters := range r.prWaiters {
		delete(waiters, sessionKey)
		if len(waiters) == 0 {
			delete(r.prWaiters, k)
		}
	}
}

func (r *Reconciler) onPRUpdate(repoURL string, number int, _ forge.PRSnapshot) {
	r.prWaitMu.Lock()
	keys := slices.Collect(maps.Keys(r.prWaiters[prWatchKey{repoURL: repoURL, number: number}]))
	r.prWaitMu.Unlock()
	slices.SortFunc(keys, func(a, b types.NamespacedName) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name))
	})
	for _, key := range keys {
		ev := event.GenericEvent{Object: &herorunv1alpha1.Session{ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace}}}
		select {
		case r.prEvents <- ev:
		default:
		}
	}
}

func (r *Reconciler) waitRequeueResult(obj *herorunv1alpha1.Session) reconcile.Result {
	var delay time.Duration
	if obj.Status.WaitFor != nil && obj.Status.WaitFor.WakeAt != nil {
		delay = max(obj.Status.WaitFor.WakeAt.Time.Sub(r.opts.Clock().UTC()), time.Millisecond)
	} else if obj.Spec.Deadline != nil {
		delay = max(obj.Spec.Deadline.Time.Sub(r.opts.Clock().UTC()), time.Millisecond)
	}
	if obj.Status.WaitFor != nil && len(obj.Status.WaitFor.PullRequests) > 0 && r.opts.PRPoller != nil {
		if delay == 0 || r.opts.PRPollInterval < delay {
			delay = r.opts.PRPollInterval
		}
	}
	if delay == 0 {
		return reconcile.Result{}
	}
	return reconcile.Result{RequeueAfter: delay}
}

func (r *Reconciler) checkWaitEvents(ctx context.Context, parent *herorunv1alpha1.Session, wf *herorunv1alpha1.SessionWaitFor, seen map[string]bool) (string, bool, error) {
	var pending []herorunv1alpha1.SessionMessage
	if wf == nil || wf.Messages {
		var err error
		pending, err = r.listPendingMessages(ctx, parent)
		if err != nil {
			return "", false, fmt.Errorf("checking pending messages: %w", err)
		}
	}
	var stopped []string
	if wf == nil || wf.ChildSessions {
		var list herorunv1alpha1.SessionList
		if err := r.opts.Client.List(ctx, &list, client.InNamespace(parent.Namespace)); err != nil {
			return "", false, fmt.Errorf("checking child sessions: %w", err)
		}
		for i := range list.Items {
			c := &list.Items[i]
			if c.Spec.RunID == parent.Spec.RunID && c.Spec.Parent == parent.Name && c.Status.Phase.IsTerminal() && !seen[c.Name] {
				stopped = append(stopped, c.Name)
			}
		}
	}
	var prUpdates []string
	if wf != nil && len(wf.PullRequests) > 0 && r.opts.PRPoller != nil {
		prUpdates = r.checkWatchedPullRequests(parent, wf.PullRequests)
	}
	if len(pending) == 0 && len(stopped) == 0 && len(prUpdates) == 0 {
		return "", false, nil
	}
	slices.Sort(stopped)
	var parts []string
	if len(pending) > 0 {
		parts = append(parts, "A message arrived.")
	}
	if len(stopped) == 1 {
		parts = append(parts, fmt.Sprintf("Child session %s stopped.", stopped[0]))
	} else if len(stopped) > 1 {
		parts = append(parts, fmt.Sprintf("Child sessions stopped: %s.", strings.Join(stopped, ", ")))
	}
	parts = append(parts, prUpdates...)
	return strings.Join(parts, " "), true, nil
}

func (r *Reconciler) populateObservedPullRequests(obj *herorunv1alpha1.Session, wf *herorunv1alpha1.SessionWaitFor) bool {
	if r.opts.PRPoller == nil || wf == nil {
		return false
	}
	changed := false
	for i := range wf.PullRequests {
		pr := &wf.PullRequests[i]
		repoURL := cmp.Or(pr.Repository, obj.Spec.Repository)
		if repoURL == "" || pr.Number <= 0 {
			continue
		}
		r.opts.PRPoller.Watch(repoURL, pr.Number)
		if pr.ObservedVersion == "" {
			if snap, ok := r.opts.PRPoller.Get(repoURL, pr.Number); ok && snap.Version != "" {
				pr.ObservedVersion = snap.Version
				changed = true
			}
		}
	}
	return changed
}

func (r *Reconciler) checkWatchedPullRequests(parent *herorunv1alpha1.Session, watched []herorunv1alpha1.PullRequestWait) []string {
	if r.opts.PRPoller == nil {
		return nil
	}
	var repoOrder []string
	byRepo := make(map[string]map[int]string)
	for _, pr := range watched {
		repoURL := cmp.Or(pr.Repository, parent.Spec.Repository)
		if repoURL == "" || pr.Number <= 0 {
			continue
		}
		if byRepo[repoURL] == nil {
			byRepo[repoURL] = make(map[int]string)
			repoOrder = append(repoOrder, repoURL)
		}
		r.opts.PRPoller.Watch(repoURL, pr.Number)
		snap, ok := r.opts.PRPoller.Get(repoURL, pr.Number)
		if !ok {
			continue
		}
		st := strings.ToLower(strings.TrimSpace(snap.PullRequest.State))
		if snap.PullRequest.Merged {
			st = "merged"
		}
		switch {
		case pr.ObservedVersion != "":
			if snap.Version == pr.ObservedVersion {
				continue
			}
			if st != "" && st != "open" {
				byRepo[repoURL][pr.Number] = fmt.Sprintf("Pull request #%d is now %s.", pr.Number, st)
			} else {
				byRepo[repoURL][pr.Number] = fmt.Sprintf("Pull request #%d was updated.", pr.Number)
			}
		case st != "" && st != "open":
			byRepo[repoURL][pr.Number] = fmt.Sprintf("Pull request #%d is now %s.", pr.Number, st)
		}
	}
	var updates []string
	for _, repoURL := range repoOrder {
		msgs := byRepo[repoURL]
		for _, num := range slices.Sorted(maps.Keys(msgs)) {
			updates = append(updates, msgs[num])
		}
	}
	return updates
}

func pendingWaitToolCallID(msgs []llm.Message) string {
	lastAssistantIdx := -1
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == "assistant" {
			lastAssistantIdx = i
			break
		}
		if msgs[i].Role == "user" {
			break
		}
	}
	if lastAssistantIdx < 0 {
		return ""
	}
	existing := make(map[string]bool)
	for j := lastAssistantIdx + 1; j < len(msgs); j++ {
		if msgs[j].Role == "tool" && msgs[j].ToolCallID != "" {
			existing[msgs[j].ToolCallID] = true
		}
	}
	for _, tc := range msgs[lastAssistantIdx].ToolCalls {
		if tc.Function.Name == "wait" && tc.ID != "" && !existing[tc.ID] {
			return tc.ID
		}
	}
	return ""
}

func seenStoppedChildren(msgs []llm.Message) map[string]bool {
	waitIDs := make(map[string]bool)
	for _, m := range msgs {
		if m.Role == "assistant" {
			for _, tc := range m.ToolCalls {
				if tc.Function.Name == "wait" {
					waitIDs[tc.ID] = true
				}
			}
		}
	}
	seen := make(map[string]bool)
	for _, m := range msgs {
		if m.Role != "tool" || !waitIDs[m.ToolCallID] || m.Content == nil {
			continue
		}
		text := *m.Content
		if _, rest, ok := strings.Cut(text, "Child session "); ok {
			if name, _, ok := strings.Cut(rest, " stopped."); ok && name != "" {
				seen[name] = true
			}
		}
		if _, rest, ok := strings.Cut(text, "Child sessions stopped: "); ok {
			if list, _, ok := strings.Cut(rest, "."); ok {
				for name := range strings.SplitSeq(list, ",") {
					if name = strings.TrimSpace(name); name != "" {
						seen[name] = true
					}
				}
			}
		}
	}
	return seen
}

func (r *Reconciler) handleTerminal(ctx context.Context, obj *herorunv1alpha1.Session) error {
	key := client.ObjectKeyFromObject(obj)
	r.clearPRWaiters(key)
	r.clearLLMRetry(key)
	r.releaseRunBudgetIfRoot(obj)
	return r.cancelChildren(ctx, obj)
}

func (r *Reconciler) nextLLMRetryDelay(key types.NamespacedName, obj *herorunv1alpha1.Session, err error) (int, time.Duration, bool) {
	now := r.opts.Clock().UTC()
	if obj.Spec.Deadline != nil && !now.Before(obj.Spec.Deadline.Time) {
		r.clearLLMRetry(key)
		return 0, 0, false
	}

	r.llmRetriesMu.Lock()
	st := r.llmRetries[key]
	if st.attempts == 0 {
		st.firstFailure = now
	}
	if now.Sub(st.firstFailure) >= llmRetryWindow {
		delete(r.llmRetries, key)
		r.llmRetriesMu.Unlock()
		return 0, 0, false
	}
	st.attempts++
	r.llmRetries[key] = st
	r.llmRetriesMu.Unlock()

	delay := llmRetryInitialDelay
	for i := 1; i < st.attempts && delay < llmRetryMaxDelay; i++ {
		delay = min(delay*2, llmRetryMaxDelay)
	}
	if retryAfter := llm.RetryAfter(err); retryAfter > delay {
		delay = retryAfter
	}
	if windowRem := llmRetryWindow - now.Sub(st.firstFailure); delay > windowRem {
		delay = windowRem
	}
	if obj.Spec.Deadline != nil {
		if deadlineRem := obj.Spec.Deadline.Time.Sub(now); deadlineRem < delay {
			delay = deadlineRem
		}
	}
	return st.attempts, max(delay, time.Millisecond), true
}

func (r *Reconciler) clearLLMRetry(key types.NamespacedName) {
	r.llmRetriesMu.Lock()
	delete(r.llmRetries, key)
	r.llmRetriesMu.Unlock()
}

func (r *Reconciler) markCanceled(ctx context.Context, obj *herorunv1alpha1.Session) error {
	if err := r.updateStatus(ctx, obj, func(st *herorunv1alpha1.SessionStatus, now metav1.Time) {
		st.Phase, st.Outcome, st.Error = herorunv1alpha1.SessionPhaseCanceled, herorunv1alpha1.SessionOutcomeCanceled, "parent session terminated"
		st.WaitingUntil, st.WaitFor, st.FinishedAt = nil, nil, &now
	}); err != nil {
		return err
	}
	r.clearPRWaiters(client.ObjectKeyFromObject(obj))
	return nil
}

func (r *Reconciler) cancelChildren(ctx context.Context, parent *herorunv1alpha1.Session) error {
	var list herorunv1alpha1.SessionList
	if err := r.opts.Client.List(ctx, &list, client.InNamespace(parent.Namespace)); err != nil {
		return fmt.Errorf("listing child sessions: %w", err)
	}
	descendants := map[string]bool{parent.Name: true}
	for changed := true; changed; {
		changed = false
		for i := range list.Items {
			c := &list.Items[i]
			if !descendants[c.Name] && (descendants[c.Spec.Parent] || slices.ContainsFunc(c.Spec.Ancestors, func(a string) bool { return descendants[a] })) {
				descendants[c.Name], changed = true, true
			}
		}
	}
	var firstErr error
	for i := range list.Items {
		child := list.Items[i]
		if child.Name == parent.Name || !descendants[child.Name] || child.Status.Phase.IsTerminal() {
			continue
		}
		if err := r.markCanceled(ctx, &child); err != nil && !k8serrors.IsNotFound(err) {
			firstErr = cmp.Or(firstErr, err)
			continue
		}
		r.cancelActive(types.NamespacedName{Namespace: child.Namespace, Name: child.Name})
	}
	return firstErr
}

func (r *Reconciler) trackActive(key types.NamespacedName, cancel context.CancelFunc) func() {
	h := &cancel
	r.handlesMu.Lock()
	r.active[key] = h
	r.handlesMu.Unlock()
	return func() {
		r.handlesMu.Lock()
		if r.active[key] == h {
			delete(r.active, key)
		}
		r.handlesMu.Unlock()
	}
}

func (r *Reconciler) cancelActive(key types.NamespacedName) {
	r.handlesMu.Lock()
	h := r.active[key]
	r.handlesMu.Unlock()
	if h != nil {
		(*h)()
	}
}

func (r *Reconciler) newSessionMessageName(targetName string) (string, error) {
	var suffix [2]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return "", fmt.Errorf("generating session message name: %w", err)
	}
	ts := max(r.opts.Clock().UTC().UnixNano(), 0)
	seq := r.msgSeq.Add(1)
	return fmt.Sprintf("%s-msg-%016x-%06x-%s", targetName, ts, seq, hex.EncodeToString(suffix[:])), nil
}

func (r *Reconciler) attachSandbox(ctx context.Context, obj *herorunv1alpha1.Session, harness *session.Harness, sess *session.Session) error {
	if obj.Spec.RunID != "" && r.opts.SandboxOwnerFor != nil {
		owner, err := r.opts.SandboxOwnerFor(ctx, obj)
		if err != nil {
			return err
		}
		if owner != nil {
			sess.SetSandboxOwner(owner)
			return nil
		}
	}
	if obj.Spec.WorkspaceClaimName != "" {
		sess.SetCreateSandboxOptions(session.CreateSandboxOptions{
			Name:               cmp.Or(obj.Spec.SandboxName, obj.Name),
			WorkspaceClaimName: obj.Spec.WorkspaceClaimName,
		})
	}
	if obj.Spec.SandboxName != "" {
		if sb := harness.GetOrAttachSandbox(obj.Spec.SandboxName); sb != nil {
			sess.SetActiveSandbox(sb)
		}
	}
	return nil
}

func (r *Reconciler) turnBudgetFor(ctx context.Context, obj *herorunv1alpha1.Session, sess *session.Session, maxTurns int) (*session.TurnBudget, error) {
	if obj.Spec.RunID == "" {
		return seedTurnBudget(maxTurns, countTurns(sess.Messages())), nil
	}

	r.runBudgetsMu.Lock()
	existing := r.runBudgets[obj.Spec.RunID]
	r.runBudgetsMu.Unlock()
	if existing != nil || maxTurns <= 0 {
		return existing, nil
	}

	used, err := r.countRunTurns(ctx, obj.Spec.RunID, sess)
	if err != nil {
		return nil, err
	}
	budget := seedTurnBudget(maxTurns, used)

	r.runBudgetsMu.Lock()
	defer r.runBudgetsMu.Unlock()
	if existing := r.runBudgets[obj.Spec.RunID]; existing != nil {
		return existing, nil
	}
	r.runBudgets[obj.Spec.RunID] = budget
	return budget, nil
}

func seedTurnBudget(maxTurns, used int) *session.TurnBudget {
	if maxTurns <= 0 {
		return nil
	}
	budget := session.NewTurnBudget(maxTurns)
	for range used {
		budget.Take()
	}
	return budget
}

func (r *Reconciler) countRunTurns(ctx context.Context, runID string, current *session.Session) (int, error) {
	summaries, err := session.ListRunSessions(ctx, r.opts.SessionStore, runID)
	if err != nil {
		return 0, err
	}
	total := countTurns(current.Messages())
	for _, sum := range summaries {
		if sum.Name == current.Name {
			continue
		}
		msgs, _, err := r.opts.SessionStore.LoadSession(ctx, sum.Name)
		if err != nil && !errors.Is(err, session.ErrNotFound) {
			return 0, err
		}
		total += countTurns(msgs)
	}
	return total, nil
}

func (r *Reconciler) releaseRunBudgetIfRoot(obj *herorunv1alpha1.Session) {
	if obj.Spec.RunID == "" || obj.Spec.Depth() != 0 {
		return
	}
	r.runBudgetsMu.Lock()
	delete(r.runBudgets, obj.Spec.RunID)
	r.runBudgetsMu.Unlock()
}

func (r *Reconciler) deadlinePassed(obj *herorunv1alpha1.Session) bool {
	return obj.Spec.Deadline != nil && !r.opts.Clock().UTC().Before(obj.Spec.Deadline.Time)
}

func normalizeRepoMetadata(ctx context.Context, repo string) string {
	if repo == "" {
		return ""
	}
	key, err := state.ParseRepoURL(repo)
	if err != nil {
		scoped.Log(ctx).V(1).Info("failed to normalize session repository metadata", "repository", repo, "error", err)
		return repo
	}
	return key.String()
}

func isCanceled(err error) bool {
	if errors.Is(err, context.Canceled) {
		return true
	}
	var se interface{ GRPCStatus() *status.Status }
	return errors.As(err, &se) && se.GRPCStatus().Code() == codes.Canceled
}

func (r *Reconciler) recordMetrics(st *herorunv1alpha1.SessionStatus, sess *session.Session, model string) {
	msgs := sess.Messages()
	st.Turns, st.MessageCount = countTurns(msgs), len(msgs)
	usage := sess.TokenUsage()
	if usage.LastPromptTokens > 0 {
		st.LastPromptTokens = usage.LastPromptTokens
	}
	if usage.TotalPromptTokens > 0 {
		st.TotalPromptTokens = usage.TotalPromptTokens
	}
	if usage.TotalCompletionTokens > 0 {
		st.TotalCompletionTokens = usage.TotalCompletionTokens
	}
	if r.opts.EstimateCost != nil {
		st.CostUSD = r.opts.EstimateCost(model, msgs)
	}
}

func (r *Reconciler) updateStatus(ctx context.Context, obj *herorunv1alpha1.Session, mutate func(*herorunv1alpha1.SessionStatus, metav1.Time)) error {
	key := client.ObjectKeyFromObject(obj)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := r.opts.Client.Get(ctx, key, obj); err != nil {
			return err
		}
		if obj.Status.Phase.IsTerminal() {
			return nil
		}
		now := metav1.NewTime(r.opts.Clock().UTC())
		mutate(&obj.Status, now)
		obj.Status.ObservedAt = &now
		return r.opts.Client.Status().Update(ctx, obj)
	})
}

func applyOutcome(st *herorunv1alpha1.SessionStatus, turnErr error, prRequest *ao.OpenPullRequestRequest, finishSummary string, deadlineExceeded bool) {
	switch {
	case errors.Is(turnErr, session.ErrPullRequestRequested):
		st.Phase, st.Outcome = herorunv1alpha1.SessionPhaseSucceeded, herorunv1alpha1.SessionOutcomePullRequest
		if prRequest != nil {
			st.PRTitle, st.PRBody = prRequest.Title, prRequest.Body
		}
	case errors.Is(turnErr, session.ErrSessionFinished):
		st.Phase, st.Outcome = herorunv1alpha1.SessionPhaseSucceeded, herorunv1alpha1.SessionOutcomeFinished
		st.Summary = finishSummary
	case turnErr == nil:
		st.Phase, st.Outcome = herorunv1alpha1.SessionPhaseSucceeded, herorunv1alpha1.SessionOutcomeCompleted
	case errors.Is(turnErr, session.ErrMaxTurns):
		st.Phase, st.Outcome = herorunv1alpha1.SessionPhaseSucceeded, herorunv1alpha1.SessionOutcomeMaxTurns
	case deadlineExceeded:
		st.Phase, st.Outcome, st.Error = herorunv1alpha1.SessionPhaseFailed, herorunv1alpha1.SessionOutcomeDeadlineExceeded, "deadline exceeded"
	default:
		st.Phase, st.Outcome, st.Error = herorunv1alpha1.SessionPhaseFailed, herorunv1alpha1.SessionOutcomeFailed, turnErr.Error()
	}
}

func countTurns(msgs []llm.Message) int {
	n := 0
	for _, m := range msgs {
		if m.Role == "assistant" {
			n++
		}
	}
	return n
}

type turnEvents func(context.Context)

func (turnEvents) AssistantMessage(context.Context, string)                    {}
func (turnEvents) ApproveToolCall(context.Context, llm.ToolCall) (bool, error) { return true, nil }
func (turnEvents) ToolCallStarted(context.Context, llm.ToolCall)               {}
func (turnEvents) ToolCallFinished(context.Context, llm.ToolCall, error)       {}
func (f turnEvents) MessageAppended(ctx context.Context, msg llm.Message) {
	if msg.Role == "assistant" {
		f(ctx)
	}
}
