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
// store and an optional sandbox. It also coordinates child sessions,
// inter-session messages, shared turn budgets, and pull request waits across a
// run.
package sessioncontroller

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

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
	cancelRequeueDelay    = time.Second
	prEventsBufferSize    = 256
)

// Options configures a [Reconciler] for Session custom resources.
type Options struct {
	// Client reads and updates Session and SessionMessage custom resources.
	// [NewReconciler] requires a non-nil Client.
	Client client.Client

	// SessionStore persists and loads session transcripts and metadata.
	// [NewReconciler] requires a non-nil SessionStore.
	SessionStore session.Store

	// StateStore verifies repository registration and records child session events for runs.
	// Leave StateStore nil to skip repository checks and event logging.
	StateStore state.Store

	// HarnessFactory constructs a session harness for the requested toolset name.
	// [NewReconciler] requires a non-nil HarnessFactory.
	HarnessFactory func(toolset string) (*session.Harness, error)

	// SandboxOwnerFor returns the shared sandbox owner for a session belonging to a run.
	// When SandboxOwnerFor is nil or returns nil, the reconciler uses the sandbox fields on the Session spec.
	SandboxOwnerFor func(ctx context.Context, obj *herorunv1alpha1.Session) (*session.SandboxOwner, error)

	// PRPoller polls the forge for pull request updates and wakes waiting sessions.
	// Leave PRPoller nil to skip watching pull requests for waiting sessions.
	PRPoller *forge.PRPoller

	// PRPollInterval sets the fallback requeue interval for sessions waiting on pull requests.
	// Non-positive values default to PRPoller.PollInterval or [forge.DefaultPRPollInterval].
	PRPollInterval time.Duration

	// DefaultToolset names the toolset to use when a Session spec leaves Toolset empty.
	DefaultToolset string

	// DefaultMaxTurns sets the turn limit when a Session spec leaves MaxTurns zero.
	// Zero defers to the harness default.
	// Negative values disable the turn limit.
	DefaultMaxTurns int

	// DefaultMaxDepth limits child session nesting when a Session spec leaves MaxDepth non-positive.
	// Non-positive values default to 3.
	DefaultMaxDepth int

	// MaxConcurrent sets the maximum number of concurrent reconciliations.
	// Non-positive values default to 4.
	MaxConcurrent int

	// Clock returns the current time for timestamps, deadlines, and wait schedules.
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

// Reconciler reconciles Session custom resources and drives each session's LLM loop.
// It manages lifecycle transitions, delivers inter-session messages, enforces
// shared run turn budgets, and cancels descendant sessions when a parent terminates.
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
}

type runState int

const (
	runTerminal runState = iota
	runCanceled
	runWaiting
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
	if opts.Clock == nil {
		opts.Clock = time.Now
	}
	r := &Reconciler{
		opts:       opts,
		runBudgets: make(map[string]*session.TurnBudget),
		active:     make(map[types.NamespacedName]*context.CancelFunc),
		prEvents:   make(chan event.GenericEvent, prEventsBufferSize),
		prWaiters:  make(map[prWatchKey]map[types.NamespacedName]struct{}),
	}
	if r.opts.PRPoller != nil {
		r.opts.PRPoller.Subscribe(r.onPRUpdate)
	}
	return r, nil
}

// SetupWithManager registers the reconciler and its resource watches with mgr.
// It watches Session resources, owned child Session terminal transitions, owned
// SessionMessage resources, and pull request update events from PRPoller.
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

// Reconcile advances a single Session resource through its lifecycle phases.
// It enforces deadlines, cancels children of terminated parents, and skips
// sessions for unregistered repositories.
// For active sessions, Reconcile checks wait conditions, runs the agent loop,
// and writes the resulting phase and metrics to the Session status.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var obj herorunv1alpha1.Session
	if err := r.opts.Client.Get(ctx, req.NamespacedName, &obj); err != nil {
		if k8serrors.IsNotFound(err) {
			r.clearPRWaiters(req.NamespacedName)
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

	applyTerminal, state := r.runSession(runCtx, &obj)
	if ctx.Err() != nil {
		return reconcile.Result{}, nil
	}
	switch state {
	case runWaiting:
		if obj.Status.Phase.IsTerminal() {
			return reconcile.Result{}, r.handleTerminal(ctx, &obj)
		}
		return r.waitRequeueResult(&obj), nil
	case runCanceled:
		var latest herorunv1alpha1.Session
		if err := r.opts.Client.Get(ctx, req.NamespacedName, &latest); err != nil {
			return reconcile.Result{}, client.IgnoreNotFound(err)
		}
		if latest.Status.Phase.IsTerminal() {
			return reconcile.Result{}, r.handleTerminal(ctx, &latest)
		}
		delay := cancelRequeueDelay
		if obj.Spec.Deadline != nil {
			if rem := obj.Spec.Deadline.Time.Sub(r.opts.Clock().UTC()); rem < delay {
				delay = max(rem, time.Millisecond)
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

func (r *Reconciler) runSession(ctx context.Context, obj *herorunv1alpha1.Session) (func(*herorunv1alpha1.SessionStatus), runState) {
	fail := func(err error) (func(*herorunv1alpha1.SessionStatus), runState) {
		deadlineExceeded := errors.Is(err, context.DeadlineExceeded) || r.deadlinePassed(obj)
		if !deadlineExceeded && isCanceled(err) {
			scoped.Log(ctx).V(1).Info("session interrupted by cancellation; will resume", "session", obj.Name, "error", err)
			return nil, runCanceled
		}
		return func(st *herorunv1alpha1.SessionStatus) { applyOutcome(st, err, nil, nil, deadlineExceeded) }, runTerminal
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

	finishTool := ao.NewFinishTool()
	extra := []tools.Tool{finishTool}
	var prTool *ao.OpenPullRequestTool
	if obj.Spec.AllowPullRequest {
		prTool = ao.NewOpenPullRequestTool(ao.OpenPullRequestExpectation{Repository: obj.Spec.Repository, Branch: obj.Spec.Branch})
		extra = append(extra, prTool)
	}
	if obj.Spec.RunID != "" {
		extra = append(extra,
			ao.NewStartSessionTool(func(toolCtx context.Context, task string) (string, error) {
				return r.startChildSession(toolCtx, obj, task)
			}),
			ao.NewListSessionsTool(func(toolCtx context.Context) ([]ao.SessionInfo, error) {
				return r.listRunSessions(toolCtx, obj)
			}),
			ao.NewSendMessageTool(func(toolCtx context.Context, recipient, message string) error {
				return r.sendMessage(toolCtx, obj, recipient, message)
			}),
			ao.NewWaitTool(func(toolCtx context.Context, req ao.WaitRequest) (string, error) {
				return r.waitForEvent(toolCtx, obj, sess, req)
			}),
		)
		harness = harness.WithMessageSource(func(msgCtx context.Context, s *session.Session) error {
			return r.deliverPendingMessages(msgCtx, obj, s)
		})
	}
	harness = harness.WithExtraTools(extra...)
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
		return nil, runWaiting
	}
	deadlineExceeded := err != nil && (errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(turnCtx.Err(), context.DeadlineExceeded) ||
		r.deadlinePassed(obj))
	if err != nil && !deadlineExceeded && isCanceled(err) {
		scoped.Log(ctx).V(1).Info("session turn interrupted by cancellation; will resume", "session", obj.Name, "error", err)
		return nil, runCanceled
	}
	return func(st *herorunv1alpha1.SessionStatus) {
		r.recordMetrics(st, sess, model)
		applyOutcome(st, err, prTool, finishTool, deadlineExceeded)
	}, runTerminal
}

func (r *Reconciler) deliverPendingMessages(ctx context.Context, obj *herorunv1alpha1.Session, sess *session.Session) error {
	pending, err := r.listPendingMessages(ctx, obj)
	if err != nil {
		return err
	}
	for i := range pending {
		text := formatSessionMessage(pending[i].Spec)
		if err := sess.AddMessages(ctx, llm.Message{Role: "user", Content: &text}); err != nil {
			return fmt.Errorf("adding pending message %s to session: %w", pending[i].Name, err)
		}
		if err := r.markMessageDelivered(ctx, &pending[i]); err != nil {
			return fmt.Errorf("marking session message %s delivered: %w", pending[i].Name, err)
		}
	}
	return nil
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
	key := client.ObjectKeyFromObject(msg)
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var current herorunv1alpha1.SessionMessage
		if err := r.opts.Client.Get(ctx, key, &current); err != nil {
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
		return r.opts.Client.Status().Update(ctx, &current)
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

func (r *Reconciler) listRunSessions(ctx context.Context, obj *herorunv1alpha1.Session) ([]ao.SessionInfo, error) {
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
		result[i] = ao.SessionInfo{Name: s.Name, Parent: s.Spec.Parent, State: st}
	}
	return result, nil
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
	r.clearPRWaiters(client.ObjectKeyFromObject(obj))
	r.releaseRunBudgetIfRoot(obj)
	return r.cancelChildren(ctx, obj)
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

func applyOutcome(st *herorunv1alpha1.SessionStatus, turnErr error, prTool *ao.OpenPullRequestTool, finishTool *ao.FinishTool, deadlineExceeded bool) {
	switch {
	case errors.Is(turnErr, session.ErrPullRequestRequested):
		st.Phase, st.Outcome = herorunv1alpha1.SessionPhaseSucceeded, herorunv1alpha1.SessionOutcomePullRequest
		if prTool != nil {
			st.PRTitle, st.PRBody = prTool.Title, prTool.Body
		}
	case errors.Is(turnErr, session.ErrSessionFinished):
		st.Phase, st.Outcome = herorunv1alpha1.SessionPhaseSucceeded, herorunv1alpha1.SessionOutcomeFinished
		if finishTool != nil {
			st.Summary = finishTool.Summary
		}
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
