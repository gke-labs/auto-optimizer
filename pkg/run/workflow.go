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
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/go-git/go-git/v5/plumbing"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	herorunv1alpha1 "github.com/gke-labs/auto-optimizer/api/herorun/v1alpha1"
	"github.com/gke-labs/auto-optimizer/pkg/forge"
	aoreconcile "github.com/gke-labs/auto-optimizer/pkg/reconcile"
	"github.com/gke-labs/auto-optimizer/pkg/scoped"
	"github.com/gke-labs/auto-optimizer/pkg/session"
	"github.com/gke-labs/auto-optimizer/pkg/state"
	"github.com/gke-labs/auto-optimizer/pkg/toolsets/ao"
)

// workflowResult instructs the caller how and when to invoke Run again.
type workflowResult struct {
	// done reports that the workflow has reached a terminal phase and should not be called again.
	done bool
	// wait reports that the workflow is waiting on external changes (such as an owned Session)
	// and should not immediately re-notify the orchestrator.
	wait bool
	// requeueAfter tells the caller to invoke Run again after a duration; zero means invoke again immediately unless wait is true.
	requeueAfter time.Duration
}

// runWorkflow drives a run through its reconciliation loop.
type runWorkflow struct {
	orch *Orchestrator
	repo *state.Repo
	run  *state.Run
	hr   *herorunv1alpha1.HeroRun
	end  *runEnd
}

// newRunWorkflow creates a runWorkflow for the given orchestrator, repo, run, and HeroRun.
func newRunWorkflow(orch *Orchestrator, repo *state.Repo, run *state.Run, hr *herorunv1alpha1.HeroRun) *runWorkflow {
	return &runWorkflow{
		orch: orch,
		repo: repo,
		run:  run,
		hr:   hr,
	}
}

// Run executes one unit of work for the run, advancing its state in memory,
// and returns a workflowResult instructing the caller how and when to invoke Run again.
func (w *runWorkflow) Run(ctx context.Context) (workflowResult, error) {
	switch w.run.Phase {
	case state.PhasePending:
		return w.runPending(ctx)
	case state.PhasePreparing:
		return w.runPreparing(ctx)
	case state.PhaseWorking:
		return w.runWorking(ctx)
	case state.PhaseSelecting:
		return w.runSelecting(ctx)
	case state.PhaseOpeningPR:
		return w.runOpeningPR(ctx)
	default:
		return workflowResult{}, fmt.Errorf("unsupported workflow phase: %s", w.run.Phase)
	}
}

// runPending executes the Pending phase: assigns a sandbox name, sets the ready deadline,
// ensures the workspace claim exists (if configured), creates the Sandbox (or reuses it
// if already created by this run), and advances the phase to Preparing.
func (w *runWorkflow) runPending(ctx context.Context) (workflowResult, error) {
	log := scoped.Log(ctx)
	now := w.orch.clock().UTC()

	// 1. Determine sandbox name
	sandboxName := w.run.SandboxName
	if sandboxName == "" {
		sandboxName = sandboxNameForRun(w.run.ID)
	}

	// 2. Set ready deadline
	readyDeadline := now.Add(w.orch.readyTimeout)
	w.run.ReadyDeadline = &readyDeadline

	log.Info("preparing run: creating sandbox", "repo", w.repo.URL, "run", w.run.ID, "sandbox", sandboxName)

	// 3. Build sandbox options (including HeroRun owner reference) and workspace claim if configured
	sbOpts := w.buildCreateSandboxOptions()

	if w.orch.workspaceStorageClass != "" {
		goalName := w.run.GoalName
		if goalName == "" && w.hr != nil {
			goalName = w.hr.Spec.Goal
		}
		claimName := workspaceClaimForGoal(w.repo.Key(), goalName)
		if err := w.ensureWorkspaceClaim(ctx, claimName, goalName); err != nil {
			return w.failRun(now, fmt.Sprintf("creating workspace claim: %v", err)), nil
		}
		w.run.WorkspaceClaimName = claimName
		sbOpts.WorkspaceClaimName = claimName
	}

	// 4. Create sandbox with a label naming the run, annotation naming the repository, owner reference, and shutdown time.
	// On AlreadyExists, read the existing Sandbox and reuse it if its owner is this HeroRun.
	if _, err := w.orch.harness.CreateSandboxWithOptions(ctx, sbOpts); err != nil {
		reused := false
		if k8serrors.IsAlreadyExists(err) {
			existing, getErr := w.orch.harness.SandboxClient().AgentsClient().AgentsV1beta1().Sandboxes(w.orch.namespace()).Get(ctx, sandboxName, metav1.GetOptions{})
			if getErr != nil {
				return workflowResult{}, fmt.Errorf("getting existing sandbox %s: %w", sandboxName, getErr)
			}
			for _, ref := range existing.OwnerReferences {
				if ref.Kind == "HeroRun" && ref.UID == w.hr.UID {
					reused = true
					w.orch.harness.GetOrAttachSandbox(sandboxName)
					break
				}
			}
		}
		if !reused {
			return w.failRun(now, fmt.Sprintf("creating sandbox: %v", err)), nil
		}
	}

	// 5. Record sandbox ownership and advance phase to Preparing
	w.run.SandboxName = sandboxName
	w.run.SetPhase(state.PhasePreparing, now)

	requeueAfter := min(readySafetyRequeueInterval, w.orch.readyTimeout)
	if requeueAfter <= 0 {
		requeueAfter = time.Millisecond
	}
	return workflowResult{requeueAfter: requeueAfter}, nil
}

func (w *runWorkflow) isEternal() bool {
	return w.run != nil && w.run.Goal != nil && w.run.Goal.Eternal
}

func (w *runWorkflow) effectiveDeadline() *time.Time {
	if w.isEternal() {
		return nil
	}
	return w.run.Deadline
}

// buildCreateSandboxOptions builds the session.CreateSandboxOptions for the run,
// including labels, annotations, HeroRun owner reference, shutdown time, and workspace claim.
func (w *runWorkflow) buildCreateSandboxOptions() session.CreateSandboxOptions {
	sandboxName := w.run.SandboxName
	if sandboxName == "" {
		sandboxName = sandboxNameForRun(w.run.ID)
	}

	ownerRefs := heroRunOwnerReferences(w.hr)
	labels := map[string]string{
		LabelRun: w.run.ID,
	}
	annotations := map[string]string{
		AnnotationRepo: w.repo.Key().String(),
	}
	var sbShutdown time.Time
	if w.isEternal() {
		sbShutdown = w.orch.clock().UTC().Add(EternalSandboxLifetime + SandboxShutdownGrace)
	} else if w.run.Deadline != nil {
		sbShutdown = w.run.Deadline.Add(SandboxShutdownGrace)
	}

	return session.CreateSandboxOptions{
		Name:               sandboxName,
		Labels:             labels,
		Annotations:        annotations,
		OwnerReferences:    ownerRefs,
		ShutdownTime:       sbShutdown,
		WorkspaceClaimName: w.run.WorkspaceClaimName,
		PortalIntercept:    w.orch.portalBinder != nil,
		ExtendLifecycle:    false,
	}
}

const (
	workspaceClaimPrefix  = "goal-"
	workspaceClaimHashLen = 10
	dns1123LabelMaxLen    = 63
)

// workspaceClaimForGoal derives a deterministic, DNS-1123-safe PVC name for a
// (repoKey, goalName) pair using a sanitized slug plus a short SHA-256 suffix
// so distinct repos/goals never collide and names stay <= 63 chars.
func workspaceClaimForGoal(repoKey state.RepoKey, goalName string) string {
	sum := sha256.Sum256([]byte(repoKey.Host + "\x00" + repoKey.Owner + "\x00" + repoKey.Name + "\x00" + goalName))
	hash := hex.EncodeToString(sum[:])[:workspaceClaimHashLen]

	slug := sanitizeDNS1123Slug(repoKey.Name + "-" + goalName)
	maxSlugLen := dns1123LabelMaxLen - len(workspaceClaimPrefix) - 1 - len(hash)
	if len(slug) > maxSlugLen {
		slug = strings.TrimRight(slug[:maxSlugLen], "-")
	}
	if slug == "" {
		return workspaceClaimPrefix + hash
	}
	return workspaceClaimPrefix + slug + "-" + hash
}

func sanitizeDNS1123Slug(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastDash := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'A' && c <= 'Z':
			b.WriteByte(c - 'A' + 'a')
			lastDash = false
		case (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'):
			b.WriteByte(c)
			lastDash = false
		default:
			if !lastDash && b.Len() > 0 {
				b.WriteByte('-')
				lastDash = true
			}
		}
	}
	return strings.TrimRight(b.String(), "-")
}

func sanitizeLabelValue(s string) string {
	isAlnum := func(c byte) bool {
		return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
	}
	var b strings.Builder
	b.Grow(len(s))
	lastDash := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if isAlnum(c) || c == '-' || c == '_' || c == '.' {
			b.WriteByte(c)
			lastDash = (c == '-')
		} else if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	out := b.String()
	start := 0
	for start < len(out) && !isAlnum(out[start]) {
		start++
	}
	out = out[start:]
	if len(out) > dns1123LabelMaxLen {
		out = out[:dns1123LabelMaxLen]
	}
	end := len(out)
	for end > 0 && !isAlnum(out[end-1]) {
		end--
	}
	return out[:end]
}

// ensureWorkspaceClaim creates a PersistentVolumeClaim for the goal's workspace
// if it does not already exist. The PVC intentionally has no HeroRun OwnerReference
// so workspace state outside /workspace/repo persists across runs of the same goal.
func (w *runWorkflow) ensureWorkspaceClaim(ctx context.Context, name, goalName string) error {
	storageQty, err := resource.ParseQuantity(w.orch.workspaceSize)
	if err != nil {
		return fmt.Errorf("parsing workspace size %q: %w", w.orch.workspaceSize, err)
	}

	repoKey := w.repo.Key()
	claim := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: w.orch.namespace(),
			Labels: map[string]string{
				LabelRepo: sanitizeLabelValue(repoKey.String()),
				LabelGoal: sanitizeLabelValue(goalName),
			},
			Annotations: map[string]string{
				AnnotationRepo: repoKey.String(),
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{
				corev1.ReadWriteOncePod,
			},
			StorageClassName: &w.orch.workspaceStorageClass,
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: storageQty,
				},
			},
		},
	}

	if err := w.orch.kubeClient.Create(ctx, claim); err != nil && !k8serrors.IsAlreadyExists(err) {
		return fmt.Errorf("creating workspace claim %s: %w", name, err)
	}
	return nil
}

// runPreparing checks whether the run's Sandbox is ready, prepares it when ready
// (binding portal egress policy, ensuring the repository clone, and configuring
// git identity), and advances the run to Working. When the Sandbox is not ready
// yet or portal binding lags before the ready deadline, runPreparing returns a
// requeue duration without polling.
func (w *runWorkflow) runPreparing(ctx context.Context) (workflowResult, error) {
	log := scoped.Log(ctx)
	now := w.orch.clock().UTC()

	sbObj, err := w.orch.harness.SandboxClient().GetSandboxResource(ctx, w.orch.namespace(), w.run.SandboxName)
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return w.failRun(now, fmt.Sprintf("sandbox %s was deleted before becoming ready", w.run.SandboxName)), nil
		}
		return workflowResult{}, fmt.Errorf("getting sandbox %s: %w", w.run.SandboxName, err)
	}

	if failMsg, failed := session.IsSandboxFailed(sbObj); failed {
		return w.failRun(now, fmt.Sprintf("sandbox %s failed: %s", w.run.SandboxName, failMsg)), nil
	}

	sb := w.orch.harness.GetOrAttachSandbox(w.run.SandboxName)
	if pullErr := sb.CheckPodImagePullStatus(ctx); pullErr != nil {
		return w.failRun(now, fmt.Sprintf("sandbox %s pod image pull failed: %v", w.run.SandboxName, pullErr)), nil
	}

	ready := false
	for _, cond := range sbObj.Status.Conditions {
		if cond.Type == string(sandboxv1beta1.SandboxConditionReady) && cond.Status == metav1.ConditionTrue {
			ready = true
			break
		}
	}

	if !ready {
		if w.run.ReadyDeadline != nil && !now.Before(*w.run.ReadyDeadline) {
			return w.failRun(now, "sandbox not ready before deadline"), nil
		}
		return workflowResult{
			requeueAfter: requeueUntilDeadline(readySafetyRequeueInterval, now, w.run.ReadyDeadline),
		}, nil
	}

	if err := w.orch.store.AppendEvent(ctx, w.repo.Key(), w.run.ID, state.Event{
		Time:    w.orch.clock().UTC(),
		Phase:   w.run.Phase,
		Kind:    "sandbox_ready",
		Message: fmt.Sprintf("Sandbox %s is ready", w.run.SandboxName),
		Data:    map[string]any{"sandbox": w.run.SandboxName},
	}); err != nil {
		log.Error(err, "failed to append sandbox_ready event", "run", w.run.ID)
	}

	podIP := ""
	if len(sbObj.Status.PodIPs) > 0 {
		podIP = sbObj.Status.PodIPs[0]
	}
	sb.SetPodInfo(sbObj.Name, podIP)

	if err := w.orch.prepareSandbox(ctx, w.repo, w.run, sb); err != nil {
		failTime := w.orch.clock().UTC()
		var pErr *portalBindError
		if errors.As(err, &pErr) {
			log.Error(pErr.err, "failed to bind portal egress policy", "run", w.run.ID, "sandbox", w.run.SandboxName)
			if w.run.ReadyDeadline != nil && !now.Before(*w.run.ReadyDeadline) {
				return w.failRunWithKind(failTime, "portal_bind_failed", pErr.err.Error()), nil
			}
			return workflowResult{
				requeueAfter: requeueUntilDeadline(portalBindRetryInterval, now, w.run.ReadyDeadline),
			}, nil
		}

		log.Error(err, "sandbox preparation failed", "run", w.run.ID, "sandbox", w.run.SandboxName)
		return w.failRun(failTime, err.Error()), nil
	}

	workTime := w.orch.clock().UTC()
	w.run.SetPhase(state.PhaseWorking, workTime)
	w.run.ReadyDeadline = nil
	log.Info("run successfully prepared and entered Working phase", "run", w.run.ID, "sandbox", w.run.SandboxName)
	return workflowResult{}, nil
}

const rotationMessageText = "This session has reached its rotation interval. " +
	"Save durable lessons to /workspace/MEMORY.md and current state to /workspace/PLAN.md, " +
	"then call the finish tool so a fresh session can start."

func rotationMessageName(sessionName string) string {
	return fmt.Sprintf("%s-rotate", sessionName)
}

func contextMilestoneMessageName(sessionName string, milestone int) string {
	return fmt.Sprintf("%s-context-%d", sessionName, milestone)
}

// runWorking ensures the run's root Session resource exists, waits via Owns(&Session{})
// while it is active, enforces the run deadline and eternal session rotation, and maps
// terminal Session outcomes onto the next HeroRun phase.
func (w *runWorkflow) runWorking(ctx context.Context) (workflowResult, error) {
	if ctx.Err() != nil {
		return workflowResult{}, nil
	}

	now := w.orch.clock().UTC()
	ns := w.orch.namespace()
	if w.hr != nil && w.hr.Namespace != "" {
		ns = w.hr.Namespace
	}
	sessionID := topLevelSessionID(w.run.ID, w.run.SessionID)
	deadline := w.effectiveDeadline()

	var sess herorunv1alpha1.Session
	err := w.orch.kubeClient.Get(ctx, client.ObjectKey{Namespace: ns, Name: sessionID}, &sess)
	if err == nil {
		if sess.Spec.RunID != "" && sess.Spec.RunID != w.run.ID {
			return w.failRun(now, fmt.Sprintf("session %s belongs to run %s, not %s", sessionID, sess.Spec.RunID, w.run.ID)), nil
		}
		if w.run.SessionID == "" {
			w.run.SessionID = sessionID
		}
		if sess.Status.Phase.IsTerminal() {
			if (sess.Status.Phase == herorunv1alpha1.SessionPhaseCanceled || sess.Status.Outcome == herorunv1alpha1.SessionOutcomeCanceled) &&
				(deadline == nil || now.Before(*deadline)) {
				expired, err := w.isRotationExpired(ctx, now, &sess)
				if err != nil {
					return workflowResult{}, err
				}
				if expired {
					return w.noImprovement(now, "session_rotated", "session rotated after grace period", nil), nil
				}
			}
			return w.handleSessionOutcome(ctx, now, &sess), nil
		}
		if deadline != nil && !now.Before(*deadline) {
			if err := w.cancelSession(ctx, &sess, "run deadline exceeded"); err != nil {
				return workflowResult{}, fmt.Errorf("canceling session %s: %w", sessionID, err)
			}
			if w.hasPublishedChanges() {
				return w.succeedPublished(now, "deadline_exceeded", ""), nil
			}
			return w.failDeadlineExceeded(now), nil
		}
		if w.isEternal() && isActiveSession(&sess) {
			doneRes, cancelAt, err := w.reconcileEternalRotation(ctx, now, &sess)
			if err != nil {
				return workflowResult{}, err
			}
			if doneRes != nil {
				return *doneRes, nil
			}
			return w.workingWaitResult(now, &sess, cancelAt), nil
		}
		return w.workingWaitResult(now, &sess, nil), nil
	}
	if !k8serrors.IsNotFound(err) {
		return workflowResult{}, fmt.Errorf("getting session %s: %w", sessionID, err)
	}

	if deadline != nil && !now.Before(*deadline) {
		return w.failDeadlineExceeded(now), nil
	}
	if w.run.SandboxName == "" {
		return w.failRun(now, "sandbox name is empty for working run"), nil
	}

	var basePrompt string
	if w.orch.harness != nil {
		basePrompt = w.orch.harness.RunOptions().SystemPrompt
	}
	hrName := sandboxNameForRun(w.run.ID)
	if w.hr != nil && w.hr.Name != "" {
		hrName = w.hr.Name
	}
	maxTurns := w.orch.maxTurns
	if w.isEternal() {
		maxTurns = herorunv1alpha1.UnlimitedMaxTurns
	}
	root := &herorunv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:            sessionID,
			Namespace:       ns,
			Labels:          map[string]string{LabelRun: w.run.ID},
			OwnerReferences: heroRunOwnerReferences(w.hr),
		},
		Spec: herorunv1alpha1.SessionSpec{
			RunID:              w.run.ID,
			HeroRunName:        hrName,
			Repository:         w.repo.URL,
			Branch:             w.run.BranchName(),
			SystemPrompt:       buildSystemPrompt(basePrompt, w.repo, w.run, w.goalBody(ctx)),
			InitialPrompt:      "Please work on the goal.",
			SandboxName:        w.run.SandboxName,
			WorkspaceClaimName: w.run.WorkspaceClaimName,
			MaxTurns:           maxTurns,
			MaxDepth:           w.orch.maxSessionDepth,
			Deadline:           toMetaTime(deadline),
			AllowPullRequest:   true,
		},
	}
	if err := w.orch.kubeClient.Create(ctx, root); err != nil {
		if k8serrors.IsAlreadyExists(err) {
			return workflowResult{}, nil
		}
		return workflowResult{}, fmt.Errorf("creating session %s: %w", sessionID, err)
	}

	w.run.SessionID = sessionID
	w.appendEvent(ctx, now, state.PhaseWorking, "session_started", fmt.Sprintf("Started session %s", sessionID), map[string]any{"session_id": sessionID})
	return w.workingWaitResult(now, nil, nil), nil
}

func (w *runWorkflow) handleSessionOutcome(ctx context.Context, now time.Time, sess *herorunv1alpha1.Session) workflowResult {
	deadline := w.effectiveDeadline()
	switch sess.Status.Outcome {
	case herorunv1alpha1.SessionOutcomePullRequest:
		w.run.PRTitle, w.run.PRBody = sess.Status.PRTitle, sess.Status.PRBody
		w.run.SetPhase(state.PhaseSelecting, now)
		w.appendEvent(ctx, now, state.PhaseSelecting, "pull_request_requested", "Pull request requested by agent", nil)
		w.orch.releaseSandbox(w.run.SandboxName)
		return workflowResult{}
	case herorunv1alpha1.SessionOutcomeFinished:
		w.run.Summary = sess.Status.Summary
		if w.hasPublishedChanges() {
			return w.succeedPublished(now, "finished", sess.Status.Summary)
		}
		return w.noImprovement(now, "finished", sess.Status.Summary, nil)
	case herorunv1alpha1.SessionOutcomeCompleted, herorunv1alpha1.SessionOutcomeMaxTurns:
		if w.hasPublishedChanges() {
			return w.succeedPublished(now, "succeeded", "")
		}
		return w.noImprovement(now, "no_improvement", "session ended without a pull request", nil)
	case herorunv1alpha1.SessionOutcomeDeadlineExceeded:
		if w.hasPublishedChanges() {
			return w.succeedPublished(now, "deadline_exceeded", "")
		}
		return w.failDeadlineExceeded(now)
	case herorunv1alpha1.SessionOutcomeCanceled:
		if deadline != nil && !now.Before(*deadline) {
			if w.hasPublishedChanges() {
				return w.succeedPublished(now, "deadline_exceeded", "")
			}
			return w.failDeadlineExceeded(now)
		}
		if sess.Status.Error != "" {
			return w.failRun(now, fmt.Sprintf("session canceled: %s", sess.Status.Error))
		}
		return w.failRun(now, "session canceled")
	default:
		if sess.Status.Phase == herorunv1alpha1.SessionPhaseCanceled && deadline != nil && !now.Before(*deadline) {
			if w.hasPublishedChanges() {
				return w.succeedPublished(now, "deadline_exceeded", "")
			}
			return w.failDeadlineExceeded(now)
		}
		if sess.Status.Error != "" {
			return w.failRun(now, fmt.Sprintf("session error: %s", sess.Status.Error))
		}
		if sess.Status.Outcome == herorunv1alpha1.SessionOutcomeFailed || sess.Status.Outcome == "" {
			return w.failRun(now, "session failed")
		}
		return w.failRun(now, fmt.Sprintf("session ended with unexpected outcome %q", sess.Status.Outcome))
	}
}

func isActiveSession(sess *herorunv1alpha1.Session) bool {
	return sess != nil && (sess.Status.Phase == herorunv1alpha1.SessionPhaseRunning || sess.Status.Phase == herorunv1alpha1.SessionPhaseWaiting)
}

func contextMilestone(tokens, limit int64) int {
	if limit <= 0 || tokens <= 0 || tokens >= limit {
		return 0
	}
	if pct := tokens * 100 / limit; pct >= 75 {
		return 75
	} else if pct >= 50 {
		return 50
	}
	return 0
}

func (w *runWorkflow) cancelForRotation(ctx context.Context, now time.Time, sess *herorunv1alpha1.Session) (*workflowResult, error) {
	if err := w.cancelSession(ctx, sess, "session rotation grace period exceeded"); err != nil {
		return nil, fmt.Errorf("canceling session %s: %w", sess.Name, err)
	}
	res := w.noImprovement(now, "session_rotated", "session rotated after grace period", nil)
	return &res, nil
}

func (w *runWorkflow) reconcileEternalRotation(ctx context.Context, now time.Time, sess *herorunv1alpha1.Session) (*workflowResult, *time.Time, error) {
	wallRotateAt, wallCancelAt, hasWall := w.rotationTimes(sess)
	wallDue := hasWall && !now.Before(wallRotateAt)
	if wallDue && !now.Before(wallCancelAt) {
		res, err := w.cancelForRotation(ctx, now, sess)
		return res, nil, err
	}

	limit, tokens := w.orch.sessionRotationTokens, sess.Status.LastPromptTokens
	tokenDue := limit > 0 && tokens >= limit

	if wallDue || tokenDue {
		text, eventMsg := rotationMessageText, fmt.Sprintf("Requested rotation for session %s", sess.Name)
		eventData := map[string]any{"session_id": sess.Name, "reason": "interval"}
		if tokenDue && !wallDue {
			text = fmt.Sprintf(
				"This session has reached its context rotation ceiling with %d of %d prompt tokens. "+
					"Save durable lessons to /workspace/MEMORY.md and current state to /workspace/PLAN.md, "+
					"then call the finish tool so a fresh session can start.",
				tokens, limit,
			)
			eventMsg = fmt.Sprintf("Requested rotation for session %s at %d/%d prompt tokens", sess.Name, tokens, limit)
			eventData = map[string]any{"session_id": sess.Name, "reason": "context_size", "prompt_tokens": tokens, "rotation_tokens": limit}
		}
		requestedAt, err := w.ensureRotationMessage(ctx, now, sess, text, eventMsg, eventData)
		if err != nil {
			return nil, nil, err
		}
		cancelAt := wallCancelAt
		if tokenDue {
			if tokenCancelAt := requestedAt.Add(RotationGrace); !wallDue || tokenCancelAt.Before(cancelAt) {
				cancelAt = tokenCancelAt
			}
		}
		if !now.Before(cancelAt) {
			res, err := w.cancelForRotation(ctx, now, sess)
			return res, nil, err
		}
		return nil, &cancelAt, nil
	}

	return nil, nil, w.ensureContextMilestoneMessage(ctx, now, sess, tokens, limit)
}

func (w *runWorkflow) rotationTimes(sess *herorunv1alpha1.Session) (rotateAt, cancelAt time.Time, ok bool) {
	if !w.isEternal() || w.orch.sessionRotation <= 0 || !isActiveSession(sess) || sess.Status.StartedAt == nil {
		return time.Time{}, time.Time{}, false
	}
	rotateAt = sess.Status.StartedAt.Time.Add(w.orch.sessionRotation)
	cancelAt = rotateAt.Add(RotationGrace)
	return rotateAt, cancelAt, true
}

func (w *runWorkflow) isRotationExpired(ctx context.Context, now time.Time, sess *herorunv1alpha1.Session) (bool, error) {
	if !w.isEternal() || sess == nil {
		return false, nil
	}
	if w.orch.sessionRotation > 0 && sess.Status.StartedAt != nil && !now.Before(sess.Status.StartedAt.Time.Add(w.orch.sessionRotation+RotationGrace)) {
		return true, nil
	}
	if w.orch.sessionRotationTokens <= 0 {
		return false, nil
	}
	var msg herorunv1alpha1.SessionMessage
	name := rotationMessageName(sess.Name)
	if err := w.orch.kubeClient.Get(ctx, client.ObjectKey{Namespace: cmp.Or(sess.Namespace, w.orch.namespace()), Name: name}, &msg); err != nil {
		if k8serrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("getting rotation message %s: %w", name, err)
	}
	return !msg.CreationTimestamp.IsZero() && !now.Before(msg.CreationTimestamp.Time.Add(RotationGrace)), nil
}

func (w *runWorkflow) ensureContextMilestoneMessage(ctx context.Context, now time.Time, sess *herorunv1alpha1.Session, tokens, limit int64) error {
	milestone := contextMilestone(tokens, limit)
	if milestone == 0 {
		return nil
	}
	name := contextMilestoneMessageName(sess.Name, milestone)
	text := fmt.Sprintf(
		"This session has reached %d%% of its context rotation ceiling with %d of %d prompt tokens. "+
			"Delegate heavy work to child sessions to keep the root session context small. "+
			"When you reach a natural stopping point with no pull request waiting on review, "+
			"save durable lessons to /workspace/MEMORY.md, update /workspace/PLAN.md, "+
			"and call the finish tool so a fresh session can start.",
		milestone, tokens, limit,
	)
	if err := w.orch.createNamedSessionMessage(ctx, sess, name, w.run.ID, text); err != nil {
		if k8serrors.IsAlreadyExists(err) {
			return nil
		}
		return fmt.Errorf("creating context milestone message %s: %w", name, err)
	}
	w.appendEvent(ctx, now, state.PhaseWorking, "session_context_milestone",
		fmt.Sprintf("Session %s reached %d%% context size (%d/%d prompt tokens)", sess.Name, milestone, tokens, limit),
		map[string]any{"session_id": sess.Name, "message": name, "milestone": milestone, "prompt_tokens": tokens, "rotation_tokens": limit},
	)
	return nil
}

func (w *runWorkflow) ensureRotationMessage(ctx context.Context, now time.Time, sess *herorunv1alpha1.Session, text, eventMsg string, eventData map[string]any) (time.Time, error) {
	name := rotationMessageName(sess.Name)
	if err := w.orch.createNamedSessionMessage(ctx, sess, name, w.run.ID, text); err != nil {
		if !k8serrors.IsAlreadyExists(err) {
			return time.Time{}, fmt.Errorf("creating rotation message %s: %w", name, err)
		}
		var existing herorunv1alpha1.SessionMessage
		if getErr := w.orch.kubeClient.Get(ctx, client.ObjectKey{Namespace: cmp.Or(sess.Namespace, w.orch.namespace()), Name: name}, &existing); getErr != nil {
			return time.Time{}, fmt.Errorf("getting rotation message %s: %w", name, getErr)
		}
		if !existing.CreationTimestamp.IsZero() {
			return existing.CreationTimestamp.Time, nil
		}
		return now, nil
	}
	eventData["message"] = name
	w.appendEvent(ctx, now, state.PhaseWorking, "session_rotation_requested", eventMsg, eventData)
	return now, nil
}

func (w *runWorkflow) cancelSession(ctx context.Context, sess *herorunv1alpha1.Session, reason string) error {
	_, err := aoreconcile.UpdateStatus(ctx, w.orch.kubeClient, sess, func(current *herorunv1alpha1.Session) bool {
		if current.Status.Phase.IsTerminal() {
			return false
		}
		now := metav1.NewTime(w.orch.clock().UTC())
		current.Status.Phase, current.Status.Outcome = herorunv1alpha1.SessionPhaseCanceled, herorunv1alpha1.SessionOutcomeCanceled
		current.Status.Error, current.Status.WaitingUntil, current.Status.WaitFor = reason, nil, nil
		current.Status.FinishedAt, current.Status.ObservedAt = &now, &now
		return true
	})
	return client.IgnoreNotFound(err)
}

func (w *runWorkflow) failDeadlineExceeded(now time.Time) workflowResult {
	var data map[string]any
	if w.run.Deadline != nil {
		var elapsed time.Duration
		if start := runStartTime(w.run); !start.IsZero() && now.After(start) {
			elapsed = now.Sub(start)
		}
		data = map[string]any{"deadline": w.run.Deadline.Format(time.RFC3339), "elapsed": elapsed.String()}
	}
	res := w.failRunWithKind(now, "deadline_exceeded", "deadline exceeded")
	w.end = &runEnd{Phase: state.PhaseFailed, Kind: "deadline_exceeded", Message: "deadline exceeded", Data: data}
	return res
}

func (w *runWorkflow) workingWaitResult(now time.Time, sess *herorunv1alpha1.Session, cancelAt *time.Time) workflowResult {
	var requeueAfter time.Duration
	if deadline := w.effectiveDeadline(); deadline != nil {
		requeueAfter = deadline.Sub(now)
	} else if cancelAt != nil {
		requeueAfter = cancelAt.Sub(now)
	} else if rotateAt, wallCancelAt, ok := w.rotationTimes(sess); ok {
		if now.Before(rotateAt) {
			requeueAfter = rotateAt.Sub(now)
		} else {
			requeueAfter = wallCancelAt.Sub(now)
		}
	}
	return workflowResult{wait: true, requeueAfter: requeueAfter}
}

func (w *runWorkflow) goalBody(ctx context.Context) string {
	if w.run.Goal != nil {
		return w.run.Goal.Body
	}
	if w.run.GoalName != "" && w.orch.store != nil {
		if rec, err := w.orch.store.GetGoal(ctx, w.repo.Key(), w.run.GoalName); err == nil && rec != nil && rec.Goal != nil {
			return rec.Goal.Body
		}
	}
	return ""
}

// runSelecting executes the Selecting phase: runs the goal's verify command if configured,
// exports candidate commits as a packfile while enforcing refusal checks, pushes the branch
// to the forge, and advances the run to OpeningPR. Sandbox release is deferred to the caller
// after saving the state transition.
func (w *runWorkflow) runSelecting(ctx context.Context) (workflowResult, error) {
	if w.run.SandboxName == "" {
		return w.failRun(w.orch.clock().UTC(), "sandbox name is empty for selecting run"), nil
	}
	sb := w.orch.harness.GetOrAttachSandbox(w.run.SandboxName)

	if w.run.Goal != nil && w.run.Goal.Verify != "" {
		if res, stop := w.runVerify(ctx, sb); stop {
			return res, nil
		}
	}

	exportRes, cleanup, err := w.exportCommits(ctx, sb, state.PhaseSelecting)
	if err != nil {
		now := w.orch.clock().UTC()
		switch {
		case errors.Is(err, session.ErrNoChanges):
			return w.noImprovement(now, "no_changes", "no changes against base commit", nil), nil
		case errors.Is(err, session.ErrGoalsChanged):
			return w.noImprovement(now, "refused", "changes under .goals/", nil), nil
		case errors.Is(err, session.ErrUncommittedChanges), errors.Is(err, session.ErrAuthorMismatch):
			return w.failRun(now, err.Error()), nil
		default:
			return w.failRun(now, fmt.Sprintf("export commits: %v", err)), nil
		}
	}
	defer cleanup()

	_, pushTime, err := w.pushExportedCommits(ctx, exportRes, state.PhaseSelecting)
	if err != nil {
		now := w.orch.clock().UTC()
		if errors.Is(err, forge.ErrBranchMoved) {
			return w.failRunWithKind(now, "branch_moved", "remote branch is not at base commit"), nil
		}
		return w.failRunWithKind(now, "push_failed", err.Error()), nil
	}

	w.run.SetPhase(state.PhaseOpeningPR, pushTime)
	return workflowResult{}, nil
}

func (w *runWorkflow) exportCommits(ctx context.Context, sb *session.Sandbox, phase state.RunPhase) (*session.ExportResult, func(), error) {
	destDir, err := os.MkdirTemp("", "ao-export-*")
	if err != nil {
		return nil, nil, fmt.Errorf("creating temp dir for export: %w", err)
	}
	cleanup := func() {
		if rmErr := os.RemoveAll(destDir); rmErr != nil {
			scoped.Log(ctx).V(2).Info("failed to remove temp export dir", "dir", destDir, "error", rmErr)
		}
	}

	allowGoalEdits := w.run.Goal != nil && w.run.Goal.AllowGoalEdits
	goalName := w.run.GoalName
	if goalName == "" && w.run.Goal != nil {
		goalName = w.run.Goal.Name
	}

	exportRes, err := sb.ExportCommits(ctx, session.ExportOptions{
		RepoDir:        "/workspace/repo",
		Base:           w.run.BaseCommit,
		DestDir:        destDir,
		ExpectedAuthor: w.orch.gitAuthor,
		AllowGoalEdits: allowGoalEdits,
		GoalName:       goalName,
	})
	if err != nil {
		cleanup()
		return nil, nil, err
	}

	scoped.Log(ctx).V(2).Info("commits exported successfully", "run", w.run.ID, "tip", exportRes.Tip)
	w.appendEvent(ctx, w.orch.clock().UTC(), phase, "commits_exported", fmt.Sprintf("Exported commits with tip %s", exportRes.Tip), map[string]any{"tip": exportRes.Tip})
	return exportRes, cleanup, nil
}

func (w *runWorkflow) pushExportedCommits(ctx context.Context, exportRes *session.ExportResult, phase state.RunPhase) (forge.Forge, time.Time, error) {
	f, err := w.selectForge()
	if err != nil {
		return nil, time.Time{}, err
	}

	packFile, err := os.Open(exportRes.PackfilePath)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("opening packfile: %w", err)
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

	branchName := w.run.BranchName()
	if err := forge.PushPackfile(ctx, forge.PushPackfileOptions{
		RemoteURL:   w.repo.URL,
		Branch:      branchName,
		Tip:         plumbing.NewHash(exportRes.Tip),
		Base:        plumbing.NewHash(w.run.BaseCommit),
		Packfile:    packFile,
		Credentials: creds,
	}); err != nil {
		return nil, time.Time{}, fmt.Errorf("push packfile: %w", err)
	}

	w.run.Branch = branchName
	pushTime := w.orch.clock().UTC()
	w.appendEvent(ctx, pushTime, phase, "branch_pushed", fmt.Sprintf("Pushed branch %s with tip %s", branchName, exportRes.Tip), map[string]any{
		"branch": branchName,
		"tip":    exportRes.Tip,
	})
	return f, pushTime, nil
}

func (w *runWorkflow) execVerify(ctx context.Context, sb *session.Sandbox, phase state.RunPhase) (*session.VerifyResult, string, bool, error) {
	now := w.orch.clock().UTC()
	w.appendEvent(ctx, now, phase, "verify_started", fmt.Sprintf("Running verify command: %s", w.run.Goal.Verify), map[string]any{"command": w.run.Goal.Verify})

	logName, logFile, err := state.CreateUniqueRunLog(ctx, w.orch.store, w.repo.Key(), w.run.ID, "verify", now)
	var logOut io.Writer
	if err != nil {
		scoped.Log(ctx).Error(err, "failed to create verify output log", "run", w.run.ID)
	} else {
		logOut = logFile
	}

	verifyCtx, verifyCancel := context.WithTimeout(ctx, w.orch.verifyTimeout)
	res, err := sb.RunVerifyTo(verifyCtx, "/workspace/repo", w.run.Goal.Verify, 50, logOut)
	timedOut := errors.Is(err, context.DeadlineExceeded) || verifyCtx.Err() == context.DeadlineExceeded || status.Code(err) == codes.DeadlineExceeded
	verifyCancel()

	if closeErr := state.CloseRunLog(logFile); closeErr != nil {
		scoped.Log(ctx).Error(closeErr, "failed to close verify output log", "run", w.run.ID, "logFile", logName)
		logName = ""
	}
	return res, logName, timedOut, err
}

func (w *runWorkflow) runVerify(ctx context.Context, sb *session.Sandbox) (workflowResult, bool) {
	res, logName, timedOut, err := w.execVerify(ctx, sb, state.PhaseSelecting)
	if ctx.Err() != nil {
		return workflowResult{}, true
	}
	if err != nil {
		now := w.orch.clock().UTC()
		if timedOut {
			return w.verifyFailed(now, fmt.Sprintf("verify command timed out after %s", w.orch.verifyTimeout), session.VerifyEventData(res, false, logName)), true
		}
		return w.failRunWithKind(now, "verify_error", fmt.Sprintf("running verify command: %v", err)), true
	}
	if res.ExitCode != 0 {
		msg := fmt.Sprintf("verify command failed with exit code %d", res.ExitCode)
		return w.verifyFailed(w.orch.clock().UTC(), msg, session.VerifyEventData(res, true, logName)), true
	}

	w.appendEvent(ctx, w.orch.clock().UTC(), state.PhaseSelecting, "verify_passed", "Verify command passed", session.VerifyEventData(res, true, logName))
	return workflowResult{}, false
}

func (w *runWorkflow) appendEvent(ctx context.Context, at time.Time, phase state.RunPhase, kind, msg string, data any) {
	if err := w.orch.store.AppendEvent(ctx, w.repo.Key(), w.run.ID, state.Event{
		Time:    at,
		Phase:   phase,
		Kind:    kind,
		Message: msg,
		Data:    data,
	}); err != nil {
		scoped.Log(ctx).Error(err, "failed to append event", "kind", kind, "run", w.run.ID)
	}
}

func (w *runWorkflow) noImprovement(now time.Time, kind, msg string, data map[string]any) workflowResult {
	w.run.ReadyDeadline = nil
	w.run.SetPhase(state.PhaseNoImprovement, now)
	w.end = &runEnd{
		Phase:   state.PhaseNoImprovement,
		Kind:    kind,
		Message: msg,
		Data:    data,
	}
	return workflowResult{done: true}
}

func (w *runWorkflow) verifyFailed(now time.Time, msg string, data map[string]any) workflowResult {
	w.run.ReadyDeadline = nil
	w.run.SetPhase(state.PhaseVerifyFailed, now)
	w.end = &runEnd{
		Phase:   state.PhaseVerifyFailed,
		Kind:    "verify_failed",
		Message: msg,
		Data:    data,
	}
	return workflowResult{done: true}
}

// runOpeningPR checks for an existing open pull request on the run's branch,
// opens a new pull request when none exists, records the pull request URL,
// and transitions the run to Succeeded. When the forge does not support change
// requests, the run succeeds with a pull_request_not_opened outcome.
func (w *runWorkflow) runOpeningPR(ctx context.Context) (workflowResult, error) {
	if ctx.Err() != nil {
		return workflowResult{}, nil
	}

	f, err := w.selectForge()
	if err != nil {
		return w.failRunWithKind(w.orch.clock().UTC(), "pull_request_failed", err.Error()), nil
	}

	pr, reused, supported, err := w.openOrReusePR(ctx, f)
	if err != nil {
		if ctx.Err() != nil {
			return workflowResult{}, nil
		}
		return w.failRunWithKind(w.orch.clock().UTC(), "pull_request_failed", err.Error()), nil
	}
	if !supported {
		return w.succeedRun(w.orch.clock().UTC(), "pull_request_not_opened", "forge cannot open pull requests", nil), nil
	}

	w.run.PRURL = pr.URL
	kind := "pull_request_opened"
	if reused {
		kind = "pull_request_reused"
	}
	return w.succeedRun(w.orch.clock().UTC(), kind, pr.URL, map[string]any{"url": pr.URL}), nil
}

func (w *runWorkflow) selectForge() (forge.Forge, error) {
	if w.orch.forgeFor != nil {
		f, err := w.orch.forgeFor(w.repo.URL)
		if err != nil {
			return nil, fmt.Errorf("selecting forge for %s: %w", w.repo.URL, err)
		}
		if f != nil {
			return f, nil
		}
	}
	return nil, fmt.Errorf("no forge configured for repository %s", w.repo.URL)
}

func (w *runWorkflow) openOrReusePR(ctx context.Context, f forge.Forge) (*forge.PullRequest, bool, bool, error) {
	cr, ok := f.(forge.ChangeRequestCreator)
	if !ok {
		return nil, false, false, nil
	}

	branch := w.run.BranchName()
	if w.run.Branch == "" {
		w.run.Branch = branch
	}

	prs, err := cr.ListPullRequests(ctx, w.repo.URL, branch)
	if err != nil {
		return nil, false, true, fmt.Errorf("listing pull requests: %w", err)
	}
	for i := range prs {
		if prs[i].State == "open" && prs[i].Head == branch {
			return &prs[i], true, true, nil
		}
	}

	base := cmp.Or(w.repo.DefaultBranch, "main")
	title := cmp.Or(w.run.PRTitle, fmt.Sprintf("Optimize %s", w.run.GoalName))
	opened, err := cr.OpenPullRequest(ctx, w.repo.URL, branch, base, title, w.buildPRBody())
	if err != nil {
		return nil, false, true, err
	}
	return opened, false, true, nil
}

// openPullRequestInline runs the harness-enforced verify, commit export, branch
// push, and PR creation pipeline inline during a session tool call and persists
// the resulting branch and pull request metadata onto HeroRun status.
func (w *runWorkflow) openPullRequestInline(ctx context.Context, sb *session.Sandbox, req ao.OpenPullRequestRequest) (*ao.OpenPullRequestResult, error) {
	if sb == nil {
		return nil, errors.New("sandbox is not available for run")
	}
	phase := w.run.Phase

	if err := w.verifyInline(ctx, sb, phase); err != nil {
		return nil, err
	}

	exportRes, cleanup, err := w.exportCommits(ctx, sb, phase)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	f, _, err := w.pushExportedCommits(ctx, exportRes, phase)
	if err != nil {
		return nil, err
	}

	w.run.PRTitle = req.Title
	w.run.PRBody = req.Body
	result := &ao.OpenPullRequestResult{Branch: w.run.Branch}
	pr, reused, supported, err := w.openOrReusePR(ctx, f)
	if err != nil {
		return nil, err
	}
	if !supported {
		w.appendEvent(ctx, w.orch.clock().UTC(), phase, "pull_request_not_opened", "forge cannot open pull requests", nil)
	} else {
		w.run.PRURL = pr.URL
		result.Number = pr.Number
		result.URL = pr.URL
		result.Reused = reused
		kind := "pull_request_opened"
		if reused {
			kind = "pull_request_reused"
		}
		w.appendEvent(ctx, w.orch.clock().UTC(), phase, kind, pr.URL, map[string]any{"url": pr.URL})
	}

	if err := w.persistPublishedPR(ctx, reused); err != nil {
		return nil, err
	}
	return result, nil
}

func (w *runWorkflow) verifyInline(ctx context.Context, sb *session.Sandbox, phase state.RunPhase) error {
	if w.run.Goal == nil || w.run.Goal.Verify == "" {
		return nil
	}
	res, logName, timedOut, err := w.execVerify(ctx, sb, phase)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		if timedOut {
			msg := fmt.Sprintf("verify command timed out after %s", w.orch.verifyTimeout)
			w.appendEvent(ctx, w.orch.clock().UTC(), phase, "verify_failed", msg, session.VerifyEventData(res, false, logName))
			return formatVerifyError(msg, res)
		}
		return fmt.Errorf("running verify command: %w", err)
	}
	if res.ExitCode != 0 {
		msg := fmt.Sprintf("verify command failed with exit code %d", res.ExitCode)
		w.appendEvent(ctx, w.orch.clock().UTC(), phase, "verify_failed", msg, session.VerifyEventData(res, true, logName))
		return formatVerifyError(msg, res)
	}
	w.appendEvent(ctx, w.orch.clock().UTC(), phase, "verify_passed", "Verify command passed", session.VerifyEventData(res, true, logName))
	return nil
}

func (w *runWorkflow) persistPublishedPR(ctx context.Context, reused bool) error {
	var changed bool
	current, err := aoreconcile.UpdateStatusDetached(ctx, w.orch.kubeClient, w.hr, aoreconcile.DefaultDetachedTimeout, func(cur *herorunv1alpha1.HeroRun) bool {
		beforeBranch, beforeURL := cur.Status.Branch, cur.Status.PullRequestURL
		beforeTitle, beforeBody := cur.Status.PRTitle, cur.Status.PRBody
		cur.Status.Branch = w.run.Branch
		cur.Status.PullRequestURL = w.run.PRURL
		if !reused || cur.Status.PRTitle == "" {
			cur.Status.PRTitle = w.run.PRTitle
			cur.Status.PRBody = w.run.PRBody
		}
		changed = cur.Status.Branch != beforeBranch ||
			cur.Status.PullRequestURL != beforeURL ||
			cur.Status.PRTitle != beforeTitle ||
			cur.Status.PRBody != beforeBody
		return changed
	})
	if err != nil {
		return fmt.Errorf("persisting pull request on HeroRun %s: %w", w.hr.Name, err)
	}
	if !changed {
		return nil
	}
	exportCtx := context.WithoutCancel(ctx)
	if updated, convErr := HeroRunToRun(current); convErr != nil {
		scoped.Log(exportCtx).V(2).Info("converting HeroRun for run.json export failed", "run", w.run.ID, "error", convErr)
	} else if putErr := w.orch.store.PutRun(exportCtx, updated); putErr != nil {
		scoped.Log(exportCtx).V(2).Info("exporting run.json failed", "run", w.run.ID, "error", putErr)
	}
	return nil
}

func formatVerifyError(msg string, res *session.VerifyResult) error {
	if res != nil {
		if tail := strings.TrimSpace(res.Tail); tail != "" {
			return fmt.Errorf("%s:\n%s", msg, tail)
		}
	}
	return errors.New(msg)
}

func (w *runWorkflow) hasPublishedChanges() bool {
	return w.run.PRURL != "" || (w.run.Branch != "" && w.run.PRTitle != "")
}

func (w *runWorkflow) succeedPublished(now time.Time, kind, msg string) workflowResult {
	var data map[string]any
	if w.run.PRURL != "" {
		data = map[string]any{"url": w.run.PRURL}
		msg = cmp.Or(msg, w.run.PRURL)
	} else {
		msg = cmp.Or(msg, w.run.Branch)
	}
	return w.succeedRun(now, kind, msg, data)
}

func (w *runWorkflow) buildPRBody() string {
	var b strings.Builder
	b.WriteString(fmt.Sprintf("Goal: %s\n", w.run.GoalName))
	b.WriteString(fmt.Sprintf("Base commit: %s\n", shortCommit(w.run.BaseCommit)))
	b.WriteString(fmt.Sprintf("Branch: %s\n", w.run.Branch))
	b.WriteString(fmt.Sprintf("Run ID: %s\n", w.run.ID))
	if runURL := w.orch.RunPageURL(w.repo, w.run); runURL != "" {
		b.WriteString(fmt.Sprintf("Run page: [%s](%s)\n", runURL, runURL))
	}
	b.WriteString("\n## What the agent says\n\n")
	b.WriteString(w.run.PRBody)
	return b.String()
}

func shortCommit(sha string) string {
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

func (w *runWorkflow) succeedRun(now time.Time, kind, msg string, data map[string]any) workflowResult {
	w.run.ReadyDeadline = nil
	w.run.SetPhase(state.PhaseSucceeded, now)
	w.end = &runEnd{
		Phase:   state.PhaseSucceeded,
		Kind:    kind,
		Message: msg,
		Data:    data,
	}
	return workflowResult{done: true}
}

func (w *runWorkflow) failRun(now time.Time, errMsg string) workflowResult {
	return w.failRunWithKind(now, "failed", errMsg)
}

func (w *runWorkflow) failRunWithKind(now time.Time, kind, errMsg string) workflowResult {
	w.run.ReadyDeadline = nil
	w.run.SetPhase(state.PhaseFailed, now)
	w.run.Error = errMsg
	w.run.ErrorKind = kind
	return workflowResult{done: true}
}

func requeueUntilDeadline(interval time.Duration, now time.Time, deadline *time.Time) time.Duration {
	requeueAfter := interval
	if deadline != nil {
		if rem := deadline.Sub(now); rem < requeueAfter {
			requeueAfter = rem
		}
	}
	if requeueAfter <= 0 {
		return time.Millisecond
	}
	return requeueAfter
}
