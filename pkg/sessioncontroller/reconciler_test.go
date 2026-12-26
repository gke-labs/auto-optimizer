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

package sessioncontroller

import (
	"bytes"
	"context"
	"crypto/ed25519"
	cryptorand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	fakek8s "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/klog/v2"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	fakeagents "sigs.k8s.io/agent-sandbox/clients/k8s/clientset/versioned/fake"
	ctrl "sigs.k8s.io/controller-runtime"
	crcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	crconfig "sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/event"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	herorunv1alpha1 "github.com/gke-labs/auto-optimizer/api/herorun/v1alpha1"
	"github.com/gke-labs/auto-optimizer/pkg/forge"
	"github.com/gke-labs/auto-optimizer/pkg/llm"
	"github.com/gke-labs/auto-optimizer/pkg/session"
	"github.com/gke-labs/auto-optimizer/pkg/state"
	"github.com/gke-labs/auto-optimizer/pkg/tools"
	"github.com/gke-labs/auto-optimizer/pkg/toolsets/ao"
)

type fakeSandbox struct {
	mu       sync.Mutex
	commands [][]string
}

func (f *fakeSandbox) ExecCommand(_ context.Context, opts tools.ExecCommandOptions) (*tools.ExecCommandResult, error) {
	f.mu.Lock()
	f.commands = append(f.commands, slices.Clone(opts.Command))
	f.mu.Unlock()
	return &tools.ExecCommandResult{ExitCode: 0}, nil
}

type scriptedLLM struct {
	mu       sync.Mutex
	calls    int
	models   []string
	handlers []func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error)
}

func (s *scriptedLLM) CreateChatCompletion(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
	s.mu.Lock()
	idx := s.calls
	s.calls++
	s.models = append(s.models, req.Model)
	var h func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error)
	if idx < len(s.handlers) {
		h = s.handlers[idx]
	} else if len(s.handlers) > 0 {
		h = s.handlers[len(s.handlers)-1]
	}
	s.mu.Unlock()
	if h == nil {
		return nil, errors.New("unexpected LLM call")
	}
	return h(ctx, req)
}

func textReply(text string) func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
	return func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
		return &llm.ChatCompletionResponse{
			ID: "resp-text",
			Choices: []llm.Choice{{
				Message:      llm.Message{Role: "assistant", Content: &text},
				FinishReason: "stop",
			}},
		}, nil
	}
}

func toolCallReply(callID, name string, args map[string]any) func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
	raw, err := json.Marshal(args)
	if err != nil {
		panic(err)
	}
	return func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
		return &llm.ChatCompletionResponse{
			ID: "resp-tool",
			Choices: []llm.Choice{{
				Message: llm.Message{
					Role: "assistant",
					ToolCalls: []llm.ToolCall{{
						ID:   callID,
						Type: "function",
						Function: llm.FunctionCall{
							Name:      name,
							Arguments: string(raw),
						},
					}},
				},
				FinishReason: "tool_calls",
			}},
		}, nil
	}
}

type testEnv struct {
	client     client.Client
	store      session.Store
	reconciler *Reconciler
	sandbox    *fakeSandbox
	mu         sync.Mutex
	statuses   []herorunv1alpha1.SessionStatus
	now        time.Time
}

func newTestEnv(t *testing.T, llmClient llm.ChatClient, initObjs []client.Object, mutateOpts ...func(*Options)) *testEnv {
	t.Helper()

	scheme := apiruntime.NewScheme()
	if err := herorunv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	env := &testEnv{
		store:   session.NewFileStore(t.TempDir()),
		sandbox: &fakeSandbox{},
		now:     time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC),
	}

	env.client = fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&herorunv1alpha1.Session{}, &herorunv1alpha1.SessionMessage{}).
		WithObjects(initObjs...).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if err := c.SubResource(subResourceName).Update(ctx, obj, opts...); err != nil {
					return err
				}
				if s, ok := obj.(*herorunv1alpha1.Session); ok {
					env.mu.Lock()
					env.statuses = append(env.statuses, *s.Status.DeepCopy())
					env.mu.Unlock()
				}
				return nil
			},
		}).
		Build()

	opts := Options{
		Client:       env.client,
		SessionStore: env.store,
		HarnessFactory: func(_ string) (*session.Harness, error) {
			reg := tools.NewRegistry()
			reg.Add(&tools.RunCommand{})
			var runOpts session.RunOptions
			runOpts.InitDefaults()
			runOpts.ModelName = "default-model"
			runOpts.SystemPrompt = "default system prompt"
			h := session.NewHarness(llmClient, nil, reg, runOpts)
			h.SetSandboxOverride(env.sandbox)
			return h, nil
		},
		DefaultToolset: "basic",
		Clock:          func() time.Time { env.mu.Lock(); defer env.mu.Unlock(); return env.now },
		EstimateCost: func(_ string, msgs []llm.Message) float64 {
			return float64(countTurns(msgs)) * 0.25
		},
	}
	for _, fn := range mutateOpts {
		fn(&opts)
	}

	r, err := NewReconciler(opts)
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	env.reconciler = r
	return env
}

func (e *testEnv) recordedPhases() []herorunv1alpha1.SessionPhase {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]herorunv1alpha1.SessionPhase, len(e.statuses))
	for i, st := range e.statuses {
		out[i] = st.Phase
	}
	return out
}

func (e *testEnv) getSession(t *testing.T, name string) *herorunv1alpha1.Session {
	t.Helper()
	var got herorunv1alpha1.Session
	if err := e.client.Get(t.Context(), types.NamespacedName{Namespace: "ao-sandboxes", Name: name}, &got); err != nil {
		t.Fatalf("Get Session %s: %v", name, err)
	}
	return &got
}

func pendingSession(name string, spec herorunv1alpha1.SessionSpec) *herorunv1alpha1.Session {
	return &herorunv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "ao-sandboxes",
		},
		Spec: spec,
		Status: herorunv1alpha1.SessionStatus{
			Phase: herorunv1alpha1.SessionPhasePending,
		},
	}
}

func TestNewReconciler_Validation(t *testing.T) {
	scheme := apiruntime.NewScheme()
	_ = herorunv1alpha1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).Build()
	store := session.NewFileStore(t.TempDir())
	factory := func(string) (*session.Harness, error) { return nil, nil }

	cases := []struct {
		name string
		opts Options
	}{
		{name: "missing client", opts: Options{SessionStore: store, HarnessFactory: factory}},
		{name: "missing store", opts: Options{Client: c, HarnessFactory: factory}},
		{name: "missing factory", opts: Options{Client: c, SessionStore: store}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewReconciler(tc.opts); err == nil {
				t.Fatalf("NewReconciler(%s) succeeded, want error", tc.name)
			}
		})
	}
}

func TestReconcile_NotFound(t *testing.T) {
	env := newTestEnv(t, &scriptedLLM{}, nil)
	res, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
		NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "missing"},
	})
	if err != nil || res != (reconcile.Result{}) {
		t.Fatalf("Reconcile missing = (%+v, %v), want empty result and nil error", res, err)
	}
}

func TestReconcile_Completed(t *testing.T) {
	fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
		textReply("All done."),
	}}
	sessObj := pendingSession("sesscompleted", herorunv1alpha1.SessionSpec{
		RunID:         "20261124T120000Z-0001",
		Repository:    "https://github.com/gke-labs/test",
		Parent:        "rootsess",
		Ancestors:     []string{"rootsess"},
		Toolset:       "basic",
		Model:         "custom-model",
		SystemPrompt:  "Be concise.",
		InitialPrompt: "Inspect the repo.",
	})
	env := newTestEnv(t, fakeLLM, []client.Object{sessObj})

	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sesscompleted"}}
	res, err := env.reconciler.Reconcile(t.Context(), req)
	if err != nil || res != (reconcile.Result{}) {
		t.Fatalf("Reconcile = (%+v, %v), want empty result and nil error", res, err)
	}

	got := env.getSession(t, "sesscompleted")
	if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded {
		t.Errorf("Phase = %q, want %q", got.Status.Phase, herorunv1alpha1.SessionPhaseSucceeded)
	}
	if got.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted {
		t.Errorf("Outcome = %q, want %q", got.Status.Outcome, herorunv1alpha1.SessionOutcomeCompleted)
	}
	if got.Status.Turns != 1 {
		t.Errorf("Turns = %d, want 1", got.Status.Turns)
	}
	if got.Status.MessageCount != 3 {
		t.Errorf("MessageCount = %d, want 3 (system, user, assistant)", got.Status.MessageCount)
	}
	if got.Status.CostUSD != 0.25 {
		t.Errorf("CostUSD = %v, want 0.25", got.Status.CostUSD)
	}
	if got.Status.StartedAt == nil || got.Status.FinishedAt == nil || got.Status.ObservedAt == nil {
		t.Errorf("expected StartedAt, FinishedAt, ObservedAt to be set; got %+v", got.Status)
	}
	if len(fakeLLM.models) != 1 || fakeLLM.models[0] != "custom-model" {
		t.Errorf("LLM models = %v, want [custom-model]", fakeLLM.models)
	}

	phases := env.recordedPhases()
	if len(phases) < 2 || phases[0] != herorunv1alpha1.SessionPhaseRunning || phases[len(phases)-1] != herorunv1alpha1.SessionPhaseSucceeded {
		t.Errorf("recorded phases = %v, want transition from Running to Succeeded", phases)
	}

	msgs, meta, err := env.store.LoadSession(t.Context(), "sesscompleted")
	if err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	if len(msgs) != 3 {
		t.Errorf("persisted transcript len = %d, want 3", len(msgs))
	}
	if meta.RunID != "20261124T120000Z-0001" || meta.Parent != "rootsess" || !slices.Equal(meta.Ancestors, []string{"rootsess"}) {
		t.Errorf("persisted metadata = %+v, want RunID/Parent/Ancestors preserved", meta)
	}
	if meta.Repo != "github.com/gke-labs/test" {
		t.Errorf("persisted metadata Repo = %q, want %q", meta.Repo, "github.com/gke-labs/test")
	}

	// Reconciling a terminal Session again must be a no-op.
	if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if fakeLLM.calls != 1 {
		t.Errorf("LLM calls after terminal reconcile = %d, want 1", fakeLLM.calls)
	}
}

func TestReconcile_PullRequestRequested(t *testing.T) {
	fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
		toolCallReply("call-pr", "open_pull_request", map[string]any{
			"repository": "https://github.com/gke-labs/test",
			"branch":     "ao/perf/20261124-0001",
			"title":      "perf: optimize hot path",
			"body":       "Cuts allocations by 25%.",
		}),
	}}
	sessObj := pendingSession("sesspr", herorunv1alpha1.SessionSpec{
		Repository:       "https://github.com/gke-labs/test",
		Branch:           "ao/perf/20261124-0001",
		InitialPrompt:    "Optimize the hot path.",
		AllowPullRequest: true,
	})
	env := newTestEnv(t, fakeLLM, []client.Object{sessObj})

	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sesspr"}}
	if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	got := env.getSession(t, "sesspr")
	if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomePullRequest {
		t.Fatalf("got Phase=%q Outcome=%q, want Succeeded/PullRequest", got.Status.Phase, got.Status.Outcome)
	}
	if got.Status.PRTitle != "perf: optimize hot path" || got.Status.PRBody != "Cuts allocations by 25%." {
		t.Errorf("PR fields = (%q, %q), want title/body recorded", got.Status.PRTitle, got.Status.PRBody)
	}
	if got.Status.Turns != 1 || got.Status.MessageCount != 4 {
		t.Errorf("Turns=%d MessageCount=%d, want 1 and 4", got.Status.Turns, got.Status.MessageCount)
	}
	if phases := env.recordedPhases(); len(phases) < 2 || phases[0] != herorunv1alpha1.SessionPhaseRunning {
		t.Errorf("recorded phases = %v, want Running before terminal", phases)
	}
}

func TestReconcile_Finished(t *testing.T) {
	fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
		toolCallReply("call-fin", "finish", map[string]any{
			"summary": "No measurable improvement found.",
		}),
	}}
	sessObj := pendingSession("sessfinish", herorunv1alpha1.SessionSpec{
		InitialPrompt: "Try optimizing.",
	})
	env := newTestEnv(t, fakeLLM, []client.Object{sessObj})

	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessfinish"}}
	if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	got := env.getSession(t, "sessfinish")
	if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomeFinished {
		t.Fatalf("got Phase=%q Outcome=%q, want Succeeded/Finished", got.Status.Phase, got.Status.Outcome)
	}
	if got.Status.Summary != "No measurable improvement found." {
		t.Errorf("Summary = %q, want finish summary", got.Status.Summary)
	}
	if got.Status.Turns != 1 || got.Status.FinishedAt == nil {
		t.Errorf("Turns=%d FinishedAt=%v, want 1 and non-nil", got.Status.Turns, got.Status.FinishedAt)
	}
}

func TestReconcile_MaxTurns(t *testing.T) {
	fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
		toolCallReply("call-1", "run_command", map[string]any{"command": "echo 1"}),
		toolCallReply("call-2", "run_command", map[string]any{"command": "echo 2"}),
		toolCallReply("call-3", "run_command", map[string]any{"command": "echo 3"}),
	}}
	sessObj := pendingSession("sessmaxturns", herorunv1alpha1.SessionSpec{
		InitialPrompt: "Keep running commands.",
		MaxTurns:      2,
	})
	env := newTestEnv(t, fakeLLM, []client.Object{sessObj})

	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessmaxturns"}}
	if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	got := env.getSession(t, "sessmaxturns")
	if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomeMaxTurns {
		t.Fatalf("got Phase=%q Outcome=%q, want Succeeded/MaxTurns", got.Status.Phase, got.Status.Outcome)
	}
	if got.Status.Turns != 2 || fakeLLM.calls != 2 {
		t.Errorf("Turns=%d LLM calls=%d, want 2 and 2", got.Status.Turns, fakeLLM.calls)
	}
	if got.Status.CostUSD != 0.50 {
		t.Errorf("CostUSD = %v, want 0.50", got.Status.CostUSD)
	}

	// Verify intermediate Running progress updates were recorded.
	var sawRunningTurn1 bool
	for _, st := range env.statuses {
		if st.Phase == herorunv1alpha1.SessionPhaseRunning && st.Turns == 1 {
			sawRunningTurn1 = true
		}
	}
	if !sawRunningTurn1 {
		t.Errorf("expected intermediate Running status with Turns=1; statuses = %+v", env.statuses)
	}
}

func TestReconcile_MaxTurnsUnlimited(t *testing.T) {
	fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
		toolCallReply("call-1", "run_command", map[string]any{"command": "echo 1"}),
		toolCallReply("call-2", "run_command", map[string]any{"command": "echo 2"}),
		textReply("All done after three turns."),
	}}
	sessObj := pendingSession("sessunlimited", herorunv1alpha1.SessionSpec{
		InitialPrompt: "Keep running commands.",
		MaxTurns:      herorunv1alpha1.UnlimitedMaxTurns,
	})
	env := newTestEnv(t, fakeLLM, []client.Object{sessObj}, func(o *Options) {
		o.DefaultMaxTurns = 1
		baseFactory := o.HarnessFactory
		o.HarnessFactory = func(toolset string) (*session.Harness, error) {
			h, err := baseFactory(toolset)
			if err != nil {
				return nil, err
			}
			return h.WithMaxTurns(1), nil
		}
	})

	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessunlimited"}}
	if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	got := env.getSession(t, "sessunlimited")
	if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted {
		t.Fatalf("got Phase=%q Outcome=%q, want Succeeded/Completed", got.Status.Phase, got.Status.Outcome)
	}
	if got.Status.Turns != 3 || fakeLLM.calls != 3 {
		t.Errorf("Turns=%d LLM calls=%d, want 3 and 3", got.Status.Turns, fakeLLM.calls)
	}
}

func TestReconcile_DeadlineExceeded(t *testing.T) {
	t.Run("expired before start", func(t *testing.T) {
		fakeLLM := &scriptedLLM{}
		past := metav1.NewTime(time.Date(2026, 11, 24, 11, 59, 0, 0, time.UTC))
		sessObj := pendingSession("sessexpired", herorunv1alpha1.SessionSpec{
			InitialPrompt: "Do work.",
			Deadline:      &past,
		})
		env := newTestEnv(t, fakeLLM, []client.Object{sessObj})

		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessexpired"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		got := env.getSession(t, "sessexpired")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseFailed || got.Status.Outcome != herorunv1alpha1.SessionOutcomeDeadlineExceeded {
			t.Fatalf("got Phase=%q Outcome=%q, want Failed/DeadlineExceeded", got.Status.Phase, got.Status.Outcome)
		}
		if got.Status.Error != "deadline exceeded" || got.Status.FinishedAt == nil {
			t.Errorf("Error=%q FinishedAt=%v, want deadline exceeded and non-nil", got.Status.Error, got.Status.FinishedAt)
		}
		if fakeLLM.calls != 0 {
			t.Errorf("LLM calls = %d, want 0", fakeLLM.calls)
		}
	})

	t.Run("expires during turn", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, _ llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}}
		deadline := metav1.NewTime(time.Date(2026, 11, 24, 12, 0, 1, 0, time.UTC))
		sessObj := pendingSession("sesstimeout", herorunv1alpha1.SessionSpec{
			InitialPrompt: "Slow task.",
			Deadline:      &deadline,
		})
		env := newTestEnv(t, fakeLLM, []client.Object{sessObj}, func(o *Options) {
			o.Clock = func() time.Time { return deadline.Time.Add(-40 * time.Millisecond) }
		})

		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sesstimeout"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		got := env.getSession(t, "sesstimeout")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseFailed || got.Status.Outcome != herorunv1alpha1.SessionOutcomeDeadlineExceeded {
			t.Fatalf("got Phase=%q Outcome=%q, want Failed/DeadlineExceeded", got.Status.Phase, got.Status.Outcome)
		}
		if got.Status.StartedAt == nil || got.Status.FinishedAt == nil {
			t.Errorf("expected StartedAt and FinishedAt to be set; got %+v", got.Status)
		}
		if fakeLLM.calls != 1 {
			t.Errorf("LLM calls = %d, want 1", fakeLLM.calls)
		}
	})
}

func TestReconcile_Failure(t *testing.T) {
	t.Run("LLM error", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				return nil, errors.New("upstream 503")
			},
		}}
		sessObj := pendingSession("sessfailllm", herorunv1alpha1.SessionSpec{
			InitialPrompt: "Work.",
		})
		env := newTestEnv(t, fakeLLM, []client.Object{sessObj})

		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessfailllm"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		got := env.getSession(t, "sessfailllm")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseFailed || got.Status.Outcome != herorunv1alpha1.SessionOutcomeFailed {
			t.Fatalf("got Phase=%q Outcome=%q, want Failed/Failed", got.Status.Phase, got.Status.Outcome)
		}
		if !strings.Contains(got.Status.Error, "upstream 503") {
			t.Errorf("Error = %q, want substring %q", got.Status.Error, "upstream 503")
		}
		if got.Status.StartedAt == nil || got.Status.FinishedAt == nil {
			t.Errorf("expected StartedAt and FinishedAt set; got %+v", got.Status)
		}
	})

	t.Run("LLM request timeout before session deadline", func(t *testing.T) {
		reqErr := fmt.Errorf("llm: http request failed: %w", &url.Error{
			Op:  "Post",
			URL: "https://example.test/chat/completions",
			Err: context.DeadlineExceeded,
		})
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				return nil, reqErr
			},
		}}
		deadline := metav1.NewTime(time.Date(2026, 11, 24, 12, 30, 0, 0, time.UTC))
		sessObj := pendingSession("sessreqtimeout", herorunv1alpha1.SessionSpec{
			InitialPrompt: "Work.",
			Deadline:      &deadline,
		})
		env := newTestEnv(t, fakeLLM, []client.Object{sessObj})

		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessreqtimeout"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		got := env.getSession(t, "sessreqtimeout")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseFailed || got.Status.Outcome != herorunv1alpha1.SessionOutcomeFailed {
			t.Fatalf("got Phase=%q Outcome=%q, want Failed/Failed", got.Status.Phase, got.Status.Outcome)
		}
		if !strings.Contains(got.Status.Error, "llm: http request failed") || !strings.Contains(got.Status.Error, context.DeadlineExceeded.Error()) {
			t.Errorf("Error = %q, want underlying HTTP timeout message preserved", got.Status.Error)
		}
		if got.Status.StartedAt == nil || got.Status.FinishedAt == nil {
			t.Errorf("expected StartedAt and FinishedAt set; got %+v", got.Status)
		}
	})

	t.Run("harness factory error", func(t *testing.T) {
		sessObj := pendingSession("sessfailtoolset", herorunv1alpha1.SessionSpec{
			Toolset:       "unknown",
			InitialPrompt: "Work.",
		})
		env := newTestEnv(t, &scriptedLLM{}, []client.Object{sessObj}, func(o *Options) {
			o.HarnessFactory = func(toolset string) (*session.Harness, error) {
				return nil, fmt.Errorf("unknown toolset %q", toolset)
			}
		})

		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessfailtoolset"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		got := env.getSession(t, "sessfailtoolset")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseFailed || got.Status.Outcome != herorunv1alpha1.SessionOutcomeFailed {
			t.Fatalf("got Phase=%q Outcome=%q, want Failed/Failed", got.Status.Phase, got.Status.Outcome)
		}
		if !strings.Contains(got.Status.Error, "unknown toolset") {
			t.Errorf("Error = %q, want substring %q", got.Status.Error, "unknown toolset")
		}
	})
}

func TestReconcile_LLMRetry(t *testing.T) {
	retryableErr := func(code int, retryAfter time.Duration) func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
		return func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			return nil, &llm.RetryableError{
				StatusCode: code,
				RetryAfter: retryAfter,
				Err:        fmt.Errorf("llm: api error (status %d): overloaded", code),
			}
		}
	}

	t.Run("exponential backoff honors Retry-After resets on progress and recovers", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			retryableErr(503, 0),
			retryableErr(503, 0),
			retryableErr(503, 0),
			retryableErr(503, 0),
			retryableErr(503, 0),
			retryableErr(503, 0),
			retryableErr(429, 10*time.Minute),
			toolCallReply("call-1", "run_command", map[string]any{"command": "echo ok"}),
			retryableErr(503, 0),
			textReply("Recovered."),
		}}
		sessObj := pendingSession("sessretryok", herorunv1alpha1.SessionSpec{
			RunID:         "run-retry",
			InitialPrompt: "Work.",
			MaxTurns:      2,
		})
		env := newTestEnv(t, fakeLLM, []client.Object{sessObj})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessretryok"}}

		wantDelays := []time.Duration{
			15 * time.Second,
			30 * time.Second,
			1 * time.Minute,
			2 * time.Minute,
			4 * time.Minute,
			5 * time.Minute,
			10 * time.Minute,
			15 * time.Second, // reset after toolCallReply progressed turn 1
		}
		for i, want := range wantDelays {
			res, err := env.reconciler.Reconcile(t.Context(), req)
			if err != nil {
				t.Fatalf("attempt %d Reconcile: %v", i+1, err)
			}
			if res.RequeueAfter != want {
				t.Fatalf("attempt %d RequeueAfter = %v, want %v", i+1, res.RequeueAfter, want)
			}
			got := env.getSession(t, "sessretryok")
			if got.Status.Phase != herorunv1alpha1.SessionPhaseRunning || got.Status.FinishedAt != nil {
				t.Fatalf("attempt %d Phase=%q FinishedAt=%v, want non-terminal Running", i+1, got.Status.Phase, got.Status.FinishedAt)
			}
			env.mu.Lock()
			env.now = env.now.Add(res.RequeueAfter)
			env.mu.Unlock()
		}

		res, err := env.reconciler.Reconcile(t.Context(), req)
		if err != nil {
			t.Fatalf("final Reconcile: %v", err)
		}
		if res.RequeueAfter != 0 {
			t.Errorf("final RequeueAfter = %v, want 0", res.RequeueAfter)
		}
		got := env.getSession(t, "sessretryok")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted {
			t.Fatalf("got Phase=%q Outcome=%q, want Succeeded/Completed", got.Status.Phase, got.Status.Outcome)
		}
		if got.Status.Turns != 2 {
			t.Errorf("Turns = %d, want 2", got.Status.Turns)
		}
	})

	t.Run("non-retryable HTTP 400 fails immediately", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				return nil, errors.New("llm: api error (status 400): bad request")
			},
		}}
		sessObj := pendingSession("sessretry400", herorunv1alpha1.SessionSpec{InitialPrompt: "Work."})
		env := newTestEnv(t, fakeLLM, []client.Object{sessObj})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessretry400"}}

		res, err := env.reconciler.Reconcile(t.Context(), req)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if res.RequeueAfter != 0 {
			t.Errorf("RequeueAfter = %v, want 0", res.RequeueAfter)
		}
		got := env.getSession(t, "sessretry400")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseFailed || got.Status.Outcome != herorunv1alpha1.SessionOutcomeFailed {
			t.Fatalf("got Phase=%q Outcome=%q, want Failed/Failed", got.Status.Phase, got.Status.Outcome)
		}
	})

	t.Run("retry window exhaustion fails session", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			retryableErr(503, 0),
		}}
		sessObj := pendingSession("sessretrywindow", herorunv1alpha1.SessionSpec{InitialPrompt: "Work."})
		env := newTestEnv(t, fakeLLM, []client.Object{sessObj})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessretrywindow"}}

		res, err := env.reconciler.Reconcile(t.Context(), req)
		if err != nil || res.RequeueAfter != 15*time.Second {
			t.Fatalf("first Reconcile = (%+v, %v), want RequeueAfter=15s", res, err)
		}
		env.mu.Lock()
		env.now = env.now.Add(llmRetryWindow)
		env.mu.Unlock()

		res, err = env.reconciler.Reconcile(t.Context(), req)
		if err != nil || res.RequeueAfter != 0 {
			t.Fatalf("exhausted Reconcile = (%+v, %v), want RequeueAfter=0", res, err)
		}
		got := env.getSession(t, "sessretrywindow")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseFailed || got.Status.Outcome != herorunv1alpha1.SessionOutcomeFailed {
			t.Fatalf("got Phase=%q Outcome=%q, want Failed/Failed", got.Status.Phase, got.Status.Outcome)
		}
		if !strings.Contains(got.Status.Error, "status 503") {
			t.Errorf("Error = %q, want status 503", got.Status.Error)
		}
	})

	t.Run("deadline caps requeue delay and fails session", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			retryableErr(503, 0),
		}}
		deadline := metav1.NewTime(time.Date(2026, 11, 24, 12, 0, 10, 0, time.UTC))
		sessObj := pendingSession("sessretrydeadline", herorunv1alpha1.SessionSpec{
			InitialPrompt: "Work.",
			Deadline:      &deadline,
		})
		env := newTestEnv(t, fakeLLM, []client.Object{sessObj})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessretrydeadline"}}

		res, err := env.reconciler.Reconcile(t.Context(), req)
		if err != nil || res.RequeueAfter != 10*time.Second {
			t.Fatalf("Reconcile = (%+v, %v), want RequeueAfter=10s capped by deadline", res, err)
		}
		env.mu.Lock()
		env.now = deadline.Time
		env.mu.Unlock()

		res, err = env.reconciler.Reconcile(t.Context(), req)
		if err != nil || res.RequeueAfter != 0 {
			t.Fatalf("at deadline Reconcile = (%+v, %v), want RequeueAfter=0", res, err)
		}
		got := env.getSession(t, "sessretrydeadline")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseFailed || got.Status.Outcome != herorunv1alpha1.SessionOutcomeDeadlineExceeded {
			t.Fatalf("got Phase=%q Outcome=%q, want Failed/DeadlineExceeded", got.Status.Phase, got.Status.Outcome)
		}
	})
}

func TestReconcile_ShutdownCanceledDoesNotFailAndResumes(t *testing.T) {
	turn2Started := make(chan struct{})
	fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
		toolCallReply("call-1", "run_command", map[string]any{"command": "echo step1"}),
		func(ctx context.Context, _ llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			close(turn2Started)
			<-ctx.Done()
			return nil, ctx.Err()
		},
		textReply("Resumed and completed."),
	}}
	sessObj := pendingSession("sessshutdown", herorunv1alpha1.SessionSpec{
		InitialPrompt: "Multi-step work.",
		MaxTurns:      2,
	})
	env := newTestEnv(t, fakeLLM, []client.Object{sessObj})
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessshutdown"}}

	ctrlCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := env.reconciler.Reconcile(ctrlCtx, req)
		done <- err
	}()

	select {
	case <-turn2Started:
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Reconcile on shutdown returned error: %v", err)
		}
	case err := <-done:
		t.Fatalf("Reconcile exited before turn 2 started (err=%v, status=%+v)", err, env.getSession(t, "sessshutdown").Status)
	}

	mid := env.getSession(t, "sessshutdown")
	if mid.Status.Phase != herorunv1alpha1.SessionPhaseRunning {
		t.Fatalf("Phase after shutdown = %q, want Running", mid.Status.Phase)
	}
	if mid.Status.Outcome != "" || mid.Status.Error != "" || mid.Status.FinishedAt != nil {
		t.Errorf("expected no terminal outcome/error/FinishedAt on shutdown; got %+v", mid.Status)
	}
	if mid.Status.Turns != 1 || mid.Status.StartedAt == nil {
		t.Errorf("expected Turns=1 and StartedAt set; got %+v", mid.Status)
	}
	origStart := mid.Status.StartedAt.Time

	// Simulate controller restart: advance clock and reconcile with fresh context.
	env.mu.Lock()
	env.now = env.now.Add(5 * time.Minute)
	env.mu.Unlock()

	if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("resumed Reconcile: %v", err)
	}

	final := env.getSession(t, "sessshutdown")
	if final.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || final.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted {
		t.Fatalf("final Phase=%q Outcome=%q, want Succeeded/Completed", final.Status.Phase, final.Status.Outcome)
	}
	if final.Status.Turns != 2 {
		t.Errorf("final Turns = %d, want 2", final.Status.Turns)
	}
	if !final.Status.StartedAt.Time.Equal(origStart) {
		t.Errorf("StartedAt changed on resume: got %v, want %v", final.Status.StartedAt.Time, origStart)
	}
	if final.Status.FinishedAt == nil || !final.Status.FinishedAt.Time.After(origStart) {
		t.Errorf("FinishedAt = %v, want after StartedAt %v", final.Status.FinishedAt, origStart)
	}
}

type echoSandboxTool struct{}

func (*echoSandboxTool) Schema() llm.Tool {
	return llm.Tool{
		Type: "function",
		Function: llm.ToolFunction{
			Name:       "echo_sandbox",
			Parameters: map[string]any{"type": "object"},
		},
	}
}

func (*echoSandboxTool) Run(_ context.Context, sb tools.Sandbox) (llm.Message, error) {
	out := fmt.Sprintf("%p", sb)
	return llm.Message{Role: "tool", Content: &out}, nil
}

func newFakeSandboxHarness(t *testing.T, llmClient llm.ChatClient) (*session.Harness, *fakeagents.Clientset) {
	t.Helper()

	agentsCS := fakeagents.NewSimpleClientset()
	coreCS := fakek8s.NewSimpleClientset()
	sbClient := session.NewSandboxClientWithClients(agentsCS, coreCS.CoreV1())

	agentsCS.PrependReactor("create", "sandboxes", func(action k8stesting.Action) (bool, apiruntime.Object, error) {
		sb := action.(k8stesting.CreateAction).GetObject().(*sandboxv1beta1.Sandbox).DeepCopy()
		sb.Status.Conditions = []metav1.Condition{{
			Type:   string(sandboxv1beta1.SandboxConditionReady),
			Status: metav1.ConditionTrue,
		}}
		sb.UID = types.UID("uid-" + sb.Name)
		_ = agentsCS.Tracker().Create(action.GetResource(), sb, action.GetNamespace())
		return true, sb, nil
	})

	_, privKey, err := ed25519.GenerateKey(cryptorand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}

	reg := tools.NewRegistry()
	reg.Add(&echoSandboxTool{})
	var runOpts session.RunOptions
	runOpts.InitDefaults()
	runOpts.Namespace = "ao-sandboxes"
	runOpts.ControlPlaneNamespace = "ao-system"
	runOpts.ModelName = "default-model"
	runOpts.SystemPrompt = "default system prompt"
	runOpts.SigningKey = privKey

	return session.NewHarness(llmClient, sbClient, reg, runOpts), agentsCS
}

func TestReconcile_NormalizedRepoMetadata(t *testing.T) {
	cases := []struct {
		name  string
		input string
		want  string
	}{
		{name: "https url", input: "https://github.com/gke-labs/test", want: "github.com/gke-labs/test"},
		{name: "https url with .git", input: "https://github.com/gke-labs/test.git", want: "github.com/gke-labs/test"},
		{name: "ssh scp url", input: "git@github.com:gke-labs/test.git", want: "github.com/gke-labs/test"},
		{name: "file url", input: "file:///tmp/org/myrepo.git", want: "local/org/myrepo"},
		{name: "already repo key", input: "github.com/gke-labs/test", want: "github.com/gke-labs/test"},
		{name: "already local repo key", input: "local/org/myrepo", want: "local/org/myrepo"},
		{name: "empty", input: "", want: ""},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			name := fmt.Sprintf("sessrepo%d", i)
			fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
				textReply("Done."),
			}}
			sessObj := pendingSession(name, herorunv1alpha1.SessionSpec{
				Repository:    tc.input,
				InitialPrompt: "Check repo metadata.",
			})
			env := newTestEnv(t, fakeLLM, []client.Object{sessObj})
			req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: name}}
			if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}

			_, meta, err := env.store.LoadSession(t.Context(), name)
			if err != nil {
				t.Fatalf("LoadSession: %v", err)
			}
			if meta.Repo != tc.want {
				t.Errorf("Metadata.Repo = %q, want %q", meta.Repo, tc.want)
			}
			if tc.want != "" {
				if _, err := state.ParseRepoKey(meta.Repo); err != nil {
					t.Errorf("state.ParseRepoKey(%q) failed: %v", meta.Repo, err)
				}
			}
		})
	}
}

func TestReconcile_SandboxOwnerHookAndStandaloneDefault(t *testing.T) {
	t.Run("run sessions share SandboxOwner with replacement options and preparer", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolCallReply("call-1", "echo_sandbox", nil),
			textReply("Root done."),
			toolCallReply("call-2", "echo_sandbox", nil),
			textReply("Child done."),
		}}
		harness, agentsCS := newFakeSandboxHarness(t, fakeLLM)

		sharedOwner := session.NewSandboxOwner(harness)
		shutdownAt := time.Date(2026, 11, 24, 13, 0, 0, 0, time.UTC)
		sharedOwner.SetCreateSandboxOptions(session.CreateSandboxOptions{
			Name:               "run-sb-1",
			Labels:             map[string]string{"ao.gke.io/run": "run-1"},
			Annotations:        map[string]string{"ao.gke.io/repo": "github.com/gke-labs/test"},
			OwnerReferences:    []metav1.OwnerReference{{Kind: "HeroRun", Name: "run-sb-1", UID: "hr-uid-1"}},
			ShutdownTime:       shutdownAt,
			WorkspaceClaimName: "ws-claim-1",
			PortalIntercept:    true,
			ExtendLifecycle:    false,
		})
		prepareCalls := 0
		sharedOwner.SetSandboxPreparer(func(_ context.Context, _ *session.Sandbox) error {
			prepareCalls++
			return nil
		})

		var hookSessions []string
		rootObj := pendingSession("runroot", herorunv1alpha1.SessionSpec{
			RunID:              "run-1",
			SandboxName:        "run-sb-1",
			WorkspaceClaimName: "ws-claim-1",
			InitialPrompt:      "Root work.",
		})
		childObj := pendingSession("runchild", herorunv1alpha1.SessionSpec{
			RunID:              "run-1",
			Parent:             "runroot",
			Ancestors:          []string{"runroot"},
			SandboxName:        "run-sb-1",
			WorkspaceClaimName: "ws-claim-1",
			InitialPrompt:      "Child work.",
		})
		env := newTestEnv(t, fakeLLM, []client.Object{rootObj, childObj}, func(o *Options) {
			o.HarnessFactory = func(string) (*session.Harness, error) { return harness, nil }
			o.SandboxOwnerFor = func(_ context.Context, obj *herorunv1alpha1.Session) (*session.SandboxOwner, error) {
				hookSessions = append(hookSessions, obj.Name)
				return sharedOwner, nil
			}
		})

		var seenSandboxes []string
		for _, name := range []string{"runchild", "runroot"} {
			req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: name}}
			if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("Reconcile(%s): %v", name, err)
			}
			got := env.getSession(t, name)
			if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded {
				t.Fatalf("%s Phase = %q, want Succeeded (err=%q)", name, got.Status.Phase, got.Status.Error)
			}
			msgs, _, err := env.store.LoadSession(t.Context(), name)
			if err != nil {
				t.Fatalf("LoadSession(%s): %v", name, err)
			}
			for _, m := range msgs {
				if m.Role == "tool" && m.Content != nil {
					seenSandboxes = append(seenSandboxes, *m.Content)
				}
			}
		}

		if !slices.Equal(hookSessions, []string{"runchild", "runroot"}) {
			t.Errorf("SandboxOwnerFor called for %v, want [runchild runroot]", hookSessions)
		}
		if prepareCalls != 1 {
			t.Errorf("prepareCalls = %d, want 1 (shared across root and child)", prepareCalls)
		}
		wantPtr := fmt.Sprintf("%p", sharedOwner.ActiveSandbox())
		if !slices.Equal(seenSandboxes, []string{wantPtr, wantPtr}) {
			t.Fatalf("expected both sessions to execute in %s, got %v", wantPtr, seenSandboxes)
		}

		sb, err := agentsCS.AgentsV1beta1().Sandboxes("ao-sandboxes").Get(t.Context(), "run-sb-1", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("Get Sandbox run-sb-1: %v", err)
		}
		if sb.Labels["ao.gke.io/run"] != "run-1" {
			t.Errorf("Sandbox label ao.gke.io/run = %q, want run-1", sb.Labels["ao.gke.io/run"])
		}
		if sb.Spec.PodTemplate.ObjectMeta.Labels[session.PortalInterceptLabel] != "true" {
			t.Errorf("expected PortalIntercept label on Sandbox pod template, got %v", sb.Spec.PodTemplate.ObjectMeta.Labels)
		}
		if len(sb.OwnerReferences) != 1 || sb.OwnerReferences[0].Kind != "HeroRun" || sb.OwnerReferences[0].UID != "hr-uid-1" {
			t.Errorf("Sandbox OwnerReferences = %+v, want HeroRun hr-uid-1", sb.OwnerReferences)
		}
		if sharedOwner.ExtendLifecycleEnabled() {
			t.Error("expected ExtendLifecycleEnabled=false to remain preserved on shared owner")
		}
	})

	t.Run("standalone session skips hook and keeps default sandbox behavior", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolCallReply("call-1", "echo_sandbox", nil),
			textReply("Standalone done."),
		}}
		harness, agentsCS := newFakeSandboxHarness(t, fakeLLM)

		hookCalled := false
		standaloneObj := pendingSession("standalone1", herorunv1alpha1.SessionSpec{
			InitialPrompt: "Standalone work.",
		})
		env := newTestEnv(t, fakeLLM, []client.Object{standaloneObj}, func(o *Options) {
			o.HarnessFactory = func(string) (*session.Harness, error) { return harness, nil }
			o.SandboxOwnerFor = func(_ context.Context, _ *herorunv1alpha1.Session) (*session.SandboxOwner, error) {
				hookCalled = true
				return nil, errors.New("unexpected call for standalone session")
			}
		})

		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "standalone1"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if hookCalled {
			t.Fatal("SandboxOwnerFor was called for standalone session")
		}
		got := env.getSession(t, "standalone1")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded {
			t.Fatalf("Phase = %q, want Succeeded (err=%q)", got.Status.Phase, got.Status.Error)
		}
		sb, err := agentsCS.AgentsV1beta1().Sandboxes("ao-sandboxes").Get(t.Context(), "standalone1", metav1.GetOptions{})
		if err != nil {
			t.Fatalf("expected default Sandbox named standalone1: %v", err)
		}
		if sb.Spec.PodTemplate.ObjectMeta.Labels[session.PortalInterceptLabel] != "" {
			t.Errorf("unexpected PortalIntercept label on standalone sandbox: %v", sb.Spec.PodTemplate.ObjectMeta.Labels)
		}
	})
}

func TestReconcile_SharedRunTurnBudget(t *testing.T) {
	t.Run("sessions share budget and release only when root finishes", func(t *testing.T) {
		const runID = "run-shared-budget"
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			// Child takes 2 turns and completes.
			toolCallReply("child-1", "run_command", map[string]any{"command": "echo child"}),
			textReply("Child complete."),
			// Root gets 1 remaining turn out of 3, then hits MaxTurns.
			toolCallReply("root-1", "run_command", map[string]any{"command": "echo root"}),
			toolCallReply("root-2", "run_command", map[string]any{"command": "echo exceeded"}),
		}}
		childObj := pendingSession("budgetchild", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			Parent:        "budgetroot",
			Ancestors:     []string{"budgetroot"},
			InitialPrompt: "Child task.",
			MaxTurns:      3,
		})
		rootObj := pendingSession("budgetroot", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			InitialPrompt: "Root task.",
			MaxTurns:      3,
		})
		env := newTestEnv(t, fakeLLM, []client.Object{childObj, rootObj})

		childReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "budgetchild"}}
		if _, err := env.reconciler.Reconcile(t.Context(), childReq); err != nil {
			t.Fatalf("Reconcile child: %v", err)
		}
		childGot := env.getSession(t, "budgetchild")
		if childGot.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || childGot.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted || childGot.Status.Turns != 2 {
			t.Fatalf("child status = %+v, want Succeeded/Completed with Turns=2", childGot.Status)
		}

		// Budget must still be retained after child finishes (only root releases it).
		env.reconciler.runBudgetsMu.Lock()
		retained := env.reconciler.runBudgets[runID]
		env.reconciler.runBudgetsMu.Unlock()
		if retained == nil || retained.Used() != 2 {
			t.Fatalf("retained budget after child = %v, want non-nil with Used=2", retained)
		}

		rootReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "budgetroot"}}
		if _, err := env.reconciler.Reconcile(t.Context(), rootReq); err != nil {
			t.Fatalf("Reconcile root: %v", err)
		}
		rootGot := env.getSession(t, "budgetroot")
		if rootGot.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || rootGot.Status.Outcome != herorunv1alpha1.SessionOutcomeMaxTurns {
			t.Fatalf("root status = %+v, want Succeeded/MaxTurns", rootGot.Status)
		}
		if rootGot.Status.Turns != 1 || fakeLLM.calls != 3 {
			t.Errorf("root Turns=%d total LLM calls=%d, want 1 and 3", rootGot.Status.Turns, fakeLLM.calls)
		}

		// Budget must be released once the root session finishes.
		env.reconciler.runBudgetsMu.Lock()
		_, stillPresent := env.reconciler.runBudgets[runID]
		env.reconciler.runBudgetsMu.Unlock()
		if stillPresent {
			t.Errorf("expected run budget for %q to be released after root session finished", runID)
		}
	})

	t.Run("seeded from existing transcripts across run sessions on restart", func(t *testing.T) {
		const runID = "run-restart-budget"
		storeDir := t.TempDir()
		store := session.NewFileStore(storeDir)

		sysPrompt, userPrompt, toolRes, childReply := "sys", "do work", "ok", "child done"
		if err := store.NewSession(t.Context(), "restartroot", session.Metadata{RunID: runID, CreatedAt: time.Now()}); err != nil {
			t.Fatalf("NewSession root: %v", err)
		}
		if err := store.AppendMessages(t.Context(), "restartroot",
			llm.Message{Role: "system", Content: &sysPrompt},
			llm.Message{Role: "user", Content: &userPrompt},
			llm.Message{Role: "assistant", ToolCalls: []llm.ToolCall{{ID: "c1", Type: "function", Function: llm.FunctionCall{Name: "run_command", Arguments: `{"command":"echo 1"}`}}}},
			llm.Message{Role: "tool", ToolCallID: "c1", Content: &toolRes},
		); err != nil {
			t.Fatalf("AppendMessages root: %v", err)
		}
		if err := store.NewSession(t.Context(), "restartchild", session.Metadata{RunID: runID, Parent: "restartroot", Ancestors: []string{"restartroot"}, CreatedAt: time.Now()}); err != nil {
			t.Fatalf("NewSession child: %v", err)
		}
		if err := store.AppendMessages(t.Context(), "restartchild",
			llm.Message{Role: "system", Content: &sysPrompt},
			llm.Message{Role: "user", Content: &userPrompt},
			llm.Message{Role: "assistant", Content: &childReply},
		); err != nil {
			t.Fatalf("AppendMessages child: %v", err)
		}

		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolCallReply("c2", "run_command", map[string]any{"command": "echo 2"}),
			toolCallReply("c3", "run_command", map[string]any{"command": "echo 3"}),
		}}
		rootObj := pendingSession("restartroot", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			InitialPrompt: "do work",
			MaxTurns:      3,
		})
		rootObj.Status.Phase = herorunv1alpha1.SessionPhaseRunning
		started := metav1.NewTime(time.Date(2026, 11, 24, 11, 55, 0, 0, time.UTC))
		rootObj.Status.StartedAt = &started

		env := newTestEnv(t, fakeLLM, []client.Object{rootObj}, func(o *Options) {
			o.SessionStore = store
		})

		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "restartroot"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		got := env.getSession(t, "restartroot")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomeMaxTurns {
			t.Fatalf("status = %+v, want Succeeded/MaxTurns", got.Status)
		}
		// 1 prior root turn + 1 prior child turn = 2 seeded; only 1 more turn allowed before MaxTurns=3.
		if fakeLLM.calls != 1 {
			t.Errorf("LLM calls after restart = %d, want 1", fakeLLM.calls)
		}
		if got.Status.Turns != 2 {
			t.Errorf("root Turns = %d, want 2", got.Status.Turns)
		}
		env.reconciler.runBudgetsMu.Lock()
		_, stillPresent := env.reconciler.runBudgets[runID]
		env.reconciler.runBudgetsMu.Unlock()
		if stillPresent {
			t.Errorf("expected run budget for %q to be released after root finished", runID)
		}
	})
}

func TestReconcile_TransientCancellation(t *testing.T) {
	t.Run("gRPC codes.Canceled before deadline is non-terminal and resumes", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolCallReply("call-1", "run_command", map[string]any{"command": "echo step1"}),
			func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				return nil, fmt.Errorf("sandbox stream interrupted: %w", status.Error(codes.Canceled, "transport is closing"))
			},
			textReply("Resumed after gRPC cancel."),
		}}
		deadline := metav1.NewTime(time.Date(2026, 11, 24, 12, 30, 0, 0, time.UTC))
		sessObj := pendingSession("sessgrpccancel", herorunv1alpha1.SessionSpec{
			InitialPrompt: "Multi-step work.",
			Deadline:      &deadline,
		})
		env := newTestEnv(t, fakeLLM, []client.Object{sessObj})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessgrpccancel"}}

		res, err := env.reconciler.Reconcile(t.Context(), req)
		if err != nil {
			t.Fatalf("first Reconcile error = %v, want nil", err)
		}
		if res.RequeueAfter <= 0 {
			t.Errorf("first Reconcile RequeueAfter = %v, want > 0", res.RequeueAfter)
		}

		mid := env.getSession(t, "sessgrpccancel")
		if mid.Status.Phase != herorunv1alpha1.SessionPhaseRunning || mid.Status.Outcome != "" || mid.Status.Error != "" || mid.Status.FinishedAt != nil {
			t.Fatalf("status after gRPC cancel = %+v, want non-terminal Running", mid.Status)
		}
		if mid.Status.Turns != 1 {
			t.Errorf("Turns after turn 1 = %d, want 1", mid.Status.Turns)
		}

		res, err = env.reconciler.Reconcile(t.Context(), req)
		if err != nil || res != (reconcile.Result{}) {
			t.Fatalf("second Reconcile = (%+v, %v), want empty result and nil error", res, err)
		}
		final := env.getSession(t, "sessgrpccancel")
		if final.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || final.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted || final.Status.Turns != 2 {
			t.Fatalf("final status = %+v, want Succeeded/Completed with Turns=2", final.Status)
		}
	})

	t.Run("context.Canceled before deadline is non-terminal and resumes", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				return nil, fmt.Errorf("transient cancel: %w", context.Canceled)
			},
			textReply("Resumed after context cancel."),
		}}
		deadline := metav1.NewTime(time.Date(2026, 11, 24, 12, 30, 0, 0, time.UTC))
		sessObj := pendingSession("sessctxcancel", herorunv1alpha1.SessionSpec{
			InitialPrompt: "Work.",
			Deadline:      &deadline,
		})
		env := newTestEnv(t, fakeLLM, []client.Object{sessObj})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessctxcancel"}}

		res, err := env.reconciler.Reconcile(t.Context(), req)
		if err != nil || res.RequeueAfter <= 0 {
			t.Fatalf("first Reconcile = (%+v, %v), want RequeueAfter > 0 and nil error", res, err)
		}
		if got := env.getSession(t, "sessctxcancel"); got.Status.Phase != herorunv1alpha1.SessionPhaseRunning || got.Status.Outcome != "" {
			t.Fatalf("mid status = %+v, want non-terminal Running", got.Status)
		}

		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("second Reconcile: %v", err)
		}
		if final := env.getSession(t, "sessctxcancel"); final.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || final.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted {
			t.Fatalf("final status = %+v, want Succeeded/Completed", final.Status)
		}
	})

	t.Run("gRPC codes.Canceled after deadline marks DeadlineExceeded", func(t *testing.T) {
		deadline := metav1.NewTime(time.Date(2026, 11, 24, 12, 5, 0, 0, time.UTC))
		var env *testEnv
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				env.mu.Lock()
				env.now = deadline.Time.Add(time.Second)
				env.mu.Unlock()
				return nil, status.Error(codes.Canceled, "canceled at deadline")
			},
		}}
		sessObj := pendingSession("sesscanceldeadline", herorunv1alpha1.SessionSpec{
			RunID:         "run-cancel-deadline",
			InitialPrompt: "Work.",
			MaxTurns:      5,
			Deadline:      &deadline,
		})
		env = newTestEnv(t, fakeLLM, []client.Object{sessObj})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sesscanceldeadline"}}

		res, err := env.reconciler.Reconcile(t.Context(), req)
		if err != nil || res != (reconcile.Result{}) {
			t.Fatalf("Reconcile = (%+v, %v), want empty result and nil error", res, err)
		}
		got := env.getSession(t, "sesscanceldeadline")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseFailed || got.Status.Outcome != herorunv1alpha1.SessionOutcomeDeadlineExceeded {
			t.Fatalf("status = %+v, want Failed/DeadlineExceeded", got.Status)
		}
		env.reconciler.runBudgetsMu.Lock()
		_, stillPresent := env.reconciler.runBudgets["run-cancel-deadline"]
		env.reconciler.runBudgetsMu.Unlock()
		if stillPresent {
			t.Error("expected run budget to be released after deadline exceeded")
		}
	})
}

func newSessionMessage(name string, createdAt time.Time, spec herorunv1alpha1.SessionMessageSpec) *herorunv1alpha1.SessionMessage {
	return &herorunv1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         "ao-sandboxes",
			CreationTimestamp: metav1.NewTime(createdAt),
			Labels:            spec.Labels(),
		},
		Spec: spec,
	}
}

func (e *testEnv) getSessionMessage(t *testing.T, name string) *herorunv1alpha1.SessionMessage {
	t.Helper()
	var got herorunv1alpha1.SessionMessage
	if err := e.client.Get(t.Context(), types.NamespacedName{Namespace: "ao-sandboxes", Name: name}, &got); err != nil {
		t.Fatalf("Get SessionMessage %s: %v", name, err)
	}
	return &got
}

type failingSessionStore struct {
	session.Store
	mu          sync.Mutex
	failOn      func(messages []llm.Message) error
	afterAppend func(messages []llm.Message)
}

func (f *failingSessionStore) AppendMessages(ctx context.Context, sessionID string, messages ...llm.Message) error {
	f.mu.Lock()
	fn := f.failOn
	after := f.afterAppend
	f.mu.Unlock()
	if fn != nil {
		if err := fn(messages); err != nil {
			return err
		}
	}
	if err := f.Store.AppendMessages(ctx, sessionID, messages...); err != nil {
		return err
	}
	if after != nil {
		after(messages)
	}
	return nil
}

func TestSetupWithManager(t *testing.T) {
	scheme := apiruntime.NewScheme()
	if err := herorunv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}
	skipNameValidation := true
	mgr, err := ctrl.NewManager(&rest.Config{Host: "http://127.0.0.1:65534"}, ctrl.Options{
		Scheme:                 scheme,
		Logger:                 klog.NewKlogr(),
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		LeaderElection:         false,
		Cache: crcache.Options{
			DefaultNamespaces: map[string]crcache.Config{
				"ao-sandboxes": {},
			},
		},
		Controller: crconfig.Controller{
			SkipNameValidation: &skipNameValidation,
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	r, err := NewReconciler(Options{
		Client:       mgr.GetClient(),
		SessionStore: session.NewFileStore(t.TempDir()),
		HarnessFactory: func(string) (*session.Harness, error) {
			return nil, nil
		},
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatalf("SetupWithManager failed: %v", err)
	}
}

func TestReconcile_PreModelMessageDelivery(t *testing.T) {
	t.Run("delivers undelivered messages in creation order before first model call", func(t *testing.T) {
		const runID = "run-premodel"
		t0 := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

		// Name msg-z has an earlier creation timestamp than msg-a to verify CreationTimestamp ordering.
		msgFirst := newSessionMessage("msg-z", t0.Add(time.Second), herorunv1alpha1.SessionMessageSpec{
			SessionName: "sesspre",
			RunID:       runID,
			From:        "peer1",
			Text:        "first peer note",
		})
		msgSecond := newSessionMessage("msg-a", t0.Add(2*time.Second), herorunv1alpha1.SessionMessageSpec{
			SessionName: "sesspre",
			RunID:       runID,
			Text:        "second user note",
		})
		alreadyDeliveredAt := metav1.NewTime(t0)
		msgAlready := newSessionMessage("msg-already", t0, herorunv1alpha1.SessionMessageSpec{
			SessionName: "sesspre",
			RunID:       runID,
			Text:        "old already delivered",
		})
		msgAlready.Status.DeliveredAt = &alreadyDeliveredAt
		msgOther := newSessionMessage("msg-other", t0, herorunv1alpha1.SessionMessageSpec{
			SessionName: "other",
			RunID:       runID,
			Text:        "for another session",
		})

		sessObj := pendingSession("sesspre", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			InitialPrompt: "Start work.",
		})

		var seenUserContents []string
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(_ context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "user" && m.Content != nil {
						seenUserContents = append(seenUserContents, *m.Content)
					}
				}
				return textReply("Handled both messages.")(t.Context(), req)
			},
		}}

		env := newTestEnv(t, fakeLLM, []client.Object{sessObj, msgFirst, msgSecond, msgAlready, msgOther})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sesspre"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		wantUsers := []string{
			"Start work.",
			"Message from peer1: first peer note",
			"second user note",
		}
		if !slices.Equal(seenUserContents, wantUsers) {
			t.Errorf("LLM saw user messages = %q, want %q", seenUserContents, wantUsers)
		}

		for _, name := range []string{"msg-z", "msg-a"} {
			got := env.getSessionMessage(t, name)
			if !got.IsDelivered() {
				t.Errorf("SessionMessage %s DeliveredAt = nil, want non-nil", name)
			}
		}
		if got := env.getSessionMessage(t, "msg-other"); got.IsDelivered() {
			t.Errorf("SessionMessage msg-other should not have been delivered, got DeliveredAt=%v", got.Status.DeliveredAt)
		}
		if got := env.getSession(t, "sesspre"); got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted {
			t.Fatalf("status = %+v, want Succeeded/Completed", got.Status)
		}
	})

	t.Run("delivers message arriving during a tool call before next model call", func(t *testing.T) {
		const runID = "run-midtool"
		var env *testEnv
		var sawMidToolMsg bool

		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				// Enqueue a SessionMessage while the turn is running a tool call.
				msg := newSessionMessage("msg-midtool", env.now.Add(time.Second), herorunv1alpha1.SessionMessageSpec{
					SessionName: "sessmidtool",
					RunID:       runID,
					From:        "peer2",
					Text:        "abort benchmark and inspect cache",
				})
				if err := env.client.Create(ctx, msg); err != nil {
					return nil, err
				}
				return toolCallReply("call-1", "run_command", map[string]any{"command": "echo hi"})(ctx, req)
			},
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "user" && m.Content != nil && *m.Content == "Message from peer2: abort benchmark and inspect cache" {
						sawMidToolMsg = true
					}
				}
				return textReply("Inspected cache.")(ctx, req)
			},
		}}

		sessObj := pendingSession("sessmidtool", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			InitialPrompt: "Run benchmark.",
		})
		env = newTestEnv(t, fakeLLM, []client.Object{sessObj})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessmidtool"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		if !sawMidToolMsg {
			t.Errorf("second model call did not see message that arrived before it")
		}
		if got := env.getSessionMessage(t, "msg-midtool"); !got.IsDelivered() {
			t.Errorf("msg-midtool was not marked delivered")
		}
	})
}

func TestReconcile_MidTurnMessageContinuation(t *testing.T) {
	t.Run("continues running when message arrives during turn that ends normally", func(t *testing.T) {
		const runID = "run-continue"
		var env *testEnv
		var secondCallUsers []string

		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				// Message arrives while turn 1 is executing its final LLM call.
				msg := newSessionMessage("msg-midturn", env.now.Add(time.Second), herorunv1alpha1.SessionMessageSpec{
					SessionName: "sesscont",
					RunID:       runID,
					Text:        "Please also check memory allocations.",
				})
				if err := env.client.Create(ctx, msg); err != nil {
					return nil, err
				}
				return textReply("Finished initial pass.")(ctx, req)
			},
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "user" && m.Content != nil {
						secondCallUsers = append(secondCallUsers, *m.Content)
					}
				}
				return textReply("Checked memory allocations too.")(ctx, req)
			},
		}}

		sessObj := pendingSession("sesscont", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			InitialPrompt: "Optimize CPU.",
		})
		env = newTestEnv(t, fakeLLM, []client.Object{sessObj})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sesscont"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		if fakeLLM.calls != 2 {
			t.Fatalf("LLM calls = %d, want 2", fakeLLM.calls)
		}
		wantUsers := []string{"Optimize CPU.", "Please also check memory allocations."}
		if !slices.Equal(secondCallUsers, wantUsers) {
			t.Errorf("second call user messages = %q, want %q", secondCallUsers, wantUsers)
		}

		// Ensure the session never transitioned to a terminal phase before turn 2 completed.
		phases := env.recordedPhases()
		if len(phases) < 2 {
			t.Fatalf("recorded phases = %v, want at least 2 transitions", phases)
		}
		for i, p := range phases[:len(phases)-1] {
			if p.IsTerminal() {
				t.Errorf("recorded premature terminal phase %s at index %d (all phases: %v)", p, i, phases)
			}
		}

		got := env.getSession(t, "sesscont")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted {
			t.Fatalf("status = %+v, want Succeeded/Completed", got.Status)
		}
		if got.Status.Turns != 2 || got.Status.MessageCount != 5 {
			t.Errorf("Turns=%d MessageCount=%d, want 2 and 5", got.Status.Turns, got.Status.MessageCount)
		}
		if msg := env.getSessionMessage(t, "msg-midturn"); !msg.IsDelivered() {
			t.Errorf("msg-midturn was not marked delivered")
		}
	})

	t.Run("does not continue after explicit finish tool", func(t *testing.T) {
		const runID = "run-finish-no-cont"
		var env *testEnv

		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				msg := newSessionMessage("msg-after-finish", env.now.Add(time.Second), herorunv1alpha1.SessionMessageSpec{
					SessionName: "sessfincont",
					RunID:       runID,
					Text:        "late message",
				})
				if err := env.client.Create(ctx, msg); err != nil {
					return nil, err
				}
				return toolCallReply("call-fin", "finish", map[string]any{"summary": "all done"})(ctx, req)
			},
		}}

		sessObj := pendingSession("sessfincont", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			InitialPrompt: "Work.",
		})
		env = newTestEnv(t, fakeLLM, []client.Object{sessObj})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessfincont"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		if fakeLLM.calls != 1 {
			t.Errorf("LLM calls = %d, want 1", fakeLLM.calls)
		}
		got := env.getSession(t, "sessfincont")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomeFinished {
			t.Fatalf("status = %+v, want Succeeded/Finished", got.Status)
		}
		if msg := env.getSessionMessage(t, "msg-after-finish"); msg.IsDelivered() {
			t.Errorf("late message should not have been delivered after finish")
		}
	})

	t.Run("stops continuation if deadline passed before next turn", func(t *testing.T) {
		const runID = "run-cont-deadline"
		deadline := metav1.NewTime(time.Date(2026, 11, 24, 12, 5, 0, 0, time.UTC))
		var env *testEnv

		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				msg := newSessionMessage("msg-deadline", deadline.Time, herorunv1alpha1.SessionMessageSpec{
					SessionName: "sesscontdl",
					RunID:       runID,
					Text:        "too late",
				})
				if err := env.client.Create(ctx, msg); err != nil {
					return nil, err
				}
				env.mu.Lock()
				env.now = deadline.Time.Add(time.Second)
				env.mu.Unlock()
				return textReply("Turn 1 complete.")(ctx, req)
			},
		}}

		sessObj := pendingSession("sesscontdl", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			InitialPrompt: "Work.",
			Deadline:      &deadline,
		})
		env = newTestEnv(t, fakeLLM, []client.Object{sessObj})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sesscontdl"}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		if fakeLLM.calls != 1 {
			t.Errorf("LLM calls = %d, want 1", fakeLLM.calls)
		}
		got := env.getSession(t, "sesscontdl")
		if got.Status.Phase != herorunv1alpha1.SessionPhaseFailed || got.Status.Outcome != herorunv1alpha1.SessionOutcomeDeadlineExceeded {
			t.Fatalf("status = %+v, want Failed/DeadlineExceeded", got.Status)
		}
		if msg := env.getSessionMessage(t, "msg-deadline"); msg.IsDelivered() {
			t.Errorf("msg-deadline should remain undelivered when deadline expired before continuation")
		}
	})
}

func TestReconcile_MessageWriteFailureRetention(t *testing.T) {
	const runID = "run-writefail"
	t0 := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

	msg1 := newSessionMessage("msg-1", t0.Add(time.Second), herorunv1alpha1.SessionMessageSpec{
		SessionName: "sessfailwrite",
		RunID:       runID,
		Text:        "first ok",
	})
	msg2 := newSessionMessage("msg-2", t0.Add(2*time.Second), herorunv1alpha1.SessionMessageSpec{
		SessionName: "sessfailwrite",
		RunID:       runID,
		Text:        "must survive write error",
	})
	msg3 := newSessionMessage("msg-3", t0.Add(3*time.Second), herorunv1alpha1.SessionMessageSpec{
		SessionName: "sessfailwrite",
		RunID:       runID,
		Text:        "third untouched",
	})

	baseStore := session.NewFileStore(t.TempDir())
	failingStore := &failingSessionStore{
		Store: baseStore,
		failOn: func(messages []llm.Message) error {
			for _, m := range messages {
				if m.Content != nil && *m.Content == "must survive write error" {
					return errors.New("disk full")
				}
			}
			return nil
		},
	}

	sessObj := pendingSession("sessfailwrite", herorunv1alpha1.SessionSpec{
		RunID:         runID,
		InitialPrompt: "Start.",
	})
	fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
		textReply("should not be called"),
	}}

	env := newTestEnv(t, fakeLLM, []client.Object{sessObj, msg1, msg2, msg3}, func(o *Options) {
		o.SessionStore = failingStore
	})
	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessfailwrite"}}
	if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	if fakeLLM.calls != 0 {
		t.Errorf("LLM calls = %d, want 0 when message delivery write failed", fakeLLM.calls)
	}
	gotSess := env.getSession(t, "sessfailwrite")
	if gotSess.Status.Phase != herorunv1alpha1.SessionPhaseFailed || !strings.Contains(gotSess.Status.Error, "disk full") {
		t.Fatalf("status = %+v, want Failed with disk full error", gotSess.Status)
	}

	// msg-1 succeeded and was marked delivered; msg-2 failed AddMessages and msg-3 was not reached, so both remain undelivered.
	if !env.getSessionMessage(t, "msg-1").IsDelivered() {
		t.Errorf("msg-1 should have been marked delivered after AddMessages succeeded")
	}
	if env.getSessionMessage(t, "msg-2").IsDelivered() {
		t.Errorf("msg-2 must NOT be marked delivered when AddMessages failed")
	}
	if env.getSessionMessage(t, "msg-3").IsDelivered() {
		t.Errorf("msg-3 must NOT be marked delivered after earlier write failure")
	}

	// Once the store recovers, delivering pending messages delivers msg-2 and msg-3 without duplicating msg-1.
	failingStore.mu.Lock()
	failingStore.failOn = nil
	failingStore.mu.Unlock()

	h, err := env.reconciler.opts.HarnessFactory("basic")
	if err != nil {
		t.Fatalf("HarnessFactory: %v", err)
	}
	loaded, err := h.LoadSession(t.Context(), failingStore, "sessfailwrite")
	if err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	if err := env.reconciler.deliverPendingMessages(t.Context(), gotSess, loaded); err != nil {
		t.Fatalf("deliverPendingMessages after recovery: %v", err)
	}

	var userTexts []string
	for _, m := range loaded.Messages() {
		if m.Role == "user" && m.Content != nil {
			userTexts = append(userTexts, *m.Content)
		}
	}
	wantTexts := []string{"Start.", "first ok", "must survive write error", "third untouched"}
	if !slices.Equal(userTexts, wantTexts) {
		t.Errorf("transcript user messages after recovery = %q, want %q", userTexts, wantTexts)
	}
	for _, name := range []string{"msg-1", "msg-2", "msg-3"} {
		if !env.getSessionMessage(t, name).IsDelivered() {
			t.Errorf("%s should be marked delivered after recovery", name)
		}
	}
}

func TestReconcile_MessageDeliveryCancellation(t *testing.T) {
	t.Run("marks persisted message delivered on cancellation and avoids duplicate on resume", func(t *testing.T) {
		const runID = "run-cancel-msg"
		t0 := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

		sessObj := pendingSession("sesscancelmsg", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			InitialPrompt: "Start.",
		})
		msg1 := newSessionMessage("msg-1", t0.Add(time.Second), herorunv1alpha1.SessionMessageSpec{
			SessionName: sessObj.Name,
			RunID:       runID,
			Text:        "first message",
		})
		msg2 := newSessionMessage("msg-2", t0.Add(2*time.Second), herorunv1alpha1.SessionMessageSpec{
			SessionName: sessObj.Name,
			RunID:       runID,
			Text:        "second message",
		})

		scheme := apiruntime.NewScheme()
		if err := herorunv1alpha1.AddToScheme(scheme); err != nil {
			t.Fatalf("AddToScheme: %v", err)
		}

		var sawMarkDeadline bool
		ctxClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithStatusSubresource(&herorunv1alpha1.Session{}, &herorunv1alpha1.SessionMessage{}).
			WithObjects(sessObj, msg1, msg2).
			WithInterceptorFuncs(interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					return c.Get(ctx, key, obj, opts...)
				},
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					return c.List(ctx, list, opts...)
				},
				SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if err := ctx.Err(); err != nil {
						return err
					}
					if _, ok := obj.(*herorunv1alpha1.SessionMessage); ok {
						_, sawMarkDeadline = ctx.Deadline()
					}
					return c.SubResource(subResourceName).Update(ctx, obj, opts...)
				},
			}).
			Build()

		ctrlCtx, cancel := context.WithCancel(t.Context())
		defer cancel()

		store := &failingSessionStore{
			Store: session.NewFileStore(t.TempDir()),
			afterAppend: func(messages []llm.Message) {
				for _, m := range messages {
					if m.Content != nil && *m.Content == "first message" {
						cancel()
					}
				}
			},
		}

		var seenUsers []string
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "user" && m.Content != nil {
						seenUsers = append(seenUsers, *m.Content)
					}
				}
				return textReply("Handled.")(ctx, req)
			},
		}}

		env := newTestEnv(t, fakeLLM, nil, func(o *Options) {
			o.Client = ctxClient
			o.SessionStore = store
		})
		env.client = ctxClient

		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sessObj.Name}}
		if res, err := env.reconciler.Reconcile(ctrlCtx, req); err != nil || res != (reconcile.Result{}) {
			t.Fatalf("canceled Reconcile = (%+v, %v), want empty result and nil error", res, err)
		}
		if fakeLLM.calls != 0 {
			t.Fatalf("LLM calls before resume = %d, want 0", fakeLLM.calls)
		}
		if !sawMarkDeadline {
			t.Error("markMessageDelivered status update had no context deadline")
		}
		if !env.getSessionMessage(t, "msg-1").IsDelivered() {
			t.Fatal("msg-1 was persisted to transcript but not marked delivered after cancellation")
		}
		if env.getSessionMessage(t, "msg-2").IsDelivered() {
			t.Fatal("msg-2 should remain undelivered after cancellation")
		}
		if got := env.getSession(t, sessObj.Name); got.Status.Phase != herorunv1alpha1.SessionPhaseRunning {
			t.Fatalf("Phase after cancellation = %q, want Running", got.Status.Phase)
		}

		// Resume reconciliation with a fresh context and verify msg-1 appears once.
		if res, err := env.reconciler.Reconcile(t.Context(), req); err != nil || res != (reconcile.Result{}) {
			t.Fatalf("resumed Reconcile = (%+v, %v), want empty result and nil error", res, err)
		}
		if fakeLLM.calls != 1 {
			t.Fatalf("LLM calls after resume = %d, want 1", fakeLLM.calls)
		}
		wantUsers := []string{"Start.", "first message", "second message"}
		if !slices.Equal(seenUsers, wantUsers) {
			t.Errorf("LLM saw user messages = %q, want %q", seenUsers, wantUsers)
		}
		if !env.getSessionMessage(t, "msg-2").IsDelivered() {
			t.Error("msg-2 was not marked delivered after resume")
		}
		if got := env.getSession(t, sessObj.Name); got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted {
			t.Fatalf("final status = %+v, want Succeeded/Completed", got.Status)
		}
	})

	t.Run("stops before appending when context is already canceled", func(t *testing.T) {
		const runID = "run-precancel-msg"
		t0 := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

		sessObj := pendingSession("sessprecancel", herorunv1alpha1.SessionSpec{RunID: runID})
		msg := newSessionMessage("msg-pre", t0.Add(time.Second), herorunv1alpha1.SessionMessageSpec{
			SessionName: sessObj.Name,
			RunID:       runID,
			Text:        "must not append",
		})
		env := newTestEnv(t, &scriptedLLM{}, []client.Object{sessObj, msg})
		h, err := env.reconciler.opts.HarnessFactory("basic")
		if err != nil {
			t.Fatalf("HarnessFactory: %v", err)
		}
		sess, err := h.NewSession(t.Context(), env.store, sessObj.Name, session.Metadata{RunID: runID, CreatedAt: t0})
		if err != nil {
			t.Fatalf("NewSession: %v", err)
		}

		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()

		if err := env.reconciler.deliverPendingMessages(canceledCtx, sessObj, sess); !errors.Is(err, context.Canceled) {
			t.Fatalf("deliverPendingMessages(canceledCtx) = %v, want context.Canceled", err)
		}
		if len(sess.Messages()) != 0 {
			t.Errorf("transcript messages = %+v, want empty", sess.Messages())
		}
		if env.getSessionMessage(t, "msg-pre").IsDelivered() {
			t.Error("msg-pre should not be marked delivered on canceled context")
		}
	})
}

func TestReconcile_MessageSurvivesRestart(t *testing.T) {
	const runID = "run-restart-msg"
	t0 := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	store := session.NewFileStore(t.TempDir())

	// Seed a session whose first turn finished before a simulated controller restart,
	// leaving Session non-terminal (Running) and an undelivered SessionMessage in the API.
	sysPrompt, initPrompt, turn1Reply := "default system prompt", "Initial task.", "Initial reply."
	if err := store.NewSession(t.Context(), "sessrestart", session.Metadata{RunID: runID, CreatedAt: t0}); err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	if err := store.AppendMessages(t.Context(), "sessrestart",
		llm.Message{Role: "system", Content: &sysPrompt},
		llm.Message{Role: "user", Content: &initPrompt},
		llm.Message{Role: "assistant", Content: &turn1Reply},
	); err != nil {
		t.Fatalf("AppendMessages: %v", err)
	}

	sessObj := pendingSession("sessrestart", herorunv1alpha1.SessionSpec{
		RunID:         runID,
		InitialPrompt: initPrompt,
	})
	sessObj.Status.Phase = herorunv1alpha1.SessionPhaseRunning
	started := metav1.NewTime(t0)
	sessObj.Status.StartedAt = &started

	pendingMsg := newSessionMessage("msg-survive", t0.Add(time.Second), herorunv1alpha1.SessionMessageSpec{
		SessionName: "sessrestart",
		RunID:       runID,
		From:        "peer-a",
		Text:        "follow up after restart",
	})

	// Reconciler 1 exists only to establish shared Kubernetes client and store; Reconciler 2 is a fresh instance.
	env1 := newTestEnv(t, &scriptedLLM{}, []client.Object{sessObj, pendingMsg}, func(o *Options) {
		o.SessionStore = store
	})

	var sawRestartMsg bool
	llm2 := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
		func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			for _, m := range req.Messages {
				if m.Role == "user" && m.Content != nil && *m.Content == "Message from peer-a: follow up after restart" {
					sawRestartMsg = true
				}
			}
			return textReply("Handled after restart.")(ctx, req)
		},
	}}

	reconciler2, err := NewReconciler(Options{
		Client:       env1.client,
		SessionStore: store,
		HarnessFactory: func(_ string) (*session.Harness, error) {
			reg := tools.NewRegistry()
			reg.Add(&tools.RunCommand{})
			var runOpts session.RunOptions
			runOpts.InitDefaults()
			runOpts.ModelName = "default-model"
			runOpts.SystemPrompt = "default system prompt"
			h := session.NewHarness(llm2, nil, reg, runOpts)
			h.SetSandboxOverride(&fakeSandbox{})
			return h, nil
		},
		DefaultToolset: "basic",
		Clock:          func() time.Time { return t0.Add(5 * time.Second) },
	})
	if err != nil {
		t.Fatalf("NewReconciler(2): %v", err)
	}

	req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sessrestart"}}
	if _, err := reconciler2.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconciler2.Reconcile: %v", err)
	}

	if !sawRestartMsg {
		t.Errorf("restarted reconciler did not deliver pending SessionMessage to model")
	}
	if llm2.calls != 1 {
		t.Errorf("llm2 calls = %d, want 1", llm2.calls)
	}
	gotSess := env1.getSession(t, "sessrestart")
	if gotSess.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || gotSess.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted || gotSess.Status.Turns != 2 {
		t.Fatalf("status = %+v, want Succeeded/Completed with Turns=2", gotSess.Status)
	}
	if gotMsg := env1.getSessionMessage(t, "msg-survive"); !gotMsg.IsDelivered() {
		t.Errorf("msg-survive was not marked delivered after restart")
	}
}

func TestReconcile_SendMessage(t *testing.T) {
	t.Run("send_message tool creates owned and labeled SessionMessage delivered to peer", func(t *testing.T) {
		const runID = "run-sendmsg"
		sender := pendingSession("sender", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			InitialPrompt: "Notify peer.",
		})
		sender.UID = "sender-uid"

		peer := pendingSession("peer", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			InitialPrompt: "Wait for note.",
		})
		peer.UID = "peer-uid"

		var toolReplyContent string
		var peerSeenUsers []string
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolCallReply("call-sm-1", "send_message", map[string]any{
				"recipient": "peer",
				"message":   "profile results in profile.txt",
			}),
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "call-sm-1" && m.Content != nil {
						toolReplyContent = *m.Content
					}
				}
				return textReply("Notified peer.")(ctx, req)
			},
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "user" && m.Content != nil {
						peerSeenUsers = append(peerSeenUsers, *m.Content)
					}
				}
				return textReply("Read profile.txt.")(ctx, req)
			},
		}}

		env := newTestEnv(t, fakeLLM, []client.Object{sender, peer})

		senderReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "sender"}}
		if _, err := env.reconciler.Reconcile(t.Context(), senderReq); err != nil {
			t.Fatalf("Reconcile sender: %v", err)
		}
		if toolReplyContent != "Message sent to peer." {
			t.Errorf("send_message tool result = %q, want %q", toolReplyContent, "Message sent to peer.")
		}

		var list herorunv1alpha1.SessionMessageList
		if err := env.client.List(t.Context(), &list,
			client.InNamespace("ao-sandboxes"),
			client.MatchingLabels{
				herorunv1alpha1.LabelSession: "peer",
				herorunv1alpha1.LabelRun:     runID,
			},
		); err != nil {
			t.Fatalf("List SessionMessages: %v", err)
		}
		if len(list.Items) != 1 {
			t.Fatalf("got %d SessionMessages for peer, want 1", len(list.Items))
		}
		created := list.Items[0]
		wantSpec := herorunv1alpha1.SessionMessageSpec{
			SessionName: "peer",
			RunID:       runID,
			From:        "sender",
			Text:        "profile results in profile.txt",
		}
		if created.Spec != wantSpec {
			t.Errorf("SessionMessage.Spec = %+v, want %+v", created.Spec, wantSpec)
		}
		if created.Labels[herorunv1alpha1.LabelSession] != "peer" || created.Labels[herorunv1alpha1.LabelRun] != runID {
			t.Errorf("SessionMessage.Labels = %v, want %v", created.Labels, wantSpec.Labels())
		}
		if len(created.OwnerReferences) != 1 {
			t.Fatalf("OwnerReferences = %+v, want 1 controller owner ref", created.OwnerReferences)
		}
		ref := created.OwnerReferences[0]
		if ref.Kind != "Session" || ref.Name != "peer" || ref.UID != peer.UID || ref.Controller == nil || !*ref.Controller {
			t.Errorf("OwnerReference = %+v, want controller ref to peer (%s)", ref, peer.UID)
		}
		if created.IsDelivered() {
			t.Errorf("newly created SessionMessage should not be delivered yet")
		}

		// Reconciling peer delivers the SessionMessage and marks DeliveredAt.
		peerReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: "peer"}}
		if _, err := env.reconciler.Reconcile(t.Context(), peerReq); err != nil {
			t.Fatalf("Reconcile peer: %v", err)
		}
		wantPeerUsers := []string{"Wait for note.", "Message from sender: profile results in profile.txt"}
		if !slices.Equal(peerSeenUsers, wantPeerUsers) {
			t.Errorf("peer saw user messages = %q, want %q", peerSeenUsers, wantPeerUsers)
		}
		if got := env.getSessionMessage(t, created.Name); !got.IsDelivered() {
			t.Errorf("SessionMessage %s was not marked delivered after peer reconciled", created.Name)
		}
	})

	t.Run("multiple send_message calls preserve order with fixed clock", func(t *testing.T) {
		const runID = "run-sm-order"
		sender := pendingSession("senderord", herorunv1alpha1.SessionSpec{RunID: runID})
		peer := pendingSession("peerord", herorunv1alpha1.SessionSpec{RunID: runID, InitialPrompt: "Go."})
		peer.UID = "peerord-uid"

		var peerUsers []string
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "user" && m.Content != nil {
						peerUsers = append(peerUsers, *m.Content)
					}
				}
				return textReply("Done.")(ctx, req)
			},
		}}

		env := newTestEnv(t, fakeLLM, []client.Object{sender, peer})
		for i := 1; i <= 3; i++ {
			if err := env.reconciler.sendMessage(t.Context(), sender, peer.Name, fmt.Sprintf("step %d", i)); err != nil {
				t.Fatalf("sendMessage %d: %v", i, err)
			}
		}

		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: peer.Name}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile peer: %v", err)
		}
		want := []string{
			"Go.",
			"Message from senderord: step 1",
			"Message from senderord: step 2",
			"Message from senderord: step 3",
		}
		if !slices.Equal(peerUsers, want) {
			t.Errorf("peer saw user messages = %q, want %q", peerUsers, want)
		}
	})

	t.Run("validation rejects invalid recipients and standalone sessions omit send_message", func(t *testing.T) {
		const runID = "run-sm-val"
		sender := pendingSession("valsender", herorunv1alpha1.SessionSpec{RunID: runID})
		otherRun := pendingSession("valother", herorunv1alpha1.SessionSpec{RunID: "different-run"})
		succeeded := pendingSession("valsucceeded", herorunv1alpha1.SessionSpec{RunID: runID})
		succeeded.Status.Phase = herorunv1alpha1.SessionPhaseSucceeded
		failed := pendingSession("valfailed", herorunv1alpha1.SessionSpec{RunID: runID})
		failed.Status.Phase = herorunv1alpha1.SessionPhaseFailed
		canceled := pendingSession("valcanceled", herorunv1alpha1.SessionSpec{RunID: runID})
		canceled.Status.Phase = herorunv1alpha1.SessionPhaseCanceled
		waiting := pendingSession("valwaiting", herorunv1alpha1.SessionSpec{RunID: runID})
		waiting.UID = "valwaiting-uid"
		waiting.Status.Phase = herorunv1alpha1.SessionPhaseWaiting
		standalone := pendingSession("valstandalone", herorunv1alpha1.SessionSpec{InitialPrompt: "Solo."})

		var standaloneTools []string
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, tool := range req.Tools {
					standaloneTools = append(standaloneTools, tool.Function.Name)
				}
				return textReply("Solo done.")(ctx, req)
			},
		}}

		env := newTestEnv(t, fakeLLM, []client.Object{sender, otherRun, succeeded, failed, canceled, waiting, standalone})

		cases := []struct {
			name      string
			from      *herorunv1alpha1.Session
			recipient string
			wantErr   string
		}{
			{name: "no run", from: standalone, recipient: "valwaiting", wantErr: "session belongs to no run"},
			{name: "self", from: sender, recipient: "valsender", wantErr: "cannot send message to self"},
			{name: "missing", from: sender, recipient: "doesnotexist", wantErr: `recipient session "doesnotexist" not found`},
			{name: "different run", from: sender, recipient: "valother", wantErr: "not in the same run"},
			{name: "succeeded", from: sender, recipient: "valsucceeded", wantErr: "is not running"},
			{name: "failed", from: sender, recipient: "valfailed", wantErr: "is not running"},
			{name: "canceled", from: sender, recipient: "valcanceled", wantErr: "is not running"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				err := env.reconciler.sendMessage(t.Context(), tc.from, tc.recipient, "hello")
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("sendMessage(%s -> %s) = %v, want error containing %q", tc.from.Name, tc.recipient, err, tc.wantErr)
				}
			})
		}

		// Waiting (non-terminal) peer in same run is accepted.
		if err := env.reconciler.sendMessage(t.Context(), sender, waiting.Name, "wake up"); err != nil {
			t.Errorf("sendMessage to Waiting peer failed: %v", err)
		}

		// Standalone session must not advertise run-only tools.
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: standalone.Name}}
		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile standalone: %v", err)
		}
		for _, forbidden := range []string{"send_message", "start_session", "list_sessions", "wait"} {
			if slices.Contains(standaloneTools, forbidden) {
				t.Errorf("standalone session should not expose %s tool, got tools: %v", forbidden, standaloneTools)
			}
		}
	})
}

func TestReconcile_StartSessionAndDepthLimit(t *testing.T) {
	t.Run("start_session creates owned child with AllowPullRequest false and records event", func(t *testing.T) {
		const runID = "20261124T120000Z-child1"
		const repoURL = "https://github.com/gke-labs/test-repo"
		stateStore := state.NewFileStore(t.TempDir())
		if err := stateStore.PutRepo(t.Context(), &state.Repo{
			URL:           repoURL,
			Host:          "github.com",
			Owner:         "gke-labs",
			Name:          "test-repo",
			DefaultBranch: "main",
		}); err != nil {
			t.Fatalf("PutRepo: %v", err)
		}
		deadline := metav1.NewTime(time.Date(2026, 11, 24, 13, 0, 0, 0, time.UTC))

		root := pendingSession("rootstart", herorunv1alpha1.SessionSpec{
			RunID:              runID,
			HeroRunName:        "run-child1",
			Repository:         repoURL,
			Branch:             "ao/goal/child1",
			Toolset:            "basic",
			Model:              "custom-model",
			SystemPrompt:       "Be fast.",
			InitialPrompt:      "Delegate profiling.",
			SandboxName:        "sb-child1",
			WorkspaceClaimName: "ws-child1",
			MaxTurns:           10,
			MaxDepth:           2,
			Deadline:           &deadline,
			AllowPullRequest:   true,
		})
		root.UID = "root-uid-1"

		var startReply string
		var childTools []string
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolCallReply("call-start-1", "start_session", map[string]any{"task": "profile parser"}),
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "call-start-1" && m.Content != nil {
						startReply = *m.Content
					}
				}
				// Wait for the child to finish before root terminates so cascading cancel does not cancel it.
				return toolCallReply("call-wait-1", "wait", map[string]any{"timeout": "5s"})(ctx, req)
			},
			textReply("Root finished after child."),
		}}

		childLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, tool := range req.Tools {
					childTools = append(childTools, tool.Function.Name)
				}
				return textReply("Profiled parser.")(ctx, req)
			},
		}}

		var mu sync.Mutex
		childStarted := make(chan string, 1)
		env := newTestEnv(t, fakeLLM, []client.Object{root}, func(o *Options) {
			o.StateStore = stateStore
			o.HarnessFactory = func(_ string) (*session.Harness, error) {
				mu.Lock()
				var clientLLM llm.ChatClient = fakeLLM
				select {
				case <-childStarted:
					clientLLM = childLLM
				default:
				}
				mu.Unlock()
				reg := tools.NewRegistry()
				reg.Add(&tools.RunCommand{})
				var runOpts session.RunOptions
				runOpts.InitDefaults()
				runOpts.ModelName = "default-model"
				runOpts.SystemPrompt = "default system prompt"
				h := session.NewHarness(clientLLM, nil, reg, runOpts)
				h.SetSandboxOverride(&fakeSandbox{})
				return h, nil
			}
		})

		rootReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: root.Name}}
		res, err := env.reconciler.Reconcile(t.Context(), rootReq)
		if err != nil {
			t.Fatalf("Reconcile root (yield): %v", err)
		}
		if res.RequeueAfter <= 0 {
			t.Fatalf("Reconcile root RequeueAfter = %v, want > 0 while waiting for child", res.RequeueAfter)
		}
		if cur := env.getSession(t, root.Name); cur.Status.Phase != herorunv1alpha1.SessionPhaseWaiting {
			t.Fatalf("root phase = %q, want Waiting", cur.Status.Phase)
		}

		// Find child Session created by root's start_session call.
		var child herorunv1alpha1.Session
		var list herorunv1alpha1.SessionList
		if err := env.client.List(t.Context(), &list, client.InNamespace("ao-sandboxes")); err != nil {
			t.Fatalf("List sessions: %v", err)
		}
		for i := range list.Items {
			if list.Items[i].Spec.Parent == root.Name {
				child = list.Items[i]
				break
			}
		}
		if child.Name == "" {
			t.Fatal("expected child Session to be created")
		}

		// Verify child Session metadata, owner ref, and spec.
		if child.Labels[herorunv1alpha1.LabelRun] != runID {
			t.Errorf("child label %s = %q, want %q", herorunv1alpha1.LabelRun, child.Labels[herorunv1alpha1.LabelRun], runID)
		}
		if len(child.OwnerReferences) != 1 {
			t.Fatalf("child OwnerReferences = %+v, want 1 controller ref", child.OwnerReferences)
		}
		ref := child.OwnerReferences[0]
		if ref.Kind != "Session" || ref.Name != root.Name || ref.UID != root.UID || ref.Controller == nil || !*ref.Controller {
			t.Errorf("child OwnerReference = %+v, want controller ref to %s (%s)", ref, root.Name, root.UID)
		}
		if child.Spec.AllowPullRequest {
			t.Errorf("child AllowPullRequest = true, want false")
		}
		if child.Spec.Parent != root.Name || !slices.Equal(child.Spec.Ancestors, []string{root.Name}) {
			t.Errorf("child Parent=%q Ancestors=%v, want %q and [%s]", child.Spec.Parent, child.Spec.Ancestors, root.Name, root.Name)
		}
		if child.Spec.InitialPrompt != "profile parser" || child.Spec.RunID != runID || child.Spec.HeroRunName != "run-child1" || child.Spec.SandboxName != "sb-child1" || child.Spec.WorkspaceClaimName != "ws-child1" || child.Spec.MaxTurns != 10 || child.Spec.MaxDepth != 2 {
			t.Errorf("child Spec = %+v, inherited fields mismatch", child.Spec)
		}
		if child.Spec.Deadline == nil || !child.Spec.Deadline.Equal(&deadline) {
			t.Errorf("child Deadline = %v, want %v", child.Spec.Deadline, deadline)
		}

		// Verify session_started event was appended to StateStore.
		repoKey, err := state.ParseRepoURL(repoURL)
		if err != nil {
			t.Fatalf("ParseRepoURL: %v", err)
		}
		events, err := stateStore.ReadEvents(t.Context(), repoKey, runID)
		if err != nil {
			t.Fatalf("ReadEvents: %v", err)
		}
		foundEvent := false
		for _, ev := range events {
			if data, ok := ev.Data.(map[string]any); ok && ev.Kind == "session_started" && data["session_id"] == child.Name && data["parent"] == root.Name {
				foundEvent = true
			}
		}
		if !foundEvent {
			t.Errorf("expected session_started event for child %s, got %+v", child.Name, events)
		}

		// Reconcile the child session; then reconciling root resumes and completes.
		childStarted <- child.Name
		if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: child.Name},
		}); err != nil {
			t.Fatalf("Reconcile child: %v", err)
		}
		if _, err := env.reconciler.Reconcile(t.Context(), rootReq); err != nil {
			t.Fatalf("Reconcile root (resume): %v", err)
		}

		if startReply != fmt.Sprintf("Started child session %s.", child.Name) {
			t.Errorf("start_session tool reply = %q, want Started child session %s.", startReply, child.Name)
		}
		if slices.Contains(childTools, "open_pull_request") {
			t.Errorf("child session must not expose open_pull_request tool, got %v", childTools)
		}
		for _, wantTool := range []string{"start_session", "list_sessions", "send_message", "wait", "finish", "get_context_size"} {
			if !slices.Contains(childTools, wantTool) {
				t.Errorf("child session missing expected tool %q (got %v)", wantTool, childTools)
			}
		}
	})

	t.Run("enforces Spec.MaxDepth and DefaultMaxDepth", func(t *testing.T) {
		const runID = "run-depth"
		root := pendingSession("depthroot", herorunv1alpha1.SessionSpec{RunID: runID, MaxDepth: 2})
		root.UID = "depthroot-uid"

		env := newTestEnv(t, &scriptedLLM{}, []client.Object{root}, func(o *Options) {
			o.DefaultMaxDepth = 1
		})

		// Depth 0 -> depth 1 succeeds.
		c1Name, err := env.reconciler.startChildSession(t.Context(), root, "level 1")
		if err != nil {
			t.Fatalf("startChildSession level 1: %v", err)
		}
		c1 := env.getSession(t, c1Name)
		c1.UID = "c1-uid"
		if c1.Spec.Depth() != 1 {
			t.Fatalf("c1 Depth = %d, want 1", c1.Spec.Depth())
		}

		// Depth 1 -> depth 2 succeeds (MaxDepth=2).
		c2Name, err := env.reconciler.startChildSession(t.Context(), c1, "level 2")
		if err != nil {
			t.Fatalf("startChildSession level 2: %v", err)
		}
		c2 := env.getSession(t, c2Name)
		if c2.Spec.Depth() != 2 || !slices.Equal(c2.Spec.Ancestors, []string{root.Name, c1.Name}) {
			t.Fatalf("c2 Depth=%d Ancestors=%v, want 2 and [%s %s]", c2.Spec.Depth(), c2.Spec.Ancestors, root.Name, c1.Name)
		}

		// Depth 2 -> depth 3 is rejected by Spec.MaxDepth=2.
		if _, err := env.reconciler.startChildSession(t.Context(), c2, "level 3"); err == nil || !strings.Contains(err.Error(), "depth limit of 2 reached") {
			t.Errorf("startChildSession level 3 = %v, want depth limit of 2 reached", err)
		}

		// When Spec.MaxDepth == 0, DefaultMaxDepth (1) is enforced.
		defaultChild := pendingSession("defchild", herorunv1alpha1.SessionSpec{
			RunID:     runID,
			Parent:    "defroot",
			Ancestors: []string{"defroot"},
		})
		if _, err := env.reconciler.startChildSession(t.Context(), defaultChild, "too deep"); err == nil || !strings.Contains(err.Error(), "depth limit of 1 reached") {
			t.Errorf("startChildSession with DefaultMaxDepth=1 = %v, want depth limit of 1 reached", err)
		}

		// Standalone session rejected.
		standalone := pendingSession("solodepth", herorunv1alpha1.SessionSpec{})
		if _, err := env.reconciler.startChildSession(t.Context(), standalone, "task"); err == nil || !strings.Contains(err.Error(), "session belongs to no run") {
			t.Errorf("startChildSession standalone = %v, want session belongs to no run", err)
		}
	})
}

func TestReconcile_ListSessions(t *testing.T) {
	const runID = "run-list"
	t0 := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

	root := pendingSession("listroot", herorunv1alpha1.SessionSpec{RunID: runID, InitialPrompt: "List peers."})
	root.CreationTimestamp = metav1.NewTime(t0)

	runningChild := pendingSession("childrunning", herorunv1alpha1.SessionSpec{RunID: runID, Parent: root.Name, Ancestors: []string{root.Name}})
	runningChild.CreationTimestamp = metav1.NewTime(t0.Add(time.Second))
	runningChild.Status.Phase = herorunv1alpha1.SessionPhaseRunning

	waitingChild := pendingSession("childwaiting", herorunv1alpha1.SessionSpec{RunID: runID, Parent: root.Name, Ancestors: []string{root.Name}})
	waitingChild.CreationTimestamp = metav1.NewTime(t0.Add(2 * time.Second))
	waitingChild.Status.Phase = herorunv1alpha1.SessionPhaseWaiting

	succeededChild := pendingSession("childdone", herorunv1alpha1.SessionSpec{RunID: runID, Parent: root.Name, Ancestors: []string{root.Name}})
	succeededChild.CreationTimestamp = metav1.NewTime(t0.Add(3 * time.Second))
	succeededChild.Status.Phase = herorunv1alpha1.SessionPhaseSucceeded

	canceledGrandchild := pendingSession("grandcanceled", herorunv1alpha1.SessionSpec{RunID: runID, Parent: runningChild.Name, Ancestors: []string{root.Name, runningChild.Name}})
	canceledGrandchild.CreationTimestamp = metav1.NewTime(t0.Add(4 * time.Second))
	canceledGrandchild.Status.Phase = herorunv1alpha1.SessionPhaseCanceled

	otherRun := pendingSession("other", herorunv1alpha1.SessionSpec{RunID: "other-run"})

	var toolResult string
	fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
		toolCallReply("call-ls-1", "list_sessions", map[string]any{}),
		func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "call-ls-1" && m.Content != nil {
					toolResult = *m.Content
				}
			}
			return textReply("Listed sessions.")(ctx, req)
		},
	}}

	env := newTestEnv(t, fakeLLM, []client.Object{root, runningChild, waitingChild, succeededChild, canceledGrandchild, otherRun})
	if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
		NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: root.Name},
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	if strings.Contains(toolResult, "rotation_tokens") {
		t.Errorf("expected rotation_tokens omitted when ceiling is unset, got %s", toolResult)
	}
	var got []ao.SessionInfo
	if err := json.Unmarshal([]byte(toolResult), &got); err != nil {
		t.Fatalf("unmarshal list_sessions output %q: %v", toolResult, err)
	}
	want := []ao.SessionInfo{
		{Name: "listroot", Parent: "", State: "running"},
		{Name: "childrunning", Parent: "listroot", State: "running"},
		{Name: "childwaiting", Parent: "listroot", State: "running"},
		{Name: "childdone", Parent: "listroot", State: "stopped"},
		{Name: "grandcanceled", Parent: "childrunning", State: "stopped"},
	}
	if !slices.Equal(got, want) {
		t.Errorf("list_sessions = %+v, want %+v", got, want)
	}
}

func TestReconcile_Wait(t *testing.T) {
	t.Run("yields durably with RequeueAfter, skips LLM before WakeAt, and wakes on message across restart", func(t *testing.T) {
		const runID = "run-wait-msg"
		root := pendingSession("waitroot", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			Repository:    "https://github.com/gke-labs/test-repo",
			InitialPrompt: "Wait for peer.",
		})
		root.UID = "waitroot-uid"
		peer := pendingSession("waitpeer", herorunv1alpha1.SessionSpec{RunID: runID})

		var waitToolResult string
		var sawDeliveredMsg bool
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolCallReply("call-w-1", "wait", map[string]any{
				"timeout":       "5s",
				"cron":          "0 */6 * * *",
				"pull_requests": []int{42},
			}),
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "call-w-1" && m.Content != nil {
						waitToolResult = *m.Content
					}
					if m.Role == "user" && m.Content != nil && *m.Content == "Message from waitpeer: benchmark ready" {
						sawDeliveredMsg = true
					}
				}
				return textReply("Got benchmark.")(ctx, req)
			},
		}}

		env := newTestEnv(t, fakeLLM, []client.Object{root, peer})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: root.Name}}

		res, err := env.reconciler.Reconcile(t.Context(), req)
		if err != nil {
			t.Fatalf("Reconcile (yield): %v", err)
		}
		if res.RequeueAfter != 5*time.Second {
			t.Errorf("RequeueAfter = %v, want 5s", res.RequeueAfter)
		}
		cur := env.getSession(t, root.Name)
		if cur.Status.Phase != herorunv1alpha1.SessionPhaseWaiting {
			t.Fatalf("phase = %q, want Waiting", cur.Status.Phase)
		}
		wf := cur.Status.WaitFor
		if wf == nil || wf.WakeAt == nil || cur.Status.WaitingUntil == nil || !cur.Status.WaitingUntil.Equal(wf.WakeAt) {
			t.Fatalf("WaitFor=%+v WaitingUntil=%v, want matching WakeAt", wf, cur.Status.WaitingUntil)
		}
		if wf.Cron != "0 */6 * * *" || !wf.Messages || !wf.ChildSessions ||
			!slices.Equal(wf.PullRequests, []herorunv1alpha1.PullRequestWait{{Repository: root.Spec.Repository, Number: 42}}) {
			t.Errorf("unexpected WaitFor: %+v", wf)
		}

		// Subsequent Reconcile before WakeAt with no events returns remaining RequeueAfter without calling LLM.
		env.now = env.now.Add(2 * time.Second)
		res, err = env.reconciler.Reconcile(t.Context(), req)
		if err != nil {
			t.Fatalf("Reconcile (still waiting): %v", err)
		}
		if res.RequeueAfter != 3*time.Second {
			t.Errorf("RequeueAfter before WakeAt = %v, want 3s", res.RequeueAfter)
		}
		if fakeLLM.calls != 1 {
			t.Fatalf("LLM calls while waiting = %d, want 1", fakeLLM.calls)
		}

		// Deliver a SessionMessage and reconcile with a fresh Reconciler (simulating control-plane restart).
		if err := env.reconciler.sendMessage(t.Context(), peer, root.Name, "benchmark ready"); err != nil {
			t.Fatalf("sendMessage: %v", err)
		}
		fresh, err := NewReconciler(env.reconciler.opts)
		if err != nil {
			t.Fatalf("NewReconciler (fresh): %v", err)
		}
		if res, err = fresh.Reconcile(t.Context(), req); err != nil || res != (reconcile.Result{}) {
			t.Fatalf("fresh Reconcile = (%+v, %v), want empty result and nil error", res, err)
		}
		if fakeLLM.calls != 2 {
			t.Errorf("LLM calls = %d, want 2", fakeLLM.calls)
		}
		if waitToolResult != "A message arrived." {
			t.Errorf("wait tool result = %q, want %q", waitToolResult, "A message arrived.")
		}
		if !sawDeliveredMsg {
			t.Errorf("second model call did not receive delivered SessionMessage")
		}
		final := env.getSession(t, root.Name)
		if final.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || final.Status.WaitingUntil != nil || final.Status.WaitFor != nil {
			t.Errorf("final status = %+v, want Succeeded with nil WaitingUntil and WaitFor", final.Status)
		}
	})

	t.Run("wakes on WakeAt timeout across restart and omits RequeueAfter for PR-only wait", func(t *testing.T) {
		const runID = "run-wait-timeout"
		root := pendingSession("waittimeout", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			Repository:    "https://github.com/gke-labs/test-repo",
			InitialPrompt: "Wait for timeout then PR.",
		})
		root.UID = "waittimeout-uid"
		peer := pendingSession("waitpeer2", herorunv1alpha1.SessionSpec{RunID: runID})

		var firstWaitResult, secondWaitResult string
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolCallReply("call-w-1", "wait", map[string]any{"timeout": "1h"}),
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "call-w-1" && m.Content != nil {
						firstWaitResult = *m.Content
					}
				}
				return toolCallReply("call-w-2", "wait", map[string]any{"pull_requests": []int{7}})(ctx, req)
			},
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "call-w-2" && m.Content != nil {
						secondWaitResult = *m.Content
					}
				}
				return textReply("All done.")(ctx, req)
			},
		}}

		env := newTestEnv(t, fakeLLM, []client.Object{root, peer})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: root.Name}}

		res, err := env.reconciler.Reconcile(t.Context(), req)
		if err != nil || res.RequeueAfter != time.Hour {
			t.Fatalf("first Reconcile = (%+v, %v), want RequeueAfter=1h", res, err)
		}

		// Advance clock past WakeAt and resume with a fresh Reconciler.
		env.now = env.now.Add(time.Hour)
		fresh, err := NewReconciler(env.reconciler.opts)
		if err != nil {
			t.Fatalf("NewReconciler: %v", err)
		}
		res, err = fresh.Reconcile(t.Context(), req)
		if err != nil || res != (reconcile.Result{}) {
			t.Fatalf("PR-only wait Reconcile = (%+v, %v), want empty result (WakeAt nil)", res, err)
		}
		if !strings.Contains(firstWaitResult, "Timed out at") {
			t.Errorf("firstWaitResult = %q, want Timed out at ...", firstWaitResult)
		}
		cur := env.getSession(t, root.Name)
		if cur.Status.Phase != herorunv1alpha1.SessionPhaseWaiting || cur.Status.WaitFor == nil || cur.Status.WaitFor.WakeAt != nil {
			t.Fatalf("PR-only status = %+v, want Waiting with nil WakeAt", cur.Status)
		}

		// Reconciling again with no events returns empty result without calling LLM.
		if res, err = fresh.Reconcile(t.Context(), req); err != nil || res != (reconcile.Result{}) {
			t.Fatalf("idle PR-only Reconcile = (%+v, %v), want empty result", res, err)
		}
		if fakeLLM.calls != 2 {
			t.Fatalf("LLM calls = %d, want 2", fakeLLM.calls)
		}

		// Message wakes the PR-only wait and finishes cleanly.
		if err := fresh.sendMessage(t.Context(), peer, root.Name, "pr merged"); err != nil {
			t.Fatalf("sendMessage: %v", err)
		}
		if res, err = fresh.Reconcile(t.Context(), req); err != nil || res != (reconcile.Result{}) {
			t.Fatalf("final Reconcile = (%+v, %v), want empty result", res, err)
		}
		if secondWaitResult != "A message arrived." {
			t.Errorf("secondWaitResult = %q, want A message arrived.", secondWaitResult)
		}
		if got := env.getSession(t, root.Name); got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded {
			t.Errorf("final phase = %q, want Succeeded", got.Status.Phase)
		}
	})

	t.Run("wakes only on direct child terminal phase, reports once across restart, and respects deadline", func(t *testing.T) {
		const runID = "run-wait-child"
		t0 := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
		dl := metav1.NewTime(t0.Add(10 * time.Second))
		root := pendingSession("wparent", herorunv1alpha1.SessionSpec{RunID: runID, InitialPrompt: "Wait for children.", Deadline: &dl})
		childA := pendingSession("wchilda", herorunv1alpha1.SessionSpec{RunID: runID, Parent: root.Name, Ancestors: []string{root.Name}, InitialPrompt: "A"})
		childB := pendingSession("wchildb", herorunv1alpha1.SessionSpec{RunID: runID, Parent: root.Name, Ancestors: []string{root.Name}, InitialPrompt: "B"})
		grandchild := pendingSession("wgrand", herorunv1alpha1.SessionSpec{RunID: runID, Parent: childA.Name, Ancestors: []string{root.Name, childA.Name}, InitialPrompt: "G"})

		var firstWaitResult string
		routerLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				var prompt string
				for _, m := range req.Messages {
					if m.Role == "user" && m.Content != nil {
						prompt = *m.Content
						break
					}
				}
				if prompt != "Wait for children." {
					return textReply("Done.")(ctx, req)
				}
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "call-wc-1" && m.Content != nil {
						firstWaitResult = *m.Content
						return toolCallReply("call-wc-2", "wait", map[string]any{"timeout": "30s"})(ctx, req)
					}
				}
				return toolCallReply("call-wc-1", "wait", map[string]any{"timeout": "5s"})(ctx, req)
			},
		}}
		env := newTestEnv(t, routerLLM, []client.Object{root, childA, childB, grandchild})
		rootReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: root.Name}}

		// Root yields on first wait.
		res, err := env.reconciler.Reconcile(t.Context(), rootReq)
		if err != nil || res.RequeueAfter != 5*time.Second {
			t.Fatalf("first root Reconcile = (%+v, %v), want RequeueAfter=5s", res, err)
		}

		// Reconciling direct childB wakes root across a fresh Reconciler; root calls wait again (capped to deadline).
		if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: childB.Name},
		}); err != nil {
			t.Fatalf("Reconcile childB: %v", err)
		}
		fresh, err := NewReconciler(env.reconciler.opts)
		if err != nil {
			t.Fatalf("NewReconciler: %v", err)
		}
		res, err = fresh.Reconcile(t.Context(), rootReq)
		if err != nil || res.RequeueAfter != 10*time.Second {
			t.Fatalf("second root Reconcile = (%+v, %v), want RequeueAfter=10s (capped by deadline)", res, err)
		}
		if firstWaitResult != "Child session wchildb stopped." {
			t.Errorf("firstWaitResult = %q, want Child session wchildb stopped.", firstWaitResult)
		}

		// Reconciling grandchild does NOT wake root, and childB is not reported a second time.
		if _, err := fresh.Reconcile(t.Context(), reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: grandchild.Name},
		}); err != nil {
			t.Fatalf("Reconcile grandchild: %v", err)
		}
		callsBefore := routerLLM.calls
		env.now = env.now.Add(2 * time.Second)
		res, err = fresh.Reconcile(t.Context(), rootReq)
		if err != nil || res.RequeueAfter != 8*time.Second {
			t.Fatalf("root Reconcile after grandchild = (%+v, %v), want RequeueAfter=8s", res, err)
		}
		if routerLLM.calls != callsBefore {
			t.Errorf("LLM called %d times after grandchild stopped, want 0", routerLLM.calls-callsBefore)
		}

		// Passing spec.deadline fails the waiting session with DeadlineExceeded without calling LLM.
		env.now = dl.Time
		res, err = fresh.Reconcile(t.Context(), rootReq)
		if err != nil || res != (reconcile.Result{}) {
			t.Fatalf("deadline Reconcile = (%+v, %v), want empty result", res, err)
		}
		if routerLLM.calls != callsBefore {
			t.Errorf("LLM called after deadline passed")
		}
		final := env.getSession(t, root.Name)
		if final.Status.Phase != herorunv1alpha1.SessionPhaseFailed || final.Status.Outcome != herorunv1alpha1.SessionOutcomeDeadlineExceeded || final.Status.WaitFor != nil || final.Status.WaitingUntil != nil {
			t.Errorf("final status = %+v, want Failed/DeadlineExceeded with nil wait fields", final.Status)
		}
	})

	t.Run("buildWaitFor computes earliest WakeAt across timeout, until, cron, pull_requests, and deadline", func(t *testing.T) {
		now := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
		dl := metav1.NewTime(now.Add(3 * time.Hour))
		obj := pendingSession("wbuild", herorunv1alpha1.SessionSpec{
			RunID:      "run-build",
			Repository: "https://github.com/gke-labs/test-repo",
		})

		// Empty request defaults to DefaultWaitTimeout.
		wf, capped, err := buildWaitFor(now, obj, ao.WaitRequest{})
		if err != nil || capped || wf.WakeAt == nil || !wf.WakeAt.Time.Equal(now.Add(ao.DefaultWaitTimeout)) {
			t.Fatalf("empty req: wf=%+v capped=%v err=%v", wf, capped, err)
		}

		// PR-only wait leaves WakeAt nil when no deadline is set.
		wf, capped, err = buildWaitFor(now, obj, ao.WaitRequest{PullRequests: []int{7}})
		if err != nil || capped || wf.WakeAt != nil || len(wf.PullRequests) != 1 || wf.PullRequests[0].Number != 7 {
			t.Fatalf("pr-only req: wf=%+v capped=%v err=%v", wf, capped, err)
		}

		// Earliest of timeout (4h), until (1h), cron (12:00 = 2h), and deadline (3h) is until (1h).
		obj.Spec.Deadline = &dl
		until := now.Add(time.Hour)
		wf, capped, err = buildWaitFor(now, obj, ao.WaitRequest{
			Timeout: 4 * time.Hour,
			Until:   until,
			Cron:    "0 */6 * * *",
		})
		if err != nil || capped || wf.WakeAt == nil || !wf.WakeAt.Time.Equal(until) || wf.Cron != "0 */6 * * *" {
			t.Fatalf("combined req: wf=%+v capped=%v err=%v", wf, capped, err)
		}

		// Deadline earlier than cron caps WakeAt and sets cappedByDeadline.
		wf, capped, err = buildWaitFor(now, obj, ao.WaitRequest{Cron: "0 18 * * *"})
		if err != nil || !capped || wf.WakeAt == nil || !wf.WakeAt.Time.Equal(dl.Time) {
			t.Fatalf("deadline-capped cron: wf=%+v capped=%v err=%v", wf, capped, err)
		}
	})

	t.Run("watch predicates enqueue parent on child terminal transition and message creation", func(t *testing.T) {
		env := newTestEnv(t, &scriptedLLM{}, nil)
		childPred := env.reconciler.childSessionPredicate()
		msgPred := env.reconciler.sessionMessagePredicate()

		// Non-terminal child update does not trigger reconcile.
		oldChild := pendingSession("predchild", herorunv1alpha1.SessionSpec{Parent: "predparent"})
		runningChild := oldChild.DeepCopy()
		runningChild.Status.Phase = herorunv1alpha1.SessionPhaseRunning
		if childPred.Update(event.UpdateEvent{ObjectOld: oldChild, ObjectNew: runningChild}) {
			t.Errorf("non-terminal child update should not pass childSessionPredicate")
		}

		// Terminal child update passes predicate so Owns(&Session{}) enqueues parent.
		doneChild := runningChild.DeepCopy()
		doneChild.Status.Phase = herorunv1alpha1.SessionPhaseSucceeded
		if !childPred.Update(event.UpdateEvent{ObjectOld: runningChild, ObjectNew: doneChild}) {
			t.Errorf("terminal child update should pass childSessionPredicate")
		}

		// SessionMessage creation passes predicate so Owns(&SessionMessage{}) enqueues target.
		msg := newSessionMessage("predmsg", env.now, herorunv1alpha1.SessionMessageSpec{SessionName: "predparent", Text: "hi"})
		if !msgPred.Create(event.CreateEvent{Object: msg}) {
			t.Errorf("SessionMessage create should pass sessionMessagePredicate")
		}
	})

	t.Run("polls watched pull requests via PRPoller, records ObservedVersion, and wakes on version or state changes", func(t *testing.T) {
		const repoURL = "https://github.com/gke-labs/test-repo"
		captureWaitResult := func(callID string, out *string) func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			return func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == callID && m.Content != nil {
						*out = *m.Content
					}
				}
				return textReply("Done.")(ctx, req)
			}
		}

		// Case 1: Warm cache populates ObservedVersion on enter; open-PR version change wakes session.
		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 42, State: "open", HeadSHA: "sha-v1"}})
		poller := forge.NewPRPoller(forge.PRPollerOptions{
			ForgeFor: func(string) (forge.Forge, error) { return fakeForge, nil },
		})
		if err := poller.PollRepo(t.Context(), repoURL); err != nil {
			t.Fatalf("PollRepo: %v", err)
		}
		initialSnap, ok := poller.Get(repoURL, 42)
		if !ok {
			t.Fatal("expected PR #42 in poller cache")
		}

		root := pendingSession("waitpr", herorunv1alpha1.SessionSpec{
			RunID: "run-wait-pr", Repository: repoURL, InitialPrompt: "Wait for PR #42.",
		})
		var waitResult string
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolCallReply("call-w-pr", "wait", map[string]any{"pull_requests": []int{42}}),
			captureWaitResult("call-w-pr", &waitResult),
		}}
		env := newTestEnv(t, fakeLLM, []client.Object{root}, func(opts *Options) {
			opts.PRPoller = poller
		})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: root.Name}}

		res, err := env.reconciler.Reconcile(t.Context(), req)
		if err != nil || res.RequeueAfter != defaultPRPollInterval {
			t.Fatalf("first Reconcile = (%+v, %v), want RequeueAfter=%v", res, err, defaultPRPollInterval)
		}
		cur := env.getSession(t, root.Name)
		if cur.Status.Phase != herorunv1alpha1.SessionPhaseWaiting || cur.Status.WaitFor == nil || cur.Status.WaitFor.WakeAt != nil {
			t.Fatalf("status = %+v, want Waiting with nil WakeAt", cur.Status)
		}
		if len(cur.Status.WaitFor.PullRequests) != 1 || cur.Status.WaitFor.PullRequests[0].ObservedVersion != initialSnap.Version {
			t.Fatalf("PullRequests = %+v, want ObservedVersion=%q", cur.Status.WaitFor.PullRequests, initialSnap.Version)
		}
		if res, err = env.reconciler.Reconcile(t.Context(), req); err != nil || res.RequeueAfter != defaultPRPollInterval || fakeLLM.calls != 1 {
			t.Fatalf("unchanged-PR Reconcile = (%+v, %v) calls=%d, want RequeueAfter=%v calls=1", res, err, fakeLLM.calls, defaultPRPollInterval)
		}

		// PR stays open but receives a new commit -> cached version changes and wakes the session.
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 42, State: "open", HeadSHA: "sha-v2"}})
		if err := poller.PollOnce(t.Context()); err != nil {
			t.Fatalf("PollOnce: %v", err)
		}
		if res, err = env.reconciler.Reconcile(t.Context(), req); err != nil || res != (reconcile.Result{}) {
			t.Fatalf("updated-PR Reconcile = (%+v, %v), want empty result and nil error", res, err)
		}
		if waitResult != "Pull request #42 was updated." {
			t.Errorf("waitResult = %q, want %q", waitResult, "Pull request #42 was updated.")
		}
		if got := env.getSession(t, root.Name); got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded {
			t.Errorf("final phase = %q, want Succeeded", got.Status.Phase)
		}

		// Case 2: Cold cache leaves ObservedVersion empty, caps WakeAt to poller interval, tolerates errors, and wakes on merge.
		const pollInterval = 30 * time.Second
		var forgeErr error
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 7, State: "open", HeadSHA: "sha-7a"}})
		poller2 := forge.NewPRPoller(forge.PRPollerOptions{
			PollInterval: pollInterval,
			ForgeFor: func(string) (forge.Forge, error) {
				if forgeErr != nil {
					return nil, forgeErr
				}
				return fakeForge, nil
			},
		})
		root2 := pendingSession("waitprerr", herorunv1alpha1.SessionSpec{
			RunID: "run-wait-pr-err", Repository: repoURL, InitialPrompt: "Wait for PR #7.",
		})
		var waitResult2 string
		fakeLLM2 := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolCallReply("call-w-pr-err", "wait", map[string]any{"timeout": "1h", "pull_requests": []int{7}}),
			captureWaitResult("call-w-pr-err", &waitResult2),
		}}
		env2 := newTestEnv(t, fakeLLM2, []client.Object{root2}, func(opts *Options) {
			opts.PRPoller = poller2
		})
		req2 := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: root2.Name}}

		if res, err = env2.reconciler.Reconcile(t.Context(), req2); err != nil || res.RequeueAfter != pollInterval {
			t.Fatalf("yield Reconcile = (%+v, %v), want RequeueAfter=%v", res, err, pollInterval)
		}
		if cur := env2.getSession(t, root2.Name); cur.Status.WaitFor.PullRequests[0].ObservedVersion != "" {
			t.Errorf("cold-cache ObservedVersion = %q, want empty", cur.Status.WaitFor.PullRequests[0].ObservedVersion)
		}

		// Transient poller errors keep session waiting.
		forgeErr = errors.New("forge unavailable")
		_ = poller2.PollOnce(t.Context())
		if res, err = env2.reconciler.Reconcile(t.Context(), req2); err != nil || res.RequeueAfter != pollInterval || fakeLLM2.calls != 1 {
			t.Fatalf("error Reconcile = (%+v, %v) calls=%d, want RequeueAfter=%v calls=1", res, err, fakeLLM2.calls, pollInterval)
		}

		// Empty ObservedVersion + empty pr.Repository falls back to spec.repository and wakes on non-open state.
		forgeErr = nil
		s := env2.getSession(t, root2.Name)
		s.Status.WaitFor.PullRequests = []herorunv1alpha1.PullRequestWait{{Number: 7}}
		if err := env2.client.Status().Update(t.Context(), s); err != nil {
			t.Fatalf("Status().Update: %v", err)
		}
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 7, State: "closed", Merged: true, HeadSHA: "sha-7a"}})
		if err := poller2.PollOnce(t.Context()); err != nil {
			t.Fatalf("PollOnce merged: %v", err)
		}
		if res, err = env2.reconciler.Reconcile(t.Context(), req2); err != nil || res != (reconcile.Result{}) {
			t.Fatalf("merged-PR Reconcile = (%+v, %v), want empty result and nil error", res, err)
		}
		if waitResult2 != "Pull request #7 is now merged." {
			t.Errorf("waitResult2 = %q, want %q", waitResult2, "Pull request #7 is now merged.")
		}
		if got := env2.getSession(t, root2.Name); got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded {
			t.Errorf("final phase = %q, want Succeeded", got.Status.Phase)
		}
	})

	t.Run("enqueues prEvents on PR update and stops after resume or termination", func(t *testing.T) {
		const repoURL = "https://github.com/gke-labs/test-repo"
		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 42, State: "open", HeadSHA: "sha-v1"}})
		poller := forge.NewPRPoller(forge.PRPollerOptions{
			ForgeFor: func(string) (forge.Forge, error) { return fakeForge, nil },
		})
		if err := poller.PollRepo(t.Context(), repoURL); err != nil {
			t.Fatalf("PollRepo: %v", err)
		}

		dl := metav1.NewTime(time.Date(2026, 11, 24, 12, 10, 0, 0, time.UTC))
		sessResume := pendingSession("waitnotify", herorunv1alpha1.SessionSpec{
			RunID: "run-pr-ev", Repository: repoURL, InitialPrompt: "Resume session.",
		})
		sessTerm := pendingSession("waitterm", herorunv1alpha1.SessionSpec{
			RunID: "run-pr-ev", Repository: repoURL, InitialPrompt: "Terminate session.", Deadline: &dl,
		})
		routerLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "call-w-ev" {
						return toolCallReply("call-w-timer", "wait", map[string]any{"timeout": "1h"})(ctx, req)
					}
				}
				return toolCallReply("call-w-ev", "wait", map[string]any{"pull_requests": []int{42}})(ctx, req)
			},
		}}
		env := newTestEnv(t, routerLLM, []client.Object{sessResume, sessTerm}, func(opts *Options) {
			opts.PRPoller = poller
		})
		drainEvents := func() []types.NamespacedName {
			var got []types.NamespacedName
			for {
				select {
				case ev := <-env.reconciler.prEvents:
					got = append(got, client.ObjectKeyFromObject(ev.Object))
				default:
					return got
				}
			}
		}

		resumeReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sessResume.Name}}
		termReq := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sessTerm.Name}}
		for _, req := range []reconcile.Request{resumeReq, termReq} {
			if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("Reconcile(%s): %v", req.Name, err)
			}
		}

		// Unchanged poll emits no events.
		if err := poller.PollOnce(t.Context()); err != nil {
			t.Fatalf("unchanged PollOnce: %v", err)
		}
		if got := drainEvents(); len(got) != 0 {
			t.Fatalf("events on unchanged poll = %v, want none", got)
		}

		// PR update enqueues both waiting sessions.
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 42, State: "open", HeadSHA: "sha-v2"}})
		if err := poller.PollOnce(t.Context()); err != nil {
			t.Fatalf("updated PollOnce: %v", err)
		}
		wantBoth := []types.NamespacedName{resumeReq.NamespacedName, termReq.NamespacedName}
		if got := drainEvents(); !slices.Equal(got, wantBoth) {
			t.Fatalf("events after PR update = %v, want %v", got, wantBoth)
		}

		// Resuming waitnotify into a non-PR wait stops future PR events for it.
		if _, err := env.reconciler.Reconcile(t.Context(), resumeReq); err != nil {
			t.Fatalf("Reconcile resume: %v", err)
		}
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 42, State: "open", HeadSHA: "sha-v3"}})
		if err := poller.PollOnce(t.Context()); err != nil {
			t.Fatalf("PollOnce after resume: %v", err)
		}
		if got := drainEvents(); !slices.Equal(got, []types.NamespacedName{termReq.NamespacedName}) {
			t.Fatalf("events after waitnotify resumed = %v, want [%v]", got, termReq.NamespacedName)
		}

		// Reaching a terminal phase (deadline exceeded) stops future PR events for waitterm.
		env.now = dl.Time
		if _, err := env.reconciler.Reconcile(t.Context(), termReq); err != nil {
			t.Fatalf("Reconcile terminal: %v", err)
		}
		if got := env.getSession(t, sessTerm.Name); got.Status.Phase != herorunv1alpha1.SessionPhaseFailed {
			t.Fatalf("waitterm phase = %q, want Failed", got.Status.Phase)
		}
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 42, State: "open", HeadSHA: "sha-v4"}})
		if err := poller.PollOnce(t.Context()); err != nil {
			t.Fatalf("PollOnce after terminal: %v", err)
		}
		if got := drainEvents(); len(got) != 0 {
			t.Fatalf("events after terminal = %v, want none", got)
		}
	})
}

func TestReconcile_CascadingCancellation(t *testing.T) {
	t.Run("parent terminal phase cancels active, waiting, pending children and grandchildren without touching completed children", func(t *testing.T) {
		const runID = "run-cascade"
		parent := pendingSession("cascparent", herorunv1alpha1.SessionSpec{RunID: runID, InitialPrompt: "Finish fast."})
		activeChild := pendingSession("cascactive", herorunv1alpha1.SessionSpec{RunID: runID, Parent: parent.Name, Ancestors: []string{parent.Name}, InitialPrompt: "Block in LLM."})
		waitingChild := pendingSession("cascwaiting", herorunv1alpha1.SessionSpec{RunID: runID, Parent: parent.Name, Ancestors: []string{parent.Name}, InitialPrompt: "Block in wait."})
		pendingChild := pendingSession("cascpending", herorunv1alpha1.SessionSpec{RunID: runID, Parent: parent.Name, Ancestors: []string{parent.Name}, InitialPrompt: "Never started."})
		grandchild := pendingSession("cascgrand", herorunv1alpha1.SessionSpec{RunID: runID, Parent: activeChild.Name, Ancestors: []string{parent.Name, activeChild.Name}, InitialPrompt: "Grandchild."})
		doneChild := pendingSession("cascdone", herorunv1alpha1.SessionSpec{RunID: runID, Parent: parent.Name, Ancestors: []string{parent.Name}})
		doneChild.Status.Phase = herorunv1alpha1.SessionPhaseSucceeded
		doneChild.Status.Outcome = herorunv1alpha1.SessionOutcomeCompleted
		otherRun := pendingSession("cascother", herorunv1alpha1.SessionSpec{RunID: "unrelated-run"})

		activeEntered := make(chan struct{})
		activeCtxCanceled := make(chan struct{})

		// Route LLM behavior by initial prompt so concurrent reconciles are deterministic.
		routerLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				var prompt string
				for _, m := range req.Messages {
					if m.Role == "user" && m.Content != nil {
						prompt = *m.Content
						break
					}
				}
				switch prompt {
				case "Block in LLM.":
					close(activeEntered)
					<-ctx.Done()
					close(activeCtxCanceled)
					return nil, ctx.Err()
				case "Block in wait.":
					return toolCallReply("call-w-casc", "wait", map[string]any{"timeout": "30s"})(ctx, req)
				default:
					return textReply("Parent done.")(ctx, req)
				}
			},
		}}

		env := newTestEnv(t, routerLLM, []client.Object{parent, activeChild, waitingChild, pendingChild, grandchild, doneChild, otherRun})

		// waitingChild yields immediately without holding a goroutine.
		res, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: waitingChild.Name},
		})
		if err != nil || res.RequeueAfter != 30*time.Second {
			t.Fatalf("waitingChild Reconcile = (%+v, %v), want RequeueAfter=30s", res, err)
		}
		if cur := env.getSession(t, waitingChild.Name); cur.Status.Phase != herorunv1alpha1.SessionPhaseWaiting {
			t.Fatalf("waitingChild phase = %q, want Waiting", cur.Status.Phase)
		}

		type recRes struct {
			res reconcile.Result
			err error
		}
		activeDone := make(chan recRes, 1)
		go func() {
			res, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
				NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: activeChild.Name},
			})
			activeDone <- recRes{res, err}
		}()

		<-activeEntered

		// Parent finishes; cascading cancellation must cancel all non-terminal descendants.
		if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: parent.Name},
		}); err != nil {
			t.Fatalf("Reconcile parent: %v", err)
		}

		select {
		case <-activeCtxCanceled:
		case <-time.After(2 * time.Second):
			t.Fatal("active child context was not canceled when parent finished")
		}
		select {
		case r := <-activeDone:
			if r.err != nil || r.res != (reconcile.Result{}) {
				t.Errorf("activeChild Reconcile = (%+v, %v), want empty result and nil error", r.res, r.err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for activeChild Reconcile to exit")
		}

		for _, name := range []string{activeChild.Name, waitingChild.Name, pendingChild.Name, grandchild.Name} {
			got := env.getSession(t, name)
			if got.Status.Phase != herorunv1alpha1.SessionPhaseCanceled || got.Status.Outcome != herorunv1alpha1.SessionOutcomeCanceled {
				t.Errorf("%s status = (%q, %q), want (Canceled, Canceled)", name, got.Status.Phase, got.Status.Outcome)
			}
			if got.Status.FinishedAt == nil || got.Status.WaitingUntil != nil || got.Status.WaitFor != nil {
				t.Errorf("%s FinishedAt=%v WaitingUntil=%v WaitFor=%v, want non-nil FinishedAt and nil wait fields", name, got.Status.FinishedAt, got.Status.WaitingUntil, got.Status.WaitFor)
			}
		}
		if got := env.getSession(t, doneChild.Name); got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomeCompleted {
			t.Errorf("already-completed child was overwritten: %+v", got.Status)
		}
		if got := env.getSession(t, otherRun.Name); got.Status.Phase != herorunv1alpha1.SessionPhasePending {
			t.Errorf("unrelated run session was modified: %+v", got.Status)
		}
	})

	t.Run("reconciling a pending child whose parent is already terminal marks it Canceled without calling LLM", func(t *testing.T) {
		const runID = "run-orphan"
		parent := pendingSession("termParent", herorunv1alpha1.SessionSpec{RunID: runID})
		parent.Status.Phase = herorunv1alpha1.SessionPhaseFailed
		parent.Status.Outcome = herorunv1alpha1.SessionOutcomeFailed
		child := pendingSession("orphanChild", herorunv1alpha1.SessionSpec{
			RunID:         runID,
			Parent:        parent.Name,
			Ancestors:     []string{parent.Name},
			InitialPrompt: "Should not run.",
		})

		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			textReply("must not run"),
		}}
		env := newTestEnv(t, fakeLLM, []client.Object{parent, child})

		if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: child.Name},
		}); err != nil {
			t.Fatalf("Reconcile orphan child: %v", err)
		}
		if fakeLLM.calls != 0 {
			t.Errorf("LLM calls = %d, want 0", fakeLLM.calls)
		}
		got := env.getSession(t, child.Name)
		if got.Status.Phase != herorunv1alpha1.SessionPhaseCanceled || got.Status.Outcome != herorunv1alpha1.SessionOutcomeCanceled {
			t.Errorf("orphan child status = %+v, want Canceled/Canceled", got.Status)
		}
	})
}

func TestReconcile_IgnoresUnregisteredRepo(t *testing.T) {
	sessObj := pendingSession("other-repo-sess", herorunv1alpha1.SessionSpec{
		RunID:         "run-other",
		Repository:    "https://github.com/gke-labs/unregistered-repo",
		InitialPrompt: "Should not run.",
	})
	fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
		textReply("must not run"),
	}}
	stateStore := state.NewFileStore(t.TempDir())
	env := newTestEnv(t, fakeLLM, []client.Object{sessObj}, func(o *Options) {
		o.StateStore = stateStore
	})

	if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
		NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sessObj.Name},
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if fakeLLM.calls != 0 {
		t.Errorf("LLM calls = %d, want 0", fakeLLM.calls)
	}
	got := env.getSession(t, sessObj.Name)
	if got.Status.Phase != herorunv1alpha1.SessionPhasePending {
		t.Errorf("status phase = %q, want %q (untouched)", got.Status.Phase, herorunv1alpha1.SessionPhasePending)
	}
}

func TestReconcile_GetPullRequest(t *testing.T) {
	const repoURL = "https://github.com/gke-labs/test-repo"

	run := func(t *testing.T, name string, spec herorunv1alpha1.SessionSpec, forgeFor func(string) (forge.Forge, error), handlers ...func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error)) {
		t.Helper()
		sess := pendingSession(name, spec)
		env := newTestEnv(t, &scriptedLLM{handlers: handlers}, []client.Object{sess}, func(o *Options) { o.ForgeFor = forgeFor })
		if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sess.Name},
		}); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if got := env.getSession(t, sess.Name); got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded {
			t.Fatalf("phase = %q (err=%q), want Succeeded", got.Status.Phase, got.Status.Error)
		}
	}
	captureTool := func(callID string, out *string) func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
		return func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == callID && m.Content != nil {
					*out = *m.Content
				}
			}
			return textReply("Done.")(ctx, req)
		}
	}

	t.Run("run-scoped session reads details from FakeForge", func(t *testing.T) {
		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 42, Title: "Reduce allocations", State: "open"}})
		fakeForge.SetPullRequestComments(repoURL, 42, []forge.PullRequestComment{{ID: 10, Author: "alice", Body: "Looks promising"}})
		fakeForge.SetPullRequestReviewComments(repoURL, 42, []forge.PullRequestReviewComment{{ID: 20, Author: "bob", Path: "main.go", Line: 12, Body: "Avoid copy"}})
		fakeForge.SetPullRequestReviews(repoURL, 42, []forge.PullRequestReview{{ID: 30, Author: "bob", State: "CHANGES_REQUESTED"}})
		fakeForge.SetPullRequestChecks(repoURL, 42, []forge.CheckRun{{Name: "test", Status: "completed", Conclusion: "failure"}})

		var toolResult string
		run(t, "getprok", herorunv1alpha1.SessionSpec{RunID: "run-getpr", Repository: repoURL, InitialPrompt: "Inspect PR #42."},
			func(string) (forge.Forge, error) { return fakeForge, nil },
			toolCallReply("call-pr-1", "get_pull_request", map[string]any{"number": 42}),
			captureTool("call-pr-1", &toolResult),
		)
		var got forge.PullRequestDetails
		if err := json.Unmarshal([]byte(toolResult), &got); err != nil {
			t.Fatalf("unmarshal result %q: %v", toolResult, err)
		}
		if got.Number != 42 || len(got.Comments) != 1 || len(got.ReviewComments) != 1 ||
			got.ReviewComments[0].ID != 20 || len(got.Reviews) != 1 || len(got.Checks) != 1 {
			t.Errorf("unexpected details: %+v", got)
		}
	})

	t.Run("run-scoped session lists PRs from FakeForge", func(t *testing.T) {
		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{
			{Number: 1, Title: "Merged", State: "closed", Merged: true, Head: "auto-optimizer/g/1"},
			{Number: 2, Title: "Open", State: "open", Head: "auto-optimizer/g/2"},
		})
		var toolResult string
		run(t, "listprok", herorunv1alpha1.SessionSpec{RunID: "run-listpr", Repository: repoURL, InitialPrompt: "List PRs."},
			func(string) (forge.Forge, error) { return fakeForge, nil },
			toolCallReply("call-lpr-1", "list_pull_requests", map[string]any{"state": "closed"}),
			captureTool("call-lpr-1", &toolResult),
		)
		var got []ao.PullRequestSummary
		if err := json.Unmarshal([]byte(toolResult), &got); err != nil {
			t.Fatalf("unmarshal %q: %v", toolResult, err)
		}
		if len(got) != 1 || got[0].Number != 1 || !got[0].Merged {
			t.Errorf("got = %+v, want [PR #1 merged]", got)
		}
	})

	t.Run("unsupported forge returns clear tool error", func(t *testing.T) {
		var getResult, listResult string
		run(t, "getprunsupported", herorunv1alpha1.SessionSpec{RunID: "run-getpr-err", Repository: repoURL, InitialPrompt: "Inspect PR #42."},
			func(string) (forge.Forge, error) { return forge.NewGitRemote(), nil },
			toolCallReply("call-pr-err", "get_pull_request", map[string]any{"number": 42}),
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				_, _ = captureTool("call-pr-err", &getResult)(ctx, req)
				return toolCallReply("call-lpr-err", "list_pull_requests", map[string]any{})(ctx, req)
			},
			captureTool("call-lpr-err", &listResult),
		)
		if !strings.Contains(getResult, "does not support reading pull requests") {
			t.Errorf("get result = %q, want unsupported reader error", getResult)
		}
		if !strings.Contains(listResult, "does not support listing pull requests") {
			t.Errorf("list result = %q, want unsupported lister error", listResult)
		}
	})

	t.Run("omitted for standalone sessions or nil ForgeFor", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			runID    string
			forgeFor func(string) (forge.Forge, error)
		}{
			{"standalone", "", func(string) (forge.Forge, error) { return forge.NewFake(), nil }},
			{"nilforge", "run-noforge", nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var sawGet, sawList bool
				run(t, "getpr"+tc.name, herorunv1alpha1.SessionSpec{RunID: tc.runID, Repository: repoURL, InitialPrompt: "Hi."}, tc.forgeFor,
					func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
						sawGet = slices.ContainsFunc(req.Tools, func(tl llm.Tool) bool { return tl.Function.Name == "get_pull_request" })
						sawList = slices.ContainsFunc(req.Tools, func(tl llm.Tool) bool { return tl.Function.Name == "list_pull_requests" })
						return textReply("Done.")(ctx, req)
					},
				)
				if sawGet || sawList {
					t.Errorf("PR read tools should not be registered: get=%v list=%v", sawGet, sawList)
				}
			})
		}
	})
}

func TestReconcile_CreatePullRequestComment(t *testing.T) {
	const repoURL = "https://github.com/gke-labs/test-repo"

	run := func(t *testing.T, name string, spec herorunv1alpha1.SessionSpec, forgeFor func(string) (forge.Forge, error), handlers ...func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error)) {
		t.Helper()
		sess := pendingSession(name, spec)
		env := newTestEnv(t, &scriptedLLM{handlers: handlers}, []client.Object{sess}, func(o *Options) { o.ForgeFor = forgeFor })
		if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sess.Name},
		}); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if got := env.getSession(t, sess.Name); got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded {
			t.Fatalf("phase = %q (err=%q), want Succeeded", got.Status.Phase, got.Status.Error)
		}
	}
	captureTool := func(callID string, out *string) func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
		return func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == callID && m.Content != nil {
					*out = *m.Content
				}
			}
			return textReply("Done.")(ctx, req)
		}
	}

	t.Run("posts top-level and inline reply comments on auto-optimizer PR", func(t *testing.T) {
		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{
			{Number: 42, Title: "Speed up parser", Head: "auto-optimizer/bench/run-1", State: "open"},
		})
		fakeForge.SetPullRequestReviewComments(repoURL, 42, []forge.PullRequestReviewComment{
			{ID: 501, Author: "reviewer", Path: "parser.go", Line: 18, Body: "Check nil slice"},
		})

		var topResult, replyResult string
		run(t, "commentok", herorunv1alpha1.SessionSpec{RunID: "run-comment", Repository: repoURL, InitialPrompt: "Reply on PR #42."},
			func(string) (forge.Forge, error) { return fakeForge, nil },
			toolCallReply("call-top", "create_pull_request_comment", map[string]any{"number": 42, "body": "Addressed feedback."}),
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				for _, m := range req.Messages {
					if m.Role == "tool" && m.ToolCallID == "call-top" && m.Content != nil {
						topResult = *m.Content
					}
				}
				return toolCallReply("call-reply", "create_pull_request_comment", map[string]any{"number": 42, "body": "Added nil check.", "reply_to": 501})(ctx, req)
			},
			captureTool("call-reply", &replyResult),
		)

		var topSummary, replySummary struct {
			ID      int64  `json:"id"`
			Message string `json:"message"`
		}
		if err := json.Unmarshal([]byte(topResult), &topSummary); err != nil || topSummary.ID <= 0 {
			t.Fatalf("top-level result = %q (err=%v), want JSON with positive id", topResult, err)
		}
		if err := json.Unmarshal([]byte(replyResult), &replySummary); err != nil || replySummary.ID <= 0 {
			t.Fatalf("inline reply result = %q (err=%v), want JSON with positive id", replyResult, err)
		}

		details, err := fakeForge.GetPullRequest(t.Context(), repoURL, 42)
		if err != nil {
			t.Fatalf("GetPullRequest: %v", err)
		}
		if len(details.Comments) != 1 || details.Comments[0].ID != topSummary.ID || details.Comments[0].Body != "Addressed feedback." {
			t.Errorf("Comments = %+v, want single top-level comment", details.Comments)
		}
		if len(details.ReviewComments) != 2 || details.ReviewComments[1].ID != replySummary.ID ||
			details.ReviewComments[1].InReplyToID != 501 || details.ReviewComments[1].Body != "Added nil check." {
			t.Errorf("ReviewComments = %+v, want reply to 501", details.ReviewComments)
		}
	})

	t.Run("refuses non-auto-optimizer pull request", func(t *testing.T) {
		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{
			{Number: 99, Title: "Human PR", Head: "feature/human-change", State: "open"},
		})

		var toolResult string
		run(t, "commentrefuse", herorunv1alpha1.SessionSpec{RunID: "run-refuse", Repository: repoURL, InitialPrompt: "Comment on PR #99."},
			func(string) (forge.Forge, error) { return fakeForge, nil },
			toolCallReply("call-refuse", "create_pull_request_comment", map[string]any{"number": 99, "body": "Should fail."}),
			captureTool("call-refuse", &toolResult),
		)
		if !strings.Contains(toolResult, "refusing to comment") || !strings.Contains(toolResult, "auto-optimizer/") {
			t.Errorf("tool result = %q, want refusal referencing auto-optimizer/", toolResult)
		}
		details, err := fakeForge.GetPullRequest(t.Context(), repoURL, 99)
		if err != nil {
			t.Fatalf("GetPullRequest: %v", err)
		}
		if len(details.Comments) != 0 || len(details.ReviewComments) != 0 {
			t.Errorf("expected no comments posted on refused PR, got comments=%+v reviewComments=%+v", details.Comments, details.ReviewComments)
		}
	})

	t.Run("omitted for standalone sessions or nil ForgeFor", func(t *testing.T) {
		for _, tc := range []struct {
			name     string
			runID    string
			forgeFor func(string) (forge.Forge, error)
		}{
			{"standalone", "", func(string) (forge.Forge, error) { return forge.NewFake(), nil }},
			{"nilforge", "run-noforge", nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var sawTool bool
				run(t, "comment"+tc.name, herorunv1alpha1.SessionSpec{RunID: tc.runID, Repository: repoURL, InitialPrompt: "Hi."}, tc.forgeFor,
					func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
						sawTool = slices.ContainsFunc(req.Tools, func(tl llm.Tool) bool { return tl.Function.Name == "create_pull_request_comment" })
						return textReply("Done.")(ctx, req)
					},
				)
				if sawTool {
					t.Error("create_pull_request_comment should not be registered")
				}
			})
		}
	})
}

type localRepoSandbox struct {
	repoDir string
}

func (s *localRepoSandbox) ExecCommand(ctx context.Context, opts tools.ExecCommandOptions) (*tools.ExecCommandResult, error) {
	args := make([]string, len(opts.Command))
	for i, arg := range opts.Command {
		args[i] = strings.ReplaceAll(arg, "/workspace/repo", s.repoDir)
	}
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	cmd.Stdin = opts.Stdin
	var outBuf, errBuf bytes.Buffer
	if opts.Stdout != nil {
		cmd.Stdout = opts.Stdout
	} else {
		cmd.Stdout = &outBuf
	}
	if opts.Stderr != nil {
		cmd.Stderr = opts.Stderr
	} else {
		cmd.Stderr = &errBuf
	}
	err := cmd.Run()
	exitCode := 0
	if err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			return nil, err
		}
		exitCode = ee.ExitCode()
	}
	return &tools.ExecCommandResult{
		ExitCode: exitCode,
		Stdout:   outBuf.String(),
		Stderr:   errBuf.String(),
	}, nil
}

func runGitAs(t *testing.T, dir, name, email string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME="+name,
		"GIT_AUTHOR_EMAIL="+email,
		"GIT_COMMITTER_NAME="+name,
		"GIT_COMMITTER_EMAIL="+email,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v failed: %v\n%s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	return runGitAs(t, dir, "Auto Optimizer", "ao@example.com", args...)
}

func initTestPRRepo(t *testing.T, branch string) (string, string, string, string) {
	t.Helper()
	bareDir := filepath.Join(t.TempDir(), "remote.git")
	if err := os.MkdirAll(bareDir, 0o755); err != nil {
		t.Fatalf("MkdirAll bare: %v", err)
	}
	runGit(t, bareDir, "init", "--bare", "--initial-branch=main")
	remoteURL := "file://" + bareDir

	workDir := filepath.Join(t.TempDir(), "work")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatalf("MkdirAll work: %v", err)
	}
	runGit(t, workDir, "init", "--initial-branch=main")
	runGit(t, workDir, "remote", "add", "origin", remoteURL)
	if err := os.WriteFile(filepath.Join(workDir, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	runGit(t, workDir, "add", ".")
	runGit(t, workDir, "commit", "-m", "initial")
	baseSHA := runGit(t, workDir, "rev-parse", "HEAD")
	runGit(t, workDir, "push", "-u", "origin", "main")

	runGit(t, workDir, "checkout", "-b", branch)
	if err := os.WriteFile(filepath.Join(workDir, "main.go"), []byte("package main\n// v1\n"), 0o644); err != nil {
		t.Fatalf("WriteFile v1: %v", err)
	}
	runGit(t, workDir, "add", ".")
	runGit(t, workDir, "commit", "-m", "v1")
	runGit(t, workDir, "push", "-u", "origin", branch)
	return remoteURL, bareDir, workDir, baseSHA
}

func TestReconcile_UpdatePullRequest(t *testing.T) {
	const (
		branch    = "auto-optimizer/goal/run-update"
		gitAuthor = "Auto Optimizer <ao@example.com>"
	)

	runCaseWithGoalDef := func(
		t *testing.T,
		name, repoURL, runID, baseSHA string,
		goalDef *herorunv1alpha1.GoalDefinition,
		workDir string,
		allowPR bool,
		forgeFor func(string) (forge.Forge, error),
		stateStore state.Store,
		handlers ...func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error),
	) *testEnv {
		t.Helper()
		sess := pendingSession(name, herorunv1alpha1.SessionSpec{
			RunID:            runID,
			Repository:       repoURL,
			AllowPullRequest: allowPR,
			InitialPrompt:    "Update PR.",
		})
		objs := []client.Object{sess}
		if runID != "" {
			hr := &herorunv1alpha1.HeroRun{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "run-" + strings.ToLower(runID),
					Namespace: "ao-sandboxes",
				},
				Spec: herorunv1alpha1.HeroRunSpec{
					RunID:          runID,
					Repository:     repoURL,
					Goal:           "goal",
					BaseCommit:     baseSHA,
					GoalDefinition: goalDef,
				},
			}
			objs = append(objs, hr)
		}
		fakeLLM := &scriptedLLM{handlers: handlers}
		env := newTestEnv(t, fakeLLM, objs, func(o *Options) {
			o.ForgeFor = forgeFor
			o.StateStore = stateStore
			o.GitAuthor = gitAuthor
			if workDir != "" {
				o.HarnessFactory = func(_ string) (*session.Harness, error) {
					reg := tools.NewRegistry()
					reg.Add(&tools.RunCommand{})
					var runOpts session.RunOptions
					runOpts.InitDefaults()
					runOpts.ModelName = "default-model"
					runOpts.SystemPrompt = "default system prompt"
					h := session.NewHarness(fakeLLM, nil, reg, runOpts)
					h.SetSandboxOverride(&localRepoSandbox{repoDir: workDir})
					return h, nil
				}
			}
		})
		if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sess.Name},
		}); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if got := env.getSession(t, sess.Name); got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded {
			t.Fatalf("phase = %q (err=%q), want Succeeded", got.Status.Phase, got.Status.Error)
		}
		return env
	}
	runCase := func(
		t *testing.T,
		name, repoURL, runID, baseSHA, verifyCmd string,
		workDir string,
		allowPR bool,
		forgeFor func(string) (forge.Forge, error),
		stateStore state.Store,
		handlers ...func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error),
	) *testEnv {
		var goalDef *herorunv1alpha1.GoalDefinition
		if verifyCmd != "" {
			goalDef = &herorunv1alpha1.GoalDefinition{Verify: verifyCmd}
		}
		return runCaseWithGoalDef(t, name, repoURL, runID, baseSHA, goalDef, workDir, allowPR, forgeFor, stateStore, handlers...)
	}

	captureTool := func(callID string, out *string) func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
		return func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == callID && m.Content != nil {
					*out = *m.Content
				}
			}
			return textReply("Done.")(ctx, req)
		}
	}
	readLog := func(t *testing.T, store state.Store, key state.RepoKey, runID, name string) string {
		t.Helper()
		rc, err := store.OpenRunLog(t.Context(), key, runID, name)
		if err != nil {
			t.Fatalf("OpenRunLog(%q): %v", name, err)
		}
		body, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("ReadAll(%q): %v", name, err)
		}
		return string(body)
	}

	t.Run("fast-forward update pushes commits, updates PR metadata, and records events", func(t *testing.T) {
		repoURL, bareDir, workDir, baseSHA := initTestPRRepo(t, branch)
		if err := os.WriteFile(filepath.Join(workDir, "main.go"), []byte("package main\n// v2\n"), 0o644); err != nil {
			t.Fatalf("WriteFile v2: %v", err)
		}
		runGit(t, workDir, "add", ".")
		runGit(t, workDir, "commit", "-m", "v2 follow-up")
		wantTip := runGit(t, workDir, "rev-parse", "HEAD")

		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{
			Number: 42, Title: "Old title", Body: "Old body",
			Head: branch, Base: "main", State: "open", URL: repoURL + "/pull/42",
		}})
		stateStore := state.NewFileStore(t.TempDir())
		repoKey, err := state.ParseRepoURL(repoURL)
		if err != nil {
			t.Fatalf("ParseRepoURL: %v", err)
		}
		if err := stateStore.PutRepo(t.Context(), &state.Repo{URL: repoURL, Host: repoKey.Host, Owner: repoKey.Owner, Name: repoKey.Name}); err != nil {
			t.Fatalf("PutRepo: %v", err)
		}

		var toolResult string
		runCase(t, "updateff", repoURL, "run-ff", baseSHA, "test -f main.go", workDir, true,
			func(string) (forge.Forge, error) { return fakeForge, nil },
			stateStore,
			toolCallReply("call-upd", "update_pull_request", map[string]any{
				"number": 42, "title": "New title", "body": "New body",
			}),
			captureTool("call-upd", &toolResult),
		)

		for _, want := range []string{"#42", repoURL + "/pull/42", wantTip, "wait"} {
			if !strings.Contains(toolResult, want) {
				t.Errorf("tool result = %q, want substring %q", toolResult, want)
			}
		}
		if gotTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch); gotTip != wantTip {
			t.Errorf("remote branch tip = %s, want %s", gotTip, wantTip)
		}
		details, err := fakeForge.GetPullRequest(t.Context(), repoURL, 42)
		if err != nil {
			t.Fatalf("GetPullRequest: %v", err)
		}
		if details.Title != "New title" || details.Body != "New body" {
			t.Errorf("PR metadata = (%q, %q), want (%q, %q)", details.Title, details.Body, "New title", "New body")
		}
		events, err := stateStore.ReadEvents(t.Context(), repoKey, "run-ff")
		if err != nil {
			t.Fatalf("ReadEvents: %v", err)
		}
		var sawVerifyPassed, sawPushed, sawUpdated bool
		for _, ev := range events {
			switch ev.Kind {
			case "verify_passed":
				sawVerifyPassed = true
				m, _ := ev.Data.(map[string]any)
				logName, _ := m["logFile"].(string)
				_ = readLog(t, stateStore, repoKey, "run-ff", logName)
			case "branch_pushed":
				sawPushed = true
			case "pull_request_updated":
				sawUpdated = true
			}
		}
		if !sawVerifyPassed || !sawPushed || !sawUpdated {
			t.Errorf("events = %+v, want verify_passed, branch_pushed, and pull_request_updated", events)
		}
	})

	t.Run("force-with-lease update pushes amended commit", func(t *testing.T) {
		repoURL, bareDir, workDir, baseSHA := initTestPRRepo(t, branch)
		if err := os.WriteFile(filepath.Join(workDir, "main.go"), []byte("package main\n// amended\n"), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		runGit(t, workDir, "add", ".")
		runGit(t, workDir, "commit", "--amend", "-m", "v1 amended")
		wantTip := runGit(t, workDir, "rev-parse", "HEAD")

		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{
			Number: 42, Title: "Title", Head: branch, Base: "main", State: "open", URL: repoURL + "/pull/42",
		}})

		var toolResult string
		runCase(t, "updateamend", repoURL, "run-amend", baseSHA, "", workDir, true,
			func(string) (forge.Forge, error) { return fakeForge, nil },
			nil,
			toolCallReply("call-amend", "update_pull_request", map[string]any{"number": 42}),
			captureTool("call-amend", &toolResult),
		)
		if gotTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch); gotTip != wantTip {
			t.Errorf("remote branch tip = %s, want %s", gotTip, wantTip)
		}
		if !strings.Contains(toolResult, wantTip) {
			t.Errorf("tool result = %q, want tip %s", toolResult, wantTip)
		}
	})

	t.Run("rebase onto newer main commit by another author touching .goals/ succeeds", func(t *testing.T) {
		repoURL, bareDir, workDir, baseSHA := initTestPRRepo(t, branch)

		// Push a new human commit to main that modifies .goals/ and another file.
		humanDir := filepath.Join(t.TempDir(), "human")
		runGit(t, t.TempDir(), "clone", repoURL, humanDir)
		runGit(t, humanDir, "checkout", "main")
		if err := os.MkdirAll(filepath.Join(humanDir, ".goals"), 0o755); err != nil {
			t.Fatalf("MkdirAll .goals: %v", err)
		}
		if err := os.WriteFile(filepath.Join(humanDir, ".goals", "goal.md"), []byte("upstream goal update\n"), 0o644); err != nil {
			t.Fatalf("WriteFile .goals: %v", err)
		}
		if err := os.WriteFile(filepath.Join(humanDir, "README.md"), []byte("upstream\n"), 0o644); err != nil {
			t.Fatalf("WriteFile README: %v", err)
		}
		runGitAs(t, humanDir, "Human Maintainer", "human@example.com", "add", ".")
		runGitAs(t, humanDir, "Human Maintainer", "human@example.com", "commit", "-m", "upstream main change")
		newMainSHA := runGit(t, humanDir, "rev-parse", "HEAD")
		runGit(t, humanDir, "push", "origin", "main")

		// Rebase the PR branch onto the new main in the sandbox.
		runGit(t, workDir, "fetch", "origin", "main")
		runGit(t, workDir, "rebase", "origin/main")
		wantTip := runGit(t, workDir, "rev-parse", "HEAD")

		fakeForge := forge.NewFake()
		fakeForge.SetRefs(repoURL, map[string]string{"refs/heads/main": newMainSHA})
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{
			Number: 42, Title: "Title", Head: branch, Base: "main", State: "open", URL: repoURL + "/pull/42",
		}})

		var toolResult string
		runCase(t, "updaterebase", repoURL, "run-rebase", baseSHA, "", workDir, true,
			func(string) (forge.Forge, error) { return fakeForge, nil },
			nil,
			toolCallReply("call-rebase", "update_pull_request", map[string]any{"number": 42}),
			captureTool("call-rebase", &toolResult),
		)
		if gotTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch); gotTip != wantTip {
			t.Errorf("remote branch tip = %s, want %s", gotTip, wantTip)
		}
		if !strings.Contains(toolResult, wantTip) {
			t.Errorf("tool result = %q, want tip %s", toolResult, wantTip)
		}
	})

	t.Run("metadata update error notes branch was already pushed", func(t *testing.T) {
		repoURL, bareDir, workDir, baseSHA := initTestPRRepo(t, branch)
		if err := os.WriteFile(filepath.Join(workDir, "main.go"), []byte("package main\n// v2\n"), 0o644); err != nil {
			t.Fatalf("WriteFile v2: %v", err)
		}
		runGit(t, workDir, "add", ".")
		runGit(t, workDir, "commit", "-m", "v2")
		wantTip := runGit(t, workDir, "rev-parse", "HEAD")

		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{
			Number: 42, Title: "Old", Head: branch, Base: "main", State: "open",
		}})
		fakeForge.SetUpdatePullRequestError(errors.New("transient 502"))

		var toolResult string
		runCase(t, "updatemetaerr", repoURL, "run-metaerr", baseSHA, "", workDir, true,
			func(string) (forge.Forge, error) { return fakeForge, nil },
			nil,
			toolCallReply("call-metaerr", "update_pull_request", map[string]any{"number": 42, "title": "New"}),
			captureTool("call-metaerr", &toolResult),
		)
		if gotTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch); gotTip != wantTip {
			t.Errorf("remote branch tip = %s, want %s", gotTip, wantTip)
		}
		for _, want := range []string{branch, wantTip, "was pushed", "transient 502"} {
			if !strings.Contains(toolResult, want) {
				t.Errorf("tool result = %q, want substring %q", toolResult, want)
			}
		}
	})

	t.Run("verification failure returns tool error without pushing", func(t *testing.T) {
		repoURL, bareDir, workDir, baseSHA := initTestPRRepo(t, branch)
		oldTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch)
		if err := os.WriteFile(filepath.Join(workDir, "main.go"), []byte("package main\n// broken\n"), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		runGit(t, workDir, "add", ".")
		runGit(t, workDir, "commit", "-m", "broken")

		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{
			Number: 42, Head: branch, Base: "main", State: "open",
		}})
		stateStore := state.NewFileStore(t.TempDir())
		repoKey, err := state.ParseRepoURL(repoURL)
		if err != nil {
			t.Fatalf("ParseRepoURL: %v", err)
		}
		if err := stateStore.PutRepo(t.Context(), &state.Repo{URL: repoURL, Host: repoKey.Host, Owner: repoKey.Owner, Name: repoKey.Name}); err != nil {
			t.Fatalf("PutRepo: %v", err)
		}

		var toolResult string
		runCase(t, "updateverifyfail", repoURL, "run-vfail", baseSHA, "echo test failed >&2; exit 1", workDir, true,
			func(string) (forge.Forge, error) { return fakeForge, nil },
			stateStore,
			toolCallReply("call-vfail", "update_pull_request", map[string]any{"number": 42}),
			captureTool("call-vfail", &toolResult),
		)
		if !strings.Contains(toolResult, "verify command failed") || !strings.Contains(toolResult, "test failed") {
			t.Errorf("tool result = %q, want verify failure output", toolResult)
		}
		if gotTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch); gotTip != oldTip {
			t.Errorf("remote branch moved to %s despite verify failure, want %s", gotTip, oldTip)
		}
		events, err := stateStore.ReadEvents(t.Context(), repoKey, "run-vfail")
		if err != nil {
			t.Fatalf("ReadEvents: %v", err)
		}
		var sawVerifyFailed bool
		for _, ev := range events {
			if ev.Kind != "verify_failed" {
				continue
			}
			sawVerifyFailed = true
			m, _ := ev.Data.(map[string]any)
			tail, _ := m["tail"].(string)
			logName, _ := m["logFile"].(string)
			body := readLog(t, stateStore, repoKey, "run-vfail", logName)
			if !strings.Contains(tail, "test failed") || !strings.Contains(body, "test failed") {
				t.Errorf("verify_failed tail=%q log=%q, want 'test failed'", tail, body)
			}
		}
		if !sawVerifyFailed {
			t.Errorf("events = %+v, want verify_failed event", events)
		}
	})

	t.Run("refuses closed pull request", func(t *testing.T) {
		repoURL, bareDir, workDir, baseSHA := initTestPRRepo(t, branch)
		oldTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch)
		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{
			Number: 43, Head: branch, Base: "main", State: "closed",
		}})

		var toolResult string
		runCase(t, "updateclosed", repoURL, "run-closed", baseSHA, "", workDir, true,
			func(string) (forge.Forge, error) { return fakeForge, nil },
			nil,
			toolCallReply("call-closed", "update_pull_request", map[string]any{"number": 43}),
			captureTool("call-closed", &toolResult),
		)
		if !strings.Contains(toolResult, "refusing to update") || !strings.Contains(toolResult, "closed") {
			t.Errorf("tool result = %q, want refusal for closed PR", toolResult)
		}
		if gotTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch); gotTip != oldTip {
			t.Errorf("remote branch moved on closed PR")
		}
	})

	t.Run("refuses non-auto-optimizer branch", func(t *testing.T) {
		repoURL, _, workDir, baseSHA := initTestPRRepo(t, branch)
		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{
			Number: 44, Head: "feature/human-branch", Base: "main", State: "open",
		}})

		var toolResult string
		runCase(t, "updatehuman", repoURL, "run-human", baseSHA, "", workDir, true,
			func(string) (forge.Forge, error) { return fakeForge, nil },
			nil,
			toolCallReply("call-human", "update_pull_request", map[string]any{"number": 44}),
			captureTool("call-human", &toolResult),
		)
		if !strings.Contains(toolResult, "refusing to update") || !strings.Contains(toolResult, "auto-optimizer/") {
			t.Errorf("tool result = %q, want refusal referencing auto-optimizer/", toolResult)
		}
	})

	t.Run("refuses when .goals/ is modified", func(t *testing.T) {
		repoURL, bareDir, workDir, baseSHA := initTestPRRepo(t, branch)
		oldTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch)
		if err := os.MkdirAll(filepath.Join(workDir, ".goals"), 0o755); err != nil {
			t.Fatalf("MkdirAll .goals: %v", err)
		}
		if err := os.WriteFile(filepath.Join(workDir, ".goals", "goal.md"), []byte("tampered\n"), 0o644); err != nil {
			t.Fatalf("WriteFile .goals: %v", err)
		}
		runGit(t, workDir, "add", ".")
		runGit(t, workDir, "commit", "-m", "modify goals")
		// Even if an untrusted sandbox points local main and origin/main at the tampered commit,
		// resolveUpdateBaseCommit must ignore sandbox refs and still refuse the .goals/ change.
		tamperedSHA := runGit(t, workDir, "rev-parse", "HEAD")
		runGit(t, workDir, "branch", "-f", "main", tamperedSHA)
		runGit(t, workDir, "update-ref", "refs/remotes/origin/main", tamperedSHA)

		fakeForge := forge.NewFake()
		fakeForge.SetRefs(repoURL, map[string]string{"refs/heads/main": baseSHA})
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{
			Number: 45, Head: branch, Base: "main", State: "open",
		}})

		var toolResult string
		runCase(t, "updategoals", repoURL, "run-goals", baseSHA, "", workDir, true,
			func(string) (forge.Forge, error) { return fakeForge, nil },
			nil,
			toolCallReply("call-goals", "update_pull_request", map[string]any{"number": 45}),
			captureTool("call-goals", &toolResult),
		)
		if !strings.Contains(toolResult, ".goals/") {
			t.Errorf("tool result = %q, want .goals/ refusal", toolResult)
		}
		if gotTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch); gotTip != oldTip {
			t.Errorf("remote branch moved despite .goals/ modification: got %s, want %s", gotTip, oldTip)
		}
	})

	t.Run("allowGoalEdits permits other .goals/*.md and refuses self goal edit", func(t *testing.T) {
		repoURL, bareDir, workDir, baseSHA := initTestPRRepo(t, branch)
		if err := os.MkdirAll(filepath.Join(workDir, ".goals"), 0o755); err != nil {
			t.Fatalf("MkdirAll .goals: %v", err)
		}
		if err := os.WriteFile(filepath.Join(workDir, ".goals", "other.md"), []byte("# New goal\n"), 0o644); err != nil {
			t.Fatalf("WriteFile other.md: %v", err)
		}
		runGit(t, workDir, "add", ".")
		runGit(t, workDir, "commit", "-m", "add other goal")
		wantTip := runGit(t, workDir, "rev-parse", "HEAD")

		fakeForge := forge.NewFake()
		fakeForge.SetRefs(repoURL, map[string]string{"refs/heads/main": baseSHA})
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 46, Head: branch, Base: "main", State: "open"}})
		metaGoal := &herorunv1alpha1.GoalDefinition{AllowGoalEdits: true}

		var toolResult string
		runCaseWithGoalDef(t, "updateothergoal", repoURL, "run-meta-ok", baseSHA, metaGoal, workDir, true,
			func(string) (forge.Forge, error) { return fakeForge, nil }, nil,
			toolCallReply("call-meta", "update_pull_request", map[string]any{"number": 46}),
			captureTool("call-meta", &toolResult),
		)
		if strings.Contains(toolResult, "error") {
			t.Fatalf("unexpected error updating other goal: %s", toolResult)
		}
		if gotTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch); gotTip != wantTip {
			t.Fatalf("remote branch = %s, want %s", gotTip, wantTip)
		}

		// Modifying the running goal's own file (.goals/goal.md) must still be refused.
		if err := os.WriteFile(filepath.Join(workDir, ".goals", "goal.md"), []byte("self edit\n"), 0o644); err != nil {
			t.Fatalf("WriteFile goal.md: %v", err)
		}
		runGit(t, workDir, "add", ".")
		runGit(t, workDir, "commit", "-m", "edit own goal")
		runCaseWithGoalDef(t, "updateselfgoal", repoURL, "run-meta-self", baseSHA, metaGoal, workDir, true,
			func(string) (forge.Forge, error) { return fakeForge, nil }, nil,
			toolCallReply("call-self", "update_pull_request", map[string]any{"number": 46}),
			captureTool("call-self", &toolResult),
		)
		if !strings.Contains(toolResult, ".goals/") {
			t.Errorf("tool result = %q, want .goals/ refusal", toolResult)
		}
		if gotTip := runGit(t, bareDir, "rev-parse", "refs/heads/"+branch); gotTip != wantTip {
			t.Errorf("remote branch moved despite self goal edit: got %s, want %s", gotTip, wantTip)
		}
	})

	t.Run("omitted when not allowed, standalone, or nil ForgeFor", func(t *testing.T) {
		const repoURL = "https://github.com/gke-labs/test-repo"
		for _, tc := range []struct {
			name     string
			runID    string
			allowPR  bool
			forgeFor func(string) (forge.Forge, error)
		}{
			{"standalone", "", true, func(string) (forge.Forge, error) { return forge.NewFake(), nil }},
			{"noallowpr", "run-noallow", false, func(string) (forge.Forge, error) { return forge.NewFake(), nil }},
			{"nilforge", "run-noforge", true, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var sawTool bool
				runCase(t, "upd"+tc.name, repoURL, tc.runID, "", "", "", tc.allowPR, tc.forgeFor, nil,
					func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
						sawTool = slices.ContainsFunc(req.Tools, func(tl llm.Tool) bool { return tl.Function.Name == "update_pull_request" })
						return textReply("Done.")(ctx, req)
					},
				)
				if sawTool {
					t.Error("update_pull_request should not be registered")
				}
			})
		}
	})
}

func TestReconcile_OpenPullRequestInline(t *testing.T) {
	const (
		repoURL = "https://github.com/gke-labs/test-repo"
		branch  = "auto-optimizer/goal/run-inline"
	)

	var (
		calls        []ao.OpenPullRequestRequest
		firstErrSeen string
		prResultSeen string
		attempt      int
	)
	sess := pendingSession("inlinepr", herorunv1alpha1.SessionSpec{
		RunID:            "run-inline",
		Repository:       repoURL,
		Branch:           branch,
		AllowPullRequest: true,
		InitialPrompt:    "Open a PR and wait or finish.",
	})
	env := newTestEnv(t, &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
		toolCallReply("call-pr-1", "open_pull_request", map[string]any{"title": "Fix bug", "body": "Initial attempt."}),
		func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "call-pr-1" && m.Content != nil {
					firstErrSeen = *m.Content
				}
			}
			return toolCallReply("call-pr-2", "open_pull_request", map[string]any{"title": "Fix bug", "body": "Fixed tests."})(ctx, req)
		},
		func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			for _, m := range req.Messages {
				if m.Role == "tool" && m.ToolCallID == "call-pr-2" && m.Content != nil {
					prResultSeen = *m.Content
				}
			}
			return toolCallReply("call-fin", "finish", map[string]any{"summary": "Opened PR #42."})(ctx, req)
		},
	}}, []client.Object{sess}, func(o *Options) {
		o.OpenPullRequest = func(_ context.Context, gotSess *herorunv1alpha1.Session, req ao.OpenPullRequestRequest) (*ao.OpenPullRequestResult, error) {
			if gotSess.Name != sess.Name {
				t.Errorf("callback session = %q, want %q", gotSess.Name, sess.Name)
			}
			calls = append(calls, req)
			attempt++
			if attempt == 1 {
				return nil, errors.New("verify command failed with exit code 1")
			}
			return &ao.OpenPullRequestResult{
				Number: 42,
				URL:    "https://github.com/gke-labs/test-repo/pull/42",
				Branch: req.Branch,
			}, nil
		}
	})

	if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
		NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sess.Name},
	}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	got := env.getSession(t, sess.Name)
	if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded || got.Status.Outcome != herorunv1alpha1.SessionOutcomeFinished {
		t.Fatalf("status = (%q, %q, err=%q), want (Succeeded, Finished)", got.Status.Phase, got.Status.Outcome, got.Status.Error)
	}
	if got.Status.Summary != "Opened PR #42." {
		t.Errorf("summary = %q, want %q", got.Status.Summary, "Opened PR #42.")
	}
	if len(calls) != 2 {
		t.Fatalf("OpenPullRequest calls = %d, want 2", len(calls))
	}
	if !strings.Contains(firstErrSeen, "verify command failed") {
		t.Errorf("first tool result = %q, want verify error", firstErrSeen)
	}
	for _, want := range []string{"#42", "https://github.com/gke-labs/test-repo/pull/42", "pull_requests: [42]"} {
		if !strings.Contains(prResultSeen, want) {
			t.Errorf("second tool result = %q, want substring %q", prResultSeen, want)
		}
	}
}

func TestReconcile_TokenUsage(t *testing.T) {
	withUsage := func(usage *llm.TokenUsage, fn func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error)) func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
		return func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			resp, err := fn(ctx, req)
			if err != nil {
				return nil, err
			}
			resp.Usage = usage
			return resp, nil
		}
	}

	t.Run("accumulates across tool calls and resumed reconciles", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			withUsage(&llm.TokenUsage{PromptTokens: 1000, CompletionTokens: 150, TotalTokens: 1150},
				toolCallReply("call-1", "run_command", map[string]any{"command": "echo hi"})),
			withUsage(&llm.TokenUsage{PromptTokens: 1800, CompletionTokens: 200, TotalTokens: 2000},
				toolCallReply("call-wait", "wait", map[string]any{"timeout": "1m"})),
			withUsage(&llm.TokenUsage{PromptTokens: 2400, CompletionTokens: 100, TotalTokens: 2500},
				textReply("All done.")),
		}}
		sess := pendingSession("sesstokens", herorunv1alpha1.SessionSpec{
			RunID:         "20261124T120000Z-tok1",
			InitialPrompt: "Do work and wait.",
		})
		env := newTestEnv(t, fakeLLM, []client.Object{sess})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sess.Name}}

		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("first Reconcile: %v", err)
		}
		got := env.getSession(t, sess.Name)
		if got.Status.Phase != herorunv1alpha1.SessionPhaseWaiting {
			t.Fatalf("Phase after wait = %q, want Waiting", got.Status.Phase)
		}
		if got.Status.LastPromptTokens != 1800 || got.Status.TotalPromptTokens != 2800 || got.Status.TotalCompletionTokens != 350 {
			t.Fatalf("waiting token usage = (%d, %d, %d), want (1800, 2800, 350)",
				got.Status.LastPromptTokens, got.Status.TotalPromptTokens, got.Status.TotalCompletionTokens)
		}

		env.mu.Lock()
		env.now = env.now.Add(2 * time.Minute)
		env.mu.Unlock()

		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("second Reconcile: %v", err)
		}
		got = env.getSession(t, sess.Name)
		if got.Status.Phase != herorunv1alpha1.SessionPhaseSucceeded {
			t.Fatalf("Phase after resume = %q, want Succeeded", got.Status.Phase)
		}
		if got.Status.LastPromptTokens != 2400 || got.Status.TotalPromptTokens != 5200 || got.Status.TotalCompletionTokens != 450 {
			t.Errorf("final token usage = (%d, %d, %d), want (2400, 5200, 450)",
				got.Status.LastPromptTokens, got.Status.TotalPromptTokens, got.Status.TotalCompletionTokens)
		}
	})

	t.Run("omitted and zero usage preserve prior counts", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			withUsage(&llm.TokenUsage{PromptTokens: 900, CompletionTokens: 80, TotalTokens: 980},
				toolCallReply("call-1", "run_command", map[string]any{"command": "echo 1"})),
			toolCallReply("call-2", "run_command", map[string]any{"command": "echo 2"}),
			withUsage(&llm.TokenUsage{}, textReply("Done.")),
		}}
		sess := pendingSession("sesstokenpartial", herorunv1alpha1.SessionSpec{
			InitialPrompt: "Run commands.",
		})
		env := newTestEnv(t, fakeLLM, []client.Object{sess})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sess.Name}}

		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		got := env.getSession(t, sess.Name)
		if got.Status.LastPromptTokens != 900 || got.Status.TotalPromptTokens != 900 || got.Status.TotalCompletionTokens != 80 {
			t.Errorf("token usage = (%d, %d, %d), want (900, 900, 80)",
				got.Status.LastPromptTokens, got.Status.TotalPromptTokens, got.Status.TotalCompletionTokens)
		}
	})

	t.Run("omitted usage leaves token counts zero", func(t *testing.T) {
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			textReply("Done."),
		}}
		sess := pendingSession("sesstokenzero", herorunv1alpha1.SessionSpec{
			InitialPrompt: "Say hi.",
		})
		env := newTestEnv(t, fakeLLM, []client.Object{sess})
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sess.Name}}

		if _, err := env.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		got := env.getSession(t, sess.Name)
		if got.Status.LastPromptTokens != 0 || got.Status.TotalPromptTokens != 0 || got.Status.TotalCompletionTokens != 0 {
			t.Errorf("token usage = (%d, %d, %d), want (0, 0, 0)",
				got.Status.LastPromptTokens, got.Status.TotalPromptTokens, got.Status.TotalCompletionTokens)
		}
	})
}

func TestReconcile_ContextSizeTools(t *testing.T) {
	toolReply := func(callID, name string, usage *llm.TokenUsage) func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
		return func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
			resp, err := toolCallReply(callID, name, map[string]any{})(ctx, req)
			if err == nil {
				resp.Usage = usage
			}
			return resp, err
		}
	}
	captureToolOutput := func(msgs []llm.Message, callID string) string {
		for _, m := range msgs {
			if m.Role == "tool" && m.ToolCallID == callID && m.Content != nil {
				return *m.Content
			}
		}
		return ""
	}

	t.Run("run session reports live context size and peer prompt tokens with ceiling", func(t *testing.T) {
		const runID = "20261124T120000Z-ctx"
		root := pendingSession("ctxroot", herorunv1alpha1.SessionSpec{RunID: runID, InitialPrompt: "Check context."})
		root.Status.TotalPromptTokens, root.Status.TotalCompletionTokens = 50000, 200
		child := pendingSession("ctxchild", herorunv1alpha1.SessionSpec{RunID: runID, Parent: root.Name, Ancestors: []string{root.Name}})
		child.Status.Phase, child.Status.LastPromptTokens = herorunv1alpha1.SessionPhaseRunning, 25000

		var ctxOut, lsOut string
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolReply("call-ctx", "get_context_size", &llm.TokenUsage{PromptTokens: 100000, CompletionTokens: 400}),
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				ctxOut = captureToolOutput(req.Messages, "call-ctx")
				return toolReply("call-ls", "list_sessions", &llm.TokenUsage{PromptTokens: 110000, CompletionTokens: 100})(ctx, req)
			},
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				lsOut = captureToolOutput(req.Messages, "call-ls")
				return textReply("Checked.")(ctx, req)
			},
		}}

		env := newTestEnv(t, fakeLLM, []client.Object{root, child}, func(o *Options) { o.SessionRotationTokens = 200000 })
		if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: root.Name},
		}); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}

		var gotCtx ao.ContextSize
		if err := json.Unmarshal([]byte(ctxOut), &gotCtx); err != nil {
			t.Fatalf("unmarshal get_context_size %q: %v", ctxOut, err)
		}
		if gotCtx.PromptTokens != 100000 || gotCtx.TotalPromptTokens != 150000 || gotCtx.TotalCompletionTokens != 600 ||
			gotCtx.RotationTokens != 200000 || gotCtx.PercentUsed == nil || *gotCtx.PercentUsed != 50 {
			t.Errorf("get_context_size = %+v, want (100000, 150000, 600, ceiling=200000, pct=50)", gotCtx)
		}

		var gotList []ao.SessionInfo
		if err := json.Unmarshal([]byte(lsOut), &gotList); err != nil {
			t.Fatalf("unmarshal list_sessions %q: %v", lsOut, err)
		}
		wantList := []ao.SessionInfo{
			{Name: "ctxroot", State: "running", PromptTokens: 110000, RotationTokens: 200000},
			{Name: "ctxchild", Parent: "ctxroot", State: "running", PromptTokens: 25000, RotationTokens: 200000},
		}
		if !slices.Equal(gotList, wantList) {
			t.Errorf("list_sessions = %+v, want %+v", gotList, wantList)
		}
	})

	t.Run("standalone session omits ceiling when unset", func(t *testing.T) {
		solo := pendingSession("ctxsolo", herorunv1alpha1.SessionSpec{InitialPrompt: "Check context."})
		var ctxOut string
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolReply("call-ctx", "get_context_size", &llm.TokenUsage{PromptTokens: 4000, CompletionTokens: 120}),
			func(ctx context.Context, req llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
				ctxOut = captureToolOutput(req.Messages, "call-ctx")
				return textReply("Done.")(ctx, req)
			},
		}}

		env := newTestEnv(t, fakeLLM, []client.Object{solo})
		if _, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{
			NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: solo.Name},
		}); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if strings.Contains(ctxOut, "rotation_tokens") || strings.Contains(ctxOut, "percent_used") {
			t.Errorf("expected ceiling fields omitted, got %s", ctxOut)
		}
		var got ao.ContextSize
		if err := json.Unmarshal([]byte(ctxOut), &got); err != nil {
			t.Fatalf("unmarshal %q: %v", ctxOut, err)
		}
		if got.PromptTokens != 4000 || got.TotalPromptTokens != 4000 || got.TotalCompletionTokens != 120 {
			t.Errorf("get_context_size = %+v, want (4000, 4000, 120)", got)
		}
	})
}

func TestReconcile_StatusUpdatesSkippedWhenUnchanged(t *testing.T) {
	const repoURL = "https://github.com/gke-labs/test-repo"

	t.Run("unchanged waiting reconciles skip Status().Update and keep ObservedAt", func(t *testing.T) {
		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 12, State: "open", HeadSHA: "sha-v1"}})
		poller := forge.NewPRPoller(forge.PRPollerOptions{
			PollInterval: 30 * time.Second,
			ForgeFor:     func(string) (forge.Forge, error) { return fakeForge, nil },
		})
		sessObj := pendingSession("waitnoop", herorunv1alpha1.SessionSpec{
			RunID: "run-wait-noop", Repository: repoURL, InitialPrompt: "Wait on PR #12.",
		})
		fakeLLM := &scriptedLLM{handlers: []func(context.Context, llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error){
			toolCallReply("call-w-noop", "wait", map[string]any{"timeout": "1h", "pull_requests": []int{12}}),
		}}
		env := newTestEnv(t, fakeLLM, []client.Object{sessObj}, func(o *Options) { o.PRPoller = poller })
		req := reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sessObj.Name}}

		// Enter Waiting with a cold PR cache.
		if res, err := env.reconciler.Reconcile(t.Context(), req); err != nil || res.RequeueAfter != 30*time.Second {
			t.Fatalf("initial Reconcile = (%+v, %v), want RequeueAfter=30s", res, err)
		}
		writes := len(env.recordedPhases())
		t0 := env.getSession(t, sessObj.Name).Status.ObservedAt.Time

		// Advancing the clock with no status changes must skip Status().Update and keep ObservedAt.
		env.now = env.now.Add(10 * time.Second)
		if res, err := env.reconciler.Reconcile(t.Context(), req); err != nil || res.RequeueAfter != 30*time.Second {
			t.Fatalf("cold no-op Reconcile = (%+v, %v), want RequeueAfter=30s", res, err)
		}
		if got := len(env.recordedPhases()); got != writes {
			t.Fatalf("writes after cold no-op = %d, want %d", got, writes)
		}
		if got := env.getSession(t, sessObj.Name).Status.ObservedAt.Time; !got.Equal(t0) {
			t.Fatalf("ObservedAt = %v, want unchanged %v", got, t0)
		}

		// Warming the poller cache populates ObservedVersion in one flush and updates ObservedAt.
		if err := poller.PollOnce(t.Context()); err != nil {
			t.Fatalf("PollOnce: %v", err)
		}
		env.now = env.now.Add(10 * time.Second)
		if res, err := env.reconciler.Reconcile(t.Context(), req); err != nil || res.RequeueAfter != 30*time.Second {
			t.Fatalf("observed-version Reconcile = (%+v, %v), want RequeueAfter=30s", res, err)
		}
		cur := env.getSession(t, sessObj.Name)
		if got := len(env.recordedPhases()); got != writes+1 || cur.Status.WaitFor.PullRequests[0].ObservedVersion == "" || !cur.Status.ObservedAt.Time.Equal(env.now) {
			t.Fatalf("after observed-version update: writes=%d want %d, status=%+v", got, writes+1, cur.Status)
		}
		t1 := cur.Status.ObservedAt.Time

		// Re-checking with the same PR version and a later clock performs zero writes.
		env.now = env.now.Add(10 * time.Second)
		if res, err := env.reconciler.Reconcile(t.Context(), req); err != nil || res.RequeueAfter != 30*time.Second {
			t.Fatalf("steady no-op Reconcile = (%+v, %v), want RequeueAfter=30s", res, err)
		}
		if got := len(env.recordedPhases()); got != writes+1 || !env.getSession(t, sessObj.Name).Status.ObservedAt.Time.Equal(t1) {
			t.Fatalf("steady no-op wrote status: writes=%d want %d, ObservedAt=%v want %v", got, writes+1, env.getSession(t, sessObj.Name).Status.ObservedAt.Time, t1)
		}
	})

	t.Run("deferred flush preserves concurrent terminal status on conflict", func(t *testing.T) {
		scheme := apiruntime.NewScheme()
		_ = herorunv1alpha1.AddToScheme(scheme)
		fakeForge := forge.NewFake()
		fakeForge.SetPullRequests(repoURL, []forge.PullRequest{{Number: 15, State: "open", HeadSHA: "sha-v1"}})
		poller := forge.NewPRPoller(forge.PRPollerOptions{
			PollInterval: 30 * time.Second,
			ForgeFor:     func(string) (forge.Forge, error) { return fakeForge, nil },
		})
		if err := poller.PollRepo(t.Context(), repoURL); err != nil {
			t.Fatalf("PollRepo: %v", err)
		}
		wake := metav1.NewTime(time.Date(2026, 11, 24, 13, 0, 0, 0, time.UTC))
		sessObj := &herorunv1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{Name: "waittermrace", Namespace: "ao-sandboxes"},
			Spec:       herorunv1alpha1.SessionSpec{RunID: "run-term-race", Repository: repoURL},
			Status: herorunv1alpha1.SessionStatus{
				Phase: herorunv1alpha1.SessionPhaseWaiting, WaitingUntil: &wake,
				WaitFor: &herorunv1alpha1.SessionWaitFor{
					WakeAt:       &wake,
					PullRequests: []herorunv1alpha1.PullRequestWait{{Repository: repoURL, Number: 15}},
				},
			},
		}
		var injected bool
		c := fake.NewClientBuilder().WithScheme(scheme).
			WithStatusSubresource(&herorunv1alpha1.Session{}, &herorunv1alpha1.SessionMessage{}).
			WithObjects(sessObj).
			WithInterceptorFuncs(interceptor.Funcs{
				SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
					if !injected {
						injected = true
						var live herorunv1alpha1.Session
						if err := c.Get(ctx, client.ObjectKeyFromObject(obj), &live); err != nil {
							return err
						}
						live.Status.Phase, live.Status.Outcome, live.Status.Error, live.Status.WaitFor = herorunv1alpha1.SessionPhaseCanceled, herorunv1alpha1.SessionOutcomeCanceled, "concurrently canceled", nil
						if err := c.SubResource(sub).Update(ctx, &live); err != nil {
							return err
						}
					}
					return c.SubResource(sub).Update(ctx, obj, opts...)
				},
			}).Build()
		env := newTestEnv(t, &scriptedLLM{}, nil, func(o *Options) { o.Client, o.PRPoller = c, poller })
		env.client = c
		res, err := env.reconciler.Reconcile(t.Context(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "ao-sandboxes", Name: sessObj.Name}})
		if err != nil || res != (reconcile.Result{}) {
			t.Fatalf("Reconcile = (%+v, %v), want empty result and nil error", res, err)
		}
		if got := env.getSession(t, sessObj.Name); got.Status.Phase != herorunv1alpha1.SessionPhaseCanceled || got.Status.Error != "concurrently canceled" {
			t.Fatalf("status overwritten: %+v", got.Status)
		}
	})
}
