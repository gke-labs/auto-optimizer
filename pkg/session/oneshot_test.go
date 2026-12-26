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

package session

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gke-labs/auto-optimizer/pkg/llm"
	"github.com/gke-labs/auto-optimizer/pkg/tools"
	"github.com/gke-labs/auto-optimizer/pkg/toolsets"
)

// recordingSandbox is an in-memory double of tools.Sandbox that records
// commands executed against it without requiring a Kubernetes cluster or network.
type recordingSandbox struct {
	mu     sync.Mutex
	calls  []tools.ExecCommandOptions
	onExec func(ctx context.Context, opts tools.ExecCommandOptions) error
}

func (s *recordingSandbox) ExecCommand(ctx context.Context, opts tools.ExecCommandOptions) (*tools.ExecCommandResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, opts)
	if s.onExec != nil {
		if err := s.onExec(ctx, opts); err != nil {
			return nil, err
		}
	}

	if opts.Stdout != nil {
		if _, err := io.WriteString(opts.Stdout, "Linux fake-test-node 6.6.0 #1 SMP\n"); err != nil {
			return nil, err
		}
		return &tools.ExecCommandResult{}, nil
	}
	return &tools.ExecCommandResult{
		Stdout:   "Linux fake-test-node 6.6.0 #1 SMP\n",
		Stderr:   "",
		ExitCode: 0,
	}, nil
}

type recordingEvents struct {
	assistantMessages []string
	approvedCalls     []llm.ToolCall
}

func (e *recordingEvents) AssistantMessage(_ context.Context, text string) {
	e.assistantMessages = append(e.assistantMessages, text)
}

func (e *recordingEvents) ApproveToolCall(_ context.Context, call llm.ToolCall) (bool, error) {
	e.approvedCalls = append(e.approvedCalls, call)
	return true, nil
}

func (e *recordingEvents) ToolCallStarted(_ context.Context, _ llm.ToolCall) {}

func (e *recordingEvents) ToolCallFinished(_ context.Context, _ llm.ToolCall, _ error) {}

func (e *recordingEvents) MessageAppended(_ context.Context, _ llm.Message) {}

func TestOneShot_FakeEliza(t *testing.T) {
	ctx := t.Context()

	llmClient, err := llm.NewFromEnv("fake-eliza")
	if err != nil {
		t.Fatalf("NewFromEnv(fake-eliza): %v", err)
	}

	toolset, err := toolsets.Get("basic")
	if err != nil {
		t.Fatalf("toolsets.Get(basic): %v", err)
	}

	toolsRegistry := tools.NewRegistry()
	toolsRegistry.ToolTimeout = DefaultToolTimeout
	toolset.RegisterTools(toolsRegistry)

	var opts RunOptions
	opts.InitDefaults()
	opts.ModelName = "fake-eliza"
	opts.SystemPrompt = toolset.SystemPrompt()

	fakeSB := &recordingSandbox{}

	harness := NewHarness(llmClient, nil, toolsRegistry, opts)
	harness.SetSandboxOverride(fakeSB)

	storeDir := t.TempDir()
	sessionStore := NewFileStore(storeDir)

	sess, err := harness.NewSession(ctx, sessionStore, "oneshottest", Metadata{Toolset: "basic"})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}

	if err := harness.EnsureSystemPrompt(ctx, sess); err != nil {
		t.Fatalf("EnsureSystemPrompt: %v", err)
	}

	events := &recordingEvents{}
	prompt := "run: uname -a"
	if err := harness.RunTurn(ctx, sess, prompt, events); err != nil {
		t.Fatalf("RunTurn failed: %v", err)
	}

	// Verify fake sandbox recorded the command
	fakeSB.mu.Lock()
	callCount := len(fakeSB.calls)
	var lastCmd []string
	if callCount > 0 {
		lastCmd = fakeSB.calls[0].Command
	}
	fakeSB.mu.Unlock()

	if callCount != 1 {
		t.Fatalf("expected 1 command executed in sandbox, got %d", callCount)
	}
	expectedCmd := []string{"sh", "-c", "uname -a"}
	if !slices.Equal(lastCmd, expectedCmd) {
		t.Errorf("command = %v, want %v", lastCmd, expectedCmd)
	}

	// Verify tool call approval
	if len(events.approvedCalls) != 1 {
		t.Fatalf("expected 1 approved tool call, got %d", len(events.approvedCalls))
	}
	if events.approvedCalls[0].Function.Name != "run_command" {
		t.Errorf("approved tool name = %q, want run_command", events.approvedCalls[0].Function.Name)
	}

	// Verify assistant messages contain "Linux"
	foundLinux := false
	for _, msg := range events.assistantMessages {
		if strings.Contains(msg, "Linux") {
			foundLinux = true
			break
		}
	}
	if !foundLinux {
		t.Errorf("assistant messages %v did not contain 'Linux'", events.assistantMessages)
	}

	// Verify session history
	msgs := sess.Messages()
	if len(msgs) < 3 {
		t.Fatalf("expected at least 3 messages in history (user, tool call, tool result, assistant), got %d", len(msgs))
	}
}

type fakeFinishTool struct {
	Summary string `json:"summary"`
}

func (f *fakeFinishTool) Schema() llm.Tool {
	return llm.Tool{
		Type: "function",
		Function: llm.ToolFunction{
			Name: "finish",
		},
	}
}

func (f *fakeFinishTool) Run(_ context.Context, _ tools.Sandbox) (llm.Message, error) {
	content := f.Summary
	return llm.Message{Content: &content}, ErrSessionFinished
}

type fakeWaitTool struct{}

func (f *fakeWaitTool) Schema() llm.Tool {
	return llm.Tool{
		Type:     "function",
		Function: llm.ToolFunction{Name: "wait"},
	}
}

func (f *fakeWaitTool) Run(_ context.Context, _ tools.Sandbox) (llm.Message, error) {
	return llm.Message{}, ErrSessionWaiting
}

func TestHarness_WithExtraTools_SessionWaiting_YieldsWithoutToolResult(t *testing.T) {
	ctx := t.Context()
	scripted := &scriptedLLM{
		responses: []*llm.ChatCompletionResponse{
			{
				ID: "resp-wait",
				Choices: []llm.Choice{
					{
						Message: llm.Message{
							Role: "assistant",
							ToolCalls: []llm.ToolCall{
								{
									ID:       "call-wait",
									Type:     "function",
									Function: llm.FunctionCall{Name: "wait", Arguments: `{"timeout":"1h"}`},
								},
							},
						},
						FinishReason: "tool_calls",
					},
				},
			},
		},
	}

	h := NewHarness(scripted, nil, tools.NewRegistry(), RunOptions{}).WithExtraTools(&fakeWaitTool{})
	store := NewFileStore(t.TempDir())
	sess, err := h.NewSession(ctx, store, "waitsess", Metadata{})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}

	if err := h.RunTurn(ctx, sess, "start", &recordingEvents{}); !errors.Is(err, ErrSessionWaiting) {
		t.Fatalf("RunTurn err = %v, want ErrSessionWaiting", err)
	}

	msgs, _, err := store.LoadSession(ctx, "waitsess")
	if err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	if len(msgs) != 2 || msgs[1].Role != "assistant" || len(msgs[1].ToolCalls) != 1 || msgs[1].ToolCalls[0].ID != "call-wait" {
		t.Fatalf("persisted messages = %+v, want [user, assistant(call-wait)] without tool result", msgs)
	}
}

type fakeFailingTool struct{}

func (f *fakeFailingTool) Schema() llm.Tool {
	return llm.Tool{
		Type: "function",
		Function: llm.ToolFunction{
			Name: "failing_tool",
		},
	}
}

func (f *fakeFailingTool) Run(_ context.Context, _ tools.Sandbox) (llm.Message, error) {
	return llm.Message{}, errors.New("something went wrong")
}

type scriptedLLM struct {
	responses []*llm.ChatCompletionResponse
	idx       int
}

func (s *scriptedLLM) CreateChatCompletion(_ context.Context, _ llm.ChatCompletionRequest) (*llm.ChatCompletionResponse, error) {
	if s.idx >= len(s.responses) {
		return nil, errors.New("unexpected call to LLM")
	}
	resp := s.responses[s.idx]
	s.idx++
	return resp, nil
}

func TestHarness_WithExtraTools_RunScopedTool_FinishesSession(t *testing.T) {
	ctx := t.Context()

	scripted := &scriptedLLM{
		responses: []*llm.ChatCompletionResponse{
			{
				ID: "resp-1",
				Choices: []llm.Choice{
					{
						Message: llm.Message{
							Role: "assistant",
							ToolCalls: []llm.ToolCall{
								{
									ID:   "call-finish",
									Type: "function",
									Function: llm.FunctionCall{
										Name:      "finish",
										Arguments: `{"summary":"session completed"}`,
									},
								},
							},
						},
						FinishReason: "tool_calls",
					},
				},
			},
		},
	}

	baseRegistry := tools.NewRegistry()
	baseHarness := NewHarness(scripted, nil, baseRegistry, RunOptions{})

	var gotSummary string
	finishTool := &fakeFinishTool{}
	runHarness := baseHarness.WithExtraTools(finishTool).WithExtraToolHook(func(_ context.Context, tool tools.Tool, err error) {
		if f, ok := tool.(*fakeFinishTool); ok && errors.Is(err, ErrSessionFinished) {
			gotSummary = f.Summary
		}
	})

	// Verify original harness was not mutated
	if len(baseHarness.extraTools) != 0 {
		t.Errorf("baseHarness.extraTools length = %d, want 0", len(baseHarness.extraTools))
	}
	if len(baseRegistry.All()) != 0 {
		t.Errorf("baseRegistry has tools, want empty")
	}

	// Verify WithExtraTools replaces rather than appends
	replacedHarness := runHarness.WithExtraTools(&fakeFailingTool{})
	if len(replacedHarness.extraTools) != 1 {
		t.Fatalf("replacedHarness.extraTools length = %d, want 1", len(replacedHarness.extraTools))
	}
	if replacedHarness.extraTools[0].Schema().Function.Name != "failing_tool" {
		t.Errorf("extra tool name = %q, want failing_tool", replacedHarness.extraTools[0].Schema().Function.Name)
	}

	storeDir := t.TempDir()
	sessionStore := NewFileStore(storeDir)
	sess, err := runHarness.NewSession(ctx, sessionStore, "finishsess", Metadata{})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}

	events := &recordingEvents{}
	err = runHarness.RunTurn(ctx, sess, "start work", events)
	if !errors.Is(err, ErrSessionFinished) {
		t.Fatalf("RunTurn err = %v, want ErrSessionFinished", err)
	}

	// Verify extraToolHook captured arguments without mutating the registered template.
	if gotSummary != "session completed" {
		t.Errorf("gotSummary = %q, want 'session completed'", gotSummary)
	}
	if finishTool.Summary != "" {
		t.Errorf("finishTool template was mutated: Summary = %q, want empty", finishTool.Summary)
	}

	// Verify transcript in session history contains the tool result
	msgs := sess.Messages()
	var foundToolMsg bool
	for _, m := range msgs {
		if m.Role == "tool" && m.Content != nil && *m.Content == "session completed" {
			foundToolMsg = true
			if m.ToolCallID != "call-finish" {
				t.Errorf("ToolCallID = %q, want call-finish", m.ToolCallID)
			}
		}
	}
	if !foundToolMsg {
		t.Errorf("expected tool message with content 'session completed' in transcript, got: %+v", msgs)
	}
}

func TestHarness_WithExtraTools_OrdinaryError_ContinuesSession(t *testing.T) {
	ctx := t.Context()

	finalReply := "I recovered from the failing tool."
	scripted := &scriptedLLM{
		responses: []*llm.ChatCompletionResponse{
			{
				ID: "resp-1",
				Choices: []llm.Choice{
					{
						Message: llm.Message{
							Role: "assistant",
							ToolCalls: []llm.ToolCall{
								{
									ID:   "call-fail",
									Type: "function",
									Function: llm.FunctionCall{
										Name:      "failing_tool",
										Arguments: `{}`,
									},
								},
							},
						},
						FinishReason: "tool_calls",
					},
				},
			},
			{
				ID: "resp-2",
				Choices: []llm.Choice{
					{
						Message: llm.Message{
							Role:    "assistant",
							Content: &finalReply,
						},
						FinishReason: "stop",
					},
				},
			},
		},
	}

	baseRegistry := tools.NewRegistry()
	failingTool := &fakeFailingTool{}
	runHarness := NewHarness(scripted, nil, baseRegistry, RunOptions{}).WithExtraTools(failingTool)

	storeDir := t.TempDir()
	sessionStore := NewFileStore(storeDir)
	sess, err := runHarness.NewSession(ctx, sessionStore, "errorsess", Metadata{})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}

	events := &recordingEvents{}
	err = runHarness.RunTurn(ctx, sess, "do work", events)
	if err != nil {
		t.Fatalf("RunTurn failed unexpectedly: %v", err)
	}

	// Verify transcript has recorded the error tool message
	msgs := sess.Messages()
	var foundErrorMsg bool
	for _, m := range msgs {
		if m.Role == "tool" && m.Content != nil && strings.Contains(*m.Content, "something went wrong") {
			foundErrorMsg = true
		}
	}
	if !foundErrorMsg {
		t.Errorf("expected error tool message in transcript, got: %+v", msgs)
	}

	// Verify assistant received next turn and stopped with finalReply
	if len(events.assistantMessages) == 0 || events.assistantMessages[len(events.assistantMessages)-1] != finalReply {
		t.Errorf("expected final assistant message %q, got %v", finalReply, events.assistantMessages)
	}
}

type recordedOptionalArgs struct {
	prefix string
	number int
	title  *string
	body   *string
}

type fakeOptionalArgsTool struct {
	prefix string
	record func(recordedOptionalArgs)

	Number int     `json:"number"`
	Title  *string `json:"title,omitempty"`
	Body   *string `json:"body,omitempty"`
}

func (f *fakeOptionalArgsTool) Schema() llm.Tool {
	return llm.Tool{
		Type:     "function",
		Function: llm.ToolFunction{Name: "update_item"},
	}
}

func (f *fakeOptionalArgsTool) Run(_ context.Context, _ tools.Sandbox) (llm.Message, error) {
	f.record(recordedOptionalArgs{
		prefix: f.prefix,
		number: f.Number,
		title:  f.Title,
		body:   f.Body,
	})
	// Mutating exported fields inside Run must not affect future invocations.
	f.Number = 999
	content := "ok"
	return llm.Message{Content: &content}, nil
}

func TestHarness_WithExtraTools_FreshInvocationPerCall(t *testing.T) {
	ctx := t.Context()
	done := "done"
	scripted := &scriptedLLM{
		responses: []*llm.ChatCompletionResponse{
			{
				ID: "resp-1",
				Choices: []llm.Choice{{
					Message: llm.Message{
						Role: "assistant",
						ToolCalls: []llm.ToolCall{
							{ID: "call-1", Type: "function", Function: llm.FunctionCall{Name: "update_item", Arguments: `{"number":42,"title":"New title","body":"New body"}`}},
							{ID: "call-2", Type: "function", Function: llm.FunctionCall{Name: "update_item", Arguments: `{"title":"Leaked","number":"bad"}`}},
							{ID: "call-3", Type: "function", Function: llm.FunctionCall{Name: "update_item", Arguments: `{"number":42}`}},
						},
					},
					FinishReason: "tool_calls",
				}},
			},
			{
				ID: "resp-2",
				Choices: []llm.Choice{{
					Message:      llm.Message{Role: "assistant", Content: &done},
					FinishReason: "stop",
				}},
			},
		},
	}

	staleTitle := "template-stale"
	var calls []recordedOptionalArgs
	template := &fakeOptionalArgsTool{
		prefix: "cfg",
		record: func(got recordedOptionalArgs) { calls = append(calls, got) },
		Number: 7,
		Title:  &staleTitle,
	}

	var hookCalls int
	h := NewHarness(scripted, nil, tools.NewRegistry(), RunOptions{}).WithExtraTools(template).WithExtraToolHook(func(_ context.Context, _ tools.Tool, _ error) {
		hookCalls++
	})
	sess, err := h.NewSession(ctx, NewFileStore(t.TempDir()), "freshtool", Metadata{})
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	if err := h.RunTurn(ctx, sess, "run updates", &recordingEvents{}); err != nil {
		t.Fatalf("RunTurn: %v", err)
	}

	if len(calls) != 2 || hookCalls != 2 {
		t.Fatalf("calls = %d, hookCalls = %d, want 2 each (call-1 and call-3)", len(calls), hookCalls)
	}
	if calls[0].prefix != "cfg" || calls[0].number != 42 || calls[0].title == nil || *calls[0].title != "New title" || calls[0].body == nil || *calls[0].body != "New body" {
		t.Errorf("call 1 = %+v, want prefix=cfg number=42 title='New title' body='New body'", calls[0])
	}
	if calls[1].prefix != "cfg" || calls[1].number != 42 || calls[1].title != nil || calls[1].body != nil {
		t.Errorf("call 3 = %+v, want prefix=cfg number=42 with nil title and body", calls[1])
	}
	if template.Number != 7 || template.Title != &staleTitle || template.Body != nil {
		t.Errorf("template was mutated: %+v", template)
	}
}
