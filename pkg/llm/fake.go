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

package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// ChatClient sends chat completion requests to a language model backend.
// [Client] talks to a real OpenAI-compatible API, while [ElizaClient] and
// [ScriptClient] provide deterministic fakes for tests.
type ChatClient interface {
	// CreateChatCompletion executes one chat completion turn for req.
	CreateChatCompletion(ctx context.Context, req ChatCompletionRequest) (*ChatCompletionResponse, error)
}

var _ ChatClient = &Client{}
var _ ChatClient = &ElizaClient{}

// FakeModelEliza selects [ElizaClient] in [NewFromEnv] instead of a live API.
// Use it in tests and demos that run without network access or API keys.
const FakeModelEliza = "fake-eliza"

// ElizaClient is a deterministic fake [ChatClient] that tests the agent loop
// without calling a real model.
// It echoes the latest user message as a reflective question so tests can
// verify basic conversation turns.
//
// To exercise tool execution, ElizaClient recognizes two triggers in the
// conversation.
// A user message prefixed with "run:" causes it to call run_command with the
// trailing command.
// Any message containing "read the readme" causes it to request the read tool
// for /workspace/repo/README.md, or fall back to run_command when read is
// unavailable.
// After a tool result arrives, ElizaClient reports the tool output as plain
// text.
type ElizaClient struct{}

// runPrefix triggers ElizaClient's run_command tool call.
const runPrefix = "run:"

// CreateChatCompletion produces a deterministic reply or tool call for req.
func (c *ElizaClient) CreateChatCompletion(_ context.Context, req ChatCompletionRequest) (*ChatCompletionResponse, error) {
	reply := "How does that make you feel?"

	if len(req.Messages) > 0 {
		if last := req.Messages[len(req.Messages)-1]; last.Role == "tool" {
			// We just ran a tool; report its result.
			reply = fmt.Sprintf("The tool told me:\n%s", valueOf(last.Content))
			return textResponse(reply), nil
		}
	}

	lastUser := ""
	for _, msg := range slices.Backward(req.Messages) {
		if msg.Role == "user" && msg.Content != nil {
			lastUser = *msg.Content
			break
		}
	}

	if command, ok := strings.CutPrefix(lastUser, runPrefix); ok {
		return runCommandResponse(strings.TrimSpace(command))
	}

	for _, msg := range req.Messages {
		if msg.Content != nil && strings.Contains(strings.ToLower(*msg.Content), "read the readme") {
			return readReadmeResponse(req.Tools)
		}
	}

	if lastUser != "" {
		reply = fmt.Sprintf("What do you think it means when you say '%s'?", lastUser)
	}
	return textResponse(reply), nil
}

func textResponse(reply string) *ChatCompletionResponse {
	return &ChatCompletionResponse{
		ID: "fake-eliza",
		Choices: []Choice{
			{
				Message:      Message{Role: "assistant", Content: &reply},
				FinishReason: "stop",
			},
		},
	}
}

// runCommandResponse asks the harness to execute command via the
// run_command tool, exactly as a real LLM would.
func runCommandResponse(command string) (*ChatCompletionResponse, error) {
	args, err := json.Marshal(map[string]string{"command": command})
	if err != nil {
		return nil, fmt.Errorf("marshaling run_command arguments: %w", err)
	}
	return &ChatCompletionResponse{
		ID: "fake-eliza",
		Choices: []Choice{
			{
				Message: Message{
					Role: "assistant",
					ToolCalls: []ToolCall{
						{
							ID:   "eliza-run-1",
							Type: "function",
							Function: FunctionCall{
								Name:      "run_command",
								Arguments: string(args),
							},
						},
					},
				},
				FinishReason: "tool_calls",
			},
		},
	}, nil
}

// readReadmeResponse asks the harness to read the repository README using the
// best available tool in tools.
func readReadmeResponse(tools []Tool) (*ChatCompletionResponse, error) {
	hasTool := func(name string) bool {
		for _, t := range tools {
			if t.Function.Name == name {
				return true
			}
		}
		return false
	}

	toolName := "run_command"
	var args map[string]string
	if hasTool("read") {
		toolName = "read"
		args = map[string]string{"path": "/workspace/repo/README.md"}
	} else {
		toolName = "run_command"
		args = map[string]string{"command": "cat /workspace/repo/README.md"}
	}

	argBytes, err := json.Marshal(args)
	if err != nil {
		return nil, fmt.Errorf("marshaling %s arguments: %w", toolName, err)
	}

	return &ChatCompletionResponse{
		ID: "fake-eliza",
		Choices: []Choice{
			{
				Message: Message{
					Role: "assistant",
					ToolCalls: []ToolCall{
						{
							ID:   "eliza-read-1",
							Type: "function",
							Function: FunctionCall{
								Name:      toolName,
								Arguments: string(argBytes),
							},
						},
					},
				},
				FinishReason: "tool_calls",
			},
		},
	}, nil
}

// valueOf safely dereferences p, returning the zero value if p is nil.
func valueOf[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}
