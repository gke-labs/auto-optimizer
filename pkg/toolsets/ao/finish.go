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

package ao

import (
	"context"

	"github.com/gke-labs/auto-optimizer/pkg/llm"
	"github.com/gke-labs/auto-optimizer/pkg/session"
	"github.com/gke-labs/auto-optimizer/pkg/tools"
)

var _ tools.Tool = &FinishTool{}

// FinishTool signals that the calling session has completed its work and
// records a summary for repository maintainers.
type FinishTool struct {
	recorded *string

	// Summary describes the completed work and current status for maintainers.
	Summary string `json:"summary"`
}

// NewFinishTool returns a FinishTool that ends a session with a summary.
func NewFinishTool() *FinishTool {
	return &FinishTool{recorded: new(string)}
}

// Schema returns the LLM tool definition for the finish tool.
func (t *FinishTool) Schema() llm.Tool {
	return llm.Tool{
		Type: "function",
		Function: llm.ToolFunction{
			Name:        "finish",
			Description: "Call this tool when you have completed all work and have nothing more to do. Provide a summary of the work done for the repository maintainers.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"summary": map[string]any{
						"type":        "string",
						"description": "Summary of work done and current status, written for repository maintainers.",
					},
				},
				"required": []string{"summary"},
			},
		},
	}
}

// Run records Summary and returns [session.ErrSessionFinished] so the harness
// ends the session. It substitutes a default message when Summary is empty.
func (t *FinishTool) Run(_ context.Context, _ tools.Sandbox) (llm.Message, error) {
	if t.recorded != nil {
		*t.recorded = t.Summary
	}
	content := t.Summary
	if content == "" {
		content = "Session finished."
	}
	return llm.Message{
		Role:    "tool",
		Content: &content,
	}, session.ErrSessionFinished
}

// RecordedSummary returns the summary captured by the most recent
// [FinishTool.Run] call, including calls executed on cloned invocations of t.
func (t *FinishTool) RecordedSummary() string {
	if t.recorded != nil {
		return *t.recorded
	}
	return t.Summary
}
