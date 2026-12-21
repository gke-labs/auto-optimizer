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
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/gke-labs/auto-optimizer/pkg/tools"
)

func TestUpdatePullRequestTool_Schema(t *testing.T) {
	schema := NewUpdatePullRequestTool(nil).Schema()
	if schema.Function.Name != "update_pull_request" {
		t.Fatalf("schema name = %q, want %q", schema.Function.Name, "update_pull_request")
	}
	params := schema.Function.Parameters.(map[string]any)
	props := params["properties"].(map[string]any)
	for _, field := range []string{"number", "title", "body"} {
		if _, ok := props[field]; !ok {
			t.Errorf("missing parameter %q in schema", field)
		}
	}
	req := params["required"].([]string)
	if len(req) != 1 || req[0] != "number" {
		t.Errorf("required = %v, want [number]", req)
	}
}

func TestUpdatePullRequestTool_Run(t *testing.T) {
	ctx := t.Context()
	cleanSB := &fakeSandbox{res: &tools.ExecCommandResult{Stdout: ""}}

	t.Run("validation errors", func(t *testing.T) {
		empty := "   "
		for _, tc := range []struct {
			name    string
			tool    *UpdatePullRequestTool
			sb      tools.Sandbox
			wantErr string
		}{
			{
				name:    "nil callback",
				tool:    &UpdatePullRequestTool{Number: 1},
				sb:      cleanSB,
				wantErr: "belongs to no run",
			},
			{
				name: "non-positive number",
				tool: &UpdatePullRequestTool{update: func(context.Context, tools.Sandbox, UpdatePullRequestRequest) (*UpdatePullRequestResult, error) {
					return nil, nil
				}, Number: 0},
				sb:      cleanSB,
				wantErr: "must be positive",
			},
			{
				name: "empty title",
				tool: &UpdatePullRequestTool{update: func(context.Context, tools.Sandbox, UpdatePullRequestRequest) (*UpdatePullRequestResult, error) {
					return nil, nil
				}, Number: 1, Title: &empty},
				sb:      cleanSB,
				wantErr: "title must not be empty",
			},
			{
				name: "nil sandbox",
				tool: &UpdatePullRequestTool{update: func(context.Context, tools.Sandbox, UpdatePullRequestRequest) (*UpdatePullRequestResult, error) {
					return nil, nil
				}, Number: 1},
				sb:      nil,
				wantErr: "sandbox is required",
			},
			{
				name: "dirty working tree",
				tool: &UpdatePullRequestTool{update: func(context.Context, tools.Sandbox, UpdatePullRequestRequest) (*UpdatePullRequestResult, error) {
					return nil, nil
				}, Number: 1},
				sb:      &fakeSandbox{res: &tools.ExecCommandResult{Stdout: "1 .M N... 100644 100644 100644 abc abc main.go\x00"}},
				wantErr: "uncommitted changes",
			},
			{
				name: "callback error",
				tool: &UpdatePullRequestTool{update: func(context.Context, tools.Sandbox, UpdatePullRequestRequest) (*UpdatePullRequestResult, error) {
					return nil, errors.New("branch moved")
				}, Number: 42},
				sb:      cleanSB,
				wantErr: "branch moved",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := tc.tool.Run(ctx, tc.sb)
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Run err = %v, want substring %q", err, tc.wantErr)
				}
			})
		}
	})

	t.Run("invokes callback with decoded arguments and preserves values on retry", func(t *testing.T) {
		var calls []UpdatePullRequestRequest
		failOnce := true
		updateFn := func(_ context.Context, _ tools.Sandbox, req UpdatePullRequestRequest) (*UpdatePullRequestResult, error) {
			calls = append(calls, req)
			if failOnce {
				failOnce = false
				return nil, errors.New("sandbox connection lost")
			}
			return &UpdatePullRequestResult{
				Number:  req.Number,
				URL:     "https://github.com/gke-labs/auto-optimizer/pull/42",
				Branch:  "auto-optimizer/goal/run-1",
				HeadSHA: "abcdef1234567890",
			}, nil
		}

		tool := NewUpdatePullRequestTool(updateFn)
		if err := json.Unmarshal([]byte(`{"number":42,"title":"Updated title","body":"Updated body"}`), tool); err != nil {
			t.Fatalf("unmarshal 1: %v", err)
		}
		if _, err := tool.Run(ctx, cleanSB); err == nil || !strings.Contains(err.Error(), "sandbox connection lost") {
			t.Fatalf("Run 1 (transient failure) err = %v, want sandbox connection lost", err)
		}
		msg, err := tool.Run(ctx, cleanSB)
		if err != nil {
			t.Fatalf("Run 1 retry: %v", err)
		}
		if msg.Content == nil {
			t.Fatal("expected non-nil content")
		}
		for _, want := range []string{"#42", "https://github.com/gke-labs/auto-optimizer/pull/42", "abcdef1234567890", "wait"} {
			if !strings.Contains(*msg.Content, want) {
				t.Errorf("content = %q, want substring %q", *msg.Content, want)
			}
		}

		tool2 := NewUpdatePullRequestTool(updateFn)
		if err := json.Unmarshal([]byte(`{"number":42}`), tool2); err != nil {
			t.Fatalf("unmarshal 2: %v", err)
		}
		if _, err := tool2.Run(ctx, cleanSB); err != nil {
			t.Fatalf("Run 2: %v", err)
		}
		if len(calls) != 3 {
			t.Fatalf("calls = %d, want 3", len(calls))
		}
		for i := range 2 {
			if calls[i].Number != 42 || calls[i].Title == nil || *calls[i].Title != "Updated title" || calls[i].Body == nil || *calls[i].Body != "Updated body" {
				t.Errorf("call %d = %+v, want number=42 with title and body", i+1, calls[i])
			}
		}
		if calls[2].Number != 42 || calls[2].Title != nil || calls[2].Body != nil {
			t.Errorf("call 3 = %+v, want number=42 with nil title and body", calls[2])
		}
	})
}
