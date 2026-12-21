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
	"strings"
	"testing"

	"github.com/gke-labs/auto-optimizer/pkg/forge"
)

func TestCreatePullRequestCommentTool(t *testing.T) {
	ctx := t.Context()

	t.Run("validation", func(t *testing.T) {
		tool := NewCreatePullRequestCommentTool(nil)
		tool.Number, tool.Body = 5, "hi"
		if _, err := tool.Run(ctx, nil); err == nil || !strings.Contains(err.Error(), "session belongs to no run") {
			t.Fatalf("nil creator err = %v, want 'session belongs to no run'", err)
		}

		for _, tc := range []struct {
			payload string
			want    string
		}{
			{`{"number":0,"body":"hi"}`, "invalid pull request number"},
			{`{"number":5,"body":"   "}`, "comment body must not be empty"},
			{`{"number":5,"body":"hi","reply_to":-1}`, "invalid reply_to"},
		} {
			tool := NewCreatePullRequestCommentTool(func(context.Context, int, string, int64) (*forge.PullRequestComment, error) {
				t.Fatal("creator should not be called for invalid input")
				return nil, nil
			})
			if err := json.Unmarshal([]byte(tc.payload), tool); err != nil {
				t.Fatalf("Unmarshal(%s): %v", tc.payload, err)
			}
			if _, err := tool.Run(ctx, nil); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Run(%s) err = %v, want %q", tc.payload, err, tc.want)
			}
		}
	})

	t.Run("posts inline reply and top-level comment", func(t *testing.T) {
		var calls []int64
		var nextID int64 = 100
		createFn := func(_ context.Context, number int, body string, replyTo int64) (*forge.PullRequestComment, error) {
			calls = append(calls, replyTo)
			nextID++
			return &forge.PullRequestComment{ID: nextID, Body: body}, nil
		}

		runCall := func(payload string) (int64, string) {
			t.Helper()
			tool := NewCreatePullRequestCommentTool(createFn)
			if err := json.Unmarshal([]byte(payload), tool); err != nil {
				t.Fatalf("Unmarshal(%s): %v", payload, err)
			}
			msg, err := tool.Run(ctx, nil)
			if err != nil {
				t.Fatalf("Run(%s): %v", payload, err)
			}
			var got struct {
				ID      int64  `json:"id"`
				Message string `json:"message"`
			}
			if err := json.Unmarshal([]byte(*msg.Content), &got); err != nil {
				t.Fatalf("Unmarshal result %q: %v", *msg.Content, err)
			}
			return got.ID, got.Message
		}

		id1, msg1 := runCall(`{"number":42,"body":"Fixed nil check.","reply_to":501}`)
		id2, msg2 := runCall(`{"number":42,"body":"Updated benchmark results."}`)
		if id1 != 101 || !strings.Contains(msg1, "reply 101") || id2 != 102 || !strings.Contains(msg2, "comment 102") {
			t.Fatalf("got (%d, %q) and (%d, %q)", id1, msg1, id2, msg2)
		}
		if len(calls) != 2 || calls[0] != 501 || calls[1] != 0 {
			t.Fatalf("replyTo calls = %v, want [501 0]", calls)
		}
	})
}
