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

	"github.com/gke-labs/auto-optimizer/pkg/forge"
)

func TestGetPullRequestTool(t *testing.T) {
	ctx := t.Context()

	t.Run("validation and error propagation", func(t *testing.T) {
		tool := NewGetPullRequestTool(nil)
		tool.Number = 7
		if _, err := tool.Run(ctx, nil); err == nil || !strings.Contains(err.Error(), "session belongs to no run") {
			t.Fatalf("nil getter err = %v, want 'session belongs to no run'", err)
		}

		for _, payload := range []string{`{}`, `{"number":0}`, `{"number":-3}`} {
			tool := NewGetPullRequestTool(func(context.Context, int) (*forge.PullRequestDetails, error) {
				t.Fatal("getter should not be called for invalid number")
				return nil, nil
			})
			if err := json.Unmarshal([]byte(payload), tool); err != nil {
				t.Fatalf("Unmarshal(%s): %v", payload, err)
			}
			if _, err := tool.Run(ctx, nil); err == nil || !strings.Contains(err.Error(), "invalid pull request number") {
				t.Fatalf("Run(%s) err = %v, want invalid pull request number", payload, err)
			}
		}

		wantErr := errors.New("not found")
		tool = NewGetPullRequestTool(func(context.Context, int) (*forge.PullRequestDetails, error) {
			return nil, wantErr
		})
		tool.Number = 9
		if _, err := tool.Run(ctx, nil); !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
	})

	t.Run("returns JSON details", func(t *testing.T) {
		const repoURL = "https://github.com/gke-labs/test-repo"
		fake := forge.NewFake()
		fake.SetPullRequests(repoURL, []forge.PullRequest{{Number: 42, Title: "Speed up parser", State: "open"}})
		fake.SetPullRequestReviewComments(repoURL, 42, []forge.PullRequestReviewComment{
			{ID: 501, Author: "reviewer", Path: "parser.go", Line: 18, Body: "Check nil slice"},
		})
		fake.SetPullRequestChecks(repoURL, 42, []forge.CheckRun{
			{Name: "unit-tests", Status: "completed", Conclusion: "success"},
		})

		tool := NewGetPullRequestTool(func(ctx context.Context, number int) (*forge.PullRequestDetails, error) {
			return fake.GetPullRequest(ctx, repoURL, number)
		})
		if err := json.Unmarshal([]byte(`{"number":42}`), tool); err != nil {
			t.Fatalf("Unmarshal: %v", err)
		}
		msg, err := tool.Run(ctx, nil)
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
		if msg.Role != "tool" || msg.Content == nil {
			t.Fatalf("unexpected tool message: %+v", msg)
		}
		var got forge.PullRequestDetails
		if err := json.Unmarshal([]byte(*msg.Content), &got); err != nil {
			t.Fatalf("Unmarshal result: %v", err)
		}
		if got.Number != 42 || got.Title != "Speed up parser" ||
			len(got.ReviewComments) != 1 || got.ReviewComments[0].ID != 501 ||
			len(got.Checks) != 1 || got.Checks[0].Conclusion != "success" {
			t.Fatalf("unexpected details: %+v", got)
		}
	})
}
