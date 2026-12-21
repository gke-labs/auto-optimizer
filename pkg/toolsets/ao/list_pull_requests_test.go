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
	"time"

	"github.com/gke-labs/auto-optimizer/pkg/forge"
)

func TestListPullRequestsTool(t *testing.T) {
	ctx := t.Context()

	t.Run("validation and error propagation", func(t *testing.T) {
		if _, err := NewListPullRequestsTool(nil).Run(ctx, nil); err == nil || !strings.Contains(err.Error(), "session belongs to no run") {
			t.Fatalf("nil lister err = %v, want 'session belongs to no run'", err)
		}
		for _, tc := range []struct{ payload, wantErr string }{
			{`{"state":"merged"}`, "invalid state"},
			{`{"limit":0}`, "invalid limit"},
			{`{"limit":-2}`, "invalid limit"},
		} {
			tool := NewListPullRequestsTool(func(context.Context, string) ([]forge.PullRequest, error) {
				t.Fatal("lister should not be called on invalid args")
				return nil, nil
			})
			if err := json.Unmarshal([]byte(tc.payload), tool); err != nil {
				t.Fatalf("Unmarshal(%s): %v", tc.payload, err)
			}
			if _, err := tool.Run(ctx, nil); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Run(%s) err = %v, want %q", tc.payload, err, tc.wantErr)
			}
		}

		wantErr := errors.New("forge down")
		tool := NewListPullRequestsTool(func(context.Context, string) ([]forge.PullRequest, error) {
			return nil, wantErr
		})
		if _, err := tool.Run(ctx, nil); !errors.Is(err, wantErr) {
			t.Fatalf("err = %v, want %v", err, wantErr)
		}
	})

	t.Run("filters state, head_prefix, limits, and omits bodies", func(t *testing.T) {
		const repoURL = "https://github.com/gke-labs/test-repo"
		ts := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
		fake := forge.NewFake()
		fake.SetPullRequests(repoURL, []forge.PullRequest{
			{Number: 1, Title: "Merged", Body: "secret-body-1", State: "closed", Merged: true, Head: "auto-optimizer/g1/r1", URL: repoURL + "/pull/1", UpdatedAt: ts},
			{Number: 2, Title: "Rejected", Body: "secret-body-2", State: "closed", Merged: false, Head: "auto-optimizer/g1/r2", URL: repoURL + "/pull/2", UpdatedAt: ts},
			{Number: 3, Title: "Open AO", Body: "secret-body-3", State: "open", Merged: false, Head: "auto-optimizer/g2/r1", URL: repoURL + "/pull/3", UpdatedAt: ts},
			{Number: 4, Title: "Manual", Body: "secret-body-4", State: "open", Merged: false, Head: "feature/x", URL: repoURL + "/pull/4", UpdatedAt: ts},
		})
		lister := func(ctx context.Context, headPrefix string) ([]forge.PullRequest, error) {
			return fake.ListPullRequests(ctx, repoURL, headPrefix)
		}

		call := func(payload string) []PullRequestSummary {
			t.Helper()
			tool := NewListPullRequestsTool(lister)
			if err := json.Unmarshal([]byte(payload), tool); err != nil {
				t.Fatalf("Unmarshal(%s): %v", payload, err)
			}
			msg, err := tool.Run(ctx, nil)
			if err != nil {
				t.Fatalf("Run(%s): %v", payload, err)
			}
			if strings.Contains(*msg.Content, "secret-body-") {
				t.Fatalf("Run(%s) leaked PR body in %s", payload, *msg.Content)
			}
			var got []PullRequestSummary
			if err := json.Unmarshal([]byte(*msg.Content), &got); err != nil {
				t.Fatalf("Unmarshal result: %v", err)
			}
			return got
		}

		// Default state is "all", newest first.
		if got := call(`{}`); len(got) != 4 || got[0].Number != 4 || !got[3].Merged || got[2].Merged || !got[3].UpdatedAt.Equal(ts) {
			t.Fatalf("default call = %+v", got)
		}
		if got := call(`{"state":"open","head_prefix":"auto-optimizer/"}`); len(got) != 1 || got[0].Number != 3 {
			t.Fatalf("open+prefix = %+v, want [#3]", got)
		}
		if got := call(`{"state":"closed","limit":1}`); len(got) != 1 || got[0].Number != 2 || got[0].Merged {
			t.Fatalf("closed+limit=1 = %+v, want [#2 unmerged]", got)
		}
	})

	t.Run("default and max limits", func(t *testing.T) {
		many := make([]forge.PullRequest, 120)
		for i := range many {
			many[i] = forge.PullRequest{Number: i + 1, State: "open"}
		}
		tool := NewListPullRequestsTool(func(context.Context, string) ([]forge.PullRequest, error) {
			return many, nil
		})
		for _, tc := range []struct {
			payload string
			want    int
		}{
			{`{}`, defaultListPullRequestsLimit},
			{`{"limit":500}`, maxListPullRequestsLimit},
		} {
			if err := json.Unmarshal([]byte(tc.payload), tool); err != nil {
				t.Fatalf("Unmarshal(%s): %v", tc.payload, err)
			}
			msg, err := tool.Run(ctx, nil)
			if err != nil {
				t.Fatalf("Run(%s): %v", tc.payload, err)
			}
			var got []PullRequestSummary
			if err := json.Unmarshal([]byte(*msg.Content), &got); err != nil {
				t.Fatalf("Unmarshal result: %v", err)
			}
			if len(got) != tc.want {
				t.Errorf("Run(%s) returned %d PRs, want %d", tc.payload, len(got), tc.want)
			}
		}
	})
}
