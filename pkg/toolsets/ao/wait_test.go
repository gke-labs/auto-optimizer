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
	"slices"
	"strings"
	"testing"
	"time"
)

func TestWaitTool_Schema(t *testing.T) {
	tool := NewWaitTool(nil)
	schema := tool.Schema()

	if schema.Function.Name != "wait" {
		t.Errorf("schema function name = %q, want wait", schema.Function.Name)
	}
	if schema.Function.Description == "" {
		t.Error("schema function description is empty")
	}

	params, ok := schema.Function.Parameters.(map[string]any)
	if !ok {
		t.Fatalf("parameters is %T, want map[string]any", schema.Function.Parameters)
	}
	props, ok := params["properties"].(map[string]any)
	if !ok {
		t.Fatalf("properties is %T, want map[string]any", params["properties"])
	}
	for name, wantType := range map[string]string{
		"timeout":       "string",
		"until":         "string",
		"cron":          "string",
		"pull_requests": "array",
	} {
		prop, ok := props[name].(map[string]any)
		if !ok || prop["type"] != wantType {
			t.Errorf("%s property = %v, want type: %s", name, prop, wantType)
		}
	}
}

func TestWaitTool_Run(t *testing.T) {
	ctx := t.Context()
	noop := func(_ context.Context, _ WaitRequest) (string, error) { return "", nil }

	t.Run("nil waiter returns error", func(t *testing.T) {
		tool := NewWaitTool(nil)
		tool.Timeout = "5s"
		_, err := tool.Run(ctx, nil)
		if err == nil || !strings.Contains(err.Error(), "session belongs to no run") {
			t.Fatalf("expected 'session belongs to no run' error, got %v", err)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		cases := []struct {
			name    string
			payload string
			wantErr string
		}{
			{"invalid timeout", `{"timeout":"notaduration"}`, "invalid timeout"},
			{"zero timeout", `{"timeout":"0s"}`, "timeout must be positive"},
			{"negative timeout", `{"timeout":"-5s"}`, "timeout must be positive"},
			{"invalid until", `{"until":"tomorrow"}`, "invalid until"},
			{"invalid cron", `{"cron":"* * *"}`, "invalid cron"},
			{"impossible cron date", `{"cron":"0 0 31 2 *"}`, "invalid cron"},
			{"non-positive PR number", `{"pull_requests":[0]}`, "invalid pull request number"},
			{"negative PR number", `{"pull_requests":[42,-1]}`, "invalid pull request number"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tool := NewWaitTool(noop)
				if err := json.Unmarshal([]byte(tc.payload), tool); err != nil {
					t.Fatalf("json.Unmarshal: %v", err)
				}
				if _, err := tool.Run(ctx, nil); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Run(%s) err = %v, want substring %q", tc.payload, err, tc.wantErr)
				}
			})
		}
	})

	t.Run("parses all fields and applies defaults", func(t *testing.T) {
		var got []WaitRequest
		waiter := func(_ context.Context, req WaitRequest) (string, error) {
			got = append(got, req)
			return "A message arrived.", nil
		}

		tool := NewWaitTool(waiter)
		payload := `{"timeout":"250ms","until":"2026-12-03T09:00:00Z","cron":"0 */6 * * *","pull_requests":[42,7,42]}`
		if err := json.Unmarshal([]byte(payload), tool); err != nil {
			t.Fatalf("json.Unmarshal: %v", err)
		}
		msg, err := tool.Run(ctx, nil)
		if err != nil {
			t.Fatalf("first Run: %v", err)
		}
		if msg.Role != "tool" || msg.Content == nil || *msg.Content != "A message arrived." {
			t.Errorf("unexpected first message: %+v", msg)
		}

		// PR-only wait does not set default timeout.
		tool = NewWaitTool(waiter)
		if err := json.Unmarshal([]byte(`{"pull_requests":[12]}`), tool); err != nil {
			t.Fatalf("json.Unmarshal: %v", err)
		}
		if _, err := tool.Run(ctx, nil); err != nil {
			t.Fatalf("second Run: %v", err)
		}

		// Empty JSON falls back to DefaultWaitTimeout.
		tool = NewWaitTool(waiter)
		if err := json.Unmarshal([]byte(`{}`), tool); err != nil {
			t.Fatalf("json.Unmarshal: %v", err)
		}
		if _, err := tool.Run(ctx, nil); err != nil {
			t.Fatalf("third Run: %v", err)
		}

		if len(got) != 3 {
			t.Fatalf("got %d requests, want 3", len(got))
		}
		wantUntil := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC)
		if got[0].Timeout != 250*time.Millisecond || !got[0].Until.Equal(wantUntil) ||
			got[0].Cron != "0 */6 * * *" || !slices.Equal(got[0].PullRequests, []int{42, 7}) {
			t.Errorf("got[0] = %+v, unexpected", got[0])
		}
		if got[1].Timeout != 0 || !got[1].Until.IsZero() || got[1].Cron != "" || !slices.Equal(got[1].PullRequests, []int{12}) {
			t.Errorf("got[1] = %+v, want only PullRequests=[12]", got[1])
		}
		if got[2].Timeout != DefaultWaitTimeout || !got[2].Until.IsZero() || got[2].Cron != "" || len(got[2].PullRequests) != 0 {
			t.Errorf("got[2] = %+v, want DefaultWaitTimeout only", got[2])
		}
	})

	t.Run("waiter error propagated", func(t *testing.T) {
		wantErr := errors.New("wait failed")
		tool := NewWaitTool(func(_ context.Context, _ WaitRequest) (string, error) {
			return "", wantErr
		})
		tool.Timeout = "1s"
		_, err := tool.Run(ctx, nil)
		if !errors.Is(err, wantErr) {
			t.Fatalf("got err %v, want %v", err, wantErr)
		}
	})
}

func TestNextTime(t *testing.T) {
	utc := func(y int, m time.Month, d, hr, min, sec int) time.Time {
		return time.Date(y, m, d, hr, min, sec, 0, time.UTC)
	}

	valid := []struct {
		name  string
		expr  string
		after time.Time
		want  time.Time
	}{
		{
			name:  "every 15 minutes",
			expr:  "*/15 * * * *",
			after: utc(2026, 12, 2, 10, 15, 0),
			want:  utc(2026, 12, 2, 10, 30, 0),
		},
		{
			name:  "sub-minute after advances to matching next minute",
			expr:  "*/15 * * * *",
			after: utc(2026, 12, 2, 10, 14, 59),
			want:  utc(2026, 12, 2, 10, 15, 0),
		},
		{
			name:  "every 6 hours on the hour",
			expr:  "0 */6 * * *",
			after: utc(2026, 12, 2, 18, 0, 0),
			want:  utc(2026, 12, 3, 0, 0, 0),
		},
		{
			name:  "weekday range skips weekend",
			expr:  "30 9 * * 1-5",
			after: utc(2026, 12, 4, 9, 30, 0), // Friday
			want:  utc(2026, 12, 7, 9, 30, 0), // Monday
		},
		{
			name:  "day-of-week 7 treated as Sunday",
			expr:  "0 8 * * 7",
			after: utc(2026, 12, 5, 12, 0, 0), // Saturday
			want:  utc(2026, 12, 6, 8, 0, 0),  // Sunday
		},
		{
			name:  "lists and stepped ranges",
			expr:  "5,20-40/10 12 1,15 * *",
			after: utc(2026, 12, 1, 12, 20, 0),
			want:  utc(2026, 12, 1, 12, 30, 0),
		},
		{
			name:  "both dom and dow restricted uses union",
			expr:  "0 0 15 * 1",
			after: utc(2026, 12, 13, 0, 0, 0), // Sunday -> Monday 14th comes before 15th
			want:  utc(2026, 12, 14, 0, 0, 0),
		},
		{
			name:  "leap year Feb 29",
			expr:  "0 0 29 2 *",
			after: utc(2026, 12, 2, 0, 0, 0),
			want:  utc(2028, 2, 29, 0, 0, 0),
		},
	}

	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			got, err := NextTime(tc.expr, tc.after)
			if err != nil {
				t.Fatalf("NextTime(%q, %v) unexpected error: %v", tc.expr, tc.after, err)
			}
			if !got.Equal(tc.want) {
				t.Errorf("NextTime(%q, %v) = %v, want %v", tc.expr, tc.after, got, tc.want)
			}
		})
	}

	invalid := []string{
		"",
		"* * * *",
		"* * * * * *",
		"60 * * * *",
		"* 24 * * *",
		"* * 0 * *",
		"* * 32 * *",
		"* * * 13 *",
		"* * * * 8",
		"*/0 * * * *",
		"*/-1 * * * *",
		"5-2 * * * *",
		"1,,2 * * * *",
		"1, * * * *",
		"*/15/2 * * * *",
		"0 0 31 2 *",
	}
	for _, expr := range invalid {
		t.Run("invalid_"+expr, func(t *testing.T) {
			if _, err := NextTime(expr, utc(2026, 12, 2, 0, 0, 0)); err == nil {
				t.Errorf("NextTime(%q) succeeded, want error", expr)
			}
		})
	}
}
