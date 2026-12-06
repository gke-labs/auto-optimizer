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
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/auto-optimizer/pkg/llm"
	"github.com/gke-labs/auto-optimizer/pkg/tools"
)

// DefaultWaitTimeout is the fallback duration when a wait call sets no time or
// pull request condition.
const DefaultWaitTimeout = time.Minute

var _ tools.Tool = &WaitTool{}

// WaitRequest holds the parsed wakeup conditions for a wait tool call.
type WaitRequest struct {
	// Timeout is the maximum duration to wait before waking.
	Timeout time.Duration
	// Until is the UTC timestamp at which to wake.
	Until time.Time
	// Cron is a 5-field UTC cron expression specifying the next wakeup time.
	Cron string
	// PullRequests lists pull request numbers to watch for updates.
	PullRequests []int
}

// WaitFunc blocks until a wait condition triggers or the session deadline
// passes. It returns a message describing why the session woke.
type WaitFunc func(ctx context.Context, req WaitRequest) (string, error)

// WaitTool pauses a session without spending model turns until an event arrives
// or a scheduled wakeup time occurs.
type WaitTool struct {
	waiter WaitFunc

	// Timeout is a Go duration string such as "30s" or "2h".
	Timeout string `json:"timeout"`
	// Until is an RFC3339 timestamp string for the wakeup time.
	Until string `json:"until"`
	// Cron is a 5-field UTC cron schedule string such as "0 */6 * * *".
	Cron string `json:"cron"`
	// PullRequests lists positive pull request numbers to monitor for updates.
	PullRequests []int `json:"pull_requests"`
}

// NewWaitTool returns a WaitTool that delegates waiting to waiter.
func NewWaitTool(waiter WaitFunc) *WaitTool {
	return &WaitTool{waiter: waiter}
}

// Schema returns the LLM tool definition for the wait tool.
func (t *WaitTool) Schema() llm.Tool {
	return llm.Tool{
		Type: "function",
		Function: llm.ToolFunction{
			Name: "wait",
			Description: "Pause until a message arrives, a child session stops, a pull request updates, " +
				"or a scheduled wakeup time (timeout, until, or cron) is reached. Waiting uses no model turns.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"timeout": map[string]any{
						"type":        "string",
						"description": `Maximum time to wait as a Go duration such as "30s" or "2h". Defaults to 1m if no other condition is set.`,
					},
					"until": map[string]any{
						"type":        "string",
						"description": `Wake up at this RFC3339 timestamp such as "2026-12-03T09:00:00Z".`,
					},
					"cron": map[string]any{
						"type":        "string",
						"description": `Wake up at the next tick of this 5-field UTC cron schedule such as "0 */6 * * *".`,
					},
					"pull_requests": map[string]any{
						"type":        "array",
						"items":       map[string]any{"type": "integer"},
						"description": "Pull request numbers in the session's repository to wait on for updates.",
					},
				},
			},
		},
	}
}

// Run parses and validates the wait arguments, clears the input fields for
// reuse, and calls the configured WaitFunc. When the caller omits all wakeup
// conditions, Run defaults Timeout to DefaultWaitTimeout.
func (t *WaitTool) Run(ctx context.Context, _ tools.Sandbox) (llm.Message, error) {
	rawTimeout := strings.TrimSpace(t.Timeout)
	rawUntil := strings.TrimSpace(t.Until)
	rawCron := strings.TrimSpace(t.Cron)
	rawPRs := t.PullRequests
	t.Timeout, t.Until, t.Cron, t.PullRequests = "", "", "", nil

	if t.waiter == nil {
		return llm.Message{}, errors.New("cannot call wait: session belongs to no run")
	}

	var req WaitRequest
	if rawTimeout != "" {
		d, err := time.ParseDuration(rawTimeout)
		if err != nil {
			return llm.Message{}, fmt.Errorf("invalid timeout %q: %w", rawTimeout, err)
		}
		if d <= 0 {
			return llm.Message{}, errors.New("timeout must be positive")
		}
		req.Timeout = d
	}
	if rawUntil != "" {
		ts, err := time.Parse(time.RFC3339, rawUntil)
		if err != nil {
			return llm.Message{}, fmt.Errorf("invalid until %q: %w", rawUntil, err)
		}
		req.Until = ts.UTC()
	}
	if rawCron != "" {
		if _, err := NextTime(rawCron, time.Unix(0, 0).UTC()); err != nil {
			return llm.Message{}, fmt.Errorf("invalid cron %q: %w", rawCron, err)
		}
		req.Cron = rawCron
	}
	if len(rawPRs) > 0 {
		seen := make(map[int]bool, len(rawPRs))
		for _, n := range rawPRs {
			if n <= 0 {
				return llm.Message{}, fmt.Errorf("invalid pull request number %d: must be positive", n)
			}
			if !seen[n] {
				seen[n] = true
				req.PullRequests = append(req.PullRequests, n)
			}
		}
	}
	if req.Timeout == 0 && req.Until.IsZero() && req.Cron == "" && len(req.PullRequests) == 0 {
		req.Timeout = DefaultWaitTimeout
	}

	content, err := t.waiter(ctx, req)
	if err != nil {
		return llm.Message{}, err
	}
	return llm.Message{Role: "tool", Content: &content}, nil
}

type cronSchedule struct {
	minute  uint64
	hour    uint64
	dom     uint64
	month   uint64
	dow     uint64
	domWild bool
	dowWild bool
}

func (s cronSchedule) dayMatches(t time.Time) bool {
	domMatch := s.dom&(1<<uint(t.Day())) != 0
	dowMatch := s.dow&(1<<uint(t.Weekday())) != 0
	if !s.domWild && !s.dowWild {
		return domMatch || dowMatch
	}
	return domMatch && dowMatch
}

// NextTime returns the earliest UTC time strictly after after that matches the
// 5-field cron expression expr. The five fields specify minute, hour,
// day-of-month, month, and day-of-week. It returns an error when expr is
// invalid or has no matching time within eight years.
func NextTime(expr string, after time.Time) (time.Time, error) {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return time.Time{}, fmt.Errorf("expected 5 fields, got %d", len(fields))
	}
	var (
		s   cronSchedule
		err error
	)
	if s.minute, err = parseCronField(fields[0], 0, 59, false); err != nil {
		return time.Time{}, fmt.Errorf("minute field: %w", err)
	}
	if s.hour, err = parseCronField(fields[1], 0, 23, false); err != nil {
		return time.Time{}, fmt.Errorf("hour field: %w", err)
	}
	if s.dom, err = parseCronField(fields[2], 1, 31, false); err != nil {
		return time.Time{}, fmt.Errorf("day-of-month field: %w", err)
	}
	if s.month, err = parseCronField(fields[3], 1, 12, false); err != nil {
		return time.Time{}, fmt.Errorf("month field: %w", err)
	}
	if s.dow, err = parseCronField(fields[4], 0, 6, true); err != nil {
		return time.Time{}, fmt.Errorf("day-of-week field: %w", err)
	}
	s.domWild = fields[2] == "*"
	s.dowWild = fields[4] == "*"

	a := after.UTC()
	t := time.Date(a.Year(), a.Month(), a.Day(), a.Hour(), a.Minute(), 0, 0, time.UTC).Add(time.Minute)
	limit := t.AddDate(8, 0, 1)
	for !t.After(limit) {
		if s.month&(1<<uint(t.Month())) == 0 {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !s.dayMatches(t) {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if s.hour&(1<<uint(t.Hour())) == 0 {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, time.UTC)
			continue
		}
		if s.minute&(1<<uint(t.Minute())) == 0 {
			t = t.Add(time.Minute)
			continue
		}
		return t, nil
	}
	return time.Time{}, fmt.Errorf("cron %q has no matching time within 8 years", expr)
}

func parseCronField(field string, minVal, maxVal int, isDow bool) (uint64, error) {
	maxBound := maxVal
	if isDow {
		maxBound = 7
	}
	var mask uint64
	for part := range strings.SplitSeq(field, ",") {
		if part == "" {
			return 0, fmt.Errorf("empty list item in %q", field)
		}
		base, stepStr, hasStep := strings.Cut(part, "/")
		step := 1
		if hasStep {
			var err error
			if step, err = parseCronInt(stepStr); err != nil || step <= 0 {
				return 0, fmt.Errorf("invalid step in %q", part)
			}
		}
		var lo, hi int
		switch {
		case base == "*":
			lo, hi = minVal, maxVal
		case strings.Contains(base, "-"):
			a, b, _ := strings.Cut(base, "-")
			var err1, err2 error
			lo, err1 = parseCronInt(a)
			hi, err2 = parseCronInt(b)
			if err1 != nil || err2 != nil || lo < minVal || hi > maxBound || lo > hi {
				return 0, fmt.Errorf("invalid range %q", base)
			}
		default:
			v, err := parseCronInt(base)
			if err != nil || v < minVal || v > maxBound {
				return 0, fmt.Errorf("invalid value %q", base)
			}
			lo, hi = v, v
			if hasStep {
				hi = max(v, maxVal)
			}
		}
		for i := lo; i <= hi; i += step {
			bit := i
			if isDow && bit == 7 {
				bit = 0
			}
			mask |= 1 << uint(bit)
		}
	}
	return mask, nil
}

func parseCronInt(s string) (int, error) {
	if s == "" || s[0] < '0' || s[0] > '9' {
		return 0, errors.New("not an unsigned integer")
	}
	return strconv.Atoi(s)
}
