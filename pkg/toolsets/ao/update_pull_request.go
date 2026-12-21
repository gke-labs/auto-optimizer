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
	"strings"

	"github.com/gke-labs/auto-optimizer/pkg/llm"
	"github.com/gke-labs/auto-optimizer/pkg/tools"
)

var _ tools.Tool = &UpdatePullRequestTool{}

// UpdatePullRequestRequest holds the validated parameters that
// [UpdatePullRequestTool] passes to an [UpdatePullRequestFunc].
type UpdatePullRequestRequest struct {
	// Number is the positive pull request number to update.
	Number int
	// Title is the optional replacement pull request title. Leave it nil to
	// keep the existing title.
	Title *string
	// Body is the optional replacement pull request description. Leave it nil
	// to keep the existing body.
	Body *string
}

// UpdatePullRequestResult holds the updated pull request metadata that an
// [UpdatePullRequestFunc] returns after pushing commits.
type UpdatePullRequestResult struct {
	// Number is the pull request number that the control plane updated.
	Number int
	// URL is the web URL of the pull request.
	URL string
	// Branch is the remote git branch that the control plane pushed.
	Branch string
	// HeadSHA is the latest commit SHA on the updated branch.
	HeadSHA string
}

// UpdatePullRequestFunc pushes commits from sandbox onto an existing pull
// request branch and optionally updates its title or body.
type UpdatePullRequestFunc func(ctx context.Context, sandbox tools.Sandbox, req UpdatePullRequestRequest) (*UpdatePullRequestResult, error)

// UpdatePullRequestTool pushes follow-up or rebased commits onto an existing
// open auto-optimizer pull request branch while keeping the session alive.
type UpdatePullRequestTool struct {
	update UpdatePullRequestFunc

	// Number is the positive pull request number in the session's repository.
	Number int `json:"number"`
	// Title is the optional new pull request title. Leave it nil to keep the
	// existing title.
	Title *string `json:"title,omitempty"`
	// Body is the optional new pull request description. Leave it nil to keep
	// the existing body.
	Body *string `json:"body,omitempty"`
}

// NewUpdatePullRequestTool returns an UpdatePullRequestTool that updates pull
// requests through update.
func NewUpdatePullRequestTool(update UpdatePullRequestFunc) *UpdatePullRequestTool {
	return &UpdatePullRequestTool{update: update}
}

// Schema returns the LLM tool definition for the update_pull_request tool.
func (t *UpdatePullRequestTool) Schema() llm.Tool {
	return llm.Tool{
		Type: "function",
		Function: llm.ToolFunction{
			Name: "update_pull_request",
			Description: "Push follow-up or rebased commits from /workspace/repo onto an existing open " +
				"auto-optimizer/ pull request branch and optionally update its title or body, while keeping " +
				"the session alive. Commit all changes with git before calling update_pull_request; only " +
				"committed changes are pushed, nothing uncommitted is included.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"number": map[string]any{
						"type":        "integer",
						"description": "Pull request number in the session's repository.",
					},
					"title": map[string]any{
						"type":        "string",
						"description": "Optional new pull request title.",
					},
					"body": map[string]any{
						"type":        "string",
						"description": "Optional new pull request body.",
					},
				},
				"required": []string{"number"},
			},
		},
	}
}

// Run validates Number and Title, checks that the sandbox git working tree has
// no uncommitted changes, and calls the configured [UpdatePullRequestFunc]. It
// returns a confirmation message naming the updated pull request. Run returns
// an error when the session belongs to no run, Number is not positive, a
// non-nil Title is blank, the working tree is dirty, or the callback returns no
// result.
func (t *UpdatePullRequestTool) Run(ctx context.Context, sandbox tools.Sandbox) (llm.Message, error) {
	req := UpdatePullRequestRequest{
		Number: t.Number,
		Title:  t.Title,
		Body:   t.Body,
	}

	if t.update == nil {
		return llm.Message{}, errors.New("cannot call update_pull_request: session belongs to no run")
	}
	if req.Number <= 0 {
		return llm.Message{}, fmt.Errorf("invalid pull request number %d: must be positive", req.Number)
	}
	if req.Title != nil && strings.TrimSpace(*req.Title) == "" {
		return llm.Message{}, errors.New("title must not be empty")
	}
	if err := checkCleanWorkingTree(ctx, sandbox, "update_pull_request"); err != nil {
		return llm.Message{}, err
	}

	res, err := t.update(ctx, sandbox, req)
	if err != nil {
		return llm.Message{}, err
	}
	if res == nil {
		return llm.Message{}, fmt.Errorf("pull request #%d update returned no result", req.Number)
	}

	num := res.Number
	if num <= 0 {
		num = req.Number
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Updated pull request #%d", num)
	if res.URL != "" {
		fmt.Fprintf(&b, " (%s)", res.URL)
	}
	if res.Branch != "" {
		fmt.Fprintf(&b, " on branch %s", res.Branch)
	}
	if res.HeadSHA != "" {
		fmt.Fprintf(&b, " to %s", res.HeadSHA)
	}
	fmt.Fprintf(&b, ". Call wait with pull_requests: [%d] to wait for further review feedback.", num)
	content := b.String()
	return llm.Message{Role: "tool", Content: &content}, nil
}
