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

// Package ao provides control-plane tools for auto-optimizer sessions.
package ao

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/gke-labs/auto-optimizer/pkg/llm"
	"github.com/gke-labs/auto-optimizer/pkg/session"
	"github.com/gke-labs/auto-optimizer/pkg/tools"
)

var _ tools.Tool = &OpenPullRequestTool{}

// OpenPullRequestExpectation holds the expected repository URL and branch for a run.
type OpenPullRequestExpectation struct {
	Repository string
	Branch     string
}

// OpenPullRequestRequest holds the validated parameters for opening a pull request.
type OpenPullRequestRequest struct {
	Repository string
	Branch     string
	Title      string
	Body       string
}

// OpenPullRequestResult holds the outcome of opening a pull request inline.
type OpenPullRequestResult struct {
	Number int
	URL    string
	Branch string
	Reused bool
}

// OpenPullRequestFunc executes pull request creation inline in the control plane.
type OpenPullRequestFunc func(ctx context.Context, req OpenPullRequestRequest) (*OpenPullRequestResult, error)

// OpenPullRequestTool is a run-scoped tool that opens a pull request inline when
// configured with an OpenPullRequestFunc, or records the request and ends the
// session with session.ErrPullRequestRequested when no callback is set.
type OpenPullRequestTool struct {
	expected OpenPullRequestExpectation
	opener   OpenPullRequestFunc

	Repository string `json:"repository,omitempty"`
	Branch     string `json:"branch,omitempty"`
	Title      string `json:"title"`
	Body       string `json:"body"`
}

// NewOpenPullRequestTool returns a new OpenPullRequestTool instance.
func NewOpenPullRequestTool(expected OpenPullRequestExpectation) *OpenPullRequestTool {
	return &OpenPullRequestTool{
		expected: expected,
	}
}

// WithOpener configures an optional control-plane callback that opens the pull
// request inline and keeps the session running.
func (t *OpenPullRequestTool) WithOpener(fn OpenPullRequestFunc) *OpenPullRequestTool {
	t.opener = fn
	return t
}

// Schema implements tools.Tool.
func (t *OpenPullRequestTool) Schema() llm.Tool {
	desc := "Call this tool to open a pull request. " +
		"You must commit your changes with git before calling this tool: " +
		"the control plane pushes the commits that exist on the branch and " +
		"opens the pull request from them; nothing uncommitted is included."
	if t.opener == nil {
		desc += " The session ends after this call."
	}
	return llm.Tool{
		Type: "function",
		Function: llm.ToolFunction{
			Name:        "open_pull_request",
			Description: desc,
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"repository": map[string]any{
						"type":        "string",
						"description": "Repository URL for this run as given in the repository facts. Optional; defaults to the expected repository, but a wrong value is refused.",
					},
					"branch": map[string]any{
						"type":        "string",
						"description": "Branch name for this run as given in the repository facts. Optional; defaults to the expected branch, but a wrong value is refused.",
					},
					"title": map[string]any{
						"type":        "string",
						"description": "Title of the pull request.",
					},
					"body": map[string]any{
						"type":        "string",
						"description": "Description of the pull request.",
					},
				},
				"required": []string{"title", "body"},
			},
		},
	}
}

// Run implements tools.Tool. It defaults omitted repository and branch values
// to the expected values, verifies any provided values match the expected values,
// rejects an empty title with a tool error, and verifies the working tree is clean
// via git status in the sandbox. When an OpenPullRequestFunc is configured, it
// executes the callback inline and keeps the session running; otherwise it returns
// session.ErrPullRequestRequested to signal the control plane to take over.
func (t *OpenPullRequestTool) Run(ctx context.Context, sandbox tools.Sandbox) (llm.Message, error) {
	repo, branch, title, body := t.Repository, t.Branch, t.Title, t.Body
	if t.opener != nil {
		t.Repository, t.Branch, t.Title, t.Body = "", "", "", ""
	}
	if repo == "" {
		repo = t.expected.Repository
		if t.opener == nil {
			t.Repository = repo
		}
	} else if !repoMatches(repo, t.expected.Repository) {
		return llm.Message{}, fmt.Errorf("unexpected repository %q, expected %q", repo, t.expected.Repository)
	}
	if branch == "" {
		branch = t.expected.Branch
		if t.opener == nil {
			t.Branch = branch
		}
	} else if branch != t.expected.Branch {
		return llm.Message{}, fmt.Errorf("unexpected branch %q, expected %q", branch, t.expected.Branch)
	}
	if strings.TrimSpace(title) == "" {
		return llm.Message{}, errors.New("title is required")
	}

	if err := checkCleanWorkingTree(ctx, sandbox, "open_pull_request"); err != nil {
		return llm.Message{}, err
	}

	if t.opener == nil {
		content := "Pull request recorded. The control plane will review and push your changes."
		return llm.Message{
			Role:    "tool",
			Content: &content,
		}, session.ErrPullRequestRequested
	}

	res, err := t.opener(ctx, OpenPullRequestRequest{
		Repository: repo,
		Branch:     branch,
		Title:      title,
		Body:       body,
	})
	if err != nil {
		return llm.Message{}, err
	}

	content := formatOpenPullRequestResult(res)
	return llm.Message{
		Role:    "tool",
		Content: &content,
	}, nil
}

func checkCleanWorkingTree(ctx context.Context, sandbox tools.Sandbox, toolName string) error {
	if sandbox == nil {
		return errors.New("sandbox is required")
	}

	git := session.NewGit(sandbox, "/workspace/repo")
	entries, err := git.Status(ctx)
	if err != nil {
		return fmt.Errorf("git status: %w", err)
	}

	if len(entries) > 0 {
		var paths []string
		for _, e := range entries {
			paths = append(paths, e.Path)
			if len(paths) == 5 {
				break
			}
		}
		msg := fmt.Sprintf("the working tree has uncommitted changes; commit them with git, then call %s again", toolName)
		if len(paths) > 0 {
			msg += ": " + strings.Join(paths, ", ")
		}
		return errors.New(msg)
	}
	return nil
}

func formatOpenPullRequestResult(res *OpenPullRequestResult) string {
	if res == nil {
		return "Pull request opened.\n\nCall finish if no further action is needed."
	}
	if res.URL != "" {
		action := "Opened"
		if res.Reused {
			action = "Reused existing"
		}
		if res.Number > 0 {
			return fmt.Sprintf(
				"%s pull request #%d: %s\n\nCall wait with pull_requests: [%d] to monitor for review comments and CI updates, or call finish if no further action is needed.",
				action, res.Number, res.URL, res.Number,
			)
		}
		return fmt.Sprintf("%s pull request: %s\n\nCall finish if no further action is needed.", action, res.URL)
	}
	if res.Branch != "" {
		return fmt.Sprintf("Pushed branch %s (the configured forge does not support opening pull requests).\n\nCall finish if no further action is needed.", res.Branch)
	}
	return "Pull request opened.\n\nCall finish if no further action is needed."
}

func repoMatches(got, expected string) bool {
	return normalizeRepo(got) == normalizeRepo(expected)
}

func normalizeRepo(repo string) string {
	repo = strings.TrimSpace(repo)
	for {
		trimmed := strings.TrimSuffix(repo, "/")
		trimmed = strings.TrimSuffix(trimmed, ".git")
		if trimmed == repo {
			break
		}
		repo = trimmed
	}
	return repo
}
