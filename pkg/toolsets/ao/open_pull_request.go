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
	"github.com/gke-labs/auto-optimizer/pkg/session"
	"github.com/gke-labs/auto-optimizer/pkg/tools"
)

var _ tools.Tool = &OpenPullRequestTool{}

// OpenPullRequestExpectation specifies the expected repository URL and branch
// for a run's pull request.
type OpenPullRequestExpectation struct {
	// Repository is the expected remote repository URL.
	Repository string
	// Branch is the expected git branch name.
	Branch string
}

// OpenPullRequestRequest holds the validated parameters that
// [OpenPullRequestTool] passes to an [OpenPullRequestFunc] for inline creation.
type OpenPullRequestRequest struct {
	// Repository is the target remote repository URL.
	Repository string
	// Branch is the target git branch name.
	Branch string
	// Title is the pull request title.
	Title string
	// Body is the pull request description.
	Body string
}

// OpenPullRequestResult holds the outcome that an [OpenPullRequestFunc] returns
// after pushing commits and opening or reusing a pull request inline.
type OpenPullRequestResult struct {
	// Number is the pull request number when the forge opened or reused one.
	Number int
	// URL is the web URL of the pull request. It is empty when the forge does
	// not support pull requests.
	URL string
	// Branch is the git branch that the control plane pushed to the remote
	// repository.
	Branch string
	// Reused reports whether the control plane reused an existing pull request
	// instead of creating a new one.
	Reused bool
}

// OpenPullRequestFunc pushes commits and opens a pull request inline in the
// control plane without ending the calling session.
type OpenPullRequestFunc func(ctx context.Context, req OpenPullRequestRequest) (*OpenPullRequestResult, error)

// OpenPullRequestTool validates a session's request to open a pull request.
// When [OpenPullRequestTool.WithOpener] sets an [OpenPullRequestFunc], the tool
// opens the pull request inline and keeps the session running. Otherwise it
// records the request and returns [session.ErrPullRequestRequested] so the
// control plane ends the session and pushes the commits.
type OpenPullRequestTool struct {
	expected OpenPullRequestExpectation
	opener   OpenPullRequestFunc
	recorded *OpenPullRequestRequest

	// Repository is the target repository URL. Run defaults it when empty.
	Repository string `json:"repository,omitempty"`
	// Branch is the target git branch name. Run defaults it when empty.
	Branch string `json:"branch,omitempty"`
	// Title is the pull request title.
	Title string `json:"title"`
	// Body is the pull request description.
	Body string `json:"body"`
}

// NewOpenPullRequestTool returns an OpenPullRequestTool that validates calls
// against expected.
func NewOpenPullRequestTool(expected OpenPullRequestExpectation) *OpenPullRequestTool {
	return &OpenPullRequestTool{
		expected: expected,
		recorded: new(OpenPullRequestRequest),
	}
}

// WithOpener configures an optional [OpenPullRequestFunc] that opens the pull
// request inline while keeping the session running. It returns t for chaining.
func (t *OpenPullRequestTool) WithOpener(fn OpenPullRequestFunc) *OpenPullRequestTool {
	t.opener = fn
	return t
}

// Schema returns the LLM tool definition for the open_pull_request tool. It
// notes that the session ends after the call unless
// [OpenPullRequestTool.WithOpener] sets an inline opener.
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

// Run validates the pull request parameters and checks that the sandbox git
// working tree has no uncommitted changes. It defaults empty Repository and
// Branch fields to the expected values and rejects mismatched values or a
// blank title. When [OpenPullRequestTool.WithOpener] sets a callback, Run
// clears the input fields for reuse, invokes the callback inline, and keeps the
// session running. Otherwise Run records the validated request and returns
// [session.ErrPullRequestRequested] so the control plane ends the session,
// pushes commits, and opens the pull request.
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
		if t.recorded != nil {
			*t.recorded = OpenPullRequestRequest{
				Repository: repo,
				Branch:     branch,
				Title:      title,
				Body:       body,
			}
		}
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

// RecordedRequest returns the validated pull request parameters captured by the
// most recent [OpenPullRequestTool.Run] call when no inline opener is set,
// including calls executed on cloned invocations of t.
func (t *OpenPullRequestTool) RecordedRequest() OpenPullRequestRequest {
	if t.recorded != nil {
		return *t.recorded
	}
	return OpenPullRequestRequest{
		Repository: t.Repository,
		Branch:     t.Branch,
		Title:      t.Title,
		Body:       t.Body,
	}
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
