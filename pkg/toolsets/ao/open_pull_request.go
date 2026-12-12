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

// OpenPullRequestTool validates the model's request to open a pull request and
// ends the session so the control plane can push commits and create it.
type OpenPullRequestTool struct {
	expected OpenPullRequestExpectation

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
	}
}

// Schema returns the LLM tool definition for the open_pull_request tool.
func (t *OpenPullRequestTool) Schema() llm.Tool {
	return llm.Tool{
		Type: "function",
		Function: llm.ToolFunction{
			Name: "open_pull_request",
			Description: "Call this tool to request opening a pull request. " +
				"You must commit your changes with git before calling this tool: " +
				"the control plane pushes the commits that exist on the branch and " +
				"opens the pull request from them; nothing uncommitted is included. " +
				"The session ends after this call.",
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
// working tree has no uncommitted changes. It fills empty Repository and Branch
// fields from the expected values. It rejects mismatched values or a blank
// title. On success, Run returns session.ErrPullRequestRequested so the control
// plane pushes commits and opens the pull request.
func (t *OpenPullRequestTool) Run(ctx context.Context, sandbox tools.Sandbox) (llm.Message, error) {
	if t.Repository == "" {
		t.Repository = t.expected.Repository
	} else if !repoMatches(t.Repository, t.expected.Repository) {
		return llm.Message{}, fmt.Errorf("unexpected repository %q, expected %q", t.Repository, t.expected.Repository)
	}
	if t.Branch == "" {
		t.Branch = t.expected.Branch
	} else if t.Branch != t.expected.Branch {
		return llm.Message{}, fmt.Errorf("unexpected branch %q, expected %q", t.Branch, t.expected.Branch)
	}
	if strings.TrimSpace(t.Title) == "" {
		return llm.Message{}, errors.New("title is required")
	}

	if err := checkCleanWorkingTree(ctx, sandbox, "open_pull_request"); err != nil {
		return llm.Message{}, err
	}

	content := "Pull request recorded. The control plane will review and push your changes."
	return llm.Message{
		Role:    "tool",
		Content: &content,
	}, session.ErrPullRequestRequested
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
