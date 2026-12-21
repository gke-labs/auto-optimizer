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
	"fmt"
	"strings"

	"github.com/gke-labs/auto-optimizer/pkg/forge"
	"github.com/gke-labs/auto-optimizer/pkg/llm"
	"github.com/gke-labs/auto-optimizer/pkg/tools"
)

var _ tools.Tool = &CreatePullRequestCommentTool{}

// CreatePullRequestCommentFunc posts a comment on a pull request in the
// session's repository. It posts a top-level comment when replyTo is zero and
// replies to the matching inline review comment when replyTo is positive.
type CreatePullRequestCommentFunc func(ctx context.Context, number int, body string, replyTo int64) (*forge.PullRequestComment, error)

// CreatePullRequestCommentTool posts top-level comments or inline review
// replies on pull requests through the control plane.
type CreatePullRequestCommentTool struct {
	create CreatePullRequestCommentFunc

	// Number is the positive pull request number in the session's repository.
	Number int `json:"number"`
	// Body is the non-empty comment text to post.
	Body string `json:"body"`
	// ReplyTo is the inline review comment ID to reply to. Leave it zero to
	// post a top-level pull request comment.
	ReplyTo int64 `json:"reply_to"`
}

// NewCreatePullRequestCommentTool returns a CreatePullRequestCommentTool that
// posts comments through create.
func NewCreatePullRequestCommentTool(create CreatePullRequestCommentFunc) *CreatePullRequestCommentTool {
	return &CreatePullRequestCommentTool{create: create}
}

// Schema returns the LLM tool definition for the create_pull_request_comment
// tool.
func (t *CreatePullRequestCommentTool) Schema() llm.Tool {
	return llm.Tool{
		Type: "function",
		Function: llm.ToolFunction{
			Name: "create_pull_request_comment",
			Description: "Post a top-level comment on a pull request in the session's repository, " +
				"or reply to an inline review comment thread when reply_to is set.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"number": map[string]any{
						"type":        "integer",
						"description": "Pull request number in the session's repository.",
					},
					"body": map[string]any{
						"type":        "string",
						"description": "Comment text to post.",
					},
					"reply_to": map[string]any{
						"type":        "integer",
						"description": "Inline review comment ID to reply to. Omit for a top-level pull request comment.",
					},
				},
				"required": []string{"number", "body"},
			},
		},
	}
}

// Run validates Number, Body, and ReplyTo, and calls the configured
// [CreatePullRequestCommentFunc]. It returns the created comment ID and a
// confirmation message as JSON. Run returns an error when the session belongs
// to no run, Number is not positive, Body is blank, ReplyTo is negative, or the
// callback returns no comment.
func (t *CreatePullRequestCommentTool) Run(ctx context.Context, _ tools.Sandbox) (llm.Message, error) {
	number, body, replyTo := t.Number, t.Body, t.ReplyTo

	if t.create == nil {
		return llm.Message{}, errors.New("cannot call create_pull_request_comment: session belongs to no run")
	}
	if number <= 0 {
		return llm.Message{}, fmt.Errorf("invalid pull request number %d: must be positive", number)
	}
	if strings.TrimSpace(body) == "" {
		return llm.Message{}, errors.New("comment body must not be empty")
	}
	if replyTo < 0 {
		return llm.Message{}, fmt.Errorf("invalid reply_to comment ID %d: must be non-negative", replyTo)
	}

	comment, err := t.create(ctx, number, body, replyTo)
	if err != nil {
		return llm.Message{}, err
	}
	if comment == nil {
		return llm.Message{}, fmt.Errorf("pull request %d comment returned no result", number)
	}

	summary := struct {
		ID      int64  `json:"id"`
		Message string `json:"message"`
	}{
		ID:      comment.ID,
		Message: fmt.Sprintf("Posted comment %d on pull request #%d.", comment.ID, number),
	}
	if replyTo > 0 {
		summary.Message = fmt.Sprintf("Posted reply %d to review comment %d on pull request #%d.", comment.ID, replyTo, number)
	}
	data, err := json.Marshal(summary)
	if err != nil {
		return llm.Message{}, fmt.Errorf("marshalling comment response: %w", err)
	}
	content := string(data)
	return llm.Message{Role: "tool", Content: &content}, nil
}
