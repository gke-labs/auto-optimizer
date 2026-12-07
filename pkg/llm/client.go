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

// Package llm provides an OpenAI-compatible chat completion client and fake
// backends for tests.
//
// Call [NewFromEnv] to construct a [ChatClient] from environment variables, or
// call [NewClient] directly with a base URL and credentials.
// [ElizaClient] and [ScriptClient] implement [ChatClient] without network
// access so tests can exercise the agent loop deterministically.
//
// Forked from kubernetes-sigs/agent-sandbox/examples/sandboxed-tools at commit
// f83f2d87c1aeeb90407d8cfe9a0c1fad74044304.
package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gke-labs/auto-optimizer/pkg/scoped"
	"golang.org/x/oauth2"
)

// Client sends chat completion requests to an OpenAI-compatible HTTP endpoint.
type Client struct {
	baseURL     string
	apiKey      string
	tokenSource oauth2.TokenSource
	httpClient  *http.Client
}

// ClientOption configures a [Client] during construction with [NewClient].
type ClientOption func(*Client)

// WithTokenSource configures a [Client] to fetch OAuth2 bearer tokens from ts
// instead of sending a static API key.
func WithTokenSource(ts oauth2.TokenSource) ClientOption {
	return func(c *Client) {
		c.tokenSource = ts
	}
}

// WithHTTPClient overrides the default 60-second [http.Client] that a [Client]
// uses for API requests.
func WithHTTPClient(httpClient *http.Client) ClientOption {
	return func(c *Client) {
		c.httpClient = httpClient
	}
}

// VertexBaseURL builds the OpenAI-compatible Vertex AI base URL for project and
// location.
// It uses the global endpoint when location is empty or "global", and the
// regional endpoint otherwise.
func VertexBaseURL(project, location string) string {
	if location == "" || location == "global" {
		return fmt.Sprintf("https://aiplatform.googleapis.com/v1/projects/%s/locations/global/endpoints/openapi", project)
	}
	return fmt.Sprintf("https://%s-aiplatform.googleapis.com/v1/projects/%s/locations/%s/endpoints/openapi", location, project, location)
}

// ChatCompletionRequest holds the JSON request body for the chat completions
// endpoint.
type ChatCompletionRequest struct {
	// Model names the language model that handles the request.
	Model string `json:"model"`

	// Messages holds the ordered conversation history for the request.
	Messages []Message `json:"messages"`

	// Tools lists the function tools that the model may invoke.
	Tools []Tool `json:"tools,omitempty"`
}

// Message holds a single turn in a chat conversation.
type Message struct {
	// Role identifies the message author, such as "system", "user",
	// "assistant", or "tool".
	Role string `json:"role"`

	// Content holds the text body of the message.
	// It uses a pointer so callers can distinguish an omitted field from an
	// explicit empty string when a model requires one.
	Content *string `json:"content,omitempty"`

	// ToolCalls lists the function calls that the assistant requests.
	ToolCalls []ToolCall `json:"tool_calls,omitempty"`

	// ToolCallID links a "tool" role message to the [ToolCall.ID] that
	// produced it.
	ToolCallID string `json:"tool_call_id,omitempty"`

	// ThoughtSignature carries an opaque model reasoning signature that
	// callers round-trip unchanged on subsequent requests.
	ThoughtSignature string `json:"thought_signature,omitempty"`

	// ExtraContent preserves provider-specific extension fields across
	// message round-trips.
	ExtraContent any `json:"extra_content,omitempty"`
}

// Tool declares a callable tool in a [ChatCompletionRequest].
type Tool struct {
	// Type identifies the tool kind, typically "function".
	Type string `json:"type"`

	// Function defines the tool's name, description, and parameter schema.
	Function ToolFunction `json:"function"`
}

// ToolFunction describes a callable function that the model can invoke.
type ToolFunction struct {
	// Name is the unique identifier that the model uses to call the tool.
	Name string `json:"name"`

	// Description explains what the tool does so the model knows when to
	// call it.
	Description string `json:"description,omitempty"`

	// Parameters holds the JSON Schema object describing accepted tool
	// arguments.
	Parameters any `json:"parameters,omitempty"`
}

// ToolCall holds a single function call that the model asks the harness to
// execute.
type ToolCall struct {
	// ID uniquely identifies this tool call so the harness can match it to
	// a tool result message.
	ID string `json:"id"`

	// Type identifies the call kind, typically "function".
	Type string `json:"type"`

	// Function holds the target function name and JSON-encoded arguments.
	Function FunctionCall `json:"function"`

	// ThoughtSignature carries an opaque model reasoning signature that
	// callers preserve when echoing the tool call in conversation history.
	ThoughtSignature string `json:"thought_signature,omitempty"`

	// ExtraContent preserves provider-specific metadata attached to the
	// tool call.
	ExtraContent any `json:"extra_content,omitempty"`
}

// FunctionCall holds the function name and JSON arguments for a [ToolCall].
type FunctionCall struct {
	// Name identifies the registered tool to invoke.
	Name string `json:"name"`

	// Arguments holds the JSON-encoded argument object from the model.
	Arguments string `json:"arguments"`

	// ThoughtSignature carries an opaque model reasoning signature for this
	// function call.
	ThoughtSignature string `json:"thought_signature,omitempty"`
}

// ChatCompletionResponse holds the JSON response body from the chat completions
// endpoint.
type ChatCompletionResponse struct {
	// ID uniquely identifies the completion response.
	ID string `json:"id"`

	// Choices lists the candidate completions that the model returned.
	Choices []Choice `json:"choices"`
}

// Choice holds a single candidate completion in a [ChatCompletionResponse].
type Choice struct {
	// Index is the zero-based position of this choice in
	// [ChatCompletionResponse.Choices].
	Index int `json:"index"`

	// Message holds the assistant message that the model generated.
	Message Message `json:"message"`

	// FinishReason explains why generation stopped, such as "stop" or
	// "tool_calls".
	FinishReason string `json:"finish_reason"`
}

// NewClient creates a [Client] for baseURL using apiKey or an OAuth2 token
// source from [WithTokenSource].
// It returns an error when callers omit both apiKey and a token source.
// When baseURL is empty, it defaults to the Gemini OpenAI-compatible endpoint.
// It trims any trailing slash from baseURL before sending requests.
func NewClient(baseURL, apiKey string, opts ...ClientOption) (*Client, error) {
	c := &Client{
		baseURL: baseURL,
		apiKey:  apiKey,
		httpClient: &http.Client{
			Timeout: 60 * time.Second,
		},
	}
	for _, opt := range opts {
		opt(c)
	}

	if c.apiKey == "" && c.tokenSource == nil {
		return nil, fmt.Errorf("llm: api key or token source is required")
	}
	if c.baseURL == "" {
		c.baseURL = "https://generativelanguage.googleapis.com/v1beta/openai"
	}
	c.baseURL = strings.TrimSuffix(c.baseURL, "/")

	return c, nil
}

// CreateChatCompletion sends req to the /chat/completions endpoint and decodes
// the response.
// It authorizes each request with a bearer token from the configured token
// source or static API key.
// It returns an error when the server responds with a non-200 HTTP status.
func (c *Client) CreateChatCompletion(ctx context.Context, req ChatCompletionRequest) (*ChatCompletionResponse, error) {
	log := scoped.Log(ctx)

	url := c.baseURL + "/chat/completions"
	bodyBytes, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("llm: failed to marshal chat completion request: %w", err)
	}
	log.V(1).Info("making LLM request", "request", string(bodyBytes))

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return nil, fmt.Errorf("llm: failed to create http request: %w", err)
	}

	bearerToken := c.apiKey
	if c.tokenSource != nil {
		tok, err := c.tokenSource.Token()
		if err != nil {
			return nil, fmt.Errorf("llm: failed to obtain token from token source: %w", err)
		}
		if tok == nil {
			return nil, fmt.Errorf("llm: token source returned nil token")
		}
		bearerToken = tok.AccessToken
	}

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+bearerToken)

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("llm: http request failed: %w", err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			log.V(2).Info("failed to close response body", "error", closeErr)
		}
	}()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("llm: failed to read response body: %w", err)
	}
	log.V(1).Info("response from LLM", "status", resp.StatusCode, "body", string(respBody))

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("llm: api error (status %d): %s", resp.StatusCode, string(respBody))
	}

	var chatResp ChatCompletionResponse
	if err := json.Unmarshal(respBody, &chatResp); err != nil {
		return nil, fmt.Errorf("llm: failed to decode response: %w", err)
	}

	return &chatResp, nil
}
