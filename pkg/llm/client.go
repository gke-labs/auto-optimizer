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
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/auto-optimizer/pkg/httpclient"
	"github.com/gke-labs/auto-optimizer/pkg/scoped"
	"github.com/go-logr/logr"
	"golang.org/x/oauth2"
)

// RetryableError wraps a transient LLM failure that callers can retry after a delay.
type RetryableError struct {
	// StatusCode is the HTTP status code from a retryable API error
	// response, or zero for transport and body-read failures.
	StatusCode int

	// RetryAfter is the delay parsed from the server's Retry-After header,
	// or zero when unset.
	RetryAfter time.Duration

	// Err is the underlying transport, body-read, or API error.
	Err error
}

// Error returns the message of [RetryableError.Err], or a fallback string when
// e or [RetryableError.Err] is nil.
func (e *RetryableError) Error() string {
	if e == nil || e.Err == nil {
		return "llm: retryable error"
	}
	return e.Err.Error()
}

// Unwrap returns [RetryableError.Err], or nil when e is nil.
func (e *RetryableError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// IsRetryable reports whether err is or wraps a [RetryableError].
func IsRetryable(err error) bool {
	var re *RetryableError
	return errors.As(err, &re)
}

// RetryAfter returns the positive server-requested retry delay from a
// [RetryableError] in err, or zero when none is present.
func RetryAfter(err error) time.Duration {
	var re *RetryableError
	if errors.As(err, &re) && re.RetryAfter > 0 {
		return re.RetryAfter
	}
	return 0
}

func isRetryableStatusCode(code int) bool {
	switch code {
	case http.StatusRequestTimeout,
		http.StatusTooManyRequests,
		http.StatusInternalServerError,
		http.StatusBadGateway,
		http.StatusServiceUnavailable,
		http.StatusGatewayTimeout,
		529:
		return true
	default:
		return false
	}
}

func parseRetryAfter(header string, now time.Time) (time.Duration, error) {
	v := strings.TrimSpace(header)
	if v == "" {
		return 0, nil
	}
	secs, atoiErr := strconv.Atoi(v)
	if atoiErr == nil {
		if secs > 0 {
			return time.Duration(secs) * time.Second, nil
		}
		return 0, nil
	}
	t, timeErr := http.ParseTime(v)
	if timeErr != nil {
		return 0, fmt.Errorf("invalid Retry-After %q: %w", v, errors.Join(atoiErr, timeErr))
	}
	if d := t.Sub(now); d > 0 {
		return d, nil
	}
	return 0, nil
}

// Client sends chat completion requests to an OpenAI-compatible HTTP endpoint.
// Formatting and logging methods emit only the base URL so API keys and OAuth
// tokens cannot leak into logs or error messages.
type Client struct {
	baseURL     string
	apiKey      string
	tokenSource oauth2.TokenSource
	httpClient  *http.Client
}

var (
	_ fmt.Stringer   = (*Client)(nil)
	_ fmt.GoStringer = (*Client)(nil)
	_ logr.Marshaler = (*Client)(nil)
)

// String returns a credential-free description of c.
func (c *Client) String() string {
	if c == nil {
		return "<nil>"
	}
	return fmt.Sprintf("llm.Client{baseURL:%q}", c.baseURL)
}

// GoString returns a Go-syntax representation of c without credentials.
func (c *Client) GoString() string {
	if c == nil {
		return "(*llm.Client)(nil)"
	}
	return fmt.Sprintf("&llm.Client{baseURL:%q}", c.baseURL)
}

// MarshalLog implements [logr.Marshaler] and returns a credential-free
// representation of c for structured logging.
func (c *Client) MarshalLog() any {
	if c == nil {
		return nil
	}
	return struct {
		BaseURL string `json:"baseURL"`
	}{
		BaseURL: c.baseURL,
	}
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

// WithHTTPClient configures a custom [http.Client] for a [Client].
// [NewClient] wraps httpClient with [httpclient.WithDefaults] and
// [DefaultHTTPTimeout] without mutating httpClient.
// It panics when httpClient is nil.
func WithHTTPClient(httpClient *http.Client) ClientOption {
	if httpClient == nil {
		panic("llm: WithHTTPClient requires a non-nil http.Client")
	}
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

	// SessionMessageID identifies the originating SessionMessage for
	// transcript deduplication. It is omitted from LLM API JSON requests.
	SessionMessageID string `json:"-"`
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

// TokenUsage holds token counts reported by the chat completions endpoint.
type TokenUsage struct {
	// PromptTokens is the number of tokens in the input prompt.
	PromptTokens int64 `json:"prompt_tokens,omitempty"`

	// CompletionTokens is the number of tokens that the model generated.
	CompletionTokens int64 `json:"completion_tokens,omitempty"`

	// TotalTokens is the combined prompt and completion token count.
	TotalTokens int64 `json:"total_tokens,omitempty"`
}

// ChatCompletionResponse holds the JSON response body from the chat completions
// endpoint.
type ChatCompletionResponse struct {
	// ID uniquely identifies the completion response.
	ID string `json:"id"`

	// Choices lists the candidate completions that the model returned.
	Choices []Choice `json:"choices"`

	// Usage holds the token counts reported for the turn, or nil when the
	// backend omits usage statistics.
	Usage *TokenUsage `json:"usage,omitempty"`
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

// DefaultHTTPTimeout bounds a single chat completion HTTP request when callers
// do not configure a positive timeout on their [http.Client].
// Reasoning models with large contexts can spend several minutes on a single
// turn.
const DefaultHTTPTimeout = 10 * time.Minute

// NewClient creates a [Client] for baseURL using apiKey or an OAuth2 token
// source from [WithTokenSource].
// It returns an error when callers omit both apiKey and a token source.
// When baseURL is empty, it defaults to the Gemini OpenAI-compatible endpoint.
// It requires an http or https base URL with a host, rejects embedded
// credentials, query parameters, and fragments, and trims any trailing slash.
// It configures the HTTP client with [httpclient.WithDefaults] and
// [DefaultHTTPTimeout].
func NewClient(baseURL, apiKey string, opts ...ClientOption) (*Client, error) {
	c := &Client{
		baseURL: baseURL,
		apiKey:  apiKey,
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
	u, err := url.Parse(c.baseURL)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			return nil, fmt.Errorf("llm: invalid base URL: %w", urlErr.Err)
		}
		return nil, fmt.Errorf("llm: invalid base URL: %w", err)
	}
	if u.Opaque != "" || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("llm: base URL must be an http or https URL with a host")
	}
	if u.User != nil {
		return nil, errors.New("llm: base URL must not contain embedded credentials")
	}
	if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("llm: base URL must not contain query parameters or fragments")
	}
	c.baseURL = strings.TrimSuffix(c.baseURL, "/")
	c.httpClient = httpclient.WithDefaults(c.httpClient, DefaultHTTPTimeout)

	return c, nil
}

// CreateChatCompletion sends req to the /chat/completions endpoint and decodes
// the response.
// It authorizes each request with a bearer token from the configured token
// source or static API key.
// When ctx is not canceled, it wraps transport errors, body-read errors, and
// retryable HTTP status codes in a [RetryableError].
// It does not wrap [httpclient.ErrDisallowedRedirect] or
// [httpclient.ErrResponseTooLarge].
// For retryable status codes 408, 429, 500, 502, 503, 504, and 529, it
// populates [RetryableError.StatusCode] and parses any Retry-After header into
// [RetryableError.RetryAfter].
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
		wrapped := fmt.Errorf("llm: http request failed: %w", err)
		if ctx.Err() == nil && !errors.Is(err, httpclient.ErrDisallowedRedirect) {
			return nil, &RetryableError{Err: wrapped}
		}
		return nil, wrapped
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			log.V(2).Info("failed to close response body", "error", closeErr)
		}
	}()

	respBody, err := httpclient.ReadBody(resp.Body, 0)
	if err != nil {
		wrapped := fmt.Errorf("llm: failed to read response body: %w", err)
		if ctx.Err() == nil && !errors.Is(err, httpclient.ErrResponseTooLarge) {
			return nil, &RetryableError{Err: wrapped}
		}
		return nil, wrapped
	}
	log.V(1).Info("response from LLM", "status", resp.StatusCode, "body", string(respBody))

	if resp.StatusCode != http.StatusOK {
		apiErr := fmt.Errorf("llm: api error (status %d): %s", resp.StatusCode, string(respBody))
		if isRetryableStatusCode(resp.StatusCode) && ctx.Err() == nil {
			retryAfter, parseErr := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
			if parseErr != nil {
				log.V(2).Info("ignoring invalid Retry-After header", "error", parseErr)
			}
			return nil, &RetryableError{
				StatusCode: resp.StatusCode,
				RetryAfter: retryAfter,
				Err:        apiErr,
			}
		}
		return nil, apiErr
	}

	var chatResp ChatCompletionResponse
	if err := json.Unmarshal(respBody, &chatResp); err != nil {
		return nil, fmt.Errorf("llm: failed to decode response: %w", err)
	}

	return &chatResp, nil
}
