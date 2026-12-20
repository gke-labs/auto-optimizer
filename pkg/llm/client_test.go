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

package llm

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/oauth2"
)

type fakeTokenSource struct {
	tokens []string
	index  atomic.Int32
	err    error
}

func (f *fakeTokenSource) Token() (*oauth2.Token, error) {
	if f.err != nil {
		return nil, f.err
	}
	idx := int(f.index.Add(1)) - 1
	if idx >= len(f.tokens) {
		idx = len(f.tokens) - 1
	}
	return &oauth2.Token{
		AccessToken: f.tokens[idx],
		Expiry:      time.Now().Add(time.Hour),
	}, nil
}

func TestVertexBaseURL(t *testing.T) {
	tests := []struct {
		name     string
		project  string
		location string
		want     string
	}{
		{
			name:     "global location",
			project:  "my-project",
			location: "global",
			want:     "https://aiplatform.googleapis.com/v1/projects/my-project/locations/global/endpoints/openapi",
		},
		{
			name:     "empty location defaults to global",
			project:  "my-project",
			location: "",
			want:     "https://aiplatform.googleapis.com/v1/projects/my-project/locations/global/endpoints/openapi",
		},
		{
			name:     "regional location",
			project:  "my-project",
			location: "us-central1",
			want:     "https://us-central1-aiplatform.googleapis.com/v1/projects/my-project/locations/us-central1/endpoints/openapi",
		},
		{
			name:     "another regional location",
			project:  "gke-labs-corp-dev",
			location: "europe-west1",
			want:     "https://europe-west1-aiplatform.googleapis.com/v1/projects/gke-labs-corp-dev/locations/europe-west1/endpoints/openapi",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := VertexBaseURL(tc.project, tc.location)
			if got != tc.want {
				t.Errorf("VertexBaseURL(%q, %q) = %q, want %q", tc.project, tc.location, got, tc.want)
			}
		})
	}
}

func TestClientWithTokenSource(t *testing.T) {
	var gotBearer string
	var gotPath string
	var gotModel string

	ts := &fakeTokenSource{
		tokens: []string{"test-token-1", "test-token-2"},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotBearer = r.Header.Get("Authorization")

		var req ChatCompletionRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		gotModel = req.Model

		resp := ChatCompletionResponse{
			ID: "chatcmpl-test",
			Choices: []Choice{
				{
					Index: 0,
					Message: Message{
						Role:    "assistant",
						Content: strPtr("Paris"),
					},
				},
			},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	t.Cleanup(server.Close)

	baseURL := server.URL + "/v1/projects/test-proj/locations/global/endpoints/openapi"
	client, err := NewClient(baseURL, "", WithTokenSource(ts))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}

	// First request: should use test-token-1
	resp, err := client.CreateChatCompletion(t.Context(), ChatCompletionRequest{
		Model: "google/gemini-3.5-flash",
		Messages: []Message{
			{Role: "user", Content: strPtr("What is the capital of France?")},
		},
	})
	if err != nil {
		t.Fatalf("CreateChatCompletion: %v", err)
	}

	if gotPath != "/v1/projects/test-proj/locations/global/endpoints/openapi/chat/completions" {
		t.Errorf("path = %q, want %q", gotPath, "/v1/projects/test-proj/locations/global/endpoints/openapi/chat/completions")
	}
	if gotBearer != "Bearer test-token-1" {
		t.Errorf("Authorization = %q, want %q", gotBearer, "Bearer test-token-1")
	}
	if gotModel != "google/gemini-3.5-flash" {
		t.Errorf("model = %q, want %q", gotModel, "google/gemini-3.5-flash")
	}
	if resp.Choices[0].Message.Content == nil || *resp.Choices[0].Message.Content != "Paris" {
		t.Errorf("content = %v, want Paris", resp.Choices[0].Message.Content)
	}

	// Second request: token source should refresh/return next token
	_, err = client.CreateChatCompletion(t.Context(), ChatCompletionRequest{
		Model: "google/gemini-3.5-flash",
		Messages: []Message{
			{Role: "user", Content: strPtr("Next question")},
		},
	})
	if err != nil {
		t.Fatalf("CreateChatCompletion second call: %v", err)
	}
	if gotBearer != "Bearer test-token-2" {
		t.Errorf("second call Authorization = %q, want %q", gotBearer, "Bearer test-token-2")
	}
	if gotModel != "google/gemini-3.5-flash" {
		t.Errorf("model = %q, want %q", gotModel, "google/gemini-3.5-flash")
	}
}

func TestNewFromEnv(t *testing.T) {
	savedDefaultTokenSource := defaultTokenSource
	t.Cleanup(func() {
		defaultTokenSource = savedDefaultTokenSource
	})

	var tokenSourceCalled bool
	defaultTokenSource = func(_ context.Context, _ ...string) (oauth2.TokenSource, error) {
		tokenSourceCalled = true
		return &fakeTokenSource{tokens: []string{"mock-token"}}, nil
	}

	t.Run("FakeModelEliza returns ElizaClient", func(t *testing.T) {
		c, err := NewFromEnv(FakeModelEliza)
		if err != nil {
			t.Fatalf("NewFromEnv: %v", err)
		}
		if _, ok := c.(*ElizaClient); !ok {
			t.Errorf("client type = %T, want *ElizaClient", c)
		}
	})

	t.Run("GEMINI_API_KEY wins over VERTEX_PROJECT", func(t *testing.T) {
		t.Setenv("GEMINI_API_KEY", "gemini-key")
		t.Setenv("VERTEX_PROJECT", "test-project")
		tokenSourceCalled = false

		c, err := NewFromEnv("gemini-3.5-flash")
		if err != nil {
			t.Fatalf("NewFromEnv: %v", err)
		}
		realClient, ok := c.(*Client)
		if !ok {
			t.Fatalf("client type = %T, want *Client", c)
		}
		if realClient.apiKey != "gemini-key" {
			t.Errorf("apiKey = %q, want gemini-key", realClient.apiKey)
		}
		if tokenSourceCalled {
			t.Errorf("token source was unexpectedly called")
		}
	})

	t.Run("VERTEX_PROJECT selects Vertex AI mode with global default", func(t *testing.T) {
		t.Setenv("GEMINI_API_KEY", "")
		t.Setenv("OPENAI_API_KEY", "")
		t.Setenv("OPENAI_BASE_URL", "")
		t.Setenv("VERTEX_PROJECT", "my-vertex-proj")
		t.Setenv("VERTEX_LOCATION", "")
		tokenSourceCalled = false

		c, err := NewFromEnv("gemini-3.5-flash")
		if err != nil {
			t.Fatalf("NewFromEnv: %v", err)
		}
		realClient, ok := c.(*Client)
		if !ok {
			t.Fatalf("client type = %T, want *Client", c)
		}
		if !tokenSourceCalled {
			t.Errorf("token source was not called")
		}
		wantBase := "https://aiplatform.googleapis.com/v1/projects/my-vertex-proj/locations/global/endpoints/openapi"
		if realClient.baseURL != wantBase {
			t.Errorf("baseURL = %q, want %q", realClient.baseURL, wantBase)
		}
	})

	t.Run("VERTEX_PROJECT with regional VERTEX_LOCATION", func(t *testing.T) {
		t.Setenv("GEMINI_API_KEY", "")
		t.Setenv("OPENAI_API_KEY", "")
		t.Setenv("OPENAI_BASE_URL", "")
		t.Setenv("VERTEX_PROJECT", "my-vertex-proj")
		t.Setenv("VERTEX_LOCATION", "us-central1")
		tokenSourceCalled = false

		c, err := NewFromEnv("gemini-3.5-flash")
		if err != nil {
			t.Fatalf("NewFromEnv: %v", err)
		}
		realClient, ok := c.(*Client)
		if !ok {
			t.Fatalf("client type = %T, want *Client", c)
		}
		wantBase := "https://us-central1-aiplatform.googleapis.com/v1/projects/my-vertex-proj/locations/us-central1/endpoints/openapi"
		if realClient.baseURL != wantBase {
			t.Errorf("baseURL = %q, want %q", realClient.baseURL, wantBase)
		}
	})

	t.Run("OPENAI_API_KEY used when no GEMINI_API_KEY or VERTEX_PROJECT", func(t *testing.T) {
		t.Setenv("GEMINI_API_KEY", "")
		t.Setenv("VERTEX_PROJECT", "")
		t.Setenv("OPENAI_API_KEY", "openai-key")

		c, err := NewFromEnv("gemini-3.5-flash")
		if err != nil {
			t.Fatalf("NewFromEnv: %v", err)
		}
		realClient, ok := c.(*Client)
		if !ok {
			t.Fatalf("client type = %T, want *Client", c)
		}
		if realClient.apiKey != "openai-key" {
			t.Errorf("apiKey = %q, want openai-key", realClient.apiKey)
		}
	})

	t.Run("Missing all env vars returns error", func(t *testing.T) {
		t.Setenv("GEMINI_API_KEY", "")
		t.Setenv("OPENAI_API_KEY", "")
		t.Setenv("VERTEX_PROJECT", "")
		t.Setenv("OPENAI_BASE_URL", "")

		_, err := NewFromEnv("gemini-3.5-flash")
		if err == nil {
			t.Fatalf("expected error, got nil")
		}
	})
}

func TestCreateChatCompletion_RetryClassification(t *testing.T) {
	statusCases := []struct {
		code      int
		retryable bool
	}{
		{http.StatusRequestTimeout, true},
		{http.StatusTooManyRequests, true},
		{http.StatusInternalServerError, true},
		{http.StatusBadGateway, true},
		{http.StatusServiceUnavailable, true},
		{http.StatusGatewayTimeout, true},
		{529, true},
		{http.StatusBadRequest, false},
		{http.StatusUnauthorized, false},
		{http.StatusForbidden, false},
		{http.StatusNotFound, false},
		{http.StatusUnprocessableEntity, false},
	}
	for _, tc := range statusCases {
		t.Run(fmt.Sprintf("status_%d", tc.code), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.code == http.StatusTooManyRequests {
					w.Header().Set("Retry-After", "45")
				}
				w.WriteHeader(tc.code)
				_, _ = w.Write([]byte("error body"))
			}))
			defer srv.Close()

			c, err := NewClient(srv.URL, "test-key")
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			_, err = c.CreateChatCompletion(t.Context(), ChatCompletionRequest{Model: "m"})
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if got := IsRetryable(err); got != tc.retryable {
				t.Fatalf("IsRetryable(%v) = %v, want %v", err, got, tc.retryable)
			}
			if tc.code == http.StatusTooManyRequests && RetryAfter(err) != 45*time.Second {
				t.Errorf("RetryAfter = %v, want 45s", RetryAfter(err))
			}
		})
	}

	t.Run("parseRetryAfter", func(t *testing.T) {
		now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
		if got, err := parseRetryAfter("120", now); err != nil || got != 2*time.Minute {
			t.Errorf("delta-seconds = (%v, %v), want (2m, nil)", got, err)
		}
		if got, err := parseRetryAfter(now.Add(90*time.Second).Format(http.TimeFormat), now); err != nil || got != 90*time.Second {
			t.Errorf("http-date = (%v, %v), want (90s, nil)", got, err)
		}
		if got, err := parseRetryAfter(now.Add(-time.Minute).Format(http.TimeFormat), now); err != nil || got != 0 {
			t.Errorf("past http-date = (%v, %v), want (0, nil)", got, err)
		}
		if got, err := parseRetryAfter("invalid", now); err == nil || got != 0 {
			t.Errorf("invalid = (%v, %v), want (0, non-nil err)", got, err)
		}
	})

	t.Run("per-request timeout and transport error are retryable", func(t *testing.T) {
		done := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-done:
			}
		}))

		c, err := NewClient(srv.URL, "test-key", WithHTTPClient(&http.Client{Timeout: 20 * time.Millisecond}))
		if err != nil {
			close(done)
			srv.Close()
			t.Fatalf("NewClient: %v", err)
		}
		_, err = c.CreateChatCompletion(t.Context(), ChatCompletionRequest{Model: "m"})
		if !IsRetryable(err) || !errors.Is(err, context.DeadlineExceeded) {
			close(done)
			srv.Close()
			t.Fatalf("timeout err = %v (retryable=%v), want retryable DeadlineExceeded", err, IsRetryable(err))
		}

		close(done)
		srv.Close()
		_, err = c.CreateChatCompletion(t.Context(), ChatCompletionRequest{Model: "m"})
		if !IsRetryable(err) {
			t.Fatalf("transport err = %v, want retryable", err)
		}
	})

	t.Run("caller cancellation and deadline are not retryable", func(t *testing.T) {
		done := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-done:
			}
		}))
		defer func() {
			close(done)
			srv.Close()
		}()

		c, err := NewClient(srv.URL, "test-key")
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		cancelCtx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := c.CreateChatCompletion(cancelCtx, ChatCompletionRequest{Model: "m"}); err == nil || IsRetryable(err) {
			t.Fatalf("canceled err = %v (retryable=%v), want non-retryable error", err, IsRetryable(err))
		}
		dlCtx, dlCancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
		defer dlCancel()
		if _, err := c.CreateChatCompletion(dlCtx, ChatCompletionRequest{Model: "m"}); err == nil || IsRetryable(err) {
			t.Fatalf("caller deadline err = %v (retryable=%v), want non-retryable error", err, IsRetryable(err))
		}
	})
}

func TestWithHTTPClient_NilPanics(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected WithHTTPClient(nil) to panic, but it did not")
		}
	}()
	WithHTTPClient(nil)
}

func TestCreateChatCompletion_ResponseBodyLimit(t *testing.T) {
	prefix := []byte(`{"id":"chatcmpl-exact","choices":[]`)
	exactBody := make([]byte, maxResponseBytes)
	copy(exactBody, prefix)
	for i := len(prefix); i < len(exactBody)-1; i++ {
		exactBody[i] = ' '
	}
	exactBody[len(exactBody)-1] = '}'

	oversizedBody := bytes.Repeat([]byte("a"), maxResponseBytes+1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/exact/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(exactBody)
		case "/oversized-ok/chat/completions":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(oversizedBody)
		case "/oversized-500/chat/completions":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write(oversizedBody)
		case "/truncated/chat/completions":
			w.Header().Set("Content-Length", "1024")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"partial"`))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			hj, ok := w.(http.Hijacker)
			if !ok {
				return
			}
			conn, _, err := hj.Hijack()
			if err == nil {
				_ = conn.Close()
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	t.Run("exact limit succeeds", func(t *testing.T) {
		c, err := NewClient(srv.URL+"/exact", "test-key", WithHTTPClient(srv.Client()))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		resp, err := c.CreateChatCompletion(t.Context(), ChatCompletionRequest{Model: "m"})
		if err != nil {
			t.Fatalf("CreateChatCompletion at exact limit failed: %v", err)
		}
		if resp.ID != "chatcmpl-exact" {
			t.Errorf("resp.ID = %q; want chatcmpl-exact", resp.ID)
		}
	})

	for _, tc := range []struct {
		name string
		path string
	}{
		{name: "oversized 200 fails without retry", path: "/oversized-ok"},
		{name: "oversized 500 fails without retry", path: "/oversized-500"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewClient(srv.URL+tc.path, "test-key", WithHTTPClient(srv.Client()))
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			_, err = c.CreateChatCompletion(t.Context(), ChatCompletionRequest{Model: "m"})
			if !errors.Is(err, errResponseTooLarge) {
				t.Fatalf("error = %v; want %v", err, errResponseTooLarge)
			}
			if IsRetryable(err) {
				t.Errorf("oversized response error should not be retryable: %v", err)
			}
		})
	}

	t.Run("truncated response body remains retryable", func(t *testing.T) {
		c, err := NewClient(srv.URL+"/truncated", "test-key", WithHTTPClient(srv.Client()))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		_, err = c.CreateChatCompletion(t.Context(), ChatCompletionRequest{Model: "m"})
		if err == nil {
			t.Fatal("expected read error for truncated response, got nil")
		}
		if errors.Is(err, errResponseTooLarge) {
			t.Fatalf("unexpected errResponseTooLarge for truncated response: %v", err)
		}
		if !IsRetryable(err) {
			t.Fatalf("truncated response error = %v; want retryable error", err)
		}
	})
}

func TestCreateChatCompletion_TokenUsage(t *testing.T) {
	cases := []struct {
		name string
		body string
		want *TokenUsage
	}{
		{
			name: "with usage",
			body: `{"id":"r1","choices":[],"usage":{"prompt_tokens":1200,"completion_tokens":340,"total_tokens":1540}}`,
			want: &TokenUsage{PromptTokens: 1200, CompletionTokens: 340, TotalTokens: 1540},
		},
		{
			name: "omitted usage",
			body: `{"id":"r2","choices":[]}`,
			want: nil,
		},
		{
			name: "zero usage",
			body: `{"id":"r3","choices":[],"usage":{}}`,
			want: &TokenUsage{},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			c, err := NewClient(srv.URL, "test-key", WithHTTPClient(srv.Client()))
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			resp, err := c.CreateChatCompletion(t.Context(), ChatCompletionRequest{Model: "m"})
			if err != nil {
				t.Fatalf("CreateChatCompletion: %v", err)
			}
			if tc.want == nil {
				if resp.Usage != nil {
					t.Fatalf("Usage = %+v, want nil", resp.Usage)
				}
				return
			}
			if resp.Usage == nil || *resp.Usage != *tc.want {
				t.Fatalf("Usage = %+v, want %+v", resp.Usage, tc.want)
			}
		})
	}
}

func TestCreateChatCompletion_BlocksRedirects(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"redirected","choices":[]}`))
	}))
	defer target.Close()

	for _, code := range []int{http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(fmt.Sprintf("default client blocks %d redirect", code), func(t *testing.T) {
			targetHits.Store(0)
			source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, target.URL+"/steal", code)
			}))
			defer source.Close()

			c, err := NewClient(source.URL, "secret-api-key")
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			_, err = c.CreateChatCompletion(t.Context(), ChatCompletionRequest{
				Model:    "m",
				Messages: []Message{{Role: "user", Content: strPtr("sensitive prompt")}},
			})
			if err == nil {
				t.Fatal("CreateChatCompletion followed redirect, want error")
			}
			if IsRetryable(err) {
				t.Errorf("redirect error should not be retryable: %v", err)
			}
			if !strings.Contains(err.Error(), fmt.Sprintf("status %d", code)) {
				t.Errorf("err = %q, want status %d", err.Error(), code)
			}
			if hits := targetHits.Load(); hits != 0 {
				t.Errorf("redirect target received %d requests, want 0", hits)
			}
		})
	}

	t.Run("token source client blocks redirect", func(t *testing.T) {
		targetHits.Store(0)
		source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL+"/steal", http.StatusTemporaryRedirect)
		}))
		defer source.Close()

		ts := &fakeTokenSource{tokens: []string{"secret-oauth-token"}}
		c, err := NewClient(source.URL, "", WithTokenSource(ts))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		_, err = c.CreateChatCompletion(t.Context(), ChatCompletionRequest{Model: "m"})
		if err == nil {
			t.Fatal("CreateChatCompletion followed redirect, want error")
		}
		if IsRetryable(err) {
			t.Errorf("redirect error should not be retryable: %v", err)
		}
		if hits := targetHits.Load(); hits != 0 {
			t.Errorf("redirect target received %d requests, want 0", hits)
		}
	})

	t.Run("WithHTTPClient blocks HTTPS-to-HTTP downgrade without mutating caller client", func(t *testing.T) {
		targetHits.Store(0)
		httpsSource := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL+"/steal", http.StatusTemporaryRedirect)
		}))
		defer httpsSource.Close()

		callerClient := httpsSource.Client()
		c, err := NewClient(httpsSource.URL, "secret-api-key", WithHTTPClient(callerClient))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		_, err = c.CreateChatCompletion(t.Context(), ChatCompletionRequest{Model: "m"})
		if err == nil {
			t.Fatal("CreateChatCompletion followed HTTPS-to-HTTP downgrade, want error")
		}
		if IsRetryable(err) {
			t.Errorf("redirect error should not be retryable: %v", err)
		}
		if hits := targetHits.Load(); hits != 0 {
			t.Errorf("redirect target received %d requests, want 0", hits)
		}
		if callerClient.CheckRedirect != nil {
			t.Error("WithHTTPClient mutated caller http.Client.CheckRedirect")
		}
	})

	t.Run("WithHTTPClient preserves explicit CheckRedirect", func(t *testing.T) {
		targetHits.Store(0)
		source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL+"/steal", http.StatusTemporaryRedirect)
		}))
		defer source.Close()

		customErr := errors.New("custom redirect policy")
		customClient := &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return customErr
			},
		}
		c, err := NewClient(source.URL, "secret-api-key", WithHTTPClient(customClient))
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		_, err = c.CreateChatCompletion(t.Context(), ChatCompletionRequest{Model: "m"})
		if !errors.Is(err, customErr) {
			t.Fatalf("err = %v, want errors.Is(_, %v)", err, customErr)
		}
		if hits := targetHits.Load(); hits != 0 {
			t.Errorf("redirect target received %d requests, want 0", hits)
		}
	})
}

func strPtr(s string) *string {
	return &s
}
