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
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/auto-optimizer/pkg/httpclient"
	"github.com/gke-labs/auto-optimizer/pkg/scoped"
	"github.com/go-logr/logr/funcr"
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

func contextWithLogCapture(t *testing.T) (context.Context, func() string) {
	t.Helper()
	var mu sync.Mutex
	var buf strings.Builder
	logger := funcr.New(func(_, args string) {
		mu.Lock()
		buf.WriteString(args)
		mu.Unlock()
	}, funcr.Options{Verbosity: 2})
	return scoped.WithLog(t.Context(), logger), func() string {
		mu.Lock()
		defer mu.Unlock()
		return buf.String()
	}
}

func TestNewClientBaseURLValidation(t *testing.T) {
	secrets := []string{"urluser", "urlsecret", "tokonly"}
	badURLs := []string{
		"https://urluser:urlsecret@api.example.com/v1",
		"https://tokonly@api.example.com/v1",
		"https://@api.example.com/v1",
		"https:urluser:urlsecret@api.example.com/v1",
		"http://urluser:urlsecret@api.example.com:badport/v1",
		"https://api.example.com/v1?key=urlsecret",
		"https://api.example.com/v1#urlsecret",
		"ftp://api.example.com/v1",
		"https:///v1",
	}
	for _, raw := range badURLs {
		_, err := NewClient(raw, "test-key")
		if err == nil {
			t.Errorf("NewClient(%q) expected error, got nil", raw)
			continue
		}
		for _, secret := range secrets {
			if strings.Contains(err.Error(), secret) {
				t.Errorf("NewClient(%q) error leaked secret %q: %v", raw, secret, err)
			}
		}
	}

	for _, tc := range []struct{ raw, want string }{
		{"", "https://generativelanguage.googleapis.com/v1beta/openai"},
		{"http://localhost:8080/v1/", "http://localhost:8080/v1"},
		{"http://llm-proxy.default.svc.cluster.local:8000/openai", "http://llm-proxy.default.svc.cluster.local:8000/openai"},
	} {
		c, err := NewClient(tc.raw, "test-key")
		if err != nil {
			t.Fatalf("NewClient(%q): %v", tc.raw, err)
		}
		if c.baseURL != tc.want {
			t.Errorf("NewClient(%q).baseURL = %q, want %q", tc.raw, c.baseURL, tc.want)
		}
	}
}

func TestClientFormattingAndLogging(t *testing.T) {
	const (
		apiKeySecret = "sk-super-secret-api-key"
		oauthSecret  = "ya29-super-secret-oauth-token"
		cleanURL     = "https://api.example.com/v1"
	)

	apiKeyClient, err := NewClient(cleanURL, apiKeySecret)
	if err != nil {
		t.Fatalf("NewClient(apiKey): %v", err)
	}
	tokenClient, err := NewClient(cleanURL, "", WithTokenSource(&fakeTokenSource{tokens: []string{oauthSecret}}))
	if err != nil {
		t.Fatalf("NewClient(tokenSource): %v", err)
	}

	secrets := []string{apiKeySecret, oauthSecret}
	for _, client := range []*Client{apiKeyClient, tokenClient} {
		jsonBytes, err := json.Marshal(client)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		ctx, readLogs := contextWithLogCapture(t)
		scoped.Log(ctx).Info("configured llm client", "client", client)

		for label, got := range map[string]string{
			"String":     client.String(),
			"GoString":   client.GoString(),
			"%s":         fmt.Sprintf("%s", client),
			"%v":         fmt.Sprintf("%v", client),
			"%+v":        fmt.Sprintf("%+v", client),
			"%#v":        fmt.Sprintf("%#v", client),
			"json":       string(jsonBytes),
			"MarshalLog": fmt.Sprint(client.MarshalLog()),
			"log":        readLogs(),
		} {
			for _, secret := range secrets {
				if strings.Contains(got, secret) {
					t.Errorf("%s leaked secret %q: %s", label, secret, got)
				}
			}
			if label != "json" && !strings.Contains(got, cleanURL) {
				t.Errorf("%s = %q, missing clean URL %q", label, got, cleanURL)
			}
		}
	}

	var nilClient *Client
	if got := nilClient.String(); got != "<nil>" {
		t.Errorf("String() = %q, want %q", got, "<nil>")
	}
	if got := nilClient.GoString(); got != "(*llm.Client)(nil)" {
		t.Errorf("GoString() = %q, want %q", got, "(*llm.Client)(nil)")
	}
	if got := nilClient.MarshalLog(); got != nil {
		t.Errorf("MarshalLog() = %#v, want nil", got)
	}
	if got := fmt.Sprintf("%s %v %+v %#v", nilClient, nilClient, nilClient, nilClient); got != "<nil> <nil> <nil> (*llm.Client)(nil)" {
		t.Errorf("fmt.Sprintf(nil) = %q", got)
	}
	if jsonBytes, err := json.Marshal(nilClient); err != nil || string(jsonBytes) != "null" {
		t.Errorf("json.Marshal(nil) = (%q, %v), want (null, nil)", string(jsonBytes), err)
	}
	ctx, readLogs := contextWithLogCapture(t)
	scoped.Log(ctx).Info("nil llm client", "client", nilClient)
	if got := readLogs(); strings.Contains(got, "PANIC") {
		t.Errorf("logging nil client panicked: %s", got)
	}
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
	exactBody := make([]byte, httpclient.DefaultMaxResponseBytes)
	copy(exactBody, prefix)
	for i := len(prefix); i < len(exactBody)-1; i++ {
		exactBody[i] = ' '
	}
	exactBody[len(exactBody)-1] = '}'

	oversizedBody := bytes.Repeat([]byte("a"), int(httpclient.DefaultMaxResponseBytes)+1)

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
			if !errors.Is(err, httpclient.ErrResponseTooLarge) {
				t.Fatalf("error = %v; want %v", err, httpclient.ErrResponseTooLarge)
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
		if errors.Is(err, httpclient.ErrResponseTooLarge) {
			t.Fatalf("unexpected ErrResponseTooLarge for truncated response: %v", err)
		}
		if !IsRetryable(err) {
			t.Fatalf("truncated response error = %v; want retryable error", err)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCreateChatCompletion_RedirectPolicy(t *testing.T) {
	defaultClient, err := NewClient("https://api.example.com", "test-key")
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if defaultClient.httpClient == http.DefaultClient || defaultClient.httpClient.Timeout != DefaultHTTPTimeout || defaultClient.httpClient.CheckRedirect == nil {
		t.Fatalf("default httpClient = %+v; want dedicated client with DefaultHTTPTimeout and CheckRedirect", defaultClient.httpClient)
	}

	routes := map[string]struct {
		status int
		loc    string
	}{
		"https://api.example.com/same/chat/completions":      {http.StatusTemporaryRedirect, "https://api.example.com:443/same-end"},
		"https://api.example.com/cross302/chat/completions":  {http.StatusFound, "https://other.example.com/cross302-end"},
		"https://api.example.com/cross307/chat/completions":  {http.StatusTemporaryRedirect, "https://other.example.com/cross307-end"},
		"https://api.example.com/down307/chat/completions":   {http.StatusTemporaryRedirect, "http://api.example.com/down307-end"},
		"https://api.example.com/badscheme/chat/completions": {http.StatusFound, "file:///etc/passwd"},
	}

	seenAuth, seenBody := map[string]string{}, map[string]string{}
	caller := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Body != nil {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				return nil, err
			}
			seenBody[r.URL.String()] = string(body)
		}
		seenAuth[r.URL.String()] = r.Header.Get("Authorization")
		if hop, ok := routes[r.URL.String()]; ok {
			return &http.Response{StatusCode: hop.status, Header: http.Header{"Location": {hop.loc}}, Body: io.NopCloser(strings.NewReader(""))}, nil
		}
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"id":"ok","choices":[]}`))}, nil
	})}

	req := ChatCompletionRequest{Model: "m", Messages: []Message{{Role: "user", Content: strPtr("secret-prompt")}}}
	call := func(base string, hc *http.Client) error {
		c, err := NewClient(base, "test-key", WithHTTPClient(hc))
		if err != nil {
			t.Fatalf("NewClient(%s): %v", base, err)
		}
		_, err = c.CreateChatCompletion(t.Context(), req)
		return err
	}

	if err := call("https://api.example.com/same", caller); err != nil {
		t.Fatalf("same-origin 307 failed: %v", err)
	}
	if got := seenAuth["https://api.example.com:443/same-end"]; got != "Bearer test-key" {
		t.Errorf("same-origin Authorization = %q; want Bearer test-key", got)
	}
	if !strings.Contains(seenBody["https://api.example.com:443/same-end"], "secret-prompt") {
		t.Errorf("same-origin body = %q; want prompt preserved", seenBody["https://api.example.com:443/same-end"])
	}

	if err := call("https://api.example.com/cross302", caller); err != nil {
		t.Fatalf("cross-origin 302 failed: %v", err)
	}
	if got, ok := seenAuth["https://other.example.com/cross302-end"]; !ok || got != "" {
		t.Errorf("cross-origin 302 saw=%v Authorization=%q; want seen with empty auth", ok, got)
	}

	for _, tc := range []struct{ base, blocked string }{
		{"https://api.example.com/cross307", "https://other.example.com/cross307-end"},
		{"https://api.example.com/down307", "http://api.example.com/down307-end"},
		{"https://api.example.com/badscheme", ""},
	} {
		err := call(tc.base, caller)
		if !errors.Is(err, httpclient.ErrDisallowedRedirect) || IsRetryable(err) {
			t.Errorf("%s error = %v (retryable=%v); want non-retryable %v", tc.base, err, IsRetryable(err), httpclient.ErrDisallowedRedirect)
		}
		if tc.blocked != "" {
			if _, hit := seenAuth[tc.blocked]; hit {
				t.Errorf("%s reached blocked target %s", tc.base, tc.blocked)
			}
		}
	}

	if caller.Timeout != 0 || caller.CheckRedirect != nil {
		t.Errorf("WithHTTPClient mutated caller client: Timeout=%v CheckRedirect=%v", caller.Timeout, caller.CheckRedirect != nil)
	}

	customErr := errors.New("custom redirect refusal")
	customCaller := &http.Client{
		Transport:     caller.Transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return customErr },
	}
	if err := call("https://api.example.com/same", customCaller); !errors.Is(err, customErr) {
		t.Errorf("custom CheckRedirect error = %v; want %v", err, customErr)
	}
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

func TestCreateChatCompletion_OmitsSessionMessageID(t *testing.T) {
	var rawBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		rawBody = string(body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"r1","choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	defer srv.Close()

	c, err := NewClient(srv.URL, "test-key", WithHTTPClient(srv.Client()))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, err = c.CreateChatCompletion(t.Context(), ChatCompletionRequest{
		Model: "m",
		Messages: []Message{
			{Role: "user", Content: strPtr("hello"), SessionMessageID: "smsg-secret-id"},
		},
	})
	if err != nil {
		t.Fatalf("CreateChatCompletion: %v", err)
	}
	if strings.Contains(rawBody, "smsg-secret-id") || strings.Contains(rawBody, "session_message_id") || strings.Contains(rawBody, "SessionMessageID") {
		t.Errorf("request body leaked SessionMessageID: %s", rawBody)
	}
}

func strPtr(s string) *string {
	return &s
}
