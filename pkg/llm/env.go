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
	"context"
	"fmt"
	"os"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
)

// defaultTokenSource obtains a Google Application Default Credentials token
// source for NewFromEnv. Tests override it to avoid real cloud credentials.
var defaultTokenSource = func(ctx context.Context, scope ...string) (oauth2.TokenSource, error) {
	return google.DefaultTokenSource(ctx, scope...)
}

// NewFromEnv constructs a [ChatClient] for modelName from process environment
// variables.
// It returns an [ElizaClient] for [FakeModelEliza] and a [ScriptClient] from
// [NewScriptClientFromEnv] for [FakeModelScript] without requiring API keys.
//
// For other models, NewFromEnv checks GEMINI_API_KEY first and pairs it with
// OPENAI_BASE_URL when set.
// When GEMINI_API_KEY and OPENAI_BASE_URL are unset and VERTEX_PROJECT is set,
// it targets Vertex AI at VERTEX_LOCATION or "global" using Google Application
// Default Credentials.
// Otherwise it uses OPENAI_API_KEY with OPENAI_BASE_URL.
// It returns an error when the environment provides no credentials.
func NewFromEnv(modelName string) (ChatClient, error) {
	if modelName == FakeModelEliza {
		return &ElizaClient{}, nil
	}
	if modelName == FakeModelScript {
		return NewScriptClientFromEnv()
	}

	baseURL := os.Getenv("OPENAI_BASE_URL")
	geminiKey := os.Getenv("GEMINI_API_KEY")
	if geminiKey != "" {
		return NewClient(baseURL, geminiKey)
	}

	vertexProject := os.Getenv("VERTEX_PROJECT")
	if baseURL == "" && vertexProject != "" {
		location := os.Getenv("VERTEX_LOCATION")
		if location == "" {
			location = "global"
		}
		endpointURL := VertexBaseURL(vertexProject, location)
		ts, err := defaultTokenSource(context.Background(), "https://www.googleapis.com/auth/cloud-platform")
		if err != nil {
			return nil, fmt.Errorf("llm: failed to create default token source: %w", err)
		}
		return NewClient(endpointURL, "", WithTokenSource(ts))
	}

	openaiKey := os.Getenv("OPENAI_API_KEY")
	if openaiKey != "" {
		return NewClient(baseURL, openaiKey)
	}

	return nil, fmt.Errorf("GEMINI_API_KEY, OPENAI_API_KEY, or VERTEX_PROJECT environment variable is required")
}
