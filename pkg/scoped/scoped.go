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

// Package scoped manages contextual dependencies within a Go context.
// The package simplifies retrieving and injecting dependencies like loggers to prevent hardcoding global variables.
package scoped

import (
	"context"

	"github.com/go-logr/logr"
	"k8s.io/klog/v2"
)

// Log extracts the logger stored inside the context.
// The function returns the default klog logger if the context does not carry a custom logger.
// Returning a default logger fallback prevents nil pointer dereferences and avoids unexpected application panics.
func Log(ctx context.Context) logr.Logger {
	return klog.FromContext(ctx)
}

// WithLog attaches the specified logger to the parent context.
// The function returns a new context that carries the provided logger.
// Storing loggers in the context allows downstream functions and components to access the same structured logging configuration.
func WithLog(ctx context.Context, log logr.Logger) context.Context {
	return klog.NewContext(ctx, log)
}
