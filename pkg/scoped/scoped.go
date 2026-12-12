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

// Package scoped manages contextual dependencies across the application.
// It carries structured loggers inside context objects to ensure consistent log propagation.
package scoped

import (
	"context"

	"github.com/go-logr/logr"
	"k8s.io/klog/v2"
)

// Log retrieves the structured logger from the context.
// It returns the default klog logger when the context does not carry a custom logger.
// This default fallback ensures that callers always receive a usable logger.
func Log(ctx context.Context) logr.Logger {
	return klog.FromContext(ctx)
}

// WithLog attaches a structured logger to the parent context.
// It returns a new context that carries the specified logger.
// This allows downstream functions to retrieve and use the attached logger.
func WithLog(ctx context.Context, log logr.Logger) context.Context {
	return klog.NewContext(ctx, log)
}
