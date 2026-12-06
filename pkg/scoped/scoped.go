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

// The scoped package manages contextual dependencies like loggers within Go context objects.
// It allows components to retrieve loggers throughout the call stack without passing explicit logger parameters.
// This keeps function signatures clean and ensures consistent structured logging.
package scoped

import (
	"context"

	"github.com/go-logr/logr"
	"k8s.io/klog/v2"
)

// Log retrieves the structured logger from the provided context.
// The function returns the default klog logger if the context does not carry a logger.
// This prevents nil pointer dereferences when logging.
func Log(ctx context.Context) logr.Logger {
	return klog.FromContext(ctx)
}

// WithLog attaches the specified logger to a context.
// The function returns a new child context that carries the logger.
// This propagates the logger to down-stream operations.
func WithLog(ctx context.Context, log logr.Logger) context.Context {
	return klog.NewContext(ctx, log)
}
