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

package tools

import (
	"bytes"
	"sync"
)

// LimitedWriter is an io.Writer that limits the cumulative volume of bytes stored in its buffer.
// It prevents excessive memory usage or overly large outputs when capturing command executions.
// It is safe for concurrent use by multiple goroutines.
type LimitedWriter struct {
	mutex     sync.Mutex
	buffer    bytes.Buffer
	limit     int
	truncated bool
}

// Write appends the provided byte slice to the internal buffer up to the configured limit.
// If the data exceeds the limit, Write discards the overflowing bytes and marks the writer as truncated.
// It always returns the full length of the input slice and a nil error to satisfy the io.Writer interface.
func (w *LimitedWriter) Write(p []byte) (int, error) {
	w.mutex.Lock()
	defer w.mutex.Unlock()

	if w.truncated {
		return len(p), nil
	}
	if w.limit != 0 {
		remaining := w.limit - w.buffer.Len()
		if remaining <= 0 {
			w.truncated = true
			return len(p), nil
		}
		if len(p) > remaining {
			_, _ = w.buffer.Write(p[:remaining])
			w.truncated = true
			return len(p), nil
		}
	}
	return w.buffer.Write(p)
}

// String returns a string representation of the captured buffer contents.
// Callers use this method to inspect the accumulated output of a command execution.
func (w *LimitedWriter) String() string {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return w.buffer.String()
}

// Truncated reports whether any incoming data was discarded because of the buffer limit.
// Callers check this flag to determine if the output was cut off.
func (w *LimitedWriter) Truncated() bool {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return w.truncated
}

// Len returns the current number of bytes stored in the buffer.
// This length never exceeds the configured limit.
func (w *LimitedWriter) Len() int {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return w.buffer.Len()
}

// NewLimitedWriter creates and initializes a LimitedWriter with the specified capacity limit.
// A limit of zero disables truncation and allows the buffer to grow without boundaries.
func NewLimitedWriter(limit int) *LimitedWriter {
	return &LimitedWriter{limit: limit}
}
