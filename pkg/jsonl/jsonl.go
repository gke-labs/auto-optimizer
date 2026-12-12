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

// The jsonl package reads and parses files formatted as JSON Lines (JSONL).
// It handles files where each line represents a single JSON record.
// The package skips empty lines and partial records from interrupted writes so that it can recover from sudden process terminations.
package jsonl

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/gke-labs/auto-optimizer/pkg/scoped"
)

// Read parses a JSON Lines file and returns its records in their original order.
// The function skips blank lines and unreadable entries.
// It logs any line that lacks a trailing newline or fails to parse as valid JSON.
// The function treats such lines as partial records from interrupted writes to prevent corrupted data from stopping the reader.
func Read[T any](ctx context.Context, path string) ([]T, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			scoped.Log(ctx).V(2).Info("failed to close file", "path", path, "error", closeErr)
		}
	}()

	r := bufio.NewReader(f)
	var records []T
	offset := int64(0)

	for {
		chunk, err := r.ReadBytes('\n')
		chunkLen := int64(len(chunk))
		if chunkLen > 0 {
			lineStart := offset
			offset += chunkLen
			hasNL := chunk[chunkLen-1] == '\n'
			trimmed := bytes.TrimSpace(chunk)

			if len(trimmed) > 0 {
				var item T
				if !hasNL || json.Unmarshal(trimmed, &item) != nil {
					scoped.Log(ctx).Info("ignoring partial record in JSONL file", "path", path, "offset", lineStart)
				} else {
					records = append(records, item)
				}
			}
		}

		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("reading %s: %w", path, err)
		}
	}

	return records, nil
}
