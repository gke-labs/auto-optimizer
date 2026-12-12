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

// Package jsonl reads records from JSON Lines (JSONL) files.
// The package handles newline-separated records.
// The reader permits empty lines and ignores them.
// The reader also detects partial writes, such as line fragments from interrupted writes.
// The reader logs and skips these invalid fragments so that subsequent complete records can still be read.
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

// Read reads all records of type T from a JSONL file in order.
// The function expects each record to end with a newline.
// The function skips any empty line.
// The function detects line fragments that do not parse as valid JSON or lack a trailing newline.
// When the function encounters such a fragment, it assumes an interrupted write produced the fragment.
// The function then logs the path and byte offset of the fragment and continues reading the rest of the file.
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
