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

// Package state defines the filesystem records and directory layout under the
// state directory.
//
// # Directory layout
//
// Records live under the state directory at the following paths:
//
//	repos/<host>/<owner>/<name>/repo.json
//	repos/<host>/<owner>/<name>/goals/<goal>/goal.json
//	repos/<host>/<owner>/<name>/runs/<run-id>/run.json
//	repos/<host>/<owner>/<name>/runs/<run-id>/events.jsonl
//	repos/<host>/<owner>/<name>/runs/<run-id>/logs/<log-name>
//	repos/<host>/<owner>/<name>/runs/<run-id>/pending_messages/<session-id>.jsonl
//
// # Single-writer model
//
// Exactly one component writes each file under the state directory.
// The syncer owns repo.json and goal.json.
// The run orchestrator owns run.json and events.jsonl.
//
// # Write semantics
//
// [FileStore] writes JSON files atomically so readers never observe partial
// files.
// It writes to a temporary file in the same directory, calls fsync, and renames
// the temporary file onto the target path.
// It appends JSONL files one JSON object per line.
package state
