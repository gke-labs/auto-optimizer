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

package session

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/gke-labs/auto-optimizer/pkg/jsonl"
	"github.com/gke-labs/auto-optimizer/pkg/llm"
	"github.com/gke-labs/auto-optimizer/pkg/scoped"
)

// ErrNotFound is returned (wrapped) by Store.LoadSession when no session
// with the given ID has been persisted.
var ErrNotFound = errors.New("session not found")

// Metadata describes a session beyond its message history: where it came
// from and how it runs. It is written once, when the session is created.
type Metadata struct {
	// Ancestors holds the full chain of ancestor session names, from the
	// top-level session down to the parent. A session's depth is the length
	// of this chain. For sessions written before this field was recorded
	// (which have only Parent), Ancestors is empty; their depth is reported
	// as 1 if Parent is set, or 0 if Parent is empty.
	Ancestors []string `json:"ancestors,omitempty"`

	// Parent is the name of the session that created this one, or "" for a
	// top-level session (one started by a user rather than by another
	// session).
	Parent string `json:"parent,omitempty"`

	// Toolset is the name of the toolset (tools + system prompt) the session
	// runs with, so that a resumed session gets the tools its history was
	// recorded against.
	Toolset string `json:"toolset,omitempty"`

	// Repo is the repository the session belongs to, if it was created for a run.
	Repo string `json:"repo,omitempty"`

	// RunID is the run ID the session belongs to, if it was created for a run.
	RunID string `json:"runId,omitempty"`

	// CreatedAt is when the session was created.
	CreatedAt time.Time `json:"createdAt"`
}

// Depth returns the session's depth in the session tree.
// For top-level sessions, depth is 0. For child sessions with Ancestors,
// depth is len(Ancestors). For sessions written before Ancestors was
// recorded (which have only Parent), depth is reported as 1 if Parent
// is set, or 0 if Parent is empty.
func (m Metadata) Depth() int {
	if len(m.Ancestors) > 0 {
		return len(m.Ancestors)
	}
	if m.Parent != "" {
		return 1
	}
	return 0
}

// Child returns metadata for a child session whose parent is parent.
// The child derives its run ID, repository, and ancestor chain from m:
// the same run, the same repository, and the parent's ancestor chain plus parent.
func (m Metadata) Child(parent string) Metadata {
	return Metadata{
		Ancestors: append(slices.Clone(m.Ancestors), parent),
		Parent:    parent,
		Repo:      m.Repo,
		RunID:     m.RunID,
	}
}

// SessionSummary describes a session's metadata and message count.
type SessionSummary struct {
	Name         string
	Metadata     Metadata
	MessageCount int
}

// ListRunSessions returns all sessions in the store belonging to runID,
// ordered by depth, creation time, and name.
func ListRunSessions(ctx context.Context, store Store, runID string) ([]SessionSummary, error) {
	all, err := store.ListSessions(ctx)
	if err != nil {
		return nil, err
	}

	var result []SessionSummary
	for _, sum := range all {
		if sum.Metadata.RunID == runID {
			result = append(result, sum)
		}
	}

	sort.Slice(result, func(i, j int) bool {
		if result[i].Metadata.Depth() != result[j].Metadata.Depth() {
			return result[i].Metadata.Depth() < result[j].Metadata.Depth()
		}
		if !result[i].Metadata.CreatedAt.Equal(result[j].Metadata.CreatedAt) {
			return result[i].Metadata.CreatedAt.Before(result[j].Metadata.CreatedAt)
		}
		return result[i].Name < result[j].Name
	})

	return result, nil
}

// Store defines the interface for chat session persistence.
type Store interface {
	// NewSession creates a new session with the given ID and metadata.
	// It returns an error if a session with the given ID already exists.
	NewSession(ctx context.Context, sessionID string, metadata Metadata) error

	// LoadSession retrieves all messages and metadata for the given session ID.
	// If the session does not exist, it returns an error wrapping
	// ErrNotFound, so callers can tell "new session" from "typo" apart.
	// If the session has messages but no stored metadata (e.g. a session
	// recorded before metadata existed), an empty Metadata is returned.
	LoadSession(ctx context.Context, sessionID string) ([]llm.Message, *Metadata, error)

	// AppendMessages appends a set of messages to the session's history.
	AppendMessages(ctx context.Context, sessionID string, messages ...llm.Message) error

	// ListSessions lists all known sessions and their metadata summaries.
	ListSessions(ctx context.Context) ([]SessionSummary, error)
}

// FileStore is a JSONL implementation of the Store interface.
type FileStore struct {
	basedir string
}

var _ Store = &FileStore{}

// NewFileStore creates a new FileStore with the given base directory.
func NewFileStore(dir string) *FileStore {
	return &FileStore{
		basedir: dir,
	}
}

// ensureDir ensures that the session directory exists.
func (s *FileStore) ensureDir(sessionID string) error {
	dir := filepath.Join(s.basedir, sessionID, "sessions")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return fmt.Errorf("failed to create session directory %s: %w", dir, err)
	}
	return nil
}

// metadataPath is the session's metadata file, a sibling of the sessions/
// history directory.
func (s *FileStore) metadataPath(sessionID string) string {
	return filepath.Join(s.basedir, sessionID, "metadata.json")
}

// messagesPath is the session's JSONL message history file.
func (s *FileStore) messagesPath(sessionID string) string {
	return filepath.Join(s.basedir, sessionID, "sessions", "latest.jsonl")
}

// loadMetadata reads the session's metadata file, returning nil, nil if none
// was saved.
func (s *FileStore) loadMetadata(ctx context.Context, sessionID string) (*Metadata, error) {
	log := scoped.Log(ctx)

	if err := ValidateSessionName(sessionID); err != nil {
		return nil, err
	}
	p := s.metadataPath(sessionID)
	log.V(2).Info("loading session metadata", "path", p)
	data, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to read session metadata %s: %w", p, err)
	}
	var metadata Metadata
	if err := json.Unmarshal(data, &metadata); err != nil {
		return nil, fmt.Errorf("failed to decode session metadata %s: %w", p, err)
	}
	return &metadata, nil
}

// NewSession creates a new session and writes its metadata file atomically. It
// returns an error if a session with the given ID already exists.
func (s *FileStore) NewSession(ctx context.Context, sessionID string, metadata Metadata) error {
	log := scoped.Log(ctx)

	if err := ValidateSessionName(sessionID); err != nil {
		return err
	}

	for _, p := range []string{s.metadataPath(sessionID), s.messagesPath(sessionID)} {
		if _, err := os.Stat(p); err == nil {
			return fmt.Errorf("session %q already exists", sessionID)
		} else if !os.IsNotExist(err) {
			return fmt.Errorf("failed to stat %s: %w", p, err)
		}
	}

	if err := s.ensureDir(sessionID); err != nil {
		return err
	}

	data, err := json.Marshal(metadata)
	if err != nil {
		return fmt.Errorf("failed to marshal session metadata to json: %w", err)
	}

	p := s.metadataPath(sessionID)
	log.V(2).Info("saving session metadata", "path", p)
	if err := writeFileExclusive(p, data); err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("session %q already exists", sessionID)
		}
		return fmt.Errorf("failed to write session metadata %s: %w", p, err)
	}
	return nil
}

// LoadSession reads all messages and metadata from the session store.
func (s *FileStore) LoadSession(ctx context.Context, sessionID string) ([]llm.Message, *Metadata, error) {
	log := scoped.Log(ctx)

	if err := ValidateSessionName(sessionID); err != nil {
		return nil, nil, err
	}

	metadata, err := s.loadMetadata(ctx, sessionID)
	if err != nil {
		return nil, nil, err
	}

	p := s.messagesPath(sessionID)
	log.V(2).Info("loading session", "path", p)

	messages, err := jsonl.Read[llm.Message](ctx, p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if metadata != nil {
				return nil, metadata, nil
			}
			return nil, nil, fmt.Errorf("session %q: %w", sessionID, ErrNotFound)
		}
		return nil, nil, fmt.Errorf("failed to decode message from session file: %w", err)
	}

	if metadata == nil {
		metadata = &Metadata{}
	}

	return messages, metadata, nil
}

// AppendMessages marshals and appends a set of messages to the session file.
// Each append writes a leading newline followed by newline-delimited JSON records.
// This ensures any trailing fragment from an interrupted previous append is closed
// off and skipped on subsequent reads.
func (s *FileStore) AppendMessages(ctx context.Context, sessionID string, messages ...llm.Message) error {
	log := scoped.Log(ctx)

	if err := ValidateSessionName(sessionID); err != nil {
		return err
	}
	if len(messages) == 0 {
		return nil
	}

	if err := s.ensureDir(sessionID); err != nil {
		return err
	}

	p := s.messagesPath(sessionID)
	log.V(2).Info("appending to session", "path", p)

	var b bytes.Buffer
	b.WriteByte('\n')
	enc := json.NewEncoder(&b)
	for _, msg := range messages {
		if err := enc.Encode(msg); err != nil {
			return fmt.Errorf("failed to marshal message to json: %w", err)
		}

		// Note: json.Encoder automatically adds a \n character, no need to add it manually
	}

	file, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		return fmt.Errorf("failed to open session file %s: %w", p, err)
	}
	if _, err := b.WriteTo(file); err != nil {
		closeErr := file.Close()
		return errors.Join(fmt.Errorf("failed to write messages to session file %s: %w", p, err), closeErr)
	}
	if err := file.Sync(); err != nil {
		closeErr := file.Close()
		return errors.Join(fmt.Errorf("failed to sync session file %s: %w", p, err), closeErr)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("failed to close session file %s: %w", p, err)
	}

	return nil
}

// ListSessions scans the store directory and returns summaries for all valid sessions.
func (s *FileStore) ListSessions(ctx context.Context) ([]SessionSummary, error) {
	log := scoped.Log(ctx)

	entries, err := os.ReadDir(s.basedir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading session store directory %s: %w", s.basedir, err)
	}

	var summaries []SessionSummary
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		name := entry.Name()
		if err := ValidateSessionName(name); err != nil {
			continue
		}

		metadata, err := s.loadMetadata(ctx, name)
		if err != nil {
			log.V(2).Info("failed to load metadata for session", "session", name, "error", err)
		}
		var meta Metadata
		if metadata != nil {
			meta = *metadata
		}

		count, err := s.CountMessages(ctx, name)
		if err != nil {
			log.V(2).Info("failed to count messages for session", "session", name, "error", err)
		}

		summaries = append(summaries, SessionSummary{
			Name:         name,
			Metadata:     meta,
			MessageCount: count,
		})
	}

	slices.SortFunc(summaries, func(a, b SessionSummary) int {
		if !a.Metadata.CreatedAt.Equal(b.Metadata.CreatedAt) {
			if a.Metadata.CreatedAt.Before(b.Metadata.CreatedAt) {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})

	return summaries, nil
}

// CountMessages counts the number of persisted messages in a session.
func (s *FileStore) CountMessages(ctx context.Context, sessionID string) (int, error) {
	if err := ValidateSessionName(sessionID); err != nil {
		return 0, err
	}
	p := s.messagesPath(sessionID)
	msgs, err := jsonl.Read[llm.Message](ctx, p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("reading session file %s: %w", p, err)
	}
	return len(msgs), nil
}
