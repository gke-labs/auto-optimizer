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

// ErrNotFound reports that a requested session does not exist in a [Store].
// [Store.LoadSession] wraps ErrNotFound so callers can distinguish a missing
// session from a storage or decoding error with [errors.Is].
var ErrNotFound = errors.New("session not found")

// Metadata describes a session's lineage, toolset, and run association outside
// its message history. A [Store] writes Metadata once when it creates the
// session.
type Metadata struct {
	// Ancestors lists ancestor session names in order from the top-level
	// session down to the direct parent. Legacy sessions recorded before this
	// field existed leave Ancestors empty and rely on Parent to determine depth.
	Ancestors []string `json:"ancestors,omitempty"`

	// Parent names the session that started this child session. Top-level
	// sessions leave Parent empty.
	Parent string `json:"parent,omitempty"`

	// Toolset names the toolset that defines the tools and system prompt for
	// this session. Persisting it lets a resumed session run with the same
	// tools its transcript was recorded against.
	Toolset string `json:"toolset,omitempty"`

	// Repo identifies the repository that owns this session when a run created
	// it. Standalone sessions leave Repo empty.
	Repo string `json:"repo,omitempty"`

	// RunID identifies the run that owns this session when a run created it.
	// Standalone sessions leave RunID empty.
	RunID string `json:"runId,omitempty"`

	// CreatedAt records the creation timestamp of the session.
	CreatedAt time.Time `json:"createdAt"`
}

// Depth returns the session's nesting depth in the session tree. It returns
// len(m.Ancestors) when Ancestors is non-empty. When Ancestors is empty, it
// returns 1 if Parent is non-empty and 0 otherwise.
func (m Metadata) Depth() int {
	if len(m.Ancestors) > 0 {
		return len(m.Ancestors)
	}
	if m.Parent != "" {
		return 1
	}
	return 0
}

// Child returns [Metadata] for a new child session whose direct parent is
// parent. The child inherits Repo and RunID from m and appends parent to a
// cloned copy of m.Ancestors.
func (m Metadata) Child(parent string) Metadata {
	return Metadata{
		Ancestors: append(slices.Clone(m.Ancestors), parent),
		Parent:    parent,
		Repo:      m.Repo,
		RunID:     m.RunID,
	}
}

// SessionSummary summarizes a persisted session's name, metadata, and message
// count.
type SessionSummary struct {
	// Name is the unique session identifier.
	Name string

	// Metadata holds the session's persisted [Metadata], or the zero value when
	// unavailable.
	Metadata Metadata

	// MessageCount is the number of persisted messages in the session
	// transcript.
	MessageCount int
}

// ListRunSessions loads all sessions from store that belong to runID. It sorts
// matching [SessionSummary] entries by ascending depth, creation time, and
// name.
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

// Store persists chat session metadata and message histories.
type Store interface {
	// NewSession creates a session with sessionID and writes metadata. It
	// returns an error when a session with sessionID already exists.
	NewSession(ctx context.Context, sessionID string, metadata Metadata) error

	// LoadSession returns all messages and [Metadata] stored for sessionID. It
	// returns an error wrapping [ErrNotFound] when the session does not exist.
	// When messages exist without a metadata record, LoadSession returns an
	// empty [Metadata] alongside the messages.
	LoadSession(ctx context.Context, sessionID string) ([]llm.Message, *Metadata, error)

	// AppendMessages appends messages to the history of sessionID.
	AppendMessages(ctx context.Context, sessionID string, messages ...llm.Message) error

	// ListSessions returns summaries for all sessions stored in the backend.
	ListSessions(ctx context.Context) ([]SessionSummary, error)
}

// FileStore implements [Store] by storing each session under its own directory
// inside a base directory. It stores session metadata in metadata.json and
// appends transcript messages as JSONL records in sessions/latest.jsonl.
type FileStore struct {
	basedir string
}

// storedMessage wraps llm.Message for JSONL transcript persistence with
// internal metadata that is omitted from LLM API requests.
type storedMessage struct {
	llm.Message
	SessionMessageID string `json:"session_message_id,omitempty"`
}

var _ Store = &FileStore{}

// NewFileStore returns a [FileStore] rooted at dir.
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

// NewSession validates sessionID, ensures the session directory exists, and
// publishes metadata.json exclusively so concurrent callers cannot overwrite an
// existing session. It returns an error when sessionID is invalid or when
// metadata.json or sessions/latest.jsonl already exists.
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

// LoadSession validates sessionID and reads both metadata.json and
// sessions/latest.jsonl. When metadata.json exists without a message file yet,
// LoadSession returns a nil message slice and the loaded [Metadata]. When a
// message file exists without metadata.json, LoadSession returns the messages
// and an empty [Metadata]. When neither file exists, LoadSession returns an
// error wrapping [ErrNotFound].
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

	stored, err := jsonl.Read[storedMessage](ctx, p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if metadata != nil {
				return nil, metadata, nil
			}
			return nil, nil, fmt.Errorf("session %q: %w", sessionID, ErrNotFound)
		}
		return nil, nil, fmt.Errorf("failed to decode message from session file: %w", err)
	}

	var messages []llm.Message
	if len(stored) > 0 {
		messages = make([]llm.Message, len(stored))
		for i := range stored {
			stored[i].Message.SessionMessageID = stored[i].SessionMessageID
			messages[i] = stored[i].Message
		}
	}

	if metadata == nil {
		metadata = &Metadata{}
	}

	return messages, metadata, nil
}

// AppendMessages validates sessionID, appends messages to
// sessions/latest.jsonl, and syncs the file to disk. When messages is empty,
// AppendMessages returns nil after validation without modifying the filesystem.
// Each write starts with a leading newline before the JSONL records so any
// trailing fragment from an interrupted earlier write terminates cleanly for
// [jsonl.Read] to skip.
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
		rec := storedMessage{
			Message:          msg,
			SessionMessageID: msg.SessionMessageID,
		}
		if err := enc.Encode(rec); err != nil {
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

// ListSessions scans the base directory and returns a [SessionSummary] for each
// subdirectory with a valid session name, sorted by ascending creation time and
// name. It returns nil and no error when the base directory does not exist.
// ListSessions logs metadata or message-count errors at verbosity 2 and leaves
// the affected summary fields at their zero values.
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

// CountMessages validates sessionID and returns the number of readable messages
// in sessions/latest.jsonl. It returns 0 and no error when the message file
// does not exist.
func (s *FileStore) CountMessages(ctx context.Context, sessionID string) (int, error) {
	if err := ValidateSessionName(sessionID); err != nil {
		return 0, err
	}
	p := s.messagesPath(sessionID)
	msgs, err := jsonl.Read[storedMessage](ctx, p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("reading session file %s: %w", p, err)
	}
	return len(msgs), nil
}
