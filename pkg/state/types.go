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

package state

import (
	"fmt"
	"path/filepath"
	"time"

	"github.com/gke-labs/auto-optimizer/pkg/goals"
)

// RepoKey identifies a repository by its host, owner, and repository name.
type RepoKey struct {
	// Host is the forge hostname, or "local" for local filesystem paths.
	Host string `json:"host"`
	// Owner is the repository owner or organization, or "_" when none applies.
	Owner string `json:"owner"`
	// Name is the repository name without a ".git" suffix.
	Name string `json:"name"`
}

// String returns the canonical host/owner/name identifier for the repository.
func (k RepoKey) String() string {
	return fmt.Sprintf("%s/%s/%s", k.Host, k.Owner, k.Name)
}

// Dir returns the relative filesystem path host/owner/name for the repository.
func (k RepoKey) Dir() string {
	return filepath.Join(k.Host, k.Owner, k.Name)
}

// Repo represents a registered repository record in repo.json.
type Repo struct {
	// URL is the original git or HTTP URL used to register the repository.
	URL string `json:"url"`
	// Host is the forge hostname parsed from URL.
	Host string `json:"host"`
	// Owner is the repository owner or organization parsed from URL.
	Owner string `json:"owner"`
	// Name is the repository name parsed from URL.
	Name string `json:"name"`
	// DefaultBranch is the name of the repository's default git branch.
	DefaultBranch string `json:"defaultBranch"`
	// HeadCommit is the most recently synced commit SHA on DefaultBranch.
	HeadCommit string `json:"headCommit,omitempty"`
	// ForgeKind names the forge handling this repository, such as "github" or "gitremote".
	ForgeKind string `json:"forgeKind"`
	// RegisteredTime records when the control plane registered the repository.
	RegisteredTime time.Time `json:"registeredTime"`
	// LastChangeTime records when the syncer last observed a new commit or goal change.
	LastChangeTime time.Time `json:"lastChangeTime,omitempty"`
}

// Key returns the [RepoKey] for this repository.
func (r *Repo) Key() RepoKey {
	return RepoKey{
		Host:  r.Host,
		Owner: r.Owner,
		Name:  r.Name,
	}
}

// GoalRecord represents a discovered goal and its history in goal.json.
type GoalRecord struct {
	// Goal holds the parsed goal definition from .goals/<name>.md.
	Goal *goals.Goal `json:"goal"`

	// Hash is the content hash of the goal file.
	Hash string `json:"hash"`

	// BaseCommit is the commit SHA from which the syncer read the goal.
	BaseCommit string `json:"baseCommit"`

	// BestValue holds the best measurement value observed so far for metric goals.
	BestValue *float64 `json:"bestValue,omitempty"`

	// LastRunID identifies the most recent run for this goal.
	LastRunID string `json:"lastRunID,omitempty"`
}

// RunPhase identifies the lifecycle phase of a run.
type RunPhase string

const (
	// PhasePending indicates the scheduler created the run and queued it for preparation.
	PhasePending RunPhase = "Pending"
	// PhasePreparing indicates the orchestrator is provisioning the sandbox and workspace.
	PhasePreparing RunPhase = "Preparing"
	// PhaseWorking indicates the agent session is actively working on the goal.
	PhaseWorking RunPhase = "Working"
	// PhaseSelecting indicates the orchestrator is verifying and exporting candidate commits.
	PhaseSelecting RunPhase = "Selecting"
	// PhaseOpeningPR indicates the orchestrator is opening a pull request on the forge.
	PhaseOpeningPR RunPhase = "OpeningPR"
	// PhaseSucceeded indicates the run completed and opened a pull request.
	PhaseSucceeded RunPhase = "Succeeded"
	// PhaseNoImprovement indicates the run produced no qualifying improvement or change.
	PhaseNoImprovement RunPhase = "NoImprovement"
	// PhaseVerifyFailed indicates the goal verification command failed.
	PhaseVerifyFailed RunPhase = "VerifyFailed"
	// PhaseFailed indicates the run terminated with an unrecoverable error.
	PhaseFailed RunPhase = "Failed"
	// PhaseCancelled indicates an operator or controller cancelled the run.
	PhaseCancelled RunPhase = "Cancelled"
	// PhaseExpired indicates the run exceeded its deadline before completing.
	PhaseExpired RunPhase = "Expired"
)

// IsTerminal reports whether the phase represents a finished run.
func (p RunPhase) IsTerminal() bool {
	switch p {
	case PhaseSucceeded, PhaseNoImprovement, PhaseVerifyFailed, PhaseFailed, PhaseCancelled, PhaseExpired:
		return true
	default:
		return false
	}
}

// Run represents a run record in run.json.
type Run struct {
	// ID uniquely identifies the run.
	ID string `json:"id"`
	// Repo identifies the target repository.
	Repo RepoKey `json:"repo"`
	// GoalName names the goal this run optimizes.
	GoalName string `json:"goalName"`
	// Phase is the current lifecycle phase of the run.
	Phase RunPhase `json:"phase"`
	// PhaseTimestamps records when the run entered each lifecycle phase.
	PhaseTimestamps map[RunPhase]time.Time `json:"phaseTimestamps,omitempty"`
	// BaseCommit is the repository commit SHA from which the run started.
	BaseCommit string `json:"baseCommit,omitempty"`
	// Branch is the git branch name for commits this run produces.
	Branch string `json:"branch,omitempty"`
	// PRTitle is the pull request title the agent proposed for this run.
	PRTitle string `json:"prTitle,omitempty"`
	// PRBody is the Markdown pull request description the agent proposed for this run.
	PRBody string `json:"prBody,omitempty"`
	// PRURL is the forge URL of the pull request the orchestrator opened for this run.
	PRURL string `json:"prURL,omitempty"`
	// SessionID identifies the root agent session for this run.
	SessionID string `json:"sessionId,omitempty"`
	// SandboxName is the Kubernetes Sandbox resource name for this run.
	SandboxName string `json:"sandboxName,omitempty"`
	// WorkspaceClaimName is the PersistentVolumeClaim name holding the run workspace.
	WorkspaceClaimName string `json:"workspaceClaimName,omitempty"`
	// ReadyDeadline limits how long the orchestrator waits for the sandbox to become ready.
	ReadyDeadline *time.Time `json:"readyDeadline,omitempty"`
	// Deadline limits the total wall-clock duration of the run.
	Deadline *time.Time `json:"deadline,omitempty"`
	// Summary holds a human-readable description of the run outcome.
	Summary string `json:"summary,omitempty"`
	// Error holds the fatal error message when the run fails.
	Error string `json:"error,omitempty"`
	// ErrorKind classifies a fatal error, such as "failed" or "portal_bind_failed".
	ErrorKind string `json:"errorKind,omitempty"`

	// Goal holds the frozen goal definition captured for this run.
	Goal *goals.Goal `json:"goal,omitempty"`

	// Baseline holds the baseline metric measurement for metric goals.
	Baseline *float64 `json:"baseline,omitempty"`

	// Candidate holds the candidate metric measurement for metric goals.
	Candidate *float64 `json:"candidate,omitempty"`

	// CostUSD holds the total estimated LLM cost for this run.
	CostUSD float64 `json:"costUSD,omitempty"`
}

// SetPhase updates the run's phase and records timestamp t in PhaseTimestamps.
func (r *Run) SetPhase(phase RunPhase, t time.Time) {
	r.Phase = phase
	if r.PhaseTimestamps == nil {
		r.PhaseTimestamps = make(map[RunPhase]time.Time)
	}
	r.PhaseTimestamps[phase] = t
}

// BranchName returns the run's git branch name, falling back to
// auto-optimizer/<goalName>/<id> when Branch is empty.
func (r *Run) BranchName() string {
	if r == nil {
		return ""
	}
	if r.Branch != "" {
		return r.Branch
	}
	if r.GoalName != "" && r.ID != "" {
		return fmt.Sprintf("auto-optimizer/%s/%s", r.GoalName, r.ID)
	}
	return ""
}

// Event represents an event entry appended to events.jsonl.
type Event struct {
	// Time records when the event occurred in UTC.
	Time time.Time `json:"time"`
	// Phase is the run phase active when the event occurred.
	Phase RunPhase `json:"phase,omitempty"`
	// Kind is a machine-readable identifier for the event type.
	Kind string `json:"kind,omitempty"`
	// Message is a human-readable summary of the event.
	Message string `json:"message,omitempty"`
	// Error holds the error text associated with a failure event.
	Error string `json:"error,omitempty"`
	// Data carries optional structured metadata for the event.
	Data any `json:"data,omitempty"`
}

// PendingMessage represents a message pending delivery to a session in a run.
type PendingMessage struct {
	// From identifies the sender of the pending message.
	From string `json:"from,omitempty"`
	// Text holds the message body to deliver to the session.
	Text string `json:"text"`
}
