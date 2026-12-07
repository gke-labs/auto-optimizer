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

package web

import (
	"context"
	_ "embed"
	"html/template"
	"net/http"
	"strings"
	"sync"

	herorunv1alpha1 "github.com/gke-labs/auto-optimizer/api/herorun/v1alpha1"
	"github.com/gke-labs/auto-optimizer/pkg/sessionapi"
	"github.com/gke-labs/auto-optimizer/pkg/state"
)

// TranscriptPageData contains data for rendering the session transcript page.
type TranscriptPageData struct {
	// Detail holds the session summary and full message transcript.
	Detail sessionapi.SessionDetail
	// Run holds the parent run record when the session belongs to a run.
	Run *state.Run
	// Full disables message truncation when true.
	Full bool
	// User holds the signed-in user login for the layout header.
	User string
}

// Summary returns the session summary.
func (d TranscriptPageData) Summary() sessionapi.SessionSummary {
	return d.Detail.Summary
}

// Messages returns the transcript messages.
func (d TranscriptPageData) Messages() []sessionapi.Message {
	return d.Detail.Messages
}

// HasRepo reports whether the associated run has a complete repository key.
func (d TranscriptPageData) HasRepo() bool {
	return d.Run != nil && hasRepoKey(d.Run.Repo)
}

// RunPath returns the structured repo/goal/run path for the session's run, or an empty string.
func (d TranscriptPageData) RunPath() string {
	return runPath(d.Run)
}

// Title returns the page title for the layout header.
func (d TranscriptPageData) Title() string {
	if p := d.RunPath(); p != "" {
		return p
	}
	return "Session " + d.Detail.Summary.Name
}

func hasRepoKey(k state.RepoKey) bool {
	return k.Host != "" && k.Owner != "" && k.Name != ""
}

func runPath(r *state.Run) string {
	if r == nil {
		return ""
	}
	var parts []string
	if hasRepoKey(r.Repo) {
		parts = append(parts, r.Repo.String())
	}
	if r.GoalName != "" {
		parts = append(parts, r.GoalName)
	}
	if r.ID != "" {
		parts = append(parts, r.ID)
	}
	return strings.Join(parts, "/")
}

// InFlight reports whether a non-terminal session has an active turn or is
// waiting so the layout auto-refreshes.
func (d TranscriptPageData) InFlight() bool {
	if d.Detail.Summary.IsTerminal() {
		return false
	}
	return d.Detail.Summary.InFlight || d.Detail.Summary.Phase == herorunv1alpha1.SessionPhaseWaiting
}

//go:embed transcript_page.html
var transcriptPageHTML string

var transcriptPageTmpl = sync.OnceValue(func() *template.Template {
	return parsePageTemplate(transcriptPageHTML)
})

// RenderTranscriptPage renders the transcript page for a session.
func RenderTranscriptPage(ctx context.Context, w http.ResponseWriter, data TranscriptPageData) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	populateUser(ctx, &data.User)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	return executePageTemplate(ctx, transcriptPageTmpl(), w, data)
}
