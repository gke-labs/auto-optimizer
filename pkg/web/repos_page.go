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
	"sync"

	"github.com/gke-labs/auto-optimizer/pkg/state"
)

// RepoEntry pairs a repository record with its goal count.
type RepoEntry struct {
	// Repo holds the registered repository record.
	Repo *state.Repo
	// GoalCount counts the goals synced for Repo.
	GoalCount int
}

// ReposPageData contains data for rendering the repositories page.
type ReposPageData struct {
	// Repos lists the registered repositories to display.
	Repos []RepoEntry
	// User holds the signed-in user login for the layout header.
	User string
}

// Title returns the page title for the layout header.
func (ReposPageData) Title() string {
	return "Repositories"
}

// InFlight returns false because the repositories page does not auto-refresh.
func (ReposPageData) InFlight() bool {
	return false
}

//go:embed repos_page.html
var reposPageHTML string

var reposPageTmpl = sync.OnceValue(func() *template.Template {
	return parsePageTemplate(reposPageHTML)
})

// RenderReposPage renders the repositories list page.
func RenderReposPage(ctx context.Context, w http.ResponseWriter, data ReposPageData) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	populateUser(ctx, &data.User)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	return executePageTemplate(ctx, reposPageTmpl(), w, data)
}
