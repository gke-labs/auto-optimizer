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

// Package web provides the server-rendered HTML user interface for
// auto-optimizer.
//
// Each page combines a RenderXPage function, its embedded HTML template, and
// its page data type in one file.
// [Server] routes browser requests, validates CSRF tokens on POST
// requests, and delegates HTML rendering to those page functions.
package web

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/gke-labs/auto-optimizer/pkg/run"
	"github.com/gke-labs/auto-optimizer/pkg/scoped"
	"github.com/gke-labs/auto-optimizer/pkg/session"
	"github.com/gke-labs/auto-optimizer/pkg/sessionapi"
	"github.com/gke-labs/auto-optimizer/pkg/state"
	"github.com/gke-labs/auto-optimizer/pkg/web/auth"
)

//go:embed static/*
var staticFS embed.FS

const csrfCookieName = "csrf_token"

// SessionService provides the session operations that [Server] requires from
// the session backend.
type SessionService interface {
	// ListSessionSummaries returns summaries for all known sessions.
	ListSessionSummaries(ctx context.Context) ([]sessionapi.SessionSummary, error)
	// ListRunSessions returns summaries for all sessions belonging to runID.
	ListRunSessions(ctx context.Context, runID string) ([]sessionapi.SessionSummary, error)
	// GetSessionDetail returns the summary and message transcript for session name.
	GetSessionDetail(ctx context.Context, name string) (*sessionapi.SessionDetail, error)
	// CreateNewSession creates a standalone session with name and toolset.
	CreateNewSession(ctx context.Context, name, toolset string) error
	// StartTurn starts an asynchronous agent turn with text on session name.
	StartTurn(ctx context.Context, name, text string) error
}

// RunStarter starts a new run for a goal in a repository.
type RunStarter interface {
	// StartRun creates and starts a run for goalName in repo using opts.
	StartRun(ctx context.Context, repo *state.Repo, goalName string, opts run.StartOptions) (*state.Run, error)
}

// Orchestrator delivers messages to runs and reports live run session state.
type Orchestrator interface {
	// PostMessage delivers text to the run for repo and runID.
	PostMessage(ctx context.Context, repo state.RepoKey, runID string, text string) error
	// RunningSessions returns the set of session names executing for runID.
	RunningSessions(runID string) map[string]bool
}

// ServerOptions configures [Server].
type ServerOptions struct {
	// RequireSignIn enables cookie authentication and derives CSRF tokens from the auth cookie.
	RequireSignIn bool
	// SessionKey holds the HMAC key for deriving CSRF tokens when RequireSignIn is true.
	SessionKey []byte
	// Orchestrator delivers run messages and reports active run sessions.
	Orchestrator Orchestrator
	// KubeClient reads Kubernetes run resources for repository and run pages.
	KubeClient client.Client
	// Namespace identifies the Kubernetes namespace that holds run resources.
	Namespace string
}

// Server handles HTTP requests for the server-rendered web UI.
type Server struct {
	service       SessionService
	stateStore    state.Store
	starter       RunStarter
	orchestrator  Orchestrator
	kubeClient    client.Client
	namespace     string
	requireSignIn bool
	sessionKey    []byte
}

// NewServer constructs a [Server] backed by service, stateStore, starter, and
// opts.
// It returns an error when service, opts.KubeClient, or opts.Namespace is
// unset.
// When opts.RequireSignIn is true, it also requires opts.SessionKey to be at
// least [auth.MinKeyLength] bytes.
func NewServer(service SessionService, stateStore state.Store, starter RunStarter, opts ServerOptions) (*Server, error) {
	if service == nil {
		return nil, errors.New("service is required")
	}
	if opts.KubeClient == nil {
		return nil, errors.New("KubeClient is required")
	}
	if opts.Namespace == "" {
		return nil, errors.New("Namespace is required")
	}
	if opts.RequireSignIn && len(opts.SessionKey) < auth.MinKeyLength {
		return nil, fmt.Errorf("session key must be at least %d bytes when sign-in is enabled: %w", auth.MinKeyLength, auth.ErrKeyTooShort)
	}

	return &Server{
		service:       service,
		stateStore:    stateStore,
		starter:       starter,
		orchestrator:  opts.Orchestrator,
		kubeClient:    opts.KubeClient,
		namespace:     opts.Namespace,
		requireSignIn: opts.RequireSignIn,
		sessionKey:    opts.SessionKey,
	}, nil
}

// ServeHTTP routes web UI requests, serves static assets and /healthz, and
// validates CSRF tokens on POST requests.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" && r.Method == http.MethodGet {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write([]byte("ok\n")); err != nil {
			scoped.Log(r.Context()).V(4).Info("writing healthz response", "error", err)
		}
		return
	}

	if strings.HasPrefix(r.URL.Path, "/static/") && r.Method == http.MethodGet {
		sub, err := fs.Sub(staticFS, "static")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		http.StripPrefix("/static/", http.FileServer(http.FS(sub))).ServeHTTP(w, r)
		return
	}

	if s.requireSignIn {
		if c, err := r.Cookie(auth.CookieName); err == nil && c.Value != "" {
			// Derive the anti-forgery token; see auth.CSRFToken for safety rationale.
			token := auth.CSRFToken(c.Value, s.sessionKey)
			r = r.WithContext(WithCSRFToken(r.Context(), token))
		}
	} else {
		var token string
		if r.Method == http.MethodGet {
			token = s.ensureCSRFCookie(w, r)
		} else if c, err := r.Cookie(csrfCookieName); err == nil && c.Value != "" {
			token = c.Value
		}
		if token != "" {
			r = r.WithContext(WithCSRFToken(r.Context(), token))
		}
	}

	// Validate CSRF on POST requests
	if r.Method == http.MethodPost {
		if err := s.validateCSRF(r); err != nil {
			s.writeFormError(w, err)
			return
		}
	}

	switch {
	case (r.URL.Path == "/" || r.URL.Path == "/repos") && r.Method == http.MethodGet:
		s.handleListRepos(w, r)
	case strings.HasPrefix(r.URL.Path, "/repos/"):
		rest := strings.TrimPrefix(r.URL.Path, "/repos/")
		parts := strings.Split(rest, "/")
		if len(parts) == 3 && parts[0] != "" && parts[1] != "" && parts[2] != "" && r.Method == http.MethodGet {
			s.handleGetRepo(w, r, parts[0], parts[1], parts[2])
			return
		}
		s.render404(w, r, "Repository not found")
	case strings.HasPrefix(r.URL.Path, "/runs/"):
		rest := strings.TrimPrefix(r.URL.Path, "/runs/")
		parts := strings.Split(rest, "/")
		if len(parts) == 1 && parts[0] != "" && r.Method == http.MethodGet {
			s.handleGetRun(w, r, parts[0])
			return
		}
		if len(parts) == 2 && parts[0] != "" && parts[1] == "rerun" && r.Method == http.MethodPost {
			s.handlePostRun(w, r, parts[0])
			return
		}
		s.render404(w, r, "Run not found")
	case r.URL.Path == "/sessions" && r.Method == http.MethodGet:
		s.handleListSessions(w, r)
	case r.URL.Path == "/sessions" && r.Method == http.MethodPost:
		s.handleCreateSession(w, r)
	case strings.HasPrefix(r.URL.Path, "/sessions/"):
		rest := strings.TrimPrefix(r.URL.Path, "/sessions/")
		parts := strings.Split(rest, "/")
		if len(parts) == 1 && r.Method == http.MethodGet {
			s.handleGetSession(w, r, parts[0])
			return
		}
		if len(parts) == 2 && parts[1] == "messages" && r.Method == http.MethodPost {
			s.handlePostMessage(w, r, parts[0])
			return
		}
		s.render404(w, r, "Page not found")
	default:
		s.render404(w, r, "Page not found")
	}
}

func (s *Server) ensureCSRFCookie(w http.ResponseWriter, r *http.Request) string {
	if c, err := r.Cookie(csrfCookieName); err == nil && c.Value != "" {
		return c.Value
	}
	tokenBytes := make([]byte, 16)
	_, _ = rand.Read(tokenBytes)
	token := hex.EncodeToString(tokenBytes)

	http.SetCookie(w, &http.Cookie{
		Name:     csrfCookieName,
		Value:    token,
		Path:     "/",
		SameSite: http.SameSiteStrictMode,
		HttpOnly: true,
	})
	return token
}

func (s *Server) handleListSessions(w http.ResponseWriter, r *http.Request) {
	summaries, err := s.service.ListSessionSummaries(r.Context())
	if err != nil {
		scoped.Log(r.Context()).Error(err, "listing session summaries")
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	runs := s.resolveRunsForSessions(r.Context(), summaries)
	if err := RenderSessionListPage(r.Context(), w, SessionListPageData{Sessions: summaries, Runs: runs}); err != nil {
		scoped.Log(r.Context()).Error(err, "rendering session list page")
	}
}

func (s *Server) resolveRunsForSessions(ctx context.Context, summaries []sessionapi.SessionSummary) map[string]*state.Run {
	if !slices.ContainsFunc(summaries, func(sum sessionapi.SessionSummary) bool { return sum.RunID != "" }) {
		return nil
	}
	runList, err := run.ListRuns(ctx, s.kubeClient, s.namespace, state.RepoKey{})
	if err != nil {
		scoped.Log(ctx).V(2).Info("listing runs for session list", "error", err)
		return nil
	}
	runs := make(map[string]*state.Run, len(runList))
	for _, r := range runList {
		runs[r.ID] = r
	}
	return runs
}

func (s *Server) handleListRepos(w http.ResponseWriter, r *http.Request) {
	if s.stateStore == nil {
		if err := RenderReposPage(r.Context(), w, ReposPageData{}); err != nil {
			scoped.Log(r.Context()).Error(err, "rendering repos page")
		}
		return
	}

	repos, err := s.stateStore.ListRepos(r.Context())
	if err != nil {
		scoped.Log(r.Context()).Error(err, "listing repositories")
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var entries []RepoEntry
	for _, repo := range repos {
		goals, err := s.stateStore.ListGoals(r.Context(), repo.Key())
		if err != nil {
			scoped.Log(r.Context()).Error(err, "listing goals for repo", "repo", repo.Key())
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		entries = append(entries, RepoEntry{
			Repo:      repo,
			GoalCount: len(goals),
		})
	}

	if err := RenderReposPage(r.Context(), w, ReposPageData{Repos: entries}); err != nil {
		scoped.Log(r.Context()).Error(err, "rendering repos page")
	}
}

func (s *Server) handleGetRepo(w http.ResponseWriter, r *http.Request, host, owner, name string) {
	if s.stateStore == nil {
		s.render404(w, r, "Repository not found")
		return
	}

	key := state.RepoKey{Host: host, Owner: owner, Name: name}
	if err := state.ValidateRepoKey(key); err != nil {
		s.render404(w, r, fmt.Sprintf("Invalid repository %q: %v", key, err))
		return
	}

	repo, err := s.stateStore.GetRepo(r.Context(), key)
	if err != nil {
		if errors.Is(err, state.ErrNotFound) {
			s.render404(w, r, fmt.Sprintf("Repository %q not found", key))
			return
		}
		scoped.Log(r.Context()).Error(err, "getting repository", "repo", key)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	goals, err := s.stateStore.ListGoals(r.Context(), key)
	if err != nil {
		scoped.Log(r.Context()).Error(err, "listing goals", "repo", key)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var goalEntries []GoalEntry
	for _, g := range goals {
		var latestPhase state.RunPhase
		if g.LastRunID != "" {
			runRec, err := run.GetRun(r.Context(), s.kubeClient, s.namespace, g.LastRunID)
			if err != nil {
				if !errors.Is(err, state.ErrNotFound) {
					scoped.Log(r.Context()).V(2).Info("getting latest run for goal", "run", g.LastRunID, "error", err)
				}
			} else {
				latestPhase = runRec.Phase
			}
		}
		goalEntries = append(goalEntries, GoalEntry{
			Record:      g,
			LatestPhase: latestPhase,
		})
	}

	runs, err := run.ListRuns(r.Context(), s.kubeClient, s.namespace, key)
	if err != nil {
		scoped.Log(r.Context()).Error(err, "listing runs", "repo", key)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// Reverse runs so newest runs appear first
	recentRuns := make([]*state.Run, len(runs))
	for i, runRec := range runs {
		recentRuns[len(runs)-1-i] = runRec
	}

	if err := RenderRepoPage(r.Context(), w, RepoPageData{
		Repo:       repo,
		Goals:      goalEntries,
		RecentRuns: recentRuns,
	}); err != nil {
		scoped.Log(r.Context()).Error(err, "rendering repo page", "repo", key)
	}
}

func (s *Server) handleGetRun(w http.ResponseWriter, r *http.Request, runID string) {
	if err := state.ValidateRunID(runID); err != nil {
		s.render404(w, r, fmt.Sprintf("Invalid run ID %q: %v", runID, err))
		return
	}

	runRec, err := run.GetRun(r.Context(), s.kubeClient, s.namespace, runID)
	if err != nil {
		if errors.Is(err, state.ErrNotFound) {
			s.render404(w, r, fmt.Sprintf("Run %q not found", runID))
			return
		}
		scoped.Log(r.Context()).Error(err, "finding run", "run", runID)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	events, err := s.stateStore.ReadEvents(r.Context(), runRec.Repo, runRec.ID)
	if err != nil {
		scoped.Log(r.Context()).Error(err, "reading events for run", "run", runID)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	sessions, err := s.listRunSessions(r.Context(), runRec.ID)
	if err != nil {
		scoped.Log(r.Context()).Error(err, "listing sessions for run", "run", runID)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if err := RenderRunPage(r.Context(), w, RunPageData{
		Run:      runRec,
		Events:   events,
		Sessions: sessions,
	}); err != nil {
		scoped.Log(r.Context()).Error(err, "rendering run page", "run", runID)
	}
}

func (s *Server) listRunSessions(ctx context.Context, runID string) ([]sessionapi.SessionSummary, error) {
	sessions, err := s.service.ListRunSessions(ctx, runID)
	if err != nil {
		return nil, err
	}
	if s.orchestrator != nil {
		running := s.orchestrator.RunningSessions(runID)
		for i := range sessions {
			if running[sessions[i].Name] {
				sessions[i].InFlight = true
			}
		}
	}
	return sessions, nil
}

func isConflict(err error) bool {
	return errors.Is(err, run.ErrActiveRun) || errors.Is(err, run.ErrOpenPullRequest) || errors.Is(err, run.ErrGoalNotFound)
}

func (s *Server) handlePostRun(w http.ResponseWriter, r *http.Request, runID string) {
	var form struct{}
	if err := s.parseForm(r, &form); err != nil {
		s.writeFormError(w, err)
		return
	}

	if err := state.ValidateRunID(runID); err != nil {
		s.render404(w, r, fmt.Sprintf("Invalid run ID %q: %v", runID, err))
		return
	}

	runRec, err := run.GetRun(r.Context(), s.kubeClient, s.namespace, runID)
	if err != nil {
		if errors.Is(err, state.ErrNotFound) {
			s.render404(w, r, fmt.Sprintf("Run %q not found", runID))
			return
		}
		scoped.Log(r.Context()).Error(err, "finding run", "run", runID)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if s.starter == nil {
		scoped.Log(r.Context()).Error(errors.New("starter not configured"), "starting run", "run", runID)
		http.Error(w, "Run starter not configured", http.StatusInternalServerError)
		return
	}

	repo, err := s.stateStore.GetRepo(r.Context(), runRec.Repo)
	if err != nil {
		scoped.Log(r.Context()).Error(err, "getting repo for run", "repo", runRec.Repo)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	by := "anonymous"
	if u, ok := auth.UserFromContext(r.Context()); ok {
		by = u
	}

	newRun, err := s.starter.StartRun(r.Context(), repo, runRec.GoalName, run.StartOptions{
		Reason:        "manual",
		StartedByUser: by,
	})
	if err != nil {
		if isConflict(err) {
			events, readErr := s.stateStore.ReadEvents(r.Context(), runRec.Repo, runRec.ID)
			if readErr != nil {
				scoped.Log(r.Context()).V(2).Info("reading events for run page refusal", "error", readErr)
			}
			sessions, listErr := s.listRunSessions(r.Context(), runRec.ID)
			if listErr != nil {
				scoped.Log(r.Context()).V(2).Info("listing sessions for run page refusal", "error", listErr)
			}
			w.WriteHeader(http.StatusConflict)
			if renderErr := RenderRunPage(r.Context(), w, RunPageData{
				Run:         runRec,
				Events:      events,
				Sessions:    sessions,
				ActionError: err.Error(),
			}); renderErr != nil {
				scoped.Log(r.Context()).Error(renderErr, "rendering run page with refusal error", "run", runID)
			}
			return
		}
		scoped.Log(r.Context()).Error(err, "starting run", "run", runID, "goal", runRec.GoalName)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	http.Redirect(w, r, "/runs/"+url.PathEscape(newRun.ID), http.StatusSeeOther)
}

func (s *Server) handleGetSession(w http.ResponseWriter, r *http.Request, name string) {
	detail, err := s.service.GetSessionDetail(r.Context(), name)
	if err != nil {
		if errors.Is(err, session.ErrNotFound) {
			s.render404(w, r, fmt.Sprintf("Session %q not found", name))
			return
		}
		scoped.Log(r.Context()).Error(err, "getting session detail", "session", name)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	var runRec *state.Run
	if detail.Summary.RunID != "" {
		var runErr error
		runRec, runErr = run.GetRun(r.Context(), s.kubeClient, s.namespace, detail.Summary.RunID)
		if runErr != nil && !errors.Is(runErr, state.ErrNotFound) {
			scoped.Log(r.Context()).V(2).Info("getting run for session", "session", name, "run", detail.Summary.RunID, "error", runErr)
		}
	}

	full := r.URL.Query().Get("full") == "1"
	if err := RenderTranscriptPage(r.Context(), w, TranscriptPageData{Detail: *detail, Run: runRec, Full: full}); err != nil {
		scoped.Log(r.Context()).Error(err, "rendering transcript page", "session", name)
	}
}

func (s *Server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	var form struct {
		Name    string `form:"name"`
		Toolset string `form:"toolset"`
	}
	if err := s.parseForm(r, &form); err != nil {
		s.writeFormError(w, err)
		return
	}

	name := form.Name
	toolset := form.Toolset
	if toolset == "" {
		toolset = "basic"
	}

	if err := session.ValidateSessionName(name); err != nil {
		http.Error(w, "invalid session name: "+err.Error(), http.StatusBadRequest)
		return
	}

	if err := s.service.CreateNewSession(r.Context(), name, toolset); err != nil {
		http.Error(w, "creating session: "+err.Error(), http.StatusBadRequest)
		return
	}

	http.Redirect(w, r, "/sessions/"+url.PathEscape(name), http.StatusSeeOther)
}

func (s *Server) handlePostMessage(w http.ResponseWriter, r *http.Request, name string) {
	var form struct {
		Text string `form:"text"`
	}
	if err := s.parseForm(r, &form); err != nil {
		s.writeFormError(w, err)
		return
	}

	text := form.Text
	if text == "" {
		http.Error(w, "message text is required", http.StatusBadRequest)
		return
	}

	detail, err := s.service.GetSessionDetail(r.Context(), name)
	if err != nil && !errors.Is(err, session.ErrNotFound) {
		http.Error(w, "getting session: "+err.Error(), http.StatusInternalServerError)
		return
	}

	if detail != nil && detail.Summary.RunID != "" && detail.Summary.Repo != "" {
		if !s.postToRun(w, r, detail.Summary.Repo, detail.Summary.RunID, text) {
			return
		}
	} else {
		if !s.startStandaloneTurn(w, r, name, text) {
			return
		}
	}

	s.recordMessagePosted(r.Context(), name)

	http.Redirect(w, r, "/sessions/"+url.PathEscape(name), http.StatusSeeOther)
}

func (s *Server) postToRun(w http.ResponseWriter, r *http.Request, repo, runID, text string) bool {
	if s.orchestrator == nil {
		http.Error(w, "orchestrator not available", http.StatusInternalServerError)
		return false
	}
	repoKey, err := state.ParseRepoKey(repo)
	if err != nil {
		http.Error(w, "parsing repo key: "+err.Error(), http.StatusInternalServerError)
		return false
	}
	if err := s.orchestrator.PostMessage(r.Context(), repoKey, runID, text); err != nil {
		if errors.Is(err, run.ErrRunNotWorking) {
			http.Error(w, "Run is no longer working. Start a new run to continue.", http.StatusConflict)
			return false
		}
		http.Error(w, "posting message: "+err.Error(), http.StatusInternalServerError)
		return false
	}
	return true
}

func (s *Server) startStandaloneTurn(w http.ResponseWriter, r *http.Request, name, text string) bool {
	if err := s.service.StartTurn(r.Context(), name, text); err != nil {
		if errors.Is(err, sessionapi.ErrBusy) {
			if execErr := RenderConflictPage(r.Context(), w, ConflictPageData{Name: name}); execErr != nil {
				scoped.Log(r.Context()).V(4).Info("rendering conflict page", "error", execErr)
			}
			return false
		}
		http.Error(w, "starting turn: "+err.Error(), http.StatusInternalServerError)
		return false
	}
	return true
}

func (s *Server) recordMessagePosted(ctx context.Context, sessionName string) {
	if s.stateStore == nil {
		return
	}
	detail, err := s.service.GetSessionDetail(ctx, sessionName)
	if err != nil {
		scoped.Log(ctx).V(4).Info("getting session detail for run event", "session", sessionName, "error", err)
		return
	}
	if detail == nil || detail.Summary.RunID == "" || detail.Summary.Repo == "" {
		return
	}

	repoKey, err := state.ParseRepoKey(detail.Summary.Repo)
	if err != nil {
		scoped.Log(ctx).Error(err, "parsing repo key for session message", "repo", detail.Summary.Repo, "session", sessionName)
		return
	}

	by := "anonymous"
	if u, ok := auth.UserFromContext(ctx); ok {
		by = u
	}

	var phase state.RunPhase
	runRec, err := run.GetRun(ctx, s.kubeClient, s.namespace, detail.Summary.RunID)
	if err != nil {
		scoped.Log(ctx).V(4).Info("getting run for session event", "run", detail.Summary.RunID, "error", err)
	} else if runRec != nil {
		phase = runRec.Phase
	}

	event := state.Event{
		Time:    time.Now().UTC(),
		Phase:   phase,
		Kind:    "message_posted",
		Message: fmt.Sprintf("Message posted by %s", by),
		Data:    map[string]any{"by": by},
	}
	if err := s.stateStore.AppendEvent(ctx, repoKey, detail.Summary.RunID, event); err != nil {
		scoped.Log(ctx).Error(err, "appending message_posted event", "run", detail.Summary.RunID, "session", sessionName)
	}
}

func (s *Server) render404(w http.ResponseWriter, r *http.Request, message string) {
	if execErr := RenderNotFoundPage(r.Context(), w, NotFoundPageData{Message: message}); execErr != nil {
		scoped.Log(r.Context()).V(4).Info("rendering not found page", "error", execErr)
	}
}
