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
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-logr/logr/funcr"

	"github.com/gke-labs/auto-optimizer/pkg/scoped"
	"github.com/gke-labs/auto-optimizer/pkg/web/auth"
)

func TestParseForm(t *testing.T) {
	const tok = "tok123"
	srv := &Server{}

	newPostReq := func(body string, cookie *http.Cookie) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/test", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if cookie != nil {
			req.AddCookie(cookie)
		}
		return req
	}

	t.Run("good form", func(t *testing.T) {
		body := url.Values{auth.CSRFFormField: {tok}, "name": {"  alpha  "}}.Encode()
		var form struct {
			Name string `form:"name"`
		}
		if err := srv.parseForm(httptest.NewRecorder(), newPostReq(body, &http.Cookie{Name: csrfCookieName, Value: tok}), &form); err != nil {
			t.Fatalf("parseForm: %v", err)
		}
		if form.Name != "alpha" {
			t.Errorf("form.Name = %q, want alpha", form.Name)
		}
	})

	for _, tc := range []struct {
		name    string
		body    string
		cookie  *http.Cookie
		wantErr error
	}{
		{"missing token", "name=alpha", &http.Cookie{Name: csrfCookieName, Value: tok}, auth.ErrBadCSRFToken},
		{"missing cookie", "csrf=" + tok + "&name=alpha", nil, auth.ErrBadCSRFToken},
		{"unknown field", "csrf=" + tok + "&name=alpha&extra=bad", &http.Cookie{Name: csrfCookieName, Value: tok}, auth.ErrMalformedForm},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var form struct {
				Name string `form:"name"`
			}
			if err := srv.parseForm(httptest.NewRecorder(), newPostReq(tc.body, tc.cookie), &form); !errors.Is(err, tc.wantErr) {
				t.Fatalf("got err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestServeHTTP_MalformedBody(t *testing.T) {
	srv, err := NewServer(&fakeSessionService{}, nil, nil, testServerOptions(t))
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	tok := "valid-csrf"
	for _, body := range []string{"%zz", "csrf=" + tok + "&name=%zz"} {
		req := httptest.NewRequest(http.MethodPost, "/sessions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.AddCookie(&http.Cookie{Name: csrfCookieName, Value: tok})
		rec := httptest.NewRecorder()

		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("POST with body %q status = %d, want 400", body, rec.Code)
		}
	}
}

type countingReadCloser struct {
	io.ReadCloser
	n *atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.n.Add(int64(n))
	return n, err
}

func TestServeHTTP_FormBodyLimit(t *testing.T) {
	const tok = "valid-csrf"
	const maxFormBodyBytes = auth.DefaultMaxFormBodyBytes
	prefix := auth.CSRFFormField + "=" + tok + "&text="
	want413 := http.StatusText(http.StatusRequestEntityTooLarge)

	newServer := func(t *testing.T) (*Server, *fakeSessionService) {
		t.Helper()
		svc := &fakeSessionService{createErr: errors.New("unexpected CreateNewSession")}
		srv, err := NewServer(svc, nil, nil, testServerOptions(t))
		if err != nil {
			t.Fatalf("NewServer: %v", err)
		}
		return srv, svc
	}
	newPost := func(t *testing.T, target string, body io.Reader, withCSRF bool) *http.Request {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, target, body)
		if err != nil {
			t.Fatalf("NewRequestWithContext: %v", err)
		}
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if withCSRF {
			req.AddCookie(&http.Cookie{Name: csrfCookieName, Value: tok})
		}
		return req
	}

	t.Run("exact limit succeeds", func(t *testing.T) {
		srv, svc := newServer(t)
		text := strings.Repeat("a", maxFormBodyBytes-len(prefix))
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, newPost(t, "/sessions/alpha/messages", strings.NewReader(prefix+text), true))
		if rec.Code != http.StatusSeeOther || len(svc.startTurnCalls) != 1 || svc.startTurnCalls[0].Text != text {
			t.Fatalf("status=%d calls=%d, want 303 with full text", rec.Code, len(svc.startTurnCalls))
		}
	})

	t.Run("one byte over limit returns 413 without calling backend", func(t *testing.T) {
		oversized := prefix + strings.Repeat("a", maxFormBodyBytes-len(prefix)+1)
		var form struct {
			Text string `form:"text"`
		}
		err := (&Server{}).parseForm(httptest.NewRecorder(), newPost(t, "/sessions/alpha/messages", strings.NewReader(oversized), true), &form)
		var maxBytesErr *http.MaxBytesError
		if !errors.Is(err, auth.ErrFormTooLarge) || !errors.As(err, &maxBytesErr) || maxBytesErr.Limit != maxFormBodyBytes {
			t.Fatalf("parseForm err = %v, want auth.ErrFormTooLarge wrapping MaxBytesError(%d)", err, maxFormBodyBytes)
		}

		srv, svc := newServer(t)
		for _, path := range []string{"/sessions/alpha/messages", "/sessions"} {
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, newPost(t, path, strings.NewReader(oversized), true))
			if rec.Code != http.StatusRequestEntityTooLarge || strings.TrimSpace(rec.Body.String()) != want413 {
				t.Fatalf("POST %s got %d %q, want 413 %q", path, rec.Code, rec.Body.String(), want413)
			}
		}
		if len(svc.startTurnCalls) != 0 {
			t.Fatalf("startTurnCalls = %d, want 0", len(svc.startTurnCalls))
		}
	})

	t.Run("chunked streaming body stops reading and logs diagnostics", func(t *testing.T) {
		srv, svc := newServer(t)
		var logMu sync.Mutex
		var logs strings.Builder
		logger := funcr.New(func(p, a string) {
			logMu.Lock()
			defer logMu.Unlock()
			logs.WriteString(p + " " + a + "\n")
		}, funcr.Options{Verbosity: 4})

		var serverRead, contentLen atomic.Int64
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			contentLen.Store(r.ContentLength)
			r.Body = &countingReadCloser{ReadCloser: r.Body, n: &serverRead}
			srv.ServeHTTP(w, r.WithContext(scoped.WithLog(r.Context(), logger)))
		}))
		defer ts.Close()

		stream := strings.NewReader(prefix + strings.Repeat("a", maxFormBodyBytes+64*1024))
		resp, err := ts.Client().Do(newPost(t, ts.URL+"/sessions/alpha/messages", struct{ io.Reader }{stream}, true))
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		defer resp.Body.Close()
		respBody, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if contentLen.Load() != -1 || resp.StatusCode != http.StatusRequestEntityTooLarge || strings.TrimSpace(string(respBody)) != want413 {
			t.Fatalf("contentLen=%d status=%d body=%q, want -1, 413, %q", contentLen.Load(), resp.StatusCode, string(respBody), want413)
		}
		if n := serverRead.Load(); n > maxFormBodyBytes+1 || len(svc.startTurnCalls) != 0 {
			t.Fatalf("serverRead=%d calls=%d, want <=%d and 0", n, len(svc.startTurnCalls), maxFormBodyBytes+1)
		}
		logMu.Lock()
		logged := logs.String()
		logMu.Unlock()
		if !strings.Contains(logged, "rejected oversized form request") || !strings.Contains(logged, "limit") || !strings.Contains(logged, "http: request body too large") {
			t.Fatalf("diagnostics log missing oversized form details:\n%s", logged)
		}
	})

	t.Run("oversized body without CSRF cookie returns 403 without reading body", func(t *testing.T) {
		srv, svc := newServer(t)
		var bytesRead atomic.Int64
		body := &countingReadCloser{ReadCloser: io.NopCloser(strings.NewReader("text=" + strings.Repeat("a", 2*maxFormBodyBytes))), n: &bytesRead}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, newPost(t, "/sessions/alpha/messages", body, false))
		if rec.Code != http.StatusForbidden || bytesRead.Load() != 0 || len(svc.startTurnCalls) != 0 {
			t.Fatalf("status=%d bytesRead=%d calls=%d, want 403, 0, 0", rec.Code, bytesRead.Load(), len(svc.startTurnCalls))
		}
	})

	t.Run("oversized body with CSRF cookie but missing form token returns 413 without reading past limit", func(t *testing.T) {
		srv, svc := newServer(t)
		var bytesRead atomic.Int64
		body := &countingReadCloser{ReadCloser: io.NopCloser(strings.NewReader("text=" + strings.Repeat("a", 2*maxFormBodyBytes))), n: &bytesRead}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, newPost(t, "/sessions/alpha/messages", body, true))
		if rec.Code != http.StatusRequestEntityTooLarge || strings.TrimSpace(rec.Body.String()) != want413 {
			t.Fatalf("got %d %q, want 413 %q", rec.Code, rec.Body.String(), want413)
		}
		if n := bytesRead.Load(); n > maxFormBodyBytes+1 || len(svc.startTurnCalls) != 0 {
			t.Fatalf("bytesRead=%d calls=%d, want <=%d and 0", n, len(svc.startTurnCalls), maxFormBodyBytes+1)
		}
	})
}
