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

package auth

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"

	"github.com/gke-labs/auto-optimizer/pkg/scoped"
)

func TestSessionRoundTrip(t *testing.T) {
	key := []byte("secret-session-key-for-test-32b!")
	now := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)
	sess := Session{Login: "testuser", Expires: now.Add(2 * time.Hour)}

	encoded, err := sess.Encode(key)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	if encoded == "" {
		t.Fatal("expected non-empty encoded string")
	}

	decoded, err := Decode(key, encoded, now)
	if err != nil {
		t.Fatalf("Decode failed: %v", err)
	}
	if decoded.Login != sess.Login {
		t.Errorf("Login = %q, want %q", decoded.Login, sess.Login)
	}
	if !decoded.Expires.Equal(sess.Expires) {
		t.Errorf("Expires = %v, want %v", decoded.Expires, sess.Expires)
	}
}

func TestCSRFToken(t *testing.T) {
	key := []byte("secret-session-key-for-test-32b!")
	otherKey := []byte("other-secret-session-key-32bytes")
	sessVal := "payload.signature"
	otherSessVal := "different-payload.signature"

	tok1 := CSRFToken(sessVal, key)
	if tok1 == "" {
		t.Fatal("expected non-empty CSRF token")
	}

	tok2 := CSRFToken(sessVal, key)
	if tok1 != tok2 {
		t.Errorf("CSRFToken not deterministic: got %q and %q", tok1, tok2)
	}

	tokDiffSess := CSRFToken(otherSessVal, key)
	if tok1 == tokDiffSess {
		t.Error("expected different tokens for different session values")
	}

	tokDiffKey := CSRFToken(sessVal, otherKey)
	if tok1 == tokDiffKey {
		t.Error("expected different tokens for different keys")
	}

	// Verify domain separation: token must differ from a bare HMAC of the cookie value.
	bareMac := hmac.New(sha256.New, key)
	bareMac.Write([]byte(sessVal))
	bareToken := hex.EncodeToString(bareMac.Sum(nil))
	if tok1 == bareToken {
		t.Error("expected CSRF token to differ from bare HMAC of session value due to domain separation prefix")
	}

	if got := CSRFToken("", key); got != "" {
		t.Errorf("CSRFToken with empty session value = %q, want empty", got)
	}
	if got := CSRFToken(sessVal, nil); got != "" {
		t.Errorf("CSRFToken with nil key = %q, want empty", got)
	}
	if got := CSRFToken(sessVal, []byte{}); got != "" {
		t.Errorf("CSRFToken with empty key = %q, want empty", got)
	}
}

func TestShortKeyRejections(t *testing.T) {
	now := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)
	sess := Session{Login: "alice", Expires: now.Add(time.Hour)}
	shortKeys := [][]byte{nil, {}, []byte("too-short-key")}

	for _, k := range shortKeys {
		if _, err := sess.Encode(k); !errors.Is(err, ErrKeyTooShort) {
			t.Errorf("Encode(len=%d) expected ErrKeyTooShort, got %v", len(k), err)
		}
		if _, err := Decode(k, "any.value", now); !errors.Is(err, ErrKeyTooShort) {
			t.Errorf("Decode(len=%d) expected ErrKeyTooShort, got %v", len(k), err)
		}
		if _, err := NewMiddleware(k, nil, nil); !errors.Is(err, ErrKeyTooShort) {
			t.Errorf("NewMiddleware(len=%d) expected ErrKeyTooShort, got %v", len(k), err)
		}
	}
}

func TestDecodeRejections(t *testing.T) {
	key := []byte("correct-session-key-32-bytes-ok!")
	wrongKey := []byte("wrong-session-key-32-bytes-wrong")
	now := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)

	validToken, err := (Session{Login: "alice", Expires: now.Add(time.Hour)}).Encode(key)
	if err != nil {
		t.Fatalf("Encode failed: %v", err)
	}
	parts := strings.Split(validToken, ".")

	t.Run("wrong key", func(t *testing.T) {
		if _, err := Decode(wrongKey, validToken, now); !errors.Is(err, ErrInvalidSignature) {
			t.Fatalf("expected ErrInvalidSignature, got %v", err)
		}
	})

	t.Run("tampered payload", func(t *testing.T) {
		tampered := base64.RawURLEncoding.EncodeToString([]byte(`{"login":"hacker","expires":"2026-11-16T13:00:00Z"}`)) + "." + parts[1]
		if _, err := Decode(key, tampered, now); !errors.Is(err, ErrInvalidSignature) {
			t.Fatalf("expected ErrInvalidSignature, got %v", err)
		}
	})

	t.Run("tampered signature", func(t *testing.T) {
		tampered := parts[0] + "." + base64.RawURLEncoding.EncodeToString([]byte("invalid-signature-bytes-32-len!!"))
		if _, err := Decode(key, tampered, now); !errors.Is(err, ErrInvalidSignature) {
			t.Fatalf("expected ErrInvalidSignature, got %v", err)
		}
	})

	t.Run("signature over base64 string rejected", func(t *testing.T) {
		mac := hmac.New(sha256.New, key)
		mac.Write([]byte(parts[0]))
		sigOverB64 := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
		token := parts[0] + "." + sigOverB64
		if _, err := Decode(key, token, now); !errors.Is(err, ErrInvalidSignature) {
			t.Fatalf("expected ErrInvalidSignature for signature over base64 string, got %v", err)
		}
	})

	t.Run("expired session", func(t *testing.T) {
		expired, err := (Session{Login: "bob", Expires: now.Add(-time.Minute)}).Encode(key)
		if err != nil {
			t.Fatalf("Encode failed: %v", err)
		}
		if _, err := Decode(key, expired, now); !errors.Is(err, ErrExpiredSession) {
			t.Fatalf("expected ErrExpiredSession, got %v", err)
		}
	})

	t.Run("malformed tokens", func(t *testing.T) {
		for _, tc := range []string{
			"", "nodots", "a.b.c", "bad!b64.sig", parts[0] + ".bad!b64",
			base64.RawURLEncoding.EncodeToString([]byte("not json")) + "." + parts[1],
			base64.RawURLEncoding.EncodeToString([]byte(`{"login":"","expires":"2026-11-16T13:00:00Z"}`)) + "." + parts[1],
		} {
			if _, err := Decode(key, tc, now); err == nil {
				t.Errorf("Decode(%q) expected error, got nil", tc)
			}
		}
	})
}

func TestMiddleware(t *testing.T) {
	key := []byte("test-signing-key-32-bytes-length")
	now := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)
	handler, err := NewMiddleware(key, func() time.Time { return now }, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, ok := UserFromContext(r.Context()); ok {
			w.Header().Set("X-User", user)
		}
		w.WriteHeader(http.StatusOK)
	}))
	if err != nil {
		t.Fatalf("NewMiddleware failed: %v", err)
	}

	t.Run("valid session", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/dashboard", nil)
		cookie, err := (Session{Login: "octocat", Expires: now.Add(time.Hour)}).Encode(key)
		if err != nil {
			t.Fatalf("Encode failed: %v", err)
		}
		req.AddCookie(&http.Cookie{Name: CookieName, Value: cookie})
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Header().Get("X-User") != "octocat" {
			t.Fatalf("status = %d, user = %q", rec.Code, rec.Header().Get("X-User"))
		}
	})

	t.Run("browser GET redirect plain path", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/repos/test", nil)
		req.Header.Set("Accept", "text/html,application/xhtml+xml")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("code = %d, want 303", rec.Code)
		}
		wantLocation := "/login?" + url.Values{"next": {"/repos/test"}}.Encode()
		if loc := rec.Header().Get("Location"); loc != wantLocation {
			t.Fatalf("Location = %q, want %q", loc, wantLocation)
		}
	})

	t.Run("browser GET redirect path with query string", func(t *testing.T) {
		targetPath := "/runs/x?tab=events&y=1"
		req := httptest.NewRequest(http.MethodGet, targetPath, nil)
		req.Header.Set("Accept", "text/html,application/xhtml+xml")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("code = %d, want 303", rec.Code)
		}
		wantLocation := "/login?" + url.Values{"next": {targetPath}}.Encode()
		if loc := rec.Header().Get("Location"); loc != wantLocation {
			t.Fatalf("Location = %q, want %q", loc, wantLocation)
		}
	})

	t.Run("POST answers 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/repos/test", nil)
		req.Header.Set("Accept", "text/html")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("code = %d, want 401", rec.Code)
		}
	})

	t.Run("API GET answers 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/repos/test", nil)
		req.Header.Set("Accept", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("code = %d, want 401", rec.Code)
		}
	})

	t.Run("open paths pass through", func(t *testing.T) {
		for _, path := range []string{"/healthz", "/static/style.css", "/login", "/login/", "/auth/github/callback"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("Accept", "text/html")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("%s status = %d, want 200", path, rec.Code)
			}
		}
	})
}

func TestCookieHelpers(t *testing.T) {
	t.Run("SetSessionCookie sets Secure unconditionally", func(t *testing.T) {
		rec := httptest.NewRecorder()
		SetSessionCookie(rec, "token123")
		c := rec.Result().Cookies()[0]
		if c.Name != CookieName || c.Value != "token123" || !c.HttpOnly || c.SameSite != http.SameSiteLaxMode || c.Path != "/" || !c.Secure {
			t.Fatalf("unexpected cookie: %+v", c)
		}
	})

	t.Run("ClearSessionCookie sets Secure unconditionally", func(t *testing.T) {
		rec := httptest.NewRecorder()
		ClearSessionCookie(rec)
		c := rec.Result().Cookies()[0]
		if c.Name != CookieName || c.Value != "" || c.MaxAge >= 0 || !c.HttpOnly || c.SameSite != http.SameSiteLaxMode || !c.Secure {
			t.Fatalf("unexpected clear cookie: %+v", c)
		}
	})
}

func TestGitHubOAuth(t *testing.T) {
	mockGitHub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/login/oauth/access_token":
			if r.Method != http.MethodPost {
				http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
				return
			}
			code := r.FormValue("code")
			w.Header().Set("Content-Type", "application/json")
			switch code {
			case "valid-code":
				_ = json.NewEncoder(w).Encode(map[string]string{"access_token": "token-allowed"})
			case "unallowed-code":
				_ = json.NewEncoder(w).Encode(map[string]string{"access_token": "token-denied"})
			default:
				http.Error(w, "invalid code", http.StatusBadRequest)
			}
		case "/user":
			authHeader := r.Header.Get("Authorization")
			w.Header().Set("Content-Type", "application/json")
			switch authHeader {
			case "Bearer token-allowed":
				_ = json.NewEncoder(w).Encode(map[string]string{"login": "OctoCat"})
			case "Bearer token-denied":
				_ = json.NewEncoder(w).Encode(map[string]string{"login": "EvilHacker"})
			default:
				http.Error(w, "unauthorized", http.StatusUnauthorized)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockGitHub.Close()

	key := []byte("session-signing-key-32-bytes-long!")
	now := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)

	opts := GitHubOptions{
		ClientID:     "client-123",
		ClientSecret: "secret-abc",
		PublicURL:    "https://ao.example.com",
		AllowedUsers: []string{"octocat"},
		BaseURL:      mockGitHub.URL,
		APIURL:       mockGitHub.URL,
	}

	handler, err := NewGitHubHandler(opts, key, func() time.Time { return now }, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	if err != nil {
		t.Fatalf("NewGitHubHandler failed: %v", err)
	}

	t.Run("full sign-in sets session for allowed user", func(t *testing.T) {
		loginReq := httptest.NewRequest(http.MethodGet, "/login?next=/repos", nil)
		loginRec := httptest.NewRecorder()
		handler.ServeHTTP(loginRec, loginReq)

		if loginRec.Code != http.StatusFound {
			t.Fatalf("login code = %d, want %d", loginRec.Code, http.StatusFound)
		}
		if got := loginRec.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("login Cache-Control = %q, want no-store", got)
		}
		loc := loginRec.Header().Get("Location")
		u, err := url.Parse(loc)
		if err != nil {
			t.Fatalf("failed to parse redirect: %v", err)
		}
		state := u.Query().Get("state")
		if state == "" {
			t.Fatal("expected state parameter in redirect URL")
		}

		cookies := loginRec.Result().Cookies()
		var stateCookie, nextCookie *http.Cookie
		for _, c := range cookies {
			if c.Name == OAuthStateCookieName {
				stateCookie = c
			}
			if c.Name == OAuthNextCookieName {
				nextCookie = c
			}
		}
		if stateCookie == nil || stateCookie.Value != state {
			t.Fatalf("state cookie = %v, want %s", stateCookie, state)
		}
		if nextCookie == nil || nextCookie.Value != "/repos" {
			t.Fatalf("next cookie = %v, want /repos", nextCookie)
		}

		cbReq := httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=valid-code&state="+state, nil)
		cbReq.AddCookie(stateCookie)
		cbReq.AddCookie(nextCookie)
		cbRec := httptest.NewRecorder()
		handler.ServeHTTP(cbRec, cbReq)

		if cbRec.Code != http.StatusSeeOther {
			t.Fatalf("callback code = %d, want %d", cbRec.Code, http.StatusSeeOther)
		}
		if got := cbRec.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("callback Cache-Control = %q, want no-store", got)
		}
		if cbLoc := cbRec.Header().Get("Location"); cbLoc != "/repos" {
			t.Errorf("callback Location = %q, want /repos", cbLoc)
		}

		var sessionCookie *http.Cookie
		for _, c := range cbRec.Result().Cookies() {
			if c.Name == CookieName && c.Value != "" {
				sessionCookie = c
			}
		}
		if sessionCookie == nil {
			t.Fatal("expected session cookie to be set")
		}
		sess, err := Decode(key, sessionCookie.Value, now)
		if err != nil {
			t.Fatalf("failed to decode session: %v", err)
		}
		if sess.Login != "OctoCat" {
			t.Errorf("session login = %q, want OctoCat", sess.Login)
		}
	})

	t.Run("user who is not allowed gets 403 and no cookie", func(t *testing.T) {
		loginReq := httptest.NewRequest(http.MethodGet, "/login", nil)
		loginRec := httptest.NewRecorder()
		handler.ServeHTTP(loginRec, loginReq)

		u, _ := url.Parse(loginRec.Header().Get("Location"))
		state := u.Query().Get("state")
		var stateCookie *http.Cookie
		for _, c := range loginRec.Result().Cookies() {
			if c.Name == OAuthStateCookieName {
				stateCookie = c
			}
		}

		cbReq := httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=unallowed-code&state="+state, nil)
		cbReq.AddCookie(stateCookie)
		cbRec := httptest.NewRecorder()
		handler.ServeHTTP(cbRec, cbReq)

		if cbRec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", cbRec.Code)
		}
		if !strings.Contains(cbRec.Body.String(), "EvilHacker") {
			t.Errorf("body %q does not contain EvilHacker", cbRec.Body.String())
		}
		for _, c := range cbRec.Result().Cookies() {
			if c.Name == CookieName && c.Value != "" && c.MaxAge >= 0 {
				t.Fatalf("unexpected session cookie: %+v", c)
			}
		}
	})

	t.Run("wrong state is rejected", func(t *testing.T) {
		loginReq := httptest.NewRequest(http.MethodGet, "/login", nil)
		loginRec := httptest.NewRecorder()
		handler.ServeHTTP(loginRec, loginReq)

		var stateCookie *http.Cookie
		for _, c := range loginRec.Result().Cookies() {
			if c.Name == OAuthStateCookieName {
				stateCookie = c
			}
		}

		cbReq := httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=valid-code&state=wrong-state-value", nil)
		cbReq.AddCookie(stateCookie)
		cbRec := httptest.NewRecorder()
		handler.ServeHTTP(cbRec, cbReq)

		if cbRec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", cbRec.Code)
		}
	})

	t.Run("absolute next URL is ignored", func(t *testing.T) {
		loginReq := httptest.NewRequest(http.MethodGet, "/login?next=https://attacker.com/phish", nil)
		loginRec := httptest.NewRecorder()
		handler.ServeHTTP(loginRec, loginReq)

		u, _ := url.Parse(loginRec.Header().Get("Location"))
		state := u.Query().Get("state")
		var stateCookie, nextCookie *http.Cookie
		for _, c := range loginRec.Result().Cookies() {
			if c.Name == OAuthStateCookieName {
				stateCookie = c
			}
			if c.Name == OAuthNextCookieName {
				nextCookie = c
			}
		}
		if nextCookie != nil && nextCookie.Value != "/" {
			t.Errorf("next cookie = %q, want /", nextCookie.Value)
		}

		// Verify callback ignores any attempt to inject next via query parameter and relies solely on the cookie.
		cbReq := httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=valid-code&state="+state+"&next=/evil-query", nil)
		cbReq.AddCookie(stateCookie)
		if nextCookie != nil {
			cbReq.AddCookie(nextCookie)
		}
		cbRec := httptest.NewRecorder()
		handler.ServeHTTP(cbRec, cbReq)

		if cbRec.Code != http.StatusSeeOther {
			t.Fatalf("code = %d, want 303", cbRec.Code)
		}
		if loc := cbRec.Header().Get("Location"); loc != "/" {
			t.Errorf("Location = %q, want /", loc)
		}
	})

	t.Run("POST logout requires anti-forgery token", func(t *testing.T) {
		sess := Session{Login: "octocat", Expires: now.Add(time.Hour)}
		sessVal, err := sess.Encode(key)
		if err != nil {
			t.Fatalf("Encode failed: %v", err)
		}
		sessCookie := &http.Cookie{Name: CookieName, Value: sessVal}
		tok := CSRFToken(sessVal, key)

		// 1. Refused when no token is provided; leaves session cookie in place
		reqNoToken := httptest.NewRequest(http.MethodPost, "/logout", nil)
		reqNoToken.AddCookie(sessCookie)
		recNoToken := httptest.NewRecorder()
		handler.ServeHTTP(recNoToken, reqNoToken)

		if recNoToken.Code != http.StatusForbidden {
			t.Fatalf("logout without token code = %d, want 403", recNoToken.Code)
		}
		for _, c := range recNoToken.Result().Cookies() {
			if c.Name == CookieName {
				t.Fatalf("expected session cookie to be left in place, got cookie modification: %+v", c)
			}
		}

		// 2. Refused when wrong token is provided; leaves session cookie in place
		wrongBody := strings.NewReader(url.Values{"csrf": {"wrong-token"}}.Encode())
		reqWrongToken := httptest.NewRequest(http.MethodPost, "/logout", wrongBody)
		reqWrongToken.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		reqWrongToken.AddCookie(sessCookie)
		recWrongToken := httptest.NewRecorder()
		handler.ServeHTTP(recWrongToken, reqWrongToken)

		if recWrongToken.Code != http.StatusForbidden {
			t.Fatalf("logout with wrong token code = %d, want 403", recWrongToken.Code)
		}
		for _, c := range recWrongToken.Result().Cookies() {
			if c.Name == CookieName {
				t.Fatalf("expected session cookie to be left in place, got cookie modification: %+v", c)
			}
		}

		// 3. Refused without session cookie
		noCookieBody := strings.NewReader(url.Values{"csrf": {tok}}.Encode())
		reqNoCookie := httptest.NewRequest(http.MethodPost, "/logout", noCookieBody)
		reqNoCookie.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		recNoCookie := httptest.NewRecorder()
		handler.ServeHTTP(recNoCookie, reqNoCookie)

		if recNoCookie.Code != http.StatusForbidden {
			t.Fatalf("logout without session cookie code = %d, want 403", recNoCookie.Code)
		}

		// 4. Allowed when correct token is provided; signs the user out
		correctBody := strings.NewReader(url.Values{"csrf": {tok}}.Encode())
		reqCorrect := httptest.NewRequest(http.MethodPost, "/logout", correctBody)
		reqCorrect.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		reqCorrect.AddCookie(sessCookie)
		recCorrect := httptest.NewRecorder()
		handler.ServeHTTP(recCorrect, reqCorrect)

		if recCorrect.Code != http.StatusSeeOther {
			t.Fatalf("logout with correct token code = %d, want 303", recCorrect.Code)
		}
		if got := recCorrect.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("logout Cache-Control = %q, want no-store", got)
		}
		if loc := recCorrect.Header().Get("Location"); loc != "/login" {
			t.Errorf("Location = %q, want /login", loc)
		}
		var clearCookie *http.Cookie
		for _, c := range recCorrect.Result().Cookies() {
			if c.Name == CookieName {
				clearCookie = c
			}
		}
		if clearCookie == nil || clearCookie.Value != "" || clearCookie.MaxAge >= 0 {
			t.Fatalf("expected cleared session cookie, got %+v", clearCookie)
		}

		// 5. Allowed on /logout/ with trailing slash
		correctBodySlash := strings.NewReader(url.Values{"csrf": {tok}}.Encode())
		reqCorrectSlash := httptest.NewRequest(http.MethodPost, "/logout/", correctBodySlash)
		reqCorrectSlash.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		reqCorrectSlash.AddCookie(sessCookie)
		recCorrectSlash := httptest.NewRecorder()
		handler.ServeHTTP(recCorrectSlash, reqCorrectSlash)

		if recCorrectSlash.Code != http.StatusSeeOther {
			t.Fatalf("logout with trailing slash code = %d, want 303", recCorrectSlash.Code)
		}
	})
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

func TestParseForm(t *testing.T) {
	const tok = "tok123"
	newReq := func(body io.Reader) *http.Request {
		req := httptest.NewRequest(http.MethodPost, "/test?name=fromquery", body)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		return req
	}

	t.Run("parses tagged fields and trims whitespace", func(t *testing.T) {
		body := url.Values{CSRFFormField: {tok}, "name": {"  alpha  "}, "toolset": {"expert"}}.Encode()
		var form struct {
			Name    string `form:"name"`
			Toolset string `form:"toolset"`
			Ignored string `form:"-"`
		}
		if err := ParseForm(httptest.NewRecorder(), newReq(strings.NewReader(body)), &form, tok, DefaultMaxFormBodyBytes); err != nil {
			t.Fatalf("ParseForm: %v", err)
		}
		if form.Name != "alpha" || form.Toolset != "expert" {
			t.Errorf("form = %+v, want alpha / expert", form)
		}
	})

	t.Run("empty struct", func(t *testing.T) {
		var form struct{}
		if err := ParseForm(httptest.NewRecorder(), newReq(strings.NewReader(CSRFFormField+"="+tok)), &form, tok, DefaultMaxFormBodyBytes); err != nil {
			t.Fatalf("ParseForm: %v", err)
		}
	})

	t.Run("empty expected token rejects without reading body", func(t *testing.T) {
		var n atomic.Int64
		var form struct {
			Name string `form:"name"`
		}
		req := newReq(&countingReadCloser{io.NopCloser(strings.NewReader("csrf=" + tok + "&name=alpha")), &n})
		if err := ParseForm(httptest.NewRecorder(), req, &form, "", DefaultMaxFormBodyBytes); !errors.Is(err, ErrBadCSRFToken) || n.Load() != 0 {
			t.Fatalf("err=%v bytesRead=%d, want ErrBadCSRFToken and 0", err, n.Load())
		}
	})

	t.Run("over-limit body returns ErrFormTooLarge wrapping MaxBytesError", func(t *testing.T) {
		var form struct {
			Name string `form:"name"`
		}
		err := ParseForm(httptest.NewRecorder(), newReq(strings.NewReader("csrf="+tok+"&name="+strings.Repeat("a", 64))), &form, tok, 32)
		var maxBytesErr *http.MaxBytesError
		if !errors.Is(err, ErrFormTooLarge) || !errors.As(err, &maxBytesErr) || maxBytesErr.Limit != 32 {
			t.Fatalf("err = %v, want ErrFormTooLarge wrapping MaxBytesError(32)", err)
		}
	})

	for _, tc := range []struct {
		name    string
		body    string
		wantErr error
	}{
		{"duplicate csrf", "csrf=" + tok + "&csrf=" + tok + "&name=alpha", ErrBadCSRFToken},
		{"duplicate field", "csrf=" + tok + "&name=a&name=b", ErrMalformedForm},
		{"unknown field", "csrf=" + tok + "&name=a&extra=bad", ErrMalformedForm},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var form struct {
				Name string `form:"name"`
			}
			if err := ParseForm(httptest.NewRecorder(), newReq(strings.NewReader(tc.body)), &form, tok, DefaultMaxFormBodyBytes); !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestGitHubOAuth_LogoutHardening(t *testing.T) {
	key := []byte("session-signing-key-32-bytes-long!")
	now := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)
	handler, err := NewGitHubHandler(GitHubOptions{
		ClientID: "client-123", ClientSecret: "secret-abc", PublicURL: "https://ao.example.com",
		AllowedUsers: []string{"octocat"}, BaseURL: "https://github.com", APIURL: "https://api.github.com",
	}, key, func() time.Time { return now }, http.NotFoundHandler())
	if err != nil {
		t.Fatalf("NewGitHubHandler: %v", err)
	}
	sessVal, err := (Session{Login: "octocat", Expires: now.Add(time.Hour)}).Encode(key)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	tok := CSRFToken(sessVal, key)
	prefix := "csrf=" + tok
	want413 := http.StatusText(http.StatusRequestEntityTooLarge)
	const formCT = "application/x-www-form-urlencoded"

	captureLogs := func(t *testing.T) (func() string, context.Context) {
		var mu sync.Mutex
		var buf strings.Builder
		logger := funcr.New(func(p, a string) { mu.Lock(); defer mu.Unlock(); buf.WriteString(p + " " + a + "\n") }, funcr.Options{Verbosity: 4})
		return func() string { mu.Lock(); defer mu.Unlock(); return buf.String() }, scoped.WithLog(t.Context(), logger)
	}
	post := func(ctx context.Context, target, ct string, body io.Reader, cookieVal string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, target, body).WithContext(ctx)
		req.Header.Set("Content-Type", ct)
		req.AddCookie(&http.Cookie{Name: CookieName, Value: cookieVal})
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	assertCookieUntouched := func(t *testing.T, cookies []*http.Cookie) {
		t.Helper()
		for _, c := range cookies {
			if c.Name == CookieName {
				t.Fatalf("expected session cookie untouched, got %+v", c)
			}
		}
	}
	assertCookieCleared := func(t *testing.T, cookies []*http.Cookie) {
		t.Helper()
		for _, c := range cookies {
			if c.Name == CookieName && c.Value == "" && c.MaxAge < 0 {
				return
			}
		}
		t.Fatalf("expected cleared session cookie, got %+v", cookies)
	}

	t.Run("forged session cookie rejected without reading body", func(t *testing.T) {
		for _, badVal := range []string{"forged.signature", "malformed"} {
			var n atomic.Int64
			rec := post(t.Context(), "/logout", formCT, &countingReadCloser{io.NopCloser(strings.NewReader("csrf=" + tok)), &n}, badVal)
			if rec.Code != http.StatusForbidden || n.Load() != 0 {
				t.Fatalf("cookie=%q status=%d bytesRead=%d, want 403 and 0", badVal, rec.Code, n.Load())
			}
			assertCookieUntouched(t, rec.Result().Cookies())
		}
	})

	t.Run("expired signed session can still sign out", func(t *testing.T) {
		expiredVal, err := (Session{Login: "octocat", Expires: now.Add(-time.Minute)}).Encode(key)
		if err != nil {
			t.Fatalf("Encode expired: %v", err)
		}
		rec := post(t.Context(), "/logout", formCT, strings.NewReader("csrf="+CSRFToken(expiredVal, key)), expiredVal)
		if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/login" {
			t.Fatalf("status=%d location=%q, want 303 /login", rec.Code, rec.Header().Get("Location"))
		}
		assertCookieCleared(t, rec.Result().Cookies())
	})

	t.Run("exact limit succeeds", func(t *testing.T) {
		rec := post(t.Context(), "/logout", formCT, strings.NewReader(prefix+strings.Repeat("&", maxLogoutBodyBytes-len(prefix))), sessVal)
		if rec.Code != http.StatusSeeOther {
			t.Fatalf("status=%d, want 303", rec.Code)
		}
		assertCookieCleared(t, rec.Result().Cookies())
	})

	t.Run("one byte over limit returns 413 and logs diagnostics", func(t *testing.T) {
		readLogs, ctx := captureLogs(t)
		var n atomic.Int64
		body := &countingReadCloser{io.NopCloser(strings.NewReader(prefix + strings.Repeat("&", maxLogoutBodyBytes-len(prefix)+1))), &n}
		rec := post(ctx, "/logout", formCT, body, sessVal)
		if rec.Code != http.StatusRequestEntityTooLarge || strings.TrimSpace(rec.Body.String()) != want413 || n.Load() > maxLogoutBodyBytes+1 {
			t.Fatalf("status=%d body=%q bytesRead=%d, want 413 %q <=%d", rec.Code, rec.Body.String(), n.Load(), want413, maxLogoutBodyBytes+1)
		}
		assertCookieUntouched(t, rec.Result().Cookies())
		if logged := readLogs(); !strings.Contains(logged, "rejected oversized form request") || !strings.Contains(logged, "limit") {
			t.Fatalf("logs missing oversized form diagnostic:\n%s", logged)
		}
	})

	t.Run("chunked streaming body stops reading at limit", func(t *testing.T) {
		readLogs, logCtx := captureLogs(t)
		logger := scoped.Log(logCtx)
		var serverRead, contentLen atomic.Int64
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			contentLen.Store(r.ContentLength)
			r.Body = &countingReadCloser{r.Body, &serverRead}
			handler.ServeHTTP(w, r.WithContext(scoped.WithLog(r.Context(), logger)))
		}))
		defer ts.Close()

		stream := strings.NewReader(prefix + strings.Repeat("&", maxLogoutBodyBytes+64*1024))
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+"/logout", struct{ io.Reader }{stream})
		if err != nil {
			t.Fatalf("NewRequestWithContext: %v", err)
		}
		req.Header.Set("Content-Type", formCT)
		req.AddCookie(&http.Cookie{Name: CookieName, Value: sessVal})
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		respBody, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("ReadAll: %v", err)
		}
		if contentLen.Load() != -1 || resp.StatusCode != http.StatusRequestEntityTooLarge || strings.TrimSpace(string(respBody)) != want413 || serverRead.Load() > maxLogoutBodyBytes+1 {
			t.Fatalf("contentLen=%d status=%d body=%q serverRead=%d", contentLen.Load(), resp.StatusCode, string(respBody), serverRead.Load())
		}
		assertCookieUntouched(t, resp.Cookies())
		if logged := readLogs(); !strings.Contains(logged, "rejected oversized form request") || !strings.Contains(logged, "http: request body too large") {
			t.Fatalf("logs missing oversized form diagnostic:\n%s", logged)
		}
	})

	t.Run("malformed form body returns 400 without leaking parse error", func(t *testing.T) {
		readLogs, ctx := captureLogs(t)
		rec := post(ctx, "/logout", formCT, strings.NewReader("csrf=%ZZ"), sessVal)
		if rec.Code != http.StatusBadRequest || strings.TrimSpace(rec.Body.String()) != "invalid form data" || strings.Contains(rec.Body.String(), "%ZZ") {
			t.Fatalf("got %d %q, want 400 %q", rec.Code, rec.Body.String(), "invalid form data")
		}
		assertCookieUntouched(t, rec.Result().Cookies())
		if logged := readLogs(); !strings.Contains(logged, "rejected malformed form request") || !strings.Contains(logged, "%ZZ") {
			t.Fatalf("logs missing malformed form diagnostic:\n%s", logged)
		}
	})

	t.Run("unknown and duplicate form fields rejected", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			body       string
			wantStatus int
		}{
			{"unknown field", "csrf=" + tok + "&extra=bad", http.StatusBadRequest},
			{"duplicate csrf", "csrf=" + tok + "&csrf=" + tok, http.StatusForbidden},
		} {
			rec := post(t.Context(), "/logout", formCT, strings.NewReader(tc.body), sessVal)
			if rec.Code != tc.wantStatus {
				t.Fatalf("%s: status=%d, want %d", tc.name, rec.Code, tc.wantStatus)
			}
			assertCookieUntouched(t, rec.Result().Cookies())
		}
	})

	t.Run("multipart form body rejected without reading body", func(t *testing.T) {
		var n atomic.Int64
		mp := "--b\r\nContent-Disposition: form-data; name=\"csrf\"\r\n\r\n" + tok +
			"\r\n--b\r\nContent-Disposition: form-data; name=\"blob\"\r\n\r\n" + strings.Repeat("x", 2*maxLogoutBodyBytes) + "\r\n--b--\r\n"
		rec := post(t.Context(), "/logout", "multipart/form-data; boundary=b", &countingReadCloser{io.NopCloser(strings.NewReader(mp)), &n}, sessVal)
		if rec.Code != http.StatusForbidden || n.Load() != 0 {
			t.Fatalf("status=%d bytesRead=%d, want 403 and 0", rec.Code, n.Load())
		}
		assertCookieUntouched(t, rec.Result().Cookies())
	})

	t.Run("query string csrf ignored", func(t *testing.T) {
		rec := post(t.Context(), "/logout?csrf="+tok, formCT, strings.NewReader(""), sessVal)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status=%d, want 403", rec.Code)
		}
		assertCookieUntouched(t, rec.Result().Cookies())
	})
}

func TestGitHubOAuthCallbackReliability(t *testing.T) {
	const (
		clientSecret = "super-secret-client-credential"
		accessToken  = "super-secret-access-token"
	)
	pad := func(s string, n int) string { return s + strings.Repeat(" ", n-len(s)) }
	tokenOK := `{"access_token":"` + accessToken + `"}`
	userOK := `{"login":"OctoCat"}`

	cases := []struct {
		name              string
		tokCode, usrCode  int
		tokBody, usrBody  string
		wantCode          int
		wantLog           string
		wantSessionCookie bool
	}{
		{"token at limit", http.StatusOK, http.StatusOK, pad(tokenOK, maxOAuthResponseBytes), userOK, http.StatusSeeOther, "", true},
		{"token over limit", http.StatusOK, 0, pad(tokenOK, maxOAuthResponseBytes+1), "", http.StatusBadGateway, errOAuthResponseTooLarge.Error(), false},
		{"user at limit", http.StatusOK, http.StatusOK, tokenOK, pad(userOK, maxOAuthResponseBytes), http.StatusSeeOther, "", true},
		{"user over limit", http.StatusOK, http.StatusOK, tokenOK, pad(userOK, maxOAuthResponseBytes+1), http.StatusBadGateway, errOAuthResponseTooLarge.Error(), false},
		{"token 500", http.StatusInternalServerError, 0, "err", "", http.StatusBadGateway, "500", false},
		{"token oauth error", http.StatusOK, 0, `{"error":"bad_verification_code"}`, "", http.StatusBadGateway, "bad_verification_code", false},
		{"user 503", http.StatusOK, http.StatusServiceUnavailable, tokenOK, "err", http.StatusBadGateway, "503", false},
		{"user empty login", http.StatusOK, http.StatusOK, tokenOK, `{"login":""}`, http.StatusBadGateway, "empty login", false},
	}

	key := []byte("session-signing-key-32-bytes-long!")
	now := time.Date(2026, 11, 16, 12, 0, 0, 0, time.UTC)
	newHandler := func(t *testing.T, baseURL string) http.Handler {
		t.Helper()
		h, err := NewGitHubHandler(GitHubOptions{
			ClientID: "client-123", ClientSecret: clientSecret, PublicURL: "https://ao.example.com",
			AllowedUsers: []string{"octocat"}, BaseURL: baseURL, APIURL: baseURL,
		}, key, func() time.Time { return now }, http.NotFoundHandler())
		if err != nil {
			t.Fatalf("NewGitHubHandler: %v", err)
		}
		return h
	}
	captureLogs := func(t *testing.T) (func() string, context.Context) {
		var mu sync.Mutex
		var buf strings.Builder
		logger := funcr.New(func(prefix, args string) {
			mu.Lock()
			defer mu.Unlock()
			buf.WriteString(prefix + " " + args + "\n")
		}, funcr.Options{Verbosity: 4})
		return func() string {
			mu.Lock()
			defer mu.Unlock()
			return buf.String()
		}, scoped.WithLog(t.Context(), logger)
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/login/oauth/access_token":
					w.WriteHeader(tc.tokCode)
					_, _ = w.Write([]byte(tc.tokBody))
				case "/user":
					w.WriteHeader(tc.usrCode)
					_, _ = w.Write([]byte(tc.usrBody))
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			readLogs, ctx := captureLogs(t)
			req := httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=auth-code&state=s1", nil).WithContext(ctx)
			req.AddCookie(&http.Cookie{Name: OAuthStateCookieName, Value: "s1"})
			rec := httptest.NewRecorder()
			newHandler(t, srv.URL).ServeHTTP(rec, req)

			if rec.Code != tc.wantCode {
				t.Fatalf("status = %d, want %d (body=%q)", rec.Code, tc.wantCode, rec.Body.String())
			}
			var gotCookie bool
			for _, c := range rec.Result().Cookies() {
				if c.Name == CookieName && c.Value != "" {
					gotCookie = true
				}
			}
			if gotCookie != tc.wantSessionCookie {
				t.Errorf("session cookie = %v, want %v", gotCookie, tc.wantSessionCookie)
			}
			logged := readLogs()
			if tc.wantLog != "" && !strings.Contains(logged, tc.wantLog) {
				t.Errorf("logs missing %q:\n%s", tc.wantLog, logged)
			}
			for _, secret := range []string{clientSecret, accessToken} {
				if strings.Contains(logged, secret) {
					t.Errorf("logs leaked secret %q:\n%s", secret, logged)
				}
			}
		})
	}

	t.Run("cancelled request aborts stalled token exchange", func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			close(started)
			select {
			case <-r.Context().Done():
			case <-release:
			}
		}))
		defer srv.Close()
		defer close(release)

		readLogs, baseCtx := captureLogs(t)
		ctx, cancel := context.WithCancel(baseCtx)
		defer cancel()
		req := httptest.NewRequest(http.MethodGet, "/auth/github/callback?code=auth-code&state=s1", nil).WithContext(ctx)
		req.AddCookie(&http.Cookie{Name: OAuthStateCookieName, Value: "s1"})
		rec := httptest.NewRecorder()

		done := make(chan struct{})
		go func() {
			defer close(done)
			newHandler(t, srv.URL).ServeHTTP(rec, req)
		}()
		<-started
		cancel()
		<-done

		if rec.Code != http.StatusBadGateway {
			t.Fatalf("status = %d, want 502", rec.Code)
		}
		logged := readLogs()
		if !strings.Contains(logged, context.Canceled.Error()) {
			t.Errorf("logs missing cancellation diagnostic:\n%s", logged)
		}
		if strings.Contains(logged, clientSecret) {
			t.Errorf("logs leaked client secret:\n%s", logged)
		}
	})
}

func TestGitHubOAuth_RedirectBlocked(t *testing.T) {
	var redirectHits atomic.Int32
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirectHits.Add(1)
		_, _ = w.Write([]byte(`{"access_token":"leaked","login":"octocat"}`))
	}))
	defer redirectTarget.Close()

	mockGitHub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/login/oauth/access_token" && r.FormValue("code") == "redirect-token":
			http.Redirect(w, r, redirectTarget.URL+"/steal", http.StatusTemporaryRedirect)
		case r.URL.Path == "/login/oauth/access_token":
			_, _ = w.Write([]byte(`{"access_token":"` + r.FormValue("code") + `"}`))
		case r.URL.Path == "/user" && r.Header.Get("Authorization") == "Bearer redirect-user":
			http.Redirect(w, r, redirectTarget.URL+"/steal-user", http.StatusFound)
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockGitHub.Close()

	handler, err := NewGitHubHandler(GitHubOptions{
		ClientID: "client-123", ClientSecret: "secret-abc", PublicURL: "https://ao.example.com",
		AllowedUsers: []string{"octocat"}, BaseURL: mockGitHub.URL, APIURL: mockGitHub.URL,
	}, []byte("session-signing-key-32-bytes-long!"), time.Now, nil)
	if err != nil {
		t.Fatalf("NewGitHubHandler failed: %v", err)
	}

	for _, code := range []string{"redirect-token", "redirect-user"} {
		t.Run(code, func(t *testing.T) {
			redirectHits.Store(0)
			req := httptest.NewRequest(http.MethodGet, "/auth/github/callback?code="+code+"&state=s", nil)
			req.AddCookie(&http.Cookie{Name: OAuthStateCookieName, Value: "s"})
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != http.StatusBadGateway {
				t.Fatalf("status = %d, want 502 (body=%q)", rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}
			if hits := redirectHits.Load(); hits != 0 {
				t.Fatalf("redirect target received %d requests, want 0", hits)
			}
			for _, c := range rec.Result().Cookies() {
				if c.Name == CookieName && c.Value != "" && c.MaxAge >= 0 {
					t.Fatalf("unexpected session cookie set: %+v", c)
				}
			}
		})
	}
}

func TestGitHubOptionsValidation(t *testing.T) {
	valid := GitHubOptions{
		ClientID:     "id",
		ClientSecret: "secret",
		PublicURL:    "https://example.com",
		AllowedUsers: []string{"octocat"},
		BaseURL:      "https://github.com",
		APIURL:       "https://api.github.com",
	}

	t.Run("valid options", func(t *testing.T) {
		if err := valid.Validate(); err != nil {
			t.Errorf("expected valid, got: %v", err)
		}
	})

	t.Run("missing client ID", func(t *testing.T) {
		o := valid
		o.ClientID = ""
		if err := o.Validate(); err == nil {
			t.Error("expected error for missing client ID")
		}
	})

	t.Run("missing client secret", func(t *testing.T) {
		o := valid
		o.ClientSecret = ""
		if err := o.Validate(); err == nil {
			t.Error("expected error for missing client secret")
		}
	})

	t.Run("missing allowed users", func(t *testing.T) {
		o := valid
		o.AllowedUsers = nil
		err := o.Validate()
		if err == nil {
			t.Fatal("expected error for missing allowed users")
		}
		if !strings.Contains(err.Error(), "--github-allowed-user") {
			t.Errorf("expected error to mention --github-allowed-user, got %v", err)
		}
	})

	t.Run("public URL validation", func(t *testing.T) {
		validURLs := []string{
			"https://ao.example.com",
			"https://ao.example.com:8443",
			"http://localhost",
			"http://localhost:8080",
			"http://127.0.0.1",
			"http://127.0.0.1:8080",
			"http://[::1]",
			"http://[::1]:8080",
		}
		for _, u := range validURLs {
			o := valid
			o.PublicURL = u
			if err := o.Validate(); err != nil {
				t.Errorf("expected %q to be valid, got: %v", u, err)
			}
		}

		invalidURLs := []string{
			"",
			"ftp://foo",
			"invalid",
			"http://",
			"http://ao.example.com",
			"http://example.com:8080",
		}
		for _, u := range invalidURLs {
			o := valid
			o.PublicURL = u
			if err := o.Validate(); err == nil {
				t.Errorf("expected error for public URL %q", u)
			}
		}
	})
}
