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

// Package auth implements cookie-based session management, cross-site request
// forgery protection, and GitHub OAuth authentication for the web UI.
//
// Sessions carry an HMAC-SHA256 signature so the server verifies cookies
// without storing server-side session state. Call [NewMiddleware] to require a
// valid session on HTTP routes, or call [NewGitHubHandler] to serve the GitHub
// OAuth login, callback, and logout endpoints alongside that middleware.
package auth

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/gke-labs/auto-optimizer/pkg/scoped"
)

// CookieName names the HTTP cookie that stores the encoded [Session] token.
const CookieName = "session_id"

// MinKeyLength is the minimum byte length for a session signing key.
// Keys shorter than 32 bytes weaken HMAC-SHA256 authentication and fail
// validation with [ErrKeyTooShort].
const MinKeyLength = 32

var (
	// ErrKeyTooShort indicates that a session signing key is shorter than
	// [MinKeyLength] bytes.
	ErrKeyTooShort = errors.New("session key must be at least 32 bytes")

	// ErrInvalidSignature indicates that a session token's HMAC-SHA256
	// signature does not match its payload.
	ErrInvalidSignature = errors.New("invalid signature")

	// ErrMalformedSession indicates that [Decode] cannot parse a session
	// token, its JSON payload, or its required login field.
	ErrMalformedSession = errors.New("malformed session")

	// ErrExpiredSession indicates that a session has reached or passed its
	// expiration timestamp.
	ErrExpiredSession = errors.New("session expired")
)

type userContextKey struct{}

// Session holds the authenticated user identity and expiration time stored in a
// signed session cookie.
type Session struct {
	// Login is the authenticated user's login name.
	Login string `json:"login"`

	// Expires is the timestamp at which the session becomes invalid.
	Expires time.Time `json:"expires"`
}

// Encode serializes s as a base64url JSON payload followed by a period and a
// base64url HMAC-SHA256 signature.
// It returns [ErrKeyTooShort] when key is shorter than [MinKeyLength] bytes.
func (s Session) Encode(key []byte) (string, error) {
	if len(key) < MinKeyLength {
		return "", ErrKeyTooShort
	}
	payload, err := json.Marshal(s)
	if err != nil {
		return "", fmt.Errorf("marshaling session: %w", err)
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(payload)
	sig := mac.Sum(nil)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// Decode parses value and verifies its HMAC-SHA256 signature and expiration
// against key and now.
// It returns [ErrKeyTooShort] for short keys, [ErrMalformedSession] for
// unparseable tokens or empty logins, [ErrInvalidSignature] when verification
// fails, and [ErrExpiredSession] when now is at or after the expiration time.
func Decode(key []byte, value string, now time.Time) (Session, error) {
	if len(key) < MinKeyLength {
		return Session{}, ErrKeyTooShort
	}
	parts := strings.Split(value, ".")
	if len(parts) != 2 {
		return Session{}, ErrMalformedSession
	}

	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Session{}, fmt.Errorf("%w: invalid payload: %v", ErrMalformedSession, err)
	}

	sig, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Session{}, fmt.Errorf("%w: invalid signature: %v", ErrMalformedSession, err)
	}

	mac := hmac.New(sha256.New, key)
	mac.Write(payload)
	expected := mac.Sum(nil)

	if !hmac.Equal(sig, expected) {
		return Session{}, ErrInvalidSignature
	}

	var sess Session
	if err := json.Unmarshal(payload, &sess); err != nil {
		return Session{}, fmt.Errorf("%w: invalid JSON: %v", ErrMalformedSession, err)
	}

	if sess.Login == "" {
		return Session{}, fmt.Errorf("%w: missing login", ErrMalformedSession)
	}

	if !now.Before(sess.Expires) {
		return Session{}, ErrExpiredSession
	}

	return sess, nil
}

// CSRFToken derives a hex-encoded anti-forgery token from sessionValue and key.
// It returns an empty string when sessionValue or key is empty.
//
// CSRFToken computes an HMAC-SHA256 over a domain-separation prefix and
// sessionValue using key. This OWASP signed double-submit pattern lets the
// server verify form submissions without storing per-session token state.
// Cross-site pages cannot read the [CookieName] cookie or learn key, so they
// cannot forge a valid token.
// Because HMAC is one-way and incorporates sessionValue, a token neither
// reveals key nor transfers to another session.
func CSRFToken(sessionValue string, key []byte) string {
	if sessionValue == "" || len(key) == 0 {
		return ""
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("csrf\x00"))
	mac.Write([]byte(sessionValue))
	return hex.EncodeToString(mac.Sum(nil))
}

// UserFromContext extracts the authenticated user's login name stored in ctx by
// [WithUser].
// It reports false when ctx is nil or holds no non-empty login.
func UserFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	u, ok := ctx.Value(userContextKey{}).(string)
	return u, ok && u != ""
}

// WithUser returns a copy of parent that carries login for retrieval by
// [UserFromContext].
func WithUser(parent context.Context, login string) context.Context {
	return context.WithValue(parent, userContextKey{}, login)
}

// NewMiddleware wraps next in an [http.Handler] that requires a valid
// [CookieName] session cookie signed with key.
// It returns [ErrKeyTooShort] when key is shorter than [MinKeyLength] bytes.
// When now is nil, the handler reads the clock from [time.Now].
// When next is nil, the handler delegates to [http.NotFoundHandler].
//
// For authenticated requests, the handler stores the session login in the
// request context via [WithUser] before invoking next. For unauthenticated
// requests, the handler passes /healthz, /static/, /login, and /auth/ paths
// straight through to next. It redirects other HTML GET requests to /login with
// a next query parameter and rejects all remaining requests with HTTP 401
// Unauthorized.
func NewMiddleware(key []byte, now func() time.Time, next http.Handler) (http.Handler, error) {
	if len(key) < MinKeyLength {
		return nil, ErrKeyTooShort
	}
	if now == nil {
		now = time.Now
	}
	if next == nil {
		next = http.NotFoundHandler()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if cookie, err := r.Cookie(CookieName); err == nil && cookie.Value != "" {
			if sess, err := Decode(key, cookie.Value, now()); err == nil && sess.Login != "" {
				r = r.WithContext(WithUser(r.Context(), sess.Login))
				next.ServeHTTP(w, r)
				return
			}
		}

		if isOpenPath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		if r.Method == http.MethodGet && acceptsHTML(r) {
			path := r.URL.RequestURI()
			if path == "" || !strings.HasPrefix(path, "/") {
				path = "/" + strings.TrimPrefix(path, "/")
			}
			redirectURL := "/login?" + url.Values{"next": {path}}.Encode()
			http.Redirect(w, r, redirectURL, http.StatusSeeOther)
			return
		}

		http.Error(w, "Unauthorized", http.StatusUnauthorized)
	}), nil
}

func isOpenPath(path string) bool {
	if path == "/healthz" || path == "/login" || path == "/login/" {
		return true
	}
	if path == "/static" || strings.HasPrefix(path, "/static/") {
		return true
	}
	if path == "/auth" || strings.HasPrefix(path, "/auth/") {
		return true
	}
	return false
}

func acceptsHTML(r *http.Request) bool {
	for _, v := range r.Header.Values("Accept") {
		if strings.Contains(v, "text/html") {
			return true
		}
	}
	return false
}

// SetSessionCookie writes the [CookieName] cookie with value to w.
// It unconditionally sets Path=/, HttpOnly, SameSite=Lax, and Secure to protect
// the session token from script access and cross-site transmission.
func SetSessionCookie(w http.ResponseWriter, value string) {
	http.SetCookie(w, &http.Cookie{
		Name:     CookieName,
		Value:    value,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   true,
	})
}

// ClearSessionCookie expires the [CookieName] cookie on w so the browser
// deletes it.
// It sets the same Path=/, HttpOnly, SameSite=Lax, and Secure attributes as
// [SetSessionCookie] so browsers match and remove the existing cookie.
func ClearSessionCookie(w http.ResponseWriter) {
	http.SetCookie(w, &http.Cookie{
		Name:     CookieName,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		Expires:  time.Unix(0, 0),
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   true,
	})
}

// SessionDuration is the validity lifetime of an authenticated web session
// issued by [NewGitHubHandler].
const SessionDuration = 24 * time.Hour

const (
	maxOAuthResponseBytes = 1 << 20
	maxLogoutBodyBytes    = 4 << 10
)

var errOAuthResponseTooLarge = errors.New("OAuth response body exceeded size limit")

// These constants name the short-lived cookies that track a GitHub OAuth login.
const (
	// OAuthStateCookieName names the cookie that stores the random OAuth state
	// token to prevent login cross-site request forgery.
	OAuthStateCookieName = "ao_oauth_state"

	// OAuthNextCookieName names the cookie that preserves the post-login
	// destination path across the GitHub OAuth redirect.
	OAuthNextCookieName = "ao_oauth_next"
)

// GitHubOptions configures GitHub OAuth authentication for the web UI.
type GitHubOptions struct {
	// ClientID is the GitHub OAuth application client ID.
	ClientID string

	// ClientSecret is the GitHub OAuth application client secret.
	// Callers populate it from the AO_GITHUB_CLIENT_SECRET environment
	// variable rather than a CLI flag to avoid exposing secrets in process
	// arguments.
	ClientSecret string

	// PublicURL is the external base URL of the web UI for constructing the
	// OAuth callback URI.
	// Non-local hosts require the https scheme, while localhost, 127.0.0.1,
	// and ::1 also allow http.
	PublicURL string

	// AllowedUsers lists GitHub usernames that may sign in to the web UI.
	// Matching is case-insensitive.
	AllowedUsers []string

	// BaseURL is the GitHub web base URL that hosts the OAuth authorize and
	// access-token endpoints.
	// It defaults to https://github.com.
	BaseURL string

	// APIURL is the GitHub REST API base URL that serves the authenticated
	// user endpoint.
	// It defaults to https://api.github.com.
	APIURL string
}

// InitDefaults populates empty fields on o from AO_GITHUB_* environment
// variables and falls back to GitHub public URLs for BaseURL and APIURL.
// It leaves already-populated fields unchanged and is a no-op when o is nil.
func (o *GitHubOptions) InitDefaults() {
	if o == nil {
		return
	}
	if o.BaseURL == "" {
		if env := os.Getenv("AO_GITHUB_BASE_URL"); env != "" {
			o.BaseURL = env
		} else {
			o.BaseURL = "https://github.com"
		}
	}
	if o.APIURL == "" {
		if env := os.Getenv("AO_GITHUB_API_URL"); env != "" {
			o.APIURL = env
		} else {
			o.APIURL = "https://api.github.com"
		}
	}
	if o.ClientID == "" {
		o.ClientID = os.Getenv("AO_GITHUB_CLIENT_ID")
	}
	if o.ClientSecret == "" {
		o.ClientSecret = os.Getenv("AO_GITHUB_CLIENT_SECRET")
	}
	if len(o.AllowedUsers) == 0 {
		if env := os.Getenv("AO_GITHUB_ALLOWED_USERS"); env != "" {
			for _, u := range strings.Split(env, ",") {
				if u = strings.TrimSpace(u); u != "" {
					o.AllowedUsers = append(o.AllowedUsers, u)
				}
			}
		}
	}
}

// AddFlags calls [GitHubOptions.InitDefaults] and registers GitHub OAuth
// configuration flags on fs.
// It omits ClientSecret so secrets stay out of command-line arguments.
func (o *GitHubOptions) AddFlags(fs *pflag.FlagSet) {
	o.InitDefaults()
	fs.StringVar(&o.ClientID, "github-client-id", o.ClientID, "GitHub OAuth client ID")
	fs.StringSliceVar(&o.AllowedUsers, "github-allowed-user", o.AllowedUsers, "GitHub user login allowed to access the web UI (repeatable, comma-separated)")
	fs.StringVar(&o.BaseURL, "github-base-url", o.BaseURL, "GitHub base URL for OAuth")
	fs.StringVar(&o.APIURL, "github-api-url", o.APIURL, "GitHub API base URL")
}

// Validate verifies that o has a client ID, client secret, at least one allowed
// user, and valid public, base, and API URLs.
// It requires https for PublicURL unless the host is localhost, 127.0.0.1, or
// ::1.
func (o *GitHubOptions) Validate() error {
	if o == nil {
		return errors.New("github options are required")
	}
	if o.ClientID == "" {
		return errors.New("github client ID is required")
	}
	if o.ClientSecret == "" {
		return errors.New("github client secret is required (AO_GITHUB_CLIENT_SECRET)")
	}
	if len(o.AllowedUsers) == 0 {
		return errors.New("at least one allowed user is required (--github-allowed-user)")
	}
	if o.PublicURL == "" {
		return errors.New("public URL is required")
	}
	u, err := url.Parse(o.PublicURL)
	if err != nil || u.Host == "" {
		return fmt.Errorf("invalid public URL %q", o.PublicURL)
	}
	host := u.Hostname()
	isLocal := host == "localhost" || host == "127.0.0.1" || host == "::1"
	if u.Scheme == "http" {
		if !isLocal {
			return fmt.Errorf("invalid public URL %q: scheme must be https (http is only permitted for localhost/127.0.0.1/[::1])", o.PublicURL)
		}
	} else if u.Scheme != "https" {
		return fmt.Errorf("invalid public URL %q: scheme must be https", o.PublicURL)
	}
	if o.BaseURL == "" {
		return errors.New("github base URL is required")
	}
	if _, err := url.Parse(o.BaseURL); err != nil {
		return fmt.Errorf("invalid base URL %q: %w", o.BaseURL, err)
	}
	if o.APIURL == "" {
		return errors.New("github API URL is required")
	}
	if _, err := url.Parse(o.APIURL); err != nil {
		return fmt.Errorf("invalid API URL %q: %w", o.APIURL, err)
	}
	return nil
}

// NewGitHubHandler returns an [http.Handler] that serves the GitHub OAuth
// /login, /auth/github/callback, and /logout endpoints and delegates all other
// requests to next wrapped in [NewMiddleware].
// It validates opts and key before returning the handler.
//
// GET /login redirects the browser to GitHub with a random state cookie.
// GET /auth/github/callback exchanges the authorization code, checks that the
// GitHub login appears in opts.AllowedUsers, and sets a signed session cookie
// valid for [SessionDuration]. POST /logout requires a valid [CSRFToken] in
// the csrf form field before clearing the session cookie.
func NewGitHubHandler(opts GitHubOptions, key []byte, now func() time.Time, next http.Handler) (http.Handler, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	authed, err := NewMiddleware(key, now, next)
	if err != nil {
		return nil, err
	}
	if now == nil {
		now = time.Now
	}

	return &gitHubHandler{
		opts:   opts,
		key:    key,
		now:    now,
		authed: authed,
		client: &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

type gitHubHandler struct {
	opts   GitHubOptions
	key    []byte
	now    func() time.Time
	authed http.Handler
	client *http.Client
}

func (h *gitHubHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case (r.URL.Path == "/login" || r.URL.Path == "/login/") && r.Method == http.MethodGet:
		h.handleLogin(w, r)
	case r.URL.Path == "/auth/github/callback" && r.Method == http.MethodGet:
		h.handleCallback(w, r)
	case (r.URL.Path == "/logout" || r.URL.Path == "/logout/") && r.Method == http.MethodPost:
		h.handleLogout(w, r)
	default:
		h.authed.ServeHTTP(w, r)
	}
}

func (h *gitHubHandler) handleLogout(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	cookie, err := r.Cookie(CookieName)
	if err != nil || cookie.Value == "" {
		http.Error(w, "Forbidden: CSRF token missing or invalid", http.StatusForbidden)
		return
	}
	if r.PostForm == nil && r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, maxLogoutBodyBytes)
	}
	if err := r.ParseForm(); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			scoped.Log(r.Context()).V(2).Info("rejected oversized logout request", "limit", maxBytesErr.Limit, "error", err)
			http.Error(w, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
			return
		}
		scoped.Log(r.Context()).V(2).Info("rejected malformed logout request", "error", err)
		http.Error(w, "invalid form data", http.StatusBadRequest)
		return
	}
	formToken := r.PostForm.Get("csrf")
	if formToken == "" {
		http.Error(w, "Forbidden: CSRF token missing or invalid", http.StatusForbidden)
		return
	}
	expected := CSRFToken(cookie.Value, h.key)
	if expected == "" || !hmac.Equal([]byte(formToken), []byte(expected)) {
		http.Error(w, "Forbidden: CSRF token missing or invalid", http.StatusForbidden)
		return
	}
	ClearSessionCookie(w)
	http.Redirect(w, r, "/login", http.StatusSeeOther)
}

func (h *gitHubHandler) handleLogin(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	next := r.URL.Query().Get("next")
	if !isLocalPath(next) {
		next = "/"
	}

	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		scoped.Log(r.Context()).Error(err, "generating OAuth state token")
		http.Error(w, "Failed to generate state", http.StatusInternalServerError)
		return
	}
	state := hex.EncodeToString(b)

	setOAuthCookie(w, OAuthStateCookieName, state, h.now)
	setOAuthCookie(w, OAuthNextCookieName, next, h.now)

	redirectURI := strings.TrimRight(h.opts.PublicURL, "/") + "/auth/github/callback"
	q := url.Values{
		"client_id":    {h.opts.ClientID},
		"redirect_uri": {redirectURI},
		"state":        {state},
	}
	authURL := strings.TrimRight(h.opts.BaseURL, "/") + "/login/oauth/authorize?" + q.Encode()
	http.Redirect(w, r, authURL, http.StatusFound)
}

func decodeOAuthJSON(r io.Reader, dst any) error {
	body, err := io.ReadAll(io.LimitReader(r, maxOAuthResponseBytes+1))
	if err != nil {
		return fmt.Errorf("reading response body: %w", err)
	}
	if int64(len(body)) > maxOAuthResponseBytes {
		return fmt.Errorf("%w (%d bytes)", errOAuthResponseTooLarge, maxOAuthResponseBytes)
	}
	if err := json.Unmarshal(body, dst); err != nil {
		return fmt.Errorf("decoding JSON response: %w", err)
	}
	return nil
}

func (h *gitHubHandler) handleCallback(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	log := scoped.Log(r.Context())

	stateCookie, err := r.Cookie(OAuthStateCookieName)
	if err != nil || stateCookie.Value == "" {
		http.Error(w, "Missing state cookie", http.StatusBadRequest)
		return
	}

	queryState := r.URL.Query().Get("state")
	if queryState == "" || subtle.ConstantTimeCompare([]byte(stateCookie.Value), []byte(queryState)) != 1 {
		http.Error(w, "Invalid state parameter", http.StatusBadRequest)
		return
	}

	clearOAuthCookie(w, OAuthStateCookieName)

	next := "/"
	if c, err := r.Cookie(OAuthNextCookieName); err == nil && isLocalPath(c.Value) {
		next = c.Value
	}
	clearOAuthCookie(w, OAuthNextCookieName)

	code := r.URL.Query().Get("code")
	if code == "" {
		http.Error(w, "Missing code parameter", http.StatusBadRequest)
		return
	}

	tokenEndpoint := strings.TrimRight(h.opts.BaseURL, "/") + "/login/oauth/access_token"
	redirectURI := strings.TrimRight(h.opts.PublicURL, "/") + "/auth/github/callback"
	form := url.Values{
		"client_id":     {h.opts.ClientID},
		"client_secret": {h.opts.ClientSecret},
		"code":          {code},
		"redirect_uri":  {redirectURI},
	}
	tokenReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, tokenEndpoint, strings.NewReader(form.Encode()))
	if err != nil {
		log.Error(err, "creating GitHub OAuth token request")
		http.Error(w, "Failed to create token request", http.StatusInternalServerError)
		return
	}
	tokenReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	tokenReq.Header.Set("Accept", "application/json")

	tokenResp, err := h.client.Do(tokenReq)
	if err != nil {
		log.Error(err, "exchanging GitHub OAuth code")
		http.Error(w, "Token exchange failed", http.StatusBadGateway)
		return
	}
	defer func() {
		if closeErr := tokenResp.Body.Close(); closeErr != nil {
			log.V(2).Info("failed to close response body", "error", closeErr)
		}
	}()

	if tokenResp.StatusCode != http.StatusOK {
		log.Error(fmt.Errorf("unexpected status %d", tokenResp.StatusCode), "exchanging GitHub OAuth code", "statusCode", tokenResp.StatusCode)
		http.Error(w, "Token exchange failed", http.StatusBadGateway)
		return
	}

	var tokenData struct {
		AccessToken string `json:"access_token"`
		Error       string `json:"error"`
	}
	if err := decodeOAuthJSON(tokenResp.Body, &tokenData); err != nil {
		log.Error(err, "decoding GitHub OAuth token response")
		http.Error(w, "Invalid token response", http.StatusBadGateway)
		return
	}
	if tokenData.AccessToken == "" {
		log.Error(errors.New("empty access token"), "decoding GitHub OAuth token response", "oauthError", tokenData.Error)
		http.Error(w, "Invalid token response", http.StatusBadGateway)
		return
	}

	userEndpoint := strings.TrimRight(h.opts.APIURL, "/") + "/user"
	userReq, err := http.NewRequestWithContext(r.Context(), http.MethodGet, userEndpoint, nil)
	if err != nil {
		log.Error(err, "creating GitHub user request")
		http.Error(w, "Failed to create user request", http.StatusInternalServerError)
		return
	}
	userReq.Header.Set("Authorization", "Bearer "+tokenData.AccessToken)
	userReq.Header.Set("Accept", "application/json")

	userResp, err := h.client.Do(userReq)
	if err != nil {
		log.Error(err, "fetching GitHub user")
		http.Error(w, "Failed to fetch user", http.StatusBadGateway)
		return
	}
	defer func() {
		if closeErr := userResp.Body.Close(); closeErr != nil {
			log.V(2).Info("failed to close response body", "error", closeErr)
		}
	}()

	if userResp.StatusCode != http.StatusOK {
		log.Error(fmt.Errorf("unexpected status %d", userResp.StatusCode), "fetching GitHub user", "statusCode", userResp.StatusCode)
		http.Error(w, "Failed to fetch user", http.StatusBadGateway)
		return
	}

	var userData struct {
		Login string `json:"login"`
	}
	if err := decodeOAuthJSON(userResp.Body, &userData); err != nil {
		log.Error(err, "decoding GitHub user response")
		http.Error(w, "Invalid user response", http.StatusBadGateway)
		return
	}
	if userData.Login == "" {
		log.Error(errors.New("empty login"), "decoding GitHub user response")
		http.Error(w, "Invalid user response", http.StatusBadGateway)
		return
	}

	allowed := false
	for _, u := range h.opts.AllowedUsers {
		if strings.EqualFold(u, userData.Login) {
			allowed = true
			break
		}
	}
	if !allowed {
		log.Info("denied unauthorized GitHub user", "login", userData.Login)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusForbidden)
		body := fmt.Sprintf("<!doctype html><html><head><title>403 Forbidden</title></head><body><h1>403 Forbidden</h1><p>User %q is not authorized.</p></body></html>\n", html.EscapeString(userData.Login))
		if _, err := w.Write([]byte(body)); err != nil {
			log.V(2).Info("writing forbidden response body", "error", err)
			return
		}
		return
	}

	sess := Session{
		Login:   userData.Login,
		Expires: h.now().Add(SessionDuration),
	}
	encoded, err := sess.Encode(h.key)
	if err != nil {
		log.Error(err, "encoding session cookie")
		http.Error(w, "Failed to encode session", http.StatusInternalServerError)
		return
	}
	SetSessionCookie(w, encoded)
	http.Redirect(w, r, next, http.StatusSeeOther)
}

func setOAuthCookie(w http.ResponseWriter, name, value string, now func() time.Time) {
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    value,
		Path:     "/",
		MaxAge:   300,
		Expires:  now().Add(5 * time.Minute),
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   true,
	})
}

func clearOAuthCookie(w http.ResponseWriter, name string) {
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    "",
		Path:     "/",
		MaxAge:   -1,
		Expires:  time.Unix(0, 0),
		HttpOnly: true,
		SameSite: http.SameSiteLaxMode,
		Secure:   true,
	})
}

func isLocalPath(p string) bool {
	if p == "" || !strings.HasPrefix(p, "/") || strings.HasPrefix(p, "//") || strings.Contains(p, "\\") {
		return false
	}
	u, err := url.Parse(p)
	if err != nil {
		return false
	}
	return u.Scheme == "" && u.Host == "" && strings.HasPrefix(u.Path, "/") && !strings.HasPrefix(u.Path, "//")
}
