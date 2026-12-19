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

package forge

import (
	"bytes"
	"encoding/base64"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-logr/logr/funcr"

	"github.com/gke-labs/auto-optimizer/pkg/scoped"
)

func assertNoSecrets(t *testing.T, label, got string, secrets ...string) {
	t.Helper()
	for _, s := range secrets {
		if strings.Contains(got, s) {
			t.Errorf("%s leaked secret %q: %s", label, s, got)
		}
	}
}

func TestGitRemote_RedactsURLCredentials(t *testing.T) {
	const (
		user, pass, token = "secret-user", "secret-pass", "ghp_secret_token"
		sampleOID         = "1111111111111111111111111111111111111111"
	)

	var wantAuth atomic.Value
	var getStatus, postStatus atomic.Int32
	var omitSymref atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != wantAuth.Load().(string) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var buf bytes.Buffer
		if r.Method == http.MethodGet {
			if code := int(getStatus.Swap(0)); code != 0 {
				http.Error(w, "boom", code)
				return
			}
			_ = writePktLine(&buf, "# service=git-upload-pack\n")
			_ = writePktFlush(&buf)
			_ = writePktLine(&buf, "version 2\n")
		} else {
			if code := int(postStatus.Swap(0)); code != 0 {
				http.Error(w, "boom", code)
				return
			}
			if !omitSymref.Load() {
				_ = writePktLine(&buf, sampleOID+" HEAD symref-target:refs/heads/main\n")
			}
			_ = writePktLine(&buf, sampleOID+" refs/heads/main\n")
		}
		_ = writePktFlush(&buf)
		_, _ = w.Write(buf.Bytes())
	}))
	defer srv.Close()

	cleanURL := srv.URL + "/repo.git"
	hostPath := strings.TrimPrefix(cleanURL, "http://")

	for _, tc := range []struct {
		name, repoURL, authHdr string
		secrets                []string
	}{
		{"user and password", "http://" + user + ":" + pass + "@" + hostPath, "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass)), []string{user, pass}},
		{"token as username", "http://" + token + "@" + hostPath, "Basic " + base64.StdEncoding.EncodeToString([]byte(token+":")), []string{token}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantAuth.Store(tc.authHdr)
			omitSymref.Store(false)

			var mu sync.Mutex
			var logs []string
			ctx := scoped.WithLog(t.Context(), funcr.New(func(prefix, args string) {
				mu.Lock()
				logs = append(logs, prefix+" "+args)
				mu.Unlock()
			}, funcr.Options{Verbosity: 2}))

			client := NewGitRemote(WithHTTPClient(srv.Client()))
			if refs, err := client.ListRefs(ctx, tc.repoURL); err != nil || refs["refs/heads/main"] != sampleOID {
				t.Fatalf("ListRefs = (%v, %v); want %s", refs, err, sampleOID)
			}
			for k := range client.cache {
				assertNoSecrets(t, "cache key", k, tc.secrets...)
			}
			for k := range client.v2Servers {
				assertNoSecrets(t, "v2Servers key", k, tc.secrets...)
			}

			postStatus.Store(http.StatusBadRequest)
			if _, err := client.ListRefs(ctx, tc.repoURL); err != nil {
				t.Fatalf("ListRefs rediscovery: %v", err)
			}
			mu.Lock()
			assertNoSecrets(t, "rediscovery log", strings.Join(logs, "\n"), tc.secrets...)
			mu.Unlock()

			postStatus.Store(http.StatusInternalServerError)
			if _, err := client.ListRefs(ctx, tc.repoURL); err == nil {
				t.Fatal("expected POST 500 error")
			} else {
				assertNoSecrets(t, "POST 500 error", err.Error(), tc.secrets...)
				if !strings.Contains(err.Error(), cleanURL) {
					t.Errorf("POST 500 error %q missing sanitized URL %q", err.Error(), cleanURL)
				}
			}

			getStatus.Store(http.StatusInternalServerError)
			if _, err := NewGitRemote(WithHTTPClient(srv.Client())).ListRefs(ctx, tc.repoURL); err == nil {
				t.Fatal("expected GET 500 error")
			} else {
				assertNoSecrets(t, "GET 500 error", err.Error(), tc.secrets...)
			}

			omitSymref.Store(true)
			if _, err := client.DefaultBranch(ctx, tc.repoURL); err == nil {
				t.Fatal("expected missing HEAD symref error")
			} else {
				assertNoSecrets(t, "DefaultBranch error", err.Error(), tc.secrets...)
			}
		})
	}

	closedSrv := httptest.NewServer(http.NotFoundHandler())
	closedHost := strings.TrimPrefix(closedSrv.URL, "http://")
	closedSrv.Close()

	tokenURL := "http://" + token + "@" + closedHost + "/repo.git"
	client := NewGitRemote()
	for _, check := range []struct {
		name string
		fn   func() error
	}{
		{"ListRefs transport", func() error { _, err := client.ListRefs(t.Context(), tokenURL); return err }},
		{"FetchTree transport", func() error { _, err := client.FetchTree(t.Context(), tokenURL, sampleOID, ""); return err }},
		{"PushPackfile transport", func() error {
			return PushPackfile(t.Context(), PushPackfileOptions{RemoteURL: tokenURL, Branch: "auto-optimizer/goal/run-1", Packfile: bytes.NewReader(nil)})
		}},
		{"malformed URL", func() error {
			_, err := client.ListRefs(t.Context(), "https://"+user+":"+pass+"@example.com/bad\x7furl")
			return err
		}},
	} {
		err := check.fn()
		if err == nil {
			t.Fatalf("%s: expected error", check.name)
		}
		assertNoSecrets(t, check.name+" error", err.Error(), user, pass, token)
	}
}

func TestPRPoller_RedactsURLCredentials(t *testing.T) {
	const token = "ghp_secret_poll_token"
	repoURL := "https://" + token + "@github.com/org/repo"

	for _, tc := range []struct {
		name     string
		forgeFor func(string) (Forge, error)
	}{
		{"ForgeFor error", func(string) (Forge, error) { return nil, errors.New("unavailable") }},
		{"ListPullRequests error", func(string) (Forge, error) {
			f := NewFake()
			f.SetListPullRequestsError(errors.New("rate limited"))
			return f, nil
		}},
	} {
		poller := NewPRPoller(PRPollerOptions{ForgeFor: tc.forgeFor})
		err := poller.PollRepo(t.Context(), repoURL)
		if err == nil {
			t.Fatalf("%s: expected error", tc.name)
		}
		assertNoSecrets(t, tc.name, err.Error(), token)
		if !strings.Contains(err.Error(), "https://github.com/org/repo") {
			t.Errorf("%s error %q missing sanitized URL", tc.name, err.Error())
		}
	}
}
