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
	"net/http"

	"github.com/gke-labs/auto-optimizer/pkg/web/auth"
)

func (s *Server) expectedCSRFToken(r *http.Request) string {
	if s.requireSignIn {
		cookie, err := r.Cookie(auth.CookieName)
		if err != nil || cookie.Value == "" {
			return ""
		}
		return auth.CSRFToken(cookie.Value, s.sessionKey)
	}
	cookie, err := r.Cookie(csrfCookieName)
	if err != nil {
		return ""
	}
	return cookie.Value
}

func (s *Server) writeFormError(ctx context.Context, w http.ResponseWriter, err error) {
	auth.WriteFormError(ctx, w, err)
}

func (s *Server) validateCSRF(w http.ResponseWriter, r *http.Request) error {
	return auth.ValidateCSRF(w, r, s.expectedCSRFToken(r), auth.DefaultMaxFormBodyBytes)
}

func (s *Server) parseForm(w http.ResponseWriter, r *http.Request, dst any) error {
	return auth.ParseForm(w, r, dst, s.expectedCSRFToken(r), auth.DefaultMaxFormBodyBytes)
}
