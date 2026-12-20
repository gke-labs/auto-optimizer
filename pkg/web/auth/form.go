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
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"

	"github.com/gke-labs/auto-optimizer/pkg/scoped"
)

const (
	// CSRFFormField names the URL-encoded form field that carries the
	// anti-forgery token.
	CSRFFormField = "csrf"

	// DefaultMaxFormBodyBytes is the default request body size limit used by
	// [ValidateCSRF] and [ParseForm] when maxBytes is not positive.
	DefaultMaxFormBodyBytes = 1 << 20

	csrfForbiddenMessage = "Forbidden: CSRF token missing or invalid"
)

var (
	// ErrBadCSRFToken indicates that a request is missing a valid anti-forgery
	// token or submitted duplicate token values.
	ErrBadCSRFToken = errors.New("bad anti-forgery token")

	// ErrFormTooLarge indicates that a URL-encoded form request exceeded its
	// body size limit.
	ErrFormTooLarge = errors.New("request body too large")

	// ErrMalformedForm indicates that a request body contains invalid
	// URL-encoded data, an unknown field, or duplicate values for a field.
	ErrMalformedForm = errors.New("invalid form data")
)

// ValidateCSRF bounds r.Body with [http.MaxBytesReader], parses the URL-encoded
// POST form, and checks that [CSRFFormField] matches expectedToken.
//
// ValidateCSRF returns [ErrBadCSRFToken] without reading r.Body when
// expectedToken is empty. When maxBytes is not positive, ValidateCSRF uses
// [DefaultMaxFormBodyBytes]. ValidateCSRF returns [ErrFormTooLarge] when the
// body exceeds the limit, [ErrMalformedForm] when form parsing fails, and
// [ErrBadCSRFToken] when the submitted token is missing, duplicated, or wrong.
func ValidateCSRF(w http.ResponseWriter, r *http.Request, expectedToken string, maxBytes int64) error {
	if expectedToken == "" {
		return ErrBadCSRFToken
	}
	if r.PostForm == nil && r.Body != nil {
		if maxBytes <= 0 {
			maxBytes = DefaultMaxFormBodyBytes
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	}
	if err := r.ParseForm(); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return fmt.Errorf("%w: %w", ErrFormTooLarge, err)
		}
		return fmt.Errorf("%w: %w", ErrMalformedForm, err)
	}
	vals := r.PostForm[CSRFFormField]
	if len(vals) != 1 || vals[0] == "" || !hmac.Equal([]byte(vals[0]), []byte(expectedToken)) {
		return ErrBadCSRFToken
	}
	return nil
}

// ParseForm validates the anti-forgery token with [ValidateCSRF] and populates
// exported string fields of dst from form-tagged values in r.PostForm.
//
// ParseForm panics before reading r.Body if dst is not a non-nil pointer to a
// struct or if any exported field with a form tag is not a string. ParseForm
// skips unexported fields and fields whose form tag is empty or "-". ParseForm
// ignores URL query parameters, trims surrounding whitespace from parsed
// values, and returns [ErrMalformedForm] for unknown or duplicate fields.
func ParseForm(w http.ResponseWriter, r *http.Request, dst any, expectedToken string, maxBytes int64) error {
	val := reflect.ValueOf(dst)
	if !val.IsValid() || val.Kind() != reflect.Pointer || val.IsNil() || val.Elem().Kind() != reflect.Struct {
		panic("auth: dst must be a non-nil pointer to a struct")
	}
	elem := val.Elem()
	typ := elem.Type()
	fields := make(map[string]reflect.Value, elem.NumField())
	for i := 0; i < elem.NumField(); i++ {
		f := typ.Field(i)
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("form")
		if tag == "" || tag == "-" {
			continue
		}
		fieldVal := elem.Field(i)
		if fieldVal.Kind() != reflect.String {
			panic(fmt.Sprintf("auth: unsupported field type %s for %s", fieldVal.Kind(), f.Name))
		}
		fields[tag] = fieldVal
	}

	if err := ValidateCSRF(w, r, expectedToken, maxBytes); err != nil {
		return err
	}

	for key, values := range r.PostForm {
		if key == CSRFFormField {
			continue
		}
		fieldVal, ok := fields[key]
		if !ok {
			return fmt.Errorf("%w: unknown field %q", ErrMalformedForm, key)
		}
		if len(values) > 1 {
			return fmt.Errorf("%w: duplicate field %q", ErrMalformedForm, key)
		}
		if len(values) == 1 {
			fieldVal.SetString(strings.TrimSpace(values[0]))
		}
	}
	return nil
}

// WriteFormError writes a safe HTTP error response for a [ValidateCSRF] or
// [ParseForm] failure and logs diagnostics through [scoped.Log].
func WriteFormError(ctx context.Context, w http.ResponseWriter, err error) {
	if errors.Is(err, ErrBadCSRFToken) {
		http.Error(w, csrfForbiddenMessage, http.StatusForbidden)
		return
	}
	if errors.Is(err, ErrFormTooLarge) {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			scoped.Log(ctx).V(2).Info("rejected oversized form request", "limit", maxBytesErr.Limit, "error", err)
		} else {
			scoped.Log(ctx).V(2).Info("rejected oversized form request", "error", err)
		}
		http.Error(w, http.StatusText(http.StatusRequestEntityTooLarge), http.StatusRequestEntityTooLarge)
		return
	}
	scoped.Log(ctx).V(2).Info("rejected malformed form request", "error", err)
	http.Error(w, ErrMalformedForm.Error(), http.StatusBadRequest)
}
