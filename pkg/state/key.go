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
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
)

var (
	validGoalNamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_.-]*$`)
	validLogNamePattern  = regexp.MustCompile(`^[a-zA-Z0-9_-][a-zA-Z0-9._-]*$`)
)

// ValidateRepoKey checks that all components of key are non-empty and free of
// path separators or relative path segments.
func ValidateRepoKey(key RepoKey) error {
	if key.Host == "" {
		return errors.New("repository host cannot be empty")
	}
	if key.Owner == "" {
		return errors.New("repository owner cannot be empty")
	}
	if key.Name == "" {
		return errors.New("repository name cannot be empty")
	}
	if strings.Contains(key.Host, "@") {
		return errors.New("repository host must not contain '@'")
	}

	for field, val := range map[string]string{
		"host":  key.Host,
		"owner": key.Owner,
		"name":  key.Name,
	} {
		if strings.Contains(val, "/") || strings.Contains(val, "\\") || strings.Contains(val, "\x00") {
			return fmt.Errorf("repository %s %q contains invalid characters", field, val)
		}
		if val == "." || val == ".." || strings.Contains(val, "..") {
			return fmt.Errorf("repository %s %q contains illegal relative path component", field, val)
		}
	}

	return nil
}

// ParseRepoKey parses a host/owner/name string produced by [RepoKey.String]
// into a validated [RepoKey].
func ParseRepoKey(s string) (RepoKey, error) {
	parts := strings.Split(s, "/")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return RepoKey{}, fmt.Errorf("invalid repository key %q: expected host/owner/name", s)
	}
	key := RepoKey{
		Host:  parts[0],
		Owner: parts[1],
		Name:  parts[2],
	}
	if err := ValidateRepoKey(key); err != nil {
		return RepoKey{}, err
	}
	return key, nil
}

// ValidateGoalName checks that name is non-empty and safe for git branch names
// and filesystem paths.
func ValidateGoalName(name string) error {
	if name == "" {
		return errors.New("goal name cannot be empty")
	}
	if !validGoalNamePattern.MatchString(name) {
		return fmt.Errorf("invalid goal name %q: must contain only lowercase letters, digits, '-', '_', or '.'", name)
	}
	if name == "." || name == ".." || strings.Contains(name, "..") {
		return fmt.Errorf("goal name %q contains illegal relative path component", name)
	}
	return nil
}

// ValidateLogName checks that name is a clean single-segment filename safe for
// storage under a run's logs directory.
func ValidateLogName(name string) error {
	if name == "" {
		return errors.New("log name cannot be empty")
	}
	if !validLogNamePattern.MatchString(name) {
		return fmt.Errorf("invalid log name %q: must start with a letter, digit, '_', or '-' and contain only letters, digits, '.', '_', or '-'", name)
	}
	if strings.Contains(name, "..") {
		return fmt.Errorf("log name %q contains illegal relative path component", name)
	}
	return nil
}

// hasOpaqueScheme reports whether raw begins with a URI scheme followed by ":"
// without "://" (for example "https:user:pass@github.com/org/repo").
func hasOpaqueScheme(raw string) bool {
	if strings.Contains(raw, "://") {
		return false
	}
	colonIdx := strings.Index(raw, ":")
	if colonIdx <= 0 {
		return false
	}
	scheme := raw[:colonIdx]
	for i := 0; i < len(scheme); i++ {
		c := scheme[i]
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !isLetter {
				return false
			}
			continue
		}
		if !isLetter && !isDigit && c != '+' && c != '-' {
			return false
		}
	}
	return true
}

// ParseRepoURL parses a git URL, HTTP URL, host/owner/name shorthand, or local
// filesystem path into a validated [RepoKey].
// Local paths map to host "local". ParseRepoURL rejects URLs containing
// embedded credentials, opaque schemes without "://", and schemed URLs without
// a repository path.
func ParseRepoURL(rawURL string) (RepoKey, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return RepoKey{}, errors.New("repository URL cannot be empty")
	}

	// Case 1: scp-like syntax, e.g. git@github.com:owner/name.git
	if strings.Contains(trimmed, "@") && strings.Contains(trimmed, ":") && !strings.Contains(trimmed, "://") {
		atIdx := strings.Index(trimmed, "@")
		userPart := trimmed[:atIdx]
		rest := trimmed[atIdx+1:]
		if !strings.Contains(userPart, "/") {
			if colonIdx := strings.Index(rest, ":"); colonIdx > 0 {
				if strings.Contains(userPart, ":") {
					return RepoKey{}, errors.New("repository URL must not contain embedded credentials")
				}
				host := rest[:colonIdx]
				path := strings.TrimPrefix(rest[colonIdx+1:], "/")
				path = strings.TrimSuffix(path, ".git")
				parts := strings.Split(path, "/")
				if len(parts) >= 2 {
					owner := parts[len(parts)-2]
					name := parts[len(parts)-1]
					key := RepoKey{Host: host, Owner: owner, Name: name}
					if err := ValidateRepoKey(key); err != nil {
						return RepoKey{}, err
					}
					return key, nil
				}
			}
		}
	}

	// Case 2: URL with scheme (http, https, ssh, git, file)
	if strings.Contains(trimmed, "://") {
		u, err := url.Parse(trimmed)
		if err != nil {
			var urlErr *url.Error
			if errors.As(err, &urlErr) && urlErr.Err != nil {
				return RepoKey{}, fmt.Errorf("parsing repository URL: %w", urlErr.Err)
			}
			return RepoKey{}, errors.New("parsing repository URL: invalid URL")
		}

		if u.User != nil {
			if u.Scheme == "http" || u.Scheme == "https" {
				return RepoKey{}, errors.New("repository URL must not contain embedded credentials")
			}
			if _, hasPassword := u.User.Password(); hasPassword {
				return RepoKey{}, errors.New("repository URL must not contain embedded credentials")
			}
		}

		if u.Scheme == "file" {
			cleanPath := filepath.Clean(u.Path)
			cleanPath = strings.TrimSuffix(cleanPath, ".git")
			name := filepath.Base(cleanPath)
			dir := filepath.Dir(cleanPath)
			owner := filepath.Base(dir)
			if owner == "/" || owner == "." || owner == "" {
				owner = "_"
			}
			key := RepoKey{Host: "local", Owner: owner, Name: name}
			if err := ValidateRepoKey(key); err != nil {
				return RepoKey{}, err
			}
			return key, nil
		}

		host := u.Hostname()
		if host == "" {
			host = u.Host
		}
		path := strings.Trim(u.Path, "/")
		path = strings.TrimSuffix(path, ".git")
		parts := strings.Split(path, "/")
		if len(parts) >= 2 {
			owner := parts[len(parts)-2]
			name := parts[len(parts)-1]
			key := RepoKey{Host: host, Owner: owner, Name: name}
			if err := ValidateRepoKey(key); err != nil {
				return RepoKey{}, err
			}
			return key, nil
		}
		if len(parts) == 1 && parts[0] != "" {
			key := RepoKey{Host: host, Owner: "_", Name: parts[0]}
			if err := ValidateRepoKey(key); err != nil {
				return RepoKey{}, err
			}
			return key, nil
		}
		return RepoKey{}, errors.New("repository URL must include a repository path")
	}

	if hasOpaqueScheme(trimmed) {
		return RepoKey{}, errors.New("repository URL with scheme must use '://'")
	}

	// Case 3: remote host/owner/name shorthand (e.g. github.com/owner/name)
	parts := strings.Split(trimmed, "/")
	if len(parts) == 3 && strings.Contains(parts[0], ".") && !strings.HasPrefix(parts[0], ".") {
		if strings.Contains(parts[0], "@") {
			return RepoKey{}, errors.New("repository URL must not contain embedded credentials")
		}
		name := strings.TrimSuffix(parts[2], ".git")
		key := RepoKey{Host: parts[0], Owner: parts[1], Name: name}
		if err := ValidateRepoKey(key); err != nil {
			return RepoKey{}, err
		}
		return key, nil
	}

	// Case 4: local filesystem path (/path/to/repo or ./repo)
	if strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, ".") || strings.Contains(trimmed, string(filepath.Separator)) {
		cleanPath := filepath.Clean(trimmed)
		cleanPath = strings.TrimSuffix(cleanPath, ".git")
		name := filepath.Base(cleanPath)
		dir := filepath.Dir(cleanPath)
		owner := filepath.Base(dir)
		if owner == "/" || owner == "." || owner == "" {
			owner = "_"
		}
		key := RepoKey{Host: "local", Owner: owner, Name: name}
		if err := ValidateRepoKey(key); err != nil {
			return RepoKey{}, err
		}
		return key, nil
	}

	// Case 5: bare repo name
	name := strings.TrimSuffix(trimmed, ".git")
	key := RepoKey{Host: "local", Owner: "_", Name: name}
	if err := ValidateRepoKey(key); err != nil {
		return RepoKey{}, err
	}
	return key, nil
}
