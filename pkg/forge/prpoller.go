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
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/auto-optimizer/pkg/scoped"
)

// DefaultPRPollInterval is the default interval between pull request polling sweeps.
const DefaultPRPollInterval = 2 * time.Minute

// PRSnapshot holds a cached pull request and its deterministic version token.
type PRSnapshot struct {
	// PullRequest holds the pull request metadata from the forge.
	PullRequest PullRequest
	// Version is the deterministic hash that [PullRequestVersion] computes.
	Version string
	// ObservedAt is the UTC timestamp when the poller fetched this snapshot.
	ObservedAt time.Time
}

// PullRequestVersion computes a deterministic version token for pr from its
// state, head/base refs, head SHA, metadata, and last update timestamp.
func PullRequestVersion(pr PullRequest) string {
	var updated string
	if !pr.UpdatedAt.IsZero() {
		updated = pr.UpdatedAt.UTC().Format(time.RFC3339Nano)
	}
	payload := strings.Join([]string{
		strings.ToLower(strings.TrimSpace(pr.State)),
		pr.Head,
		pr.HeadSHA,
		pr.Base,
		pr.Title,
		pr.Body,
		updated,
	}, "\x00")
	sum := sha256.Sum256([]byte(payload))
	return hex.EncodeToString(sum[:16])
}

// PRPollerOptions configures a [PRPoller].
type PRPollerOptions struct {
	// ForgeFor resolves the [Forge] to query for a repository URL.
	ForgeFor func(repoURL string) (Forge, error)
	// PollInterval sets the duration between polling sweeps. Non-positive values default to [DefaultPRPollInterval].
	PollInterval time.Duration
	// Clock returns the current time for snapshot timestamps. A nil clock defaults to [time.Now].
	Clock func() time.Time
}

// PRPoller periodically polls watched repositories and caches pull request snapshots
// so callers can check for updates cheaply without issuing per-caller forge API calls.
type PRPoller struct {
	forgeFor     func(repoURL string) (Forge, error)
	pollInterval time.Duration
	clock        func() time.Time
	wakeCh       chan struct{}

	mu        sync.RWMutex
	watched   map[string]map[int]struct{}
	cache     map[string]map[int]PRSnapshot
	listeners []func(repoURL string, number int, snap PRSnapshot)
}

// NewPRPoller constructs a PRPoller with the given options.
func NewPRPoller(opts PRPollerOptions) *PRPoller {
	interval := opts.PollInterval
	if interval <= 0 {
		interval = DefaultPRPollInterval
	}
	clock := opts.Clock
	if clock == nil {
		clock = time.Now
	}
	return &PRPoller{
		forgeFor:     opts.ForgeFor,
		pollInterval: interval,
		clock:        clock,
		wakeCh:       make(chan struct{}, 1),
		watched:      make(map[string]map[int]struct{}),
		cache:        make(map[string]map[int]PRSnapshot),
	}
}

// PollInterval returns the configured polling interval.
func (p *PRPoller) PollInterval() time.Duration {
	return p.pollInterval
}

// Watch registers interest in a pull request so [PRPoller] polls its repository.
func (p *PRPoller) Watch(repoURL string, number int) {
	if repoURL == "" || number <= 0 {
		return
	}
	p.mu.Lock()
	nums := p.watched[repoURL]
	isNewRepo := nums == nil
	if isNewRepo {
		nums = make(map[int]struct{})
		p.watched[repoURL] = nums
	}
	nums[number] = struct{}{}
	p.mu.Unlock()

	if isNewRepo {
		select {
		case p.wakeCh <- struct{}{}:
		default:
		}
	}
}

// Subscribe registers fn to run whenever [PRPoller] caches a pull request for
// the first time or observes a new Version. Listeners run outside the poller lock.
func (p *PRPoller) Subscribe(fn func(repoURL string, number int, snap PRSnapshot)) {
	if fn == nil {
		return
	}
	p.mu.Lock()
	p.listeners = append(p.listeners, fn)
	p.mu.Unlock()
}

// Get returns the latest cached snapshot for the repository and pull request number.
func (p *PRPoller) Get(repoURL string, number int) (PRSnapshot, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	snap, ok := p.cache[repoURL][number]
	return snap, ok
}

// PollRepo refreshes the cached pull request snapshots for a single repository.
// Transient forge errors leave any previously cached snapshots intact.
func (p *PRPoller) PollRepo(ctx context.Context, repoURL string) error {
	if p.forgeFor == nil || repoURL == "" {
		return nil
	}
	f, err := p.forgeFor(repoURL)
	if err != nil {
		return fmt.Errorf("resolving forge for %s: %w", repoURL, err)
	}
	creator, ok := f.(ChangeRequestCreator)
	if !ok {
		return nil
	}
	prs, err := creator.ListPullRequests(ctx, repoURL, "")
	if err != nil {
		return fmt.Errorf("listing pull requests for %s: %w", repoURL, err)
	}
	now := p.clock().UTC()
	snaps := make(map[int]PRSnapshot, len(prs))
	for _, pr := range prs {
		snaps[pr.Number] = PRSnapshot{
			PullRequest: pr,
			Version:     PullRequestVersion(pr),
			ObservedAt:  now,
		}
	}
	p.mu.Lock()
	prev := p.cache[repoURL]
	p.cache[repoURL] = snaps
	var changed []PRSnapshot
	var listeners []func(repoURL string, number int, snap PRSnapshot)
	if len(p.listeners) > 0 {
		for num, snap := range snaps {
			if old, ok := prev[num]; !ok || old.Version != snap.Version {
				changed = append(changed, snap)
			}
		}
		listeners = slices.Clone(p.listeners)
	}
	p.mu.Unlock()

	slices.SortFunc(changed, func(a, b PRSnapshot) int {
		return cmp.Compare(a.PullRequest.Number, b.PullRequest.Number)
	})
	for _, snap := range changed {
		for _, fn := range listeners {
			fn(repoURL, snap.PullRequest.Number, snap)
		}
	}
	return nil
}

// PollOnce refreshes all currently watched repositories once.
func (p *PRPoller) PollOnce(ctx context.Context) error {
	p.mu.RLock()
	repos := slices.Sorted(maps.Keys(p.watched))
	p.mu.RUnlock()
	return p.pollRepos(ctx, repos)
}

func (p *PRPoller) pollUnpolled(ctx context.Context) error {
	p.mu.RLock()
	var repos []string
	for repoURL := range p.watched {
		if _, ok := p.cache[repoURL]; !ok {
			repos = append(repos, repoURL)
		}
	}
	p.mu.RUnlock()
	slices.Sort(repos)
	return p.pollRepos(ctx, repos)
}

func (p *PRPoller) pollRepos(ctx context.Context, repos []string) error {
	var errs []error
	for _, repoURL := range repos {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := p.PollRepo(ctx, repoURL); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Run polls watched repositories periodically until the caller cancels ctx.
func (p *PRPoller) Run(ctx context.Context) error {
	log := scoped.Log(ctx)
	log.Info("starting PR poller loop", "interval", p.pollInterval)

	if err := p.PollOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
		log.V(1).Info("initial PR poll encountered errors", "error", err)
	}

	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Info("PR poller stopped")
			return ctx.Err()
		case <-p.wakeCh:
			if err := p.pollUnpolled(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.V(1).Info("PR poll for newly watched repos encountered errors", "error", err)
			}
		case <-ticker.C:
			if err := p.PollOnce(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.V(1).Info("periodic PR poll encountered errors", "error", err)
			}
		}
	}
}
