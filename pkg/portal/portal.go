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

// Package portal binds per-pod egress policies to sandbox pods through the
// Service Portal Controller.
//
// Sandbox pods deny outbound network traffic until the control plane binds an
// allowlist policy through the portal. Using the portal keeps credentials and
// egress enforcement outside the sandbox.
package portal

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/spf13/pflag"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"k8s.io/apimachinery/pkg/types"

	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
)

// DefaultEgressHosts lists the default hostnames that sandbox pods can reach
// over HTTPS when an operator does not specify custom egress hosts.
var DefaultEgressHosts = []string{
	"github.com",
	"proxy.golang.org",
	"sum.golang.org",
	"registry.npmjs.org",
	"pypi.org",
	"files.pythonhosted.org",
}

// Options holds the configuration for the portal [Client] and sandbox egress
// allowlists.
type Options struct {
	// ControllerAddr sets the gRPC address of the Service Portal Controller.
	// Leave ControllerAddr empty to disable portal binding.
	ControllerAddr string

	// CAFile points to the PEM CA bundle that verifies the controller TLS
	// certificate.
	CAFile string

	// TokenFile points to the projected service account token file that
	// authenticates bind RPCs.
	TokenFile string

	// EgressHosts lists allowed outbound targets for sandbox pods. Bare
	// hostnames permit HTTPS on port 443. Entries starting with http:// permit
	// cleartext HTTP on port 80 or an explicit port.
	EgressHosts []string
}

// InitDefaults populates zero-valued fields in o with their default values.
// It copies [DefaultEgressHosts] when EgressHosts is empty. It does nothing
// when o is nil.
func (o *Options) InitDefaults() {
	if o == nil {
		return
	}
	if len(o.EgressHosts) == 0 {
		o.EgressHosts = append([]string(nil), DefaultEgressHosts...)
	}
}

// AddFlags registers the portal CLI flags on fs. It calls [Options.InitDefaults]
// first so flag help displays the default values.
func (o *Options) AddFlags(fs *pflag.FlagSet) {
	o.InitDefaults()
	fs.StringVar(&o.ControllerAddr, "portal-controller-addr", o.ControllerAddr, "Address of the Service Portal Controller")
	fs.StringVar(&o.CAFile, "portal-controller-ca-file", o.CAFile, "Path to CA certificate for verifying the Service Portal Controller TLS certificate")
	fs.StringVar(&o.TokenFile, "portal-token-file", o.TokenFile, "Path to projected service account token file for authenticating with the Service Portal Controller")
	fs.StringSliceVar(&o.EgressHosts, "sandbox-egress-hosts", o.EgressHosts, "Allowed egress hosts for sandboxes (bare host names for HTTPS:443, or http://name[:port] for cleartext HTTP)")
}

// Validate checks that o contains a valid portal configuration. It always
// validates EgressHosts so operators catch invalid entries even when
// ControllerAddr is empty. When ControllerAddr is non-empty, Validate also
// requires CAFile and TokenFile.
func (o *Options) Validate() error {
	if o == nil {
		return errors.New("portal options are required")
	}
	if _, err := PolicyForHosts(o.EgressHosts); err != nil {
		return err
	}
	if o.ControllerAddr == "" {
		return nil
	}
	if o.CAFile == "" {
		return errors.New("portal CA file is required when controller address is set")
	}
	if o.TokenFile == "" {
		return errors.New("portal token file is required when controller address is set")
	}
	return nil
}

// Enabled reports whether o enables portal binding by setting ControllerAddr.
func (o Options) Enabled() bool {
	return o.ControllerAddr != ""
}

// Binder attaches an egress policy to a sandbox pod.
type Binder interface {
	// Bind applies policy to the sandbox pod with the given podUID.
	Bind(ctx context.Context, podUID types.UID, policy *portalsv1.EgressPolicy) error
}

// PolicyRequest carries the run and sandbox metadata that a [PolicyFactory]
// uses to build an egress policy.
type PolicyRequest struct {
	// RepoURL holds the repository URL for the run.
	RepoURL string
	// GoalName holds the name of the goal for the run.
	GoalName string
	// RunID holds the unique identifier of the run.
	RunID string
	// SandboxName holds the Kubernetes name of the sandbox receiving the policy.
	SandboxName string
}

// PolicyFactory builds an egress policy for the sandbox in req.
type PolicyFactory func(ctx context.Context, req PolicyRequest) (*portalsv1.EgressPolicy, error)

// Client binds egress policies to sandbox pods over gRPC through the Service
// Portal Controller.
type Client struct {
	conn      *grpc.ClientConn
	client    portalsv1.PodBindServiceClient
	tokenFile string
}

var _ Binder = (*Client)(nil)

// New creates a portal [Client] that dials opts.ControllerAddr with TLS
// credentials from opts.CAFile and any extra dialOpts. It returns an error if
// opts fails validation or omits ControllerAddr.
func New(opts Options, dialOpts ...grpc.DialOption) (*Client, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if opts.ControllerAddr == "" {
		return nil, errors.New("portal controller address is required")
	}
	creds, err := credentials.NewClientTLSFromFile(opts.CAFile, "")
	if err != nil {
		return nil, fmt.Errorf("loading CA cert from %s: %w", opts.CAFile, err)
	}
	allDialOpts := append([]grpc.DialOption{grpc.WithTransportCredentials(creds)}, dialOpts...)
	conn, err := grpc.NewClient(opts.ControllerAddr, allDialOpts...)
	if err != nil {
		return nil, fmt.Errorf("connecting to controller at %s: %w", opts.ControllerAddr, err)
	}
	return &Client{
		conn:      conn,
		client:    portalsv1.NewPodBindServiceClient(conn),
		tokenFile: opts.TokenFile,
	}, nil
}

// Close releases the underlying gRPC client connection.
func (c *Client) Close() error {
	if c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// Bind applies policy to the sandbox pod with the given podUID and waits for
// the Service Portal Controller to accept it. It reads [Options.TokenFile] on
// every call so projected service account token rotations take effect without
// recreating the client. Bind returns an error when the controller refuses the
// policy or leaves the bind pending.
func (c *Client) Bind(ctx context.Context, podUID types.UID, policy *portalsv1.EgressPolicy) error {
	tokenBytes, err := os.ReadFile(c.tokenFile)
	if err != nil {
		return fmt.Errorf("reading token file: %w", err)
	}
	token := strings.TrimSpace(string(tokenBytes))
	callCtx := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)

	resp, err := c.client.Bind(callCtx, &portalsv1.PodPolicy{
		PodUid: string(podUID),
		Policy: policy,
		Wait:   true,
	})
	if err != nil {
		return fmt.Errorf("bind RPC failed: %w", err)
	}
	if resp == nil {
		return errors.New("bind response is nil")
	}

	switch resp.GetStatus() {
	case portalsv1.AcceptanceStatus_ACCEPTANCE_STATUS_ACCEPTED:
		return nil
	case portalsv1.AcceptanceStatus_ACCEPTANCE_STATUS_REFUSED:
		if reason := resp.GetRefusalReason(); reason != "" {
			return fmt.Errorf("bind refused: %s", reason)
		}
		return errors.New("bind refused")
	case portalsv1.AcceptanceStatus_ACCEPTANCE_STATUS_PENDING:
		if reason := resp.GetRefusalReason(); reason != "" {
			return fmt.Errorf("bind pending: %s", reason)
		}
		if len(resp.GetMissingSecrets()) > 0 {
			return fmt.Errorf("bind pending: missing secrets: %s", strings.Join(resp.GetMissingSecrets(), ", "))
		}
		return errors.New("bind pending")
	default:
		return fmt.Errorf("unexpected bind status: %v", resp.GetStatus())
	}
}

type egressHost struct {
	hostname string
	isHTTP   bool
	port     int32
}

func parseEgressHost(entry string) (egressHost, error) {
	trimmed := strings.TrimSpace(entry)
	if trimmed == "" {
		return egressHost{}, fmt.Errorf("invalid egress host %q: empty entry", entry)
	}
	if strings.HasPrefix(trimmed, "http://") {
		rest := strings.TrimPrefix(trimmed, "http://")
		host := rest
		port := int32(80)
		if strings.Contains(rest, ":") {
			h, portStr, err := net.SplitHostPort(rest)
			if err != nil {
				return egressHost{}, fmt.Errorf("invalid egress host %q: %w", entry, err)
			}
			p, err := strconv.ParseUint(portStr, 10, 16)
			if err != nil || p == 0 || p > 65535 {
				return egressHost{}, fmt.Errorf("invalid egress host %q: invalid port %q", entry, portStr)
			}
			host = h
			port = int32(p)
		}
		return egressHost{
			hostname: host,
			isHTTP:   true,
			port:     port,
		}, nil
	}

	return egressHost{
		hostname: trimmed,
		isHTTP:   false,
		port:     443,
	}, nil
}

// PolicyForHosts converts host entries into a validated egress policy without
// credentials or effects. Bare hostnames share one HTTPS rule on port 443.
// Entries starting with http:// produce cleartext HTTP rules on port 80 or the
// specified port. PolicyForHosts skips empty strings and duplicate entries. It
// rejects malformed entries and IP addresses.
func PolicyForHosts(hosts []string) (*portalsv1.EgressPolicy, error) {
	var bareNames []string
	var httpRules []*portalsv1.EgressRule
	seenBare := make(map[string]bool)
	seenHTTP := make(map[string]bool)

	for _, raw := range hosts {
		if raw == "" {
			continue
		}
		parsed, err := parseEgressHost(raw)
		if err != nil {
			return nil, err
		}
		if parsed.isHTTP {
			key := fmt.Sprintf("%s:%d", parsed.hostname, parsed.port)
			if !seenHTTP[key] {
				seenHTTP[key] = true
				httpRules = append(httpRules, &portalsv1.EgressRule{
					Http: &portalsv1.HttpRule{
						Hostnames: []string{parsed.hostname},
						Ports: &portalsv1.Ports{
							Numbers: []int32{parsed.port},
						},
					},
				})
			}
		} else {
			if !seenBare[parsed.hostname] {
				seenBare[parsed.hostname] = true
				bareNames = append(bareNames, parsed.hostname)
			}
		}
	}

	var rules []*portalsv1.EgressRule
	if len(bareNames) > 0 {
		rules = append(rules, &portalsv1.EgressRule{
			Https: &portalsv1.HttpsRule{
				Hostnames: bareNames,
			},
		})
	}
	rules = append(rules, httpRules...)

	policy := &portalsv1.EgressPolicy{
		Rules: rules,
	}
	if err := policy.Validate(); err != nil {
		return nil, fmt.Errorf("invalid egress policy: %w", err)
	}
	return policy, nil
}

func repoHost(repoURL string) string {
	raw := strings.TrimSpace(repoURL)
	if raw == "" {
		return ""
	}
	if strings.Contains(raw, "@") && strings.Contains(raw, ":") && !strings.Contains(raw, "://") {
		at := strings.Index(raw, "@")
		colon := strings.Index(raw, ":")
		if colon > at {
			return raw[at+1 : colon]
		}
	}
	if !strings.Contains(raw, "://") {
		if strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, ".") {
			return ""
		}
		raw = "https://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	if u.Scheme == "file" {
		return ""
	}
	if u.Scheme == "http" {
		if u.Host != "" {
			return "http://" + u.Host
		}
		return ""
	}
	h := u.Hostname()
	if h != "" {
		return h
	}
	return u.Host
}

// HostListPolicyFactory returns a [PolicyFactory] that builds policies from
// hosts and the repository host in each [PolicyRequest]. It deduplicates
// entries and delegates rule construction to [PolicyForHosts]. Local paths,
// file URLs, and empty repository URLs contribute no additional host.
func HostListPolicyFactory(hosts []string) PolicyFactory {
	return func(ctx context.Context, req PolicyRequest) (*portalsv1.EgressPolicy, error) {
		var combined []string
		seen := make(map[string]bool)
		for _, h := range hosts {
			if h != "" && !seen[h] {
				seen[h] = true
				combined = append(combined, h)
			}
		}
		if h := repoHost(req.RepoURL); h != "" && !seen[h] {
			seen[h] = true
			combined = append(combined, h)
		}
		return PolicyForHosts(combined)
	}
}

// PolicyHostnames extracts the distinct hostnames from the HTTPS, HTTP, and
// TLS passthrough rules in policy. It preserves first-seen order. It returns
// nil when policy is nil.
func PolicyHostnames(policy *portalsv1.EgressPolicy) []string {
	if policy == nil {
		return nil
	}
	var hosts []string
	seen := make(map[string]bool)
	for _, r := range policy.GetRules() {
		var list []string
		if r.GetHttps() != nil {
			list = r.GetHttps().GetHostnames()
		} else if r.GetHttp() != nil {
			list = r.GetHttp().GetHostnames()
		} else if r.GetTlsPassthrough() != nil {
			list = r.GetTlsPassthrough().GetHostnames()
		}
		for _, h := range list {
			if !seen[h] {
				seen[h] = true
				hosts = append(hosts, h)
			}
		}
	}
	return hosts
}
