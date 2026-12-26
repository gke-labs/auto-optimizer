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

// Package session runs the agentic conversation loop between an LLM and an
// Agent Sandbox. It sends messages to the LLM, executes requested tool calls
// inside a Kubernetes sandbox, and persists session transcripts and filesystem
// snapshots. Both the interactive CLI and background controllers use this
// package. This package derives from
// kubernetes-sigs/agent-sandbox/examples/sandboxed-tools at commit
// f83f2d87c1aeeb90407d8cfe9a0c1fad74044304.
package session

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/client-go/util/retry"

	"github.com/gke-labs/auto-optimizer/pkg/llm"
	"github.com/gke-labs/auto-optimizer/pkg/scoped"
	"github.com/gke-labs/auto-optimizer/pkg/tools"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	agentsclientset "sigs.k8s.io/agent-sandbox/clients/k8s/clientset/versioned"
	processv1 "sigs.k8s.io/agent-sandbox/packages/sandboxd/spec/process/v1"
)

var (
	// ErrMaxTurns reports that a turn cannot start another LLM call because the
	// session or shared [TurnBudget] reached its configured turn limit.
	ErrMaxTurns = errors.New("maximum turns reached")

	// ErrSandboxExpired reports that a Kubernetes Sandbox resource no longer
	// exists or passed its configured shutdown time. [Sandbox.CheckAlive] and
	// [Sandbox.CheckAliveAndExtendLifecycle] wrap this sentinel.
	ErrSandboxExpired = errors.New("sandbox expired or deleted")

	// ErrSessionFinished reports that a tool requested the session to stop. The
	// session loop appends the tool response and returns this sentinel to end
	// the current turn instead of retrying or reporting a tool failure.
	ErrSessionFinished = errors.New("session finished")

	// ErrSessionWaiting reports that a tool yielded control so the session can
	// wait durably. The session loop returns this sentinel immediately without
	// appending a tool response so the caller can suspend and resume the turn
	// later.
	ErrSessionWaiting = errors.New("session waiting")

	// ErrPodNotFound reports that the pod backing a [Sandbox] has no known name
	// or does not exist yet in Kubernetes. [Sandbox.PodUID] wraps this sentinel.
	ErrPodNotFound = errors.New("sandbox pod not found")
)

// SandboxInactivityTimeout sets the default lifetime from creation or last
// activity before Kubernetes deletes an idle sandbox.
const SandboxInactivityTimeout = 5 * time.Minute

// DefaultToolTimeout sets the default maximum duration for a single tool
// invocation so hung commands fail fast instead of blocking the agent loop.
const DefaultToolTimeout = 2 * time.Minute

// DefaultSandboxdImage names the fallback init container image that supplies
// the sandboxd binary when [RunOptions.SandboxdImage] is empty. It matches the
// image that dev/tasks/deploy-to-kube builds and loads into kind.
const DefaultSandboxdImage = "auto-optimizer.local/sandboxd:dev"

// PortalInterceptLabel names the pod template label key that opts a sandbox
// pod into service-portals transparent network interception. Setting this label
// to "true" enables interception.
const PortalInterceptLabel = "service-portal.gke.io/intercept"

// ProcessClientFactory creates a [processv1.ProcessServiceClient] for sb and
// returns an optional cleanup function that [Sandbox.Close] invokes. Tests pass
// a custom factory to [SandboxClient.SetProcessClientFactory] to connect to
// fake sandboxd servers without cluster networking or port-forwarding.
type ProcessClientFactory func(ctx context.Context, sb *Sandbox) (processv1.ProcessServiceClient, func(), error)

// SandboxClient manages Kubernetes Sandbox resources and tracks active
// [Sandbox] handles in the current process.
type SandboxClient struct {
	agentsClient agentsclientset.Interface
	coreClient   corev1client.CoreV1Interface
	restConfig   *rest.Config
	connectivity string

	processClientFactory ProcessClientFactory

	// mutex guards the mutable values below
	mutex sync.Mutex

	// sandboxes is a map of sandboxes we have created and not yet deleted.
	sandboxes map[types.NamespacedName]*Sandbox
}

// SetProcessClientFactory installs f as the factory that [Sandbox] instances
// use when initializing their sandboxd client. Passing nil restores default
// cluster connectivity over pod IP or port-forwarding.
func (c *SandboxClient) SetProcessClientFactory(f ProcessClientFactory) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	c.processClientFactory = f
}

// NewSandboxClientWithClients returns a [SandboxClient] using the given
// agent-sandbox and core Kubernetes clients. Tests use it to inject fake
// clientsets without a [rest.Config], SPDY port-forwarding, or environment
// connectivity overrides.
func NewSandboxClientWithClients(agentsClient agentsclientset.Interface, coreClient corev1client.CoreV1Interface) *SandboxClient {
	return &SandboxClient{
		agentsClient: agentsClient,
		coreClient:   coreClient,
		sandboxes:    make(map[types.NamespacedName]*Sandbox),
	}
}

// GetRESTConfig loads a Kubernetes [rest.Config] for cluster access. It tries
// standard kubeconfig loading rules such as KUBECONFIG first and falls back to
// in-cluster service account configuration when kubeconfig loading fails.
func GetRESTConfig() (*rest.Config, error) {
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	configOverrides := &clientcmd.ConfigOverrides{}
	kubeConfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, configOverrides)
	restConfig, err := kubeConfig.ClientConfig()
	if err == nil {
		return restConfig, nil
	}
	restConfig, inClusterErr := rest.InClusterConfig()
	if inClusterErr == nil {
		return restConfig, nil
	}
	return nil, fmt.Errorf("failed to load kubeconfig (%v) or in-cluster config (%w)", err, inClusterErr)
}

// NewSandboxClient returns a [SandboxClient] with Kubernetes clients built from
// restConfig. It reads AO_SANDBOX_CONNECTIVITY from the environment to control
// whether sandboxes connect via pod IP, SPDY port-forwarding, or automatic
// fallback.
func NewSandboxClient(restConfig *rest.Config) (*SandboxClient, error) {
	httpClient, err := rest.HTTPClientFor(restConfig)
	if err != nil {
		return nil, fmt.Errorf("failed to create kubernetes HTTP client: %w", err)
	}

	agentsCS, err := agentsclientset.NewForConfigAndClient(restConfig, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create client for kubernetes agent-sandbox types: %w", err)
	}

	coreClient, err := corev1client.NewForConfigAndClient(restConfig, httpClient)
	if err != nil {
		return nil, fmt.Errorf("failed to create core v1 client: %w", err)
	}

	return &SandboxClient{
		agentsClient: agentsCS,
		coreClient:   coreClient,
		restConfig:   restConfig,
		connectivity: os.Getenv("AO_SANDBOX_CONNECTIVITY"),
		sandboxes:    make(map[types.NamespacedName]*Sandbox),
	}, nil
}

// TokenUsage tracks LLM token counts observed across a [Session].
type TokenUsage struct {
	// LastPromptTokens holds the prompt token count from the most recent LLM
	// response that reported a positive prompt count.
	LastPromptTokens int64

	// TotalPromptTokens holds the cumulative prompt token count reported across
	// LLM calls in the session.
	TotalPromptTokens int64

	// TotalCompletionTokens holds the cumulative completion token count
	// reported across LLM calls in the session.
	TotalCompletionTokens int64
}

// Session holds the conversation transcript, token usage, and sandbox binding
// for one agentic session. [Harness.NewSession] and [Harness.LoadSession]
// construct sessions backed by a [Store] and a [SandboxOwner].
type Session struct {
	// Name uniquely identifies the session in its [Store] and names its
	// default sandbox and snapshot directory.
	Name string

	// client is the sandbox client to use to interact with the cluster
	client *SandboxClient

	// HomeDir names the home directory inside the sandbox. Without a workspace
	// claim, Kubernetes mounts an emptyDir volume at HomeDir and
	// [Session.SnapshotFS] and [Session.RestoreFS] persist its contents across
	// sandbox restarts. With a workspace claim, Kubernetes mounts the claim's
	// home subpath at HomeDir so files persist across sandboxes without
	// snapshot or restore steps.
	HomeDir string

	// stateDir is the root directory for session state and snapshots.
	stateDir string

	// sessionStore is the store for session state.
	sessionStore Store

	// Metadata records the session's lineage, toolset, and run association.
	// The store persists Metadata when it creates the session. Legacy sessions
	// recorded before metadata existed leave Metadata at its zero value.
	Metadata Metadata

	// messagesMu protects messages against concurrent reads (e.g. Messages())
	// while a turn is in flight (AddMessages).
	messagesMu sync.RWMutex

	// messages is a list of all the messages in the current session chat.
	messages []llm.Message

	usageMu sync.RWMutex
	usage   TokenUsage

	// sandboxID is the ID of the sandbox we use.
	// Note that the sandbox does not always exist (for example, when idle)
	sandboxID types.NamespacedName

	ownerMu      sync.Mutex
	sandboxOwner *SandboxOwner
	harness      *Harness
}

// SetSandboxOwner assigns owner as s's [SandboxOwner]. When owner is non-nil
// and has no harness yet, SetSandboxOwner binds owner to s's [Harness].
func (s *Session) SetSandboxOwner(owner *SandboxOwner) {
	s.ownerMu.Lock()
	defer s.ownerMu.Unlock()
	s.sandboxOwner = owner
	if owner != nil && owner.harness == nil {
		owner.harness = s.harness
	}
}

// SandboxOwner returns s's [SandboxOwner]. When none is assigned yet, it lazily
// creates a standalone owner named after s.Name with lifecycle extension
// enabled and [Session.RestoreFS] configured as its restorer.
func (s *Session) SandboxOwner() *SandboxOwner {
	s.ownerMu.Lock()
	defer s.ownerMu.Unlock()
	if s.sandboxOwner == nil {
		s.sandboxOwner = s.newAloneSandboxOwner()
	}
	return s.sandboxOwner
}

// newAloneSandboxOwner builds the SandboxOwner for a session that is alone.
func (s *Session) newAloneSandboxOwner() *SandboxOwner {
	owner := NewSandboxOwner(s.harness)
	owner.SetCreateSandboxOptions(CreateSandboxOptions{
		Name:            s.Name,
		ExtendLifecycle: true,
	})
	owner.SetSandboxRestorer(func(ctx context.Context, sb *Sandbox) error {
		return s.RestoreFS(ctx, sb)
	})
	return owner
}

// ActiveSandbox returns the currently bound [Sandbox] from
// [Session.SandboxOwner], or nil when no sandbox is active.
func (s *Session) ActiveSandbox() *Sandbox {
	return s.SandboxOwner().ActiveSandbox()
}

// SetCreateSandboxOptions forwards opts to
// [SandboxOwner.SetCreateSandboxOptions] on s's [SandboxOwner].
func (s *Session) SetCreateSandboxOptions(opts CreateSandboxOptions) {
	s.SandboxOwner().SetCreateSandboxOptions(opts)
}

// SetSandboxPreparer forwards fn to [SandboxOwner.SetSandboxPreparer] on s's
// [SandboxOwner].
func (s *Session) SetSandboxPreparer(fn func(ctx context.Context, sb *Sandbox) error) {
	s.SandboxOwner().SetSandboxPreparer(fn)
}

// HasWorkspaceClaim reports whether s's [SandboxOwner] configures a workspace
// claim for sandbox creation.
func (s *Session) HasWorkspaceClaim() bool {
	return s.SandboxOwner().HasWorkspaceClaim()
}

// SetActiveSandbox binds sb on s's [SandboxOwner] via
// [SandboxOwner.SetActiveSandbox]. When sb is non-nil, it also updates s's
// target sandbox identifier to match sb.
func (s *Session) SetActiveSandbox(sb *Sandbox) {
	s.SandboxOwner().SetActiveSandbox(sb)
	if sb != nil {
		s.sandboxID = sb.NamespacedName()
	}
}

// Messages returns a copy of the messages in the session so far.
func (s *Session) Messages() []llm.Message {
	s.messagesMu.RLock()
	defer s.messagesMu.RUnlock()
	return slices.Clone(s.messages)
}

// HasSessionMessage reports whether the session transcript already contains a
// message with the given SessionMessage identifier.
func (s *Session) HasSessionMessage(id string) bool {
	if id == "" {
		return false
	}
	s.messagesMu.RLock()
	defer s.messagesMu.RUnlock()
	for i := range s.messages {
		if s.messages[i].SessionMessageID == id {
			return true
		}
	}
	return false
}

// TokenUsage returns the LLM token counts observed for the session.
func (s *Session) TokenUsage() TokenUsage {
	s.usageMu.RLock()
	defer s.usageMu.RUnlock()
	return s.usage
}

// SetTokenUsage replaces s's recorded [TokenUsage] counters. Callers use it
// when resuming a session whose token counts come from external state.
func (s *Session) SetTokenUsage(usage TokenUsage) {
	s.usageMu.Lock()
	defer s.usageMu.Unlock()
	s.usage = usage
}

func (s *Session) recordTokenUsage(u *llm.TokenUsage) {
	if u == nil {
		return
	}
	s.usageMu.Lock()
	defer s.usageMu.Unlock()
	if u.PromptTokens > 0 {
		s.usage.LastPromptTokens = u.PromptTokens
		s.usage.TotalPromptTokens += u.PromptTokens
	}
	if u.CompletionTokens > 0 {
		s.usage.TotalCompletionTokens += u.CompletionTokens
	}
}

// AddMessages persists messages to s's [Store] and then appends them to s's
// in-memory transcript. When persistence fails, it returns an error without
// modifying the in-memory transcript.
func (s *Session) AddMessages(ctx context.Context, messages ...llm.Message) error {
	if err := s.sessionStore.AppendMessages(ctx, s.Name, messages...); err != nil {
		return fmt.Errorf("failed to persist messages: %w", err)
	}
	s.messagesMu.Lock()
	s.messages = append(s.messages, messages...)
	s.messagesMu.Unlock()

	return nil
}

// PodInfo holds cached metadata for the Kubernetes pod backing a [Sandbox].
// [Sandbox] publishes immutable snapshots so concurrent readers never block
// gRPC connection setup.
//
// +immutable
type PodInfo struct {
	// Name holds the Kubernetes pod name backing the sandbox.
	Name string

	// IP holds the IP address of the backing pod for direct sandboxd
	// connections.
	IP string
}

// Sandbox manages a handle to a Kubernetes Sandbox resource and its lazy gRPC
// connection to sandboxd. It implements [tools.Sandbox] by executing commands
// inside the sandbox container. Callers should release local connections with
// [Sandbox.Close] or delete the resource through [SandboxClient.DeleteSandbox].
type Sandbox struct {
	client *SandboxClient

	id  types.NamespacedName
	uid types.UID

	// podInfo publishes immutable pod metadata lock-free so reads and updates
	// never contend on grpcMu.
	podInfo atomic.Pointer[PodInfo]

	signingKey            ed25519.PrivateKey
	audience              string
	controlPlaneNamespace string

	// grpcMu guards gRPC connection and process client initialization
	grpcMu          sync.Mutex
	grpcConn        *grpc.ClientConn
	processClient   processv1.ProcessServiceClient
	portForwardStop func()

	// created is true if we have created the sandbox (and not deleted it)
	created bool
}

// NamespacedName returns the Kubernetes namespace and name of the Sandbox
// resource.
func (s *Sandbox) NamespacedName() types.NamespacedName {
	return s.id
}

// SandboxName returns the Kubernetes name of the Sandbox resource.
func (s *Sandbox) SandboxName() string {
	return s.id.Name
}

// PodInfo returns the cached metadata for the pod backing s. It returns a zero
// [PodInfo] when s has no cached pod metadata yet.
func (s *Sandbox) PodInfo() PodInfo {
	if info := s.podInfo.Load(); info != nil {
		return *info
	}
	return PodInfo{}
}

// PodNamespacedName returns the namespace of s paired with the cached backing
// pod name from [Sandbox.PodInfo]. The returned Name is empty until
// [Sandbox.SetPodInfo] or [Sandbox.WaitForReady] records a pod name.
func (s *Sandbox) PodNamespacedName() types.NamespacedName {
	return types.NamespacedName{
		Namespace: s.id.Namespace,
		Name:      s.PodInfo().Name,
	}
}

// PodUID fetches the backing Kubernetes pod through s's core client and returns
// its UID. It looks up the cached pod name from [Sandbox.PodNamespacedName] and
// falls back to [Sandbox.SandboxName] when the cached name is empty. It wraps
// [ErrPodNotFound] when both names are empty or Kubernetes reports NotFound. It
// also returns an error when s or its core client is nil or the pod has an
// empty UID.
func (s *Sandbox) PodUID(ctx context.Context) (types.UID, error) {
	if s == nil {
		return "", errors.New("sandbox is nil")
	}

	coreClient := s.coreClient()
	if coreClient == nil {
		return "", errors.New("kubernetes core client not available")
	}

	podName := s.PodNamespacedName().Name
	if podName == "" {
		podName = s.id.Name
	}
	if podName == "" {
		return "", fmt.Errorf("%w: sandbox pod name is empty", ErrPodNotFound)
	}

	pod, err := coreClient.Pods(s.id.Namespace).Get(ctx, podName, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return "", fmt.Errorf("%w: pod %s/%s does not exist yet: %w", ErrPodNotFound, s.id.Namespace, podName, err)
		}
		return "", fmt.Errorf("getting pod %s/%s: %w", s.id.Namespace, podName, err)
	}
	if pod.UID == "" {
		return "", fmt.Errorf("pod %s/%s has no UID", s.id.Namespace, podName)
	}
	return pod.UID, nil
}

// Close closes any active gRPC connection to sandboxd, clears the cached
// process client, and stops any active port-forward or custom cleanup function.
// It leaves the Kubernetes Sandbox resource running.
func (s *Sandbox) Close() error {
	s.grpcMu.Lock()
	defer s.grpcMu.Unlock()

	var errs []error
	if s.grpcConn != nil {
		if err := s.grpcConn.Close(); err != nil {
			errs = append(errs, err)
		}
		s.grpcConn = nil
	}
	s.processClient = nil
	if s.portForwardStop != nil {
		s.portForwardStop()
		s.portForwardStop = nil
	}
	return errors.Join(errs...)
}

// ExtendLifecycle sets Spec.ShutdownTime on the Kubernetes Sandbox resource to
// inactivityTimeout from the current time. It retries Kubernetes update
// conflicts and returns an error when s has no agent-sandbox client.
func (s *Sandbox) ExtendLifecycle(ctx context.Context, inactivityTimeout time.Duration) error {
	agentsClient := s.agentsClient()
	if agentsClient == nil {
		return errors.New("agentsClient not available")
	}

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		// Fetch latest spec
		latest, err := agentsClient.AgentsV1beta1().Sandboxes(s.id.Namespace).Get(ctx, s.id.Name, metav1.GetOptions{})
		if err != nil {
			return err
		}

		// Update ShutdownTime
		latest.Spec.ShutdownTime = &metav1.Time{Time: time.Now().Add(inactivityTimeout)}

		_, err = agentsClient.AgentsV1beta1().Sandboxes(s.id.Namespace).Update(ctx, latest, metav1.UpdateOptions{})
		if err != nil {
			return err
		}

		return nil
	})
}

// CheckAlive verifies that the Kubernetes Sandbox resource still exists and
// that now is not after its Spec.ShutdownTime. It wraps [ErrSandboxExpired]
// when Kubernetes reports NotFound or now is after Spec.ShutdownTime. It also
// returns an error when s has no agent-sandbox client.
func (s *Sandbox) CheckAlive(ctx context.Context, now time.Time) error {
	_, err := s.getAliveSandbox(ctx, now)
	return err
}

func (s *Sandbox) getAliveSandbox(ctx context.Context, now time.Time) (*sandboxv1beta1.Sandbox, error) {
	agentsClient := s.agentsClient()
	if agentsClient == nil {
		return nil, errors.New("agentsClient not available")
	}

	latest, err := agentsClient.AgentsV1beta1().Sandboxes(s.id.Namespace).Get(ctx, s.id.Name, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return nil, fmt.Errorf("%w: sandbox %s not found in namespace %s", ErrSandboxExpired, s.id.Name, s.id.Namespace)
		}
		return nil, err
	}

	if latest.Spec.ShutdownTime != nil && now.After(latest.Spec.ShutdownTime.Time) {
		return nil, fmt.Errorf("%w: sandbox %s expired at %s", ErrSandboxExpired, s.id.Name, latest.Spec.ShutdownTime.Time)
	}

	return latest, nil
}

// CheckAliveAndExtendLifecycle checks that the Kubernetes Sandbox resource is
// alive at now and sets its Spec.ShutdownTime to now plus inactivityTimeout. It
// wraps [ErrSandboxExpired] when Kubernetes reports NotFound or now is after
// Spec.ShutdownTime. It retries Kubernetes update conflicts and returns an
// error when s has no agent-sandbox client.
func (s *Sandbox) CheckAliveAndExtendLifecycle(ctx context.Context, now time.Time, inactivityTimeout time.Duration) error {
	agentsClient := s.agentsClient()
	if agentsClient == nil {
		return errors.New("agentsClient not available")
	}

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		latest, err := s.getAliveSandbox(ctx, now)
		if err != nil {
			return err
		}

		latest.Spec.ShutdownTime = &metav1.Time{Time: now.Add(inactivityTimeout)}
		_, err = agentsClient.AgentsV1beta1().Sandboxes(s.id.Namespace).Update(ctx, latest, metav1.UpdateOptions{})
		return err
	})
}

func (s *Sandbox) coreClient() corev1client.CoreV1Interface {
	if s.client != nil {
		return s.client.coreClient
	}
	return nil
}

func (s *Sandbox) agentsClient() agentsclientset.Interface {
	if s.client != nil {
		return s.client.agentsClient
	}
	return nil
}

// WaitForReady polls the Kubernetes Sandbox resource until its Ready condition
// becomes True or a 3-minute timeout elapses. Once ready, it caches the pod
// name and first reported pod IP via [Sandbox.SetPodInfo]. While waiting, it
// inspects pod container statuses on each poll to fail fast on image pull
// errors. It returns an error when s has no agent-sandbox client, ctx ends,
// polling fails, or the timeout elapses.
func (s *Sandbox) WaitForReady(ctx context.Context) error {
	agentsClient := s.agentsClient()
	if agentsClient == nil {
		return errors.New("no agentsClient available on sandbox")
	}

	check := func() (bool, error) {
		latest, err := agentsClient.AgentsV1beta1().Sandboxes(s.NamespacedName().Namespace).Get(ctx, s.NamespacedName().Name, metav1.GetOptions{})
		if err != nil {
			return false, fmt.Errorf("error polling state of sandbox: %w", err)
		}
		ready := false
		for _, cond := range latest.Status.Conditions {
			if cond.Type == string(sandboxv1beta1.SandboxConditionReady) && cond.Status == metav1.ConditionTrue {
				ready = true
				break
			}
		}
		if ready {
			podIP := ""
			if len(latest.Status.PodIPs) > 0 {
				podIP = latest.Status.PodIPs[0]
			}
			s.SetPodInfo(latest.Name, podIP)
			return true, nil
		}
		if err := s.checkPodImagePullStatus(ctx); err != nil {
			return false, err
		}
		return false, nil
	}

	if isReady, err := check(); isReady {
		return nil
	} else if err != nil {
		return err
	}

	timeout := time.After(3 * time.Minute)
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

readyLoop:
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout:
			return fmt.Errorf("timed out waiting for Sandbox %s to become ready", s.SandboxName())
		case <-ticker.C:
			isReady, err := check()
			if err != nil {
				return err
			}
			if isReady {
				break readyLoop
			}
		}
	}
	return nil
}

// SetPodInfo atomically updates the pod name and IP cached on s. Empty
// arguments leave the corresponding cached field unchanged so callers can
// update either value independently.
func (s *Sandbox) SetPodInfo(podName, podIP string) {
	if podName == "" && podIP == "" {
		return
	}
	for {
		cur := s.podInfo.Load()
		var next PodInfo
		if cur != nil {
			next = *cur
		}
		if podName != "" {
			next.Name = podName
		}
		if podIP != "" {
			next.IP = podIP
		}
		if cur != nil && next == *cur {
			return
		}
		if s.podInfo.CompareAndSwap(cur, &next) {
			return
		}
	}
}

// CheckPodImagePullStatus inspects the backing pod's init, regular, and
// ephemeral container statuses for ImagePullBackOff or ErrImagePull. When a
// container fails to pull its image, it returns an error enriched with details
// from pod events when available. It returns nil when s has no core client, the
// pod lookup fails, or no container reports an image pull failure.
func (s *Sandbox) CheckPodImagePullStatus(ctx context.Context) error {
	return s.checkPodImagePullStatus(ctx)
}

// checkPodImagePullStatus inspects the backing Pod's container statuses to fail fast
// if any container is stuck in ImagePullBackOff or ErrImagePull.
func (s *Sandbox) checkPodImagePullStatus(ctx context.Context) error {
	coreClient := s.coreClient()
	if coreClient == nil {
		return nil
	}

	pod, err := coreClient.Pods(s.NamespacedName().Namespace).Get(ctx, s.NamespacedName().Name, metav1.GetOptions{})
	if err != nil {
		return nil
	}

	allStatuses := make([]corev1.ContainerStatus, 0, len(pod.Status.InitContainerStatuses)+len(pod.Status.ContainerStatuses)+len(pod.Status.EphemeralContainerStatuses))
	allStatuses = append(allStatuses, pod.Status.InitContainerStatuses...)
	allStatuses = append(allStatuses, pod.Status.ContainerStatuses...)
	allStatuses = append(allStatuses, pod.Status.EphemeralContainerStatuses...)

	for _, cs := range allStatuses {
		if cs.State.Waiting != nil {
			reason := cs.State.Waiting.Reason
			if reason == "ImagePullBackOff" || reason == "ErrImagePull" {
				msg := cs.State.Waiting.Message
				if evMsg := s.getPodPullEventMessage(ctx, pod); evMsg != "" {
					msg = evMsg
				}
				if msg == "" {
					msg = reason
				}
				return fmt.Errorf("failed to pull image for container %q in pod %s (%s): %s", cs.Name, pod.Name, reason, msg)
			}
		}
	}

	return nil
}

// getPodPullEventMessage searches for an event associated with the pod that describes an image pull failure.
func (s *Sandbox) getPodPullEventMessage(ctx context.Context, pod *corev1.Pod) string {
	coreClient := s.coreClient()
	if coreClient == nil {
		return ""
	}
	events, err := coreClient.Events(pod.Namespace).List(ctx, metav1.ListOptions{
		FieldSelector: fmt.Sprintf("involvedObject.name=%s", pod.Name),
	})
	if err != nil || events == nil {
		return ""
	}

	// Look backwards from the newest events for a detailed pull failure message.
	for i := len(events.Items) - 1; i >= 0; i-- {
		ev := events.Items[i]
		if ev.InvolvedObject.Name != "" && ev.InvolvedObject.Name != pod.Name {
			continue
		}
		if strings.Contains(ev.Message, "Failed to pull image") || strings.Contains(ev.Message, "rpc error") {
			return ev.Message
		}
	}

	// Fall back to any Warning event for image pull.
	for i := len(events.Items) - 1; i >= 0; i-- {
		ev := events.Items[i]
		if ev.InvolvedObject.Name != "" && ev.InvolvedObject.Name != pod.Name {
			continue
		}
		if ev.Type == corev1.EventTypeWarning && (ev.Reason == "Failed" || ev.Reason == "FailedToPullImage" || ev.Reason == "ErrImagePull" || ev.Reason == "ImagePullBackOff") {
			if ev.Message != "" {
				return ev.Message
			}
		}
	}

	return ""
}

// startPortForward establishes a SPDY port-forward to targetPort on the sandbox pod,
// returning the local forwarded port number and a function to stop the forwarding tunnel.
//
// Why this is needed:
// While in-cluster services (such as the `ao serve` deployment running in ao-system) can dial
// sandbox pod IPs directly on port 9090, the `ao` binary is also run as a CLI tool (`ao session run`,
// `ao session send`). When executed outside the cluster (e.g. from developer workstations,
// laptops, dev containers, or CI test harnesses), cluster pod CIDRs (such as 10.244.0.0/16 in
// kind) are unrouted and unreachable directly from the host. In those out-of-cluster scenarios,
// startPortForward tunnels traffic to sandboxd through the Kubernetes API server and kubelet.
func (s *Sandbox) startPortForward(ctx context.Context, targetPort int) (int, func(), error) {
	var coreClient corev1client.CoreV1Interface
	var restConfig *rest.Config
	if s.client != nil {
		coreClient = s.client.coreClient
		restConfig = s.client.restConfig
	}
	if coreClient == nil || restConfig == nil {
		return 0, nil, errors.New("kubernetes client is not available for port-forwarding")
	}

	podName := s.PodNamespacedName().Name
	if podName == "" {
		podName = s.id.Name
	}
	namespace := s.id.Namespace

	req := coreClient.RESTClient().Post().
		Resource("pods").
		Namespace(namespace).
		Name(podName).
		SubResource("portforward")

	transport, upgrader, err := spdy.RoundTripperFor(restConfig)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to create SPDY round tripper: %w", err)
	}

	dialer := spdy.NewDialer(upgrader, &http.Client{Transport: transport}, "POST", req.URL())
	stopChan := make(chan struct{})
	readyChan := make(chan struct{})

	ports := []string{fmt.Sprintf("0:%d", targetPort)}
	var out, errOut bytes.Buffer

	fw, err := portforward.New(dialer, ports, stopChan, readyChan, &out, &errOut)
	if err != nil {
		return 0, nil, fmt.Errorf("failed to create port-forwarder: %w", err)
	}

	errChan := make(chan error, 1)
	go func() {
		errChan <- fw.ForwardPorts()
	}()

	select {
	case <-readyChan:
	case pfErr := <-errChan:
		close(stopChan)
		return 0, nil, fmt.Errorf("port-forward failed to start: %w (stderr: %s)", pfErr, errOut.String())
	case <-time.After(30 * time.Second):
		close(stopChan)
		return 0, nil, fmt.Errorf("timed out waiting for port-forward to be ready (stderr: %s)", errOut.String())
	case <-ctx.Done():
		close(stopChan)
		return 0, nil, ctx.Err()
	}

	forwardedPorts, err := fw.GetPorts()
	if err != nil || len(forwardedPorts) == 0 {
		close(stopChan)
		return 0, nil, fmt.Errorf("failed to get forwarded ports: %w", err)
	}

	localPort := int(forwardedPorts[0].Local)
	var stopOnce sync.Once
	stopFn := func() {
		stopOnce.Do(func() {
			close(stopChan)
		})
	}

	return localPort, stopFn, nil
}

// resolveTarget determines the gRPC address for reaching sandboxd.
//
// Connectivity behavior:
//  1. In-cluster: When ao runs inside Kubernetes, podIP is directly routable. resolveTarget
//     dials podIP:9090 directly without port-forward overhead.
//  2. Out-of-cluster: When running outside the cluster (developer laptops, CLI session runs,
//     or e2e tests), dialing podIP directly times out, so resolveTarget transparently falls back
//     to establishing a SPDY port-forwarding tunnel via startPortForward.
//
// Can also be explicitly forced via AO_SANDBOX_CONNECTIVITY ("pod-ip" or "port-forward").
func (s *Sandbox) resolveTarget(ctx context.Context) (string, func(), error) {
	connMode := ""
	if s.client != nil {
		connMode = s.client.connectivity
	}

	info := s.PodInfo()
	podName, podIP := info.Name, info.IP
	if podIP == "" && s.coreClient() != nil {
		if podName == "" {
			podName = s.id.Name
		}
		pod, err := s.coreClient().Pods(s.id.Namespace).Get(ctx, podName, metav1.GetOptions{})
		if err == nil && pod != nil && pod.Status.PodIP != "" {
			podIP = pod.Status.PodIP
			s.SetPodInfo("", podIP)
		}
	}

	if connMode == "pod-ip" {
		if podIP == "" {
			return "", nil, fmt.Errorf("sandbox pod IP not found for %s", s.id)
		}
		return net.JoinHostPort(podIP, "9090"), nil, nil
	}

	if connMode == "port-forward" {
		localPort, stopFn, err := s.startPortForward(ctx, 9090)
		if err != nil {
			return "", nil, err
		}
		return fmt.Sprintf("127.0.0.1:%d", localPort), stopFn, nil
	}

	// Auto-detection: test direct Pod IP connection first with a brief timeout.
	if podIP != "" {
		dialer := net.Dialer{Timeout: 300 * time.Millisecond}
		conn, dialErr := dialer.DialContext(ctx, "tcp", net.JoinHostPort(podIP, "9090"))
		if dialErr != nil {
			// Pod IP was unreachable directly (e.g. outside cluster); fall through to port-forwarding.
		} else {
			if closeErr := conn.Close(); closeErr != nil {
				scoped.Log(ctx).V(2).Info("failed to close probe connection", "error", closeErr)
			}
			return net.JoinHostPort(podIP, "9090"), nil, nil
		}
	}

	// Direct Pod IP connection was unreachable (e.g. outside the cluster). Fall back to port-forwarding.
	localPort, stopFn, err := s.startPortForward(ctx, 9090)
	if err != nil {
		return "", nil, err
	}
	return fmt.Sprintf("127.0.0.1:%d", localPort), stopFn, nil
}

// ensureClient initializes the gRPC client to sandboxd if it is not already connected.
func (s *Sandbox) ensureClient(ctx context.Context) error {
	s.grpcMu.Lock()
	defer s.grpcMu.Unlock()

	if s.processClient != nil {
		return nil
	}

	var client *SandboxClient
	if s.client != nil {
		client = s.client
	}

	if client != nil && client.processClientFactory != nil {
		pClient, stopFn, err := client.processClientFactory(ctx, s)
		if err != nil {
			return fmt.Errorf("creating process client: %w", err)
		}
		s.processClient = pClient
		s.portForwardStop = stopFn
		return nil
	}

	target, stopFn, err := s.resolveTarget(ctx)
	if err != nil {
		return fmt.Errorf("resolving sandbox endpoint: %w", err)
	}

	var dialOpts []grpc.DialOption
	dialOpts = append(dialOpts,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(32*1024*1024)),
	)

	if len(s.signingKey) > 0 {
		key := s.signingKey
		aud := s.audience
		if aud == "" {
			aud = fmt.Sprintf("%s/%s", s.id.Namespace, s.id.Name)
		}
		dialOpts = append(dialOpts,
			grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
				token, err := MintSandboxToken(key, aud, 5*time.Minute)
				if err != nil {
					return fmt.Errorf("signing sandboxd token: %w", err)
				}
				ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
				return invoker(ctx, method, req, reply, cc, callOpts...)
			}),
			grpc.WithStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, callOpts ...grpc.CallOption) (grpc.ClientStream, error) {
				token, err := MintSandboxToken(key, aud, 5*time.Minute)
				if err != nil {
					return nil, fmt.Errorf("signing sandboxd token: %w", err)
				}
				ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+token)
				return streamer(ctx, desc, cc, method, callOpts...)
			}),
		)
	}

	conn, err := grpc.NewClient(target, dialOpts...)
	if err != nil {
		if stopFn != nil {
			stopFn()
		}
		return fmt.Errorf("creating gRPC client for %s: %w", target, err)
	}

	s.grpcConn = conn
	s.processClient = processv1.NewProcessServiceClient(conn)
	s.portForwardStop = stopFn
	return nil
}

// getProcessClient returns the active process client, or nil if the sandbox is closed.
func (s *Sandbox) getProcessClient() processv1.ProcessServiceClient {
	s.grpcMu.Lock()
	defer s.grpcMu.Unlock()
	return s.processClient
}

// execExecute executes a short-lived command synchronously via ProcessService.Execute.
// On context cancellation (such as tool timeout or turn cancellation), sandboxd's
// ProcessServer.Execute invokes killProcessGroupOnContextDone to terminate the entire
// process group with SIGKILL, ensuring clean cancellation on the unary path without
// requiring explicit client signal delivery.
func (s *Sandbox) execExecute(ctx context.Context, opts tools.ExecCommandOptions) (*tools.ExecCommandResult, error) {
	client := s.getProcessClient()
	if client == nil {
		return nil, fmt.Errorf("sandbox is closed")
	}

	req := &processv1.ExecuteRequest{
		Config: &processv1.ProcessConfig{
			Command: opts.Command,
		},
	}

	resp, err := client.Execute(ctx, req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, fmt.Errorf("sandboxd execute failed: %w", err)
	}

	return &tools.ExecCommandResult{
		ExitCode: int(resp.GetExitCode()),
		Stdout:   string(resp.GetStdout()),
		Stderr:   string(resp.GetStderr()),
	}, nil
}

// execStart executes a command via ProcessService.Start, streaming stdout/stderr events
// and delivering a cancellation signal if ctx expires or is cancelled.
func (s *Sandbox) execStart(ctx context.Context, opts tools.ExecCommandOptions) (*tools.ExecCommandResult, error) {
	// Hold onto this client for the entire execution so the stream, context,
	// stdin, and cancellation signal all operate on the same client even if
	// the Sandbox is closed concurrently.
	client := s.getProcessClient()
	if client == nil {
		return nil, fmt.Errorf("sandbox is closed")
	}

	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()

	stream, err := client.Start(streamCtx, &processv1.StartRequest{
		Config: &processv1.ProcessConfig{
			Command: opts.Command,
		},
	})
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, fmt.Errorf("sandboxd start failed: %w", err)
	}

	// The first event from sandboxd must be InitEvent containing the process ID.
	firstResp, err := stream.Recv()
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		return nil, fmt.Errorf("failed to receive init event from sandboxd: %w", err)
	}

	initEvent := firstResp.GetInit()
	if initEvent == nil {
		return nil, fmt.Errorf("expected InitEvent as first message, got: %v", firstResp)
	}
	pid := initEvent.GetProcessId()

	// Deliver SIGKILL to the remote process group when ctx ends during execution.
	// Unregistering the callback before return prevents a caller's deferred cancel from signaling an exited process.
	// Waiting on sigDone ensures any in-flight signal finishes before execStart returns.
	sendKill := func() {
		sigCtx, sigCancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer sigCancel()
		if _, sigErr := client.SendSignal(sigCtx, &processv1.SendSignalRequest{
			ProcessId: pid,
			Signal:    processv1.Signal_SIGNAL_SIGKILL,
		}); sigErr != nil {
			scoped.Log(ctx).V(2).Info("failed to deliver cancellation signal to sandboxd", "error", sigErr)
		}
	}
	sigDone := make(chan struct{})
	stopSig := context.AfterFunc(ctx, func() {
		defer close(sigDone)
		sendKill()
	})
	defer func() {
		if !stopSig() {
			<-sigDone
		} else if ctx.Err() != nil {
			sendKill()
		}
	}()

	// Feed standard input concurrently if provided.
	if opts.Stdin != nil {
		go func() {
			buf := make([]byte, 4096)
			for {
				if streamCtx.Err() != nil {
					return
				}

				n, readErr := opts.Stdin.Read(buf)
				if n > 0 {
					if _, wErr := client.WriteStdin(streamCtx, &processv1.WriteStdinRequest{
						ProcessId: pid,
						Payload: &processv1.WriteStdinRequest_Input{
							Input: buf[:n],
						},
					}); wErr != nil {
						return
					}
				}
				if readErr != nil {
					if errors.Is(readErr, io.EOF) && streamCtx.Err() == nil {
						if _, eofErr := client.WriteStdin(streamCtx, &processv1.WriteStdinRequest{
							ProcessId: pid,
							Payload: &processv1.WriteStdinRequest_Eof{
								Eof: &emptypb.Empty{},
							},
						}); eofErr != nil && streamCtx.Err() == nil {
							scoped.Log(streamCtx).V(2).Info("failed to send eof to sandboxd stdin", "error", eofErr)
						}
					}
					return
				}
			}
		}()
	}

	var stdoutBuf, stderrBuf bytes.Buffer
	stdoutWriter := opts.Stdout
	if stdoutWriter == nil {
		stdoutWriter = &stdoutBuf
	}
	stderrWriter := opts.Stderr
	if stderrWriter == nil {
		stderrWriter = &stderrBuf
	}

	exitCode := 0
	for {
		resp, recvErr := stream.Recv()
		if recvErr != nil {
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, fmt.Errorf("error reading sandboxd process stream: %w", recvErr)
		}

		switch ev := resp.GetEvent().(type) {
		case *processv1.StartResponse_Stdout:
			if len(ev.Stdout) > 0 {
				if _, err := stdoutWriter.Write(ev.Stdout); err != nil {
					return nil, fmt.Errorf("writing stdout: %w", err)
				}
			}
		case *processv1.StartResponse_Stderr:
			if len(ev.Stderr) > 0 {
				if _, err := stderrWriter.Write(ev.Stderr); err != nil {
					return nil, fmt.Errorf("writing stderr: %w", err)
				}
			}
		case *processv1.StartResponse_Exit:
			exitCode = int(ev.Exit.GetExitCode())
		default:
			scoped.Log(ctx).V(2).Info("received unknown event from sandboxd process stream", "event", resp.GetEvent())
		}
	}

	res := &tools.ExecCommandResult{
		ExitCode: exitCode,
	}
	if opts.Stdout == nil {
		res.Stdout = stdoutBuf.String()
	}
	if opts.Stderr == nil {
		res.Stderr = stderrBuf.String()
	}

	return res, nil
}

// ExecCommand runs a command inside the sandbox container via sandboxd,
// connecting lazily on first use. When opts omits Stdout or Stderr, it captures
// those streams and returns them in [tools.ExecCommandResult]. It returns
// non-zero process exit codes in the result rather than as errors. When ctx
// ends, it returns ctx.Err() even if an exit event arrives first because the
// cancellation signal caused the exit. When gRPC reports
// [codes.DeadlineExceeded] before ctx expires locally, it wraps
// [context.DeadlineExceeded] so callers can match timeouts with [errors.Is].
func (s *Sandbox) ExecCommand(ctx context.Context, opts tools.ExecCommandOptions) (*tools.ExecCommandResult, error) {
	if err := s.ensureClient(ctx); err != nil {
		return nil, err
	}

	var res *tools.ExecCommandResult
	var err error
	if opts.Stdin != nil || opts.Stdout != nil || opts.Stderr != nil || opts.Stream {
		res, err = s.execStart(ctx, opts)
	} else {
		res, err = s.execExecute(ctx, opts)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	if err != nil && status.Code(err) == codes.DeadlineExceeded {
		return nil, fmt.Errorf("%w: %w", context.DeadlineExceeded, err)
	}
	return res, err
}

// SetStateDir sets the root directory where s stores filesystem snapshots under
// <dir>/<session-name>/fs. Leaving it empty defaults to
// $HOME/.local/auto-optimizer.
func (s *Session) SetStateDir(dir string) {
	s.stateDir = dir
}

// getBackupDir gets the backup directory for the session.
// It creates the directory if it doesn't exist.
func (s *Session) getBackupDir() (string, error) {
	base := s.stateDir
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("failed to get user home directory: %w", err)
		}
		base = filepath.Join(home, ".local", "auto-optimizer")
	}
	dir := filepath.Join(base, s.Name, "fs")

	// Ensure the session's backup directory exists;
	// use mode 700 because it might contain sensitive data.
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", fmt.Errorf("failed to create backup directory: %w", err)
	}
	return dir, nil
}

// FindLatestBackup returns the path to the newest backup-*.tar.gz archive in
// s's backup directory, creating that directory and any missing parents with
// mode 0700 if needed. It selects the last archive in lexicographical order and
// returns an empty string with a nil error when no backups exist.
func (s *Session) FindLatestBackup() (string, error) {
	dir, err := s.getBackupDir()
	if err != nil {
		return "", err
	}

	matches, err := filepath.Glob(filepath.Join(dir, "backup-*.tar.gz"))
	if err != nil {
		return "", err
	}
	if len(matches) == 0 {
		return "", nil
	}
	// Since Glob returns matches sorted alphabetically, and YYYYMMDDTHHMMSS
	// naturally sorts alphabetically in chronological order, the last match is the latest one!
	return matches[len(matches)-1], nil
}

// PruneBackups deletes the oldest backup-*.tar.gz archives in s's backup
// directory so at most keepCount newest archives remain. It logs individual
// file removal errors instead of returning them so pruning continues across
// remaining files. It returns an error only when preparing or globbing the
// backup directory fails.
func (s *Session) PruneBackups(ctx context.Context, keepCount int) error {
	log := scoped.Log(ctx)
	dir, err := s.getBackupDir()
	if err != nil {
		return err
	}

	matches, err := filepath.Glob(filepath.Join(dir, "backup-*.tar.gz"))
	if err != nil {
		return err
	}

	if len(matches) <= keepCount {
		return nil
	}

	pruneCount := len(matches) - keepCount
	for i := range pruneCount {
		if err := os.Remove(matches[i]); err != nil {
			log.Error(err, "unable to prune old backup", "backup", matches[i])
		} else {
			log.Info("pruned old backup", "backup", matches[i])
		}
	}

	return nil
}

// RestoreFS extracts the latest local backup archive into s.HomeDir inside sb
// using tar. It returns nil immediately when s or sb is nil or when
// [Session.FindLatestBackup] finds no backup. It returns an error when locating
// or opening the archive fails, command execution fails, or tar exits non-zero.
func (s *Session) RestoreFS(ctx context.Context, sb *Sandbox) error {
	if s == nil || sb == nil {
		return nil
	}
	log := scoped.Log(ctx)

	latestBackup, err := s.FindLatestBackup()
	if err != nil {
		return fmt.Errorf("failed to search for latest backup: %w", err)
	}
	if latestBackup == "" {
		// No previous backup found, start fresh
		return nil
	}

	log.Info("restoring filesystem from latest backup", "backup", latestBackup)
	f, err := os.Open(latestBackup)
	if err != nil {
		return fmt.Errorf("failed to open backup file %s: %w", latestBackup, err)
	}
	defer func() {
		if closeErr := f.Close(); closeErr != nil {
			log.V(2).Info("failed to close backup file", "error", closeErr)
		}
	}()

	opts := tools.ExecCommandOptions{
		Command: []string{"tar", "-zxf", "-", "-C", s.HomeDir},
		Stdin:   f,
	}
	res, err := sb.ExecCommand(ctx, opts)
	if err != nil {
		return fmt.Errorf("failed to execute restore: %w", err)
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("restore failed with exit code %d: %s", res.ExitCode, res.Stderr)
	}

	return nil
}

// SnapshotFS archives s.HomeDir inside sb with tar and writes a timestamped
// backup-*.tar.gz file in s's backup directory. It streams into a temporary
// file, syncs it, and renames it into place so interrupted snapshots never
// leave partial archives behind. After saving the snapshot, it calls
// [Session.PruneBackups] to retain the 5 newest backups and logs any pruning
// error without failing the snapshot. It returns nil immediately when s or sb
// is nil.
func (s *Session) SnapshotFS(ctx context.Context, sb *Sandbox) error {
	if s == nil || sb == nil {
		return nil
	}
	log := scoped.Log(ctx)

	dir, err := s.getBackupDir()
	if err != nil {
		return err
	}

	timestamp := time.Now().Format("20060102T150405")
	backupFilename := filepath.Join(dir, fmt.Sprintf("backup-%s.tar.gz", timestamp))
	tmpFile, err := os.CreateTemp(dir, fmt.Sprintf(".backup-%s-*.tmp", timestamp))
	if err != nil {
		return fmt.Errorf("failed to create temporary backup file in %s: %w", dir, err)
	}
	tmpFilename := tmpFile.Name()

	tmpClosed := false
	shouldDeleteTempFile := true
	defer func() {
		if !tmpClosed {
			if closeErr := tmpFile.Close(); closeErr != nil {
				log.V(2).Info("failed to close temporary backup file", "path", tmpFilename, "error", closeErr)
			}
		}
		if shouldDeleteTempFile {
			if removeErr := os.Remove(tmpFilename); removeErr != nil && !os.IsNotExist(removeErr) {
				log.Error(removeErr, "unable to remove temporary backup file", "path", tmpFilename)
			}
		}
	}()

	opts := tools.ExecCommandOptions{
		Command: []string{"tar", "-zcf", "-", "-C", s.HomeDir, "."},
		Stdout:  tmpFile,
	}
	res, err := sb.ExecCommand(ctx, opts)
	if err != nil {
		return fmt.Errorf("failed to execute snapshot: %w", err)
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("snapshot failed with exit code %d: %s", res.ExitCode, res.Stderr)
	}

	if err := tmpFile.Sync(); err != nil {
		return fmt.Errorf("failed to sync temporary backup file %s: %w", tmpFilename, err)
	}
	tmpClosed = true
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("failed to close temporary backup file %s: %w", tmpFilename, err)
	}

	if err := os.Rename(tmpFilename, backupFilename); err != nil {
		return fmt.Errorf("failed to rename temp backup file to final path: %w", err)
	}

	shouldDeleteTempFile = false

	// Prune backups, keeping only the last 5
	if err := s.PruneBackups(ctx, 5); err != nil {
		log.Error(err, "failed to prune old backups")
	}

	log.Info("saved filesystem state to new backup", "backup", backupFilename)
	return nil
}

// CreateSandbox creates a Kubernetes Sandbox resource for session and tracks
// the returned [Sandbox] in h's [SandboxClient]. It applies any
// [CreateSandboxOptions] configured on session's [SandboxOwner] and falls back
// to session's sandbox name when the option name is empty. Like
// [Harness.CreateSandboxWithOptions], it defaults a zero ShutdownTime to
// [SandboxInactivityTimeout] from creation time and requires non-empty
// ControlPlaneNamespace and SigningKey in [RunOptions].
func (h *Harness) CreateSandbox(ctx context.Context, session *Session) (*Sandbox, error) {
	return h.createSandboxResource(ctx, session.sandboxID, session)
}

// CreateSandboxOptions configures a Kubernetes Sandbox resource created via
// [Harness.CreateSandboxWithOptions], [Session.SetCreateSandboxOptions], or
// [SandboxOwner.SetCreateSandboxOptions].
type CreateSandboxOptions struct {
	// Name names the Kubernetes Sandbox resource to create.
	Name string

	// Labels sets metadata labels on the Kubernetes Sandbox resource.
	Labels map[string]string

	// Annotations sets metadata annotations on the Kubernetes Sandbox resource.
	Annotations map[string]string

	// OwnerReferences attaches Kubernetes owner references to the Sandbox
	// resource so garbage collection removes it with its owner.
	OwnerReferences []metav1.OwnerReference

	// ShutdownTime sets when Kubernetes deletes the sandbox.
	// A zero value defaults to [SandboxInactivityTimeout] from creation time.
	ShutdownTime time.Time

	// WorkspaceClaimName names a PersistentVolumeClaim to mount for /workspace
	// and the sandbox home directory. An empty value uses ephemeral emptyDir
	// volumes instead.
	WorkspaceClaimName string

	// PortalIntercept opts the sandbox pod into service-portals network
	// interception by setting [PortalInterceptLabel] to "true" on the pod
	// template.
	PortalIntercept bool

	// ExtendLifecycle controls whether [SandboxOwner.EnsureSandbox] and
	// registry tool execution reset the active sandbox shutdown deadline to
	// [SandboxInactivityTimeout] from now. Runs leave this false so the sandbox
	// expires at the run deadline.
	ExtendLifecycle bool
}

// CreateSandboxWithOptions creates a Kubernetes Sandbox resource in h's
// configured namespace using opts and tracks the returned [Sandbox] in h's
// [SandboxClient]. When opts.ShutdownTime is zero, it sets the shutdown
// deadline to [SandboxInactivityTimeout] from creation time. If a Sandbox with
// the same name is terminating, it waits until deletion completes or ctx ends
// before retrying creation. It requires non-empty ControlPlaneNamespace and
// SigningKey in [RunOptions].
func (h *Harness) CreateSandboxWithOptions(ctx context.Context, opts CreateSandboxOptions) (*Sandbox, error) {
	id := types.NamespacedName{
		Namespace: h.opts.Namespace,
		Name:      opts.Name,
	}
	return h.createSandboxResourceWithMetadata(ctx, id, opts)
}

// StartSandbox creates a Kubernetes Sandbox resource named sandboxName via
// [Harness.CreateSandboxWithOptions] and waits for readiness via
// [Sandbox.WaitForReady]. If waiting fails, it deletes the created sandbox
// even when ctx is canceled and returns the readiness error.
func (h *Harness) StartSandbox(ctx context.Context, sandboxName string) (*Sandbox, error) {
	sb, err := h.CreateSandboxWithOptions(ctx, CreateSandboxOptions{Name: sandboxName})
	if err != nil {
		return nil, fmt.Errorf("creating sandbox: %w", err)
	}

	if err := sb.WaitForReady(ctx); err != nil {
		if delErr := h.sandboxClient.DeleteSandbox(context.WithoutCancel(ctx), sb); delErr != nil {
			scoped.Log(ctx).Error(delErr, "failed to delete unready sandbox")
		}
		return nil, err
	}

	return sb, nil
}

// DeleteSandbox deletes sb through h's [SandboxClient]. It returns nil without
// acting when h has no [SandboxClient].
func (h *Harness) DeleteSandbox(ctx context.Context, sb *Sandbox) error {
	if h.sandboxClient == nil {
		return nil
	}
	return h.sandboxClient.DeleteSandbox(ctx, sb)
}

// SandboxClient returns the [SandboxClient] configured on h.
func (h *Harness) SandboxClient() *SandboxClient {
	return h.sandboxClient
}

// Namespace returns the Kubernetes namespace from h's [RunOptions].
func (h *Harness) Namespace() string {
	return h.opts.Namespace
}

func (h *Harness) createSandboxResource(ctx context.Context, id types.NamespacedName, session *Session) (*Sandbox, error) {
	opts := CreateSandboxOptions{Name: id.Name, ExtendLifecycle: true}
	if session != nil && session.SandboxOwner().sandboxOpts != nil {
		opts = *session.SandboxOwner().sandboxOpts
		if opts.Name != "" {
			id.Name = opts.Name
		} else {
			opts.Name = id.Name
		}
	}
	return h.createSandboxResourceWithMetadata(ctx, id, opts)
}

func (h *Harness) createSandboxResourceWithMetadata(ctx context.Context, id types.NamespacedName, opts CreateSandboxOptions) (*Sandbox, error) {
	agentsClient := h.sandboxClient.agentsClient
	image := h.opts.Image
	if image == "" {
		image = DefaultImage
	}
	sandboxdImage := h.opts.SandboxdImage
	if sandboxdImage == "" {
		sandboxdImage = DefaultSandboxdImage
	}
	homeDir := h.opts.HomeDir
	cpNamespace := h.opts.ControlPlaneNamespace
	if cpNamespace == "" {
		return nil, errors.New("ControlPlaneNamespace must be specified in RunOptions")
	}

	// Why we include an authentication token:
	// Without authentication, any process that can reach sandboxd on port 8080/9090
	// (other pods in the cluster or unauthorized processes if port-forwarded) could
	// invoke ProcessService or FilesystemService to execute arbitrary commands or
	// access files with the agent container's privileges. The bearer token restricts
	// execution to the control plane that minted it.
	//
	// Asymmetric ed25519 authentication:
	// sandboxd verifies bearer tokens against the control plane's ed25519 public key.
	// The public key and expected audience are passed in container arguments, while
	// the private key stays solely in the control plane.
	if len(h.opts.SigningKey) == 0 {
		return nil, errors.New("SigningKey must be configured in RunOptions")
	}
	pubKey, ok := h.opts.SigningKey.Public().(ed25519.PublicKey)
	if !ok {
		return nil, errors.New("invalid ed25519 signing key in RunOptions")
	}
	pubKeyBase64 := base64.StdEncoding.EncodeToString(pubKey)
	audience := fmt.Sprintf("%s/%s", id.Namespace, id.Name)

	shutdownTime := opts.ShutdownTime
	if shutdownTime.IsZero() {
		shutdownTime = time.Now().Add(SandboxInactivityTimeout)
	}

	workspaceVolume := corev1.Volume{
		Name: "workspace",
		VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{},
		},
	}
	if opts.WorkspaceClaimName != "" {
		workspaceVolume.VolumeSource = corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: opts.WorkspaceClaimName,
			},
		}
	}

	volumeMounts := []corev1.VolumeMount{
		{
			Name:      "sandboxd-bin",
			MountPath: "/sandboxd-bin",
			ReadOnly:  true,
		},
	}
	volumes := []corev1.Volume{
		{
			Name: "sandboxd-bin",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		},
		workspaceVolume,
	}

	if opts.WorkspaceClaimName != "" {
		volumeMounts = append(volumeMounts,
			corev1.VolumeMount{
				Name:      "workspace",
				MountPath: "/workspace",
				SubPath:   "workspace",
			},
			corev1.VolumeMount{
				Name:      "workspace",
				MountPath: homeDir,
				SubPath:   "home",
			},
		)
	} else {
		volumeMounts = append(volumeMounts,
			corev1.VolumeMount{
				Name:      "workspace",
				MountPath: "/workspace",
			},
			corev1.VolumeMount{
				Name:      "home",
				MountPath: homeDir,
			},
		)
		volumes = append(volumes, corev1.Volume{
			Name: "home",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		})
	}

	var podMeta sandboxv1beta1.PodMetadata
	if opts.PortalIntercept {
		podMeta.Labels = map[string]string{
			PortalInterceptLabel: "true",
		}
	}

	policy := sandboxv1beta1.ShutdownPolicyDelete
	sb := &sandboxv1beta1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:            id.Name,
			Namespace:       id.Namespace,
			Labels:          opts.Labels,
			Annotations:     opts.Annotations,
			OwnerReferences: opts.OwnerReferences,
		},
		Spec: sandboxv1beta1.SandboxSpec{
			SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{
				Service: new(true),
				PodTemplate: sandboxv1beta1.PodTemplate{
					ObjectMeta: podMeta,
					Spec: corev1.PodSpec{
						AutomountServiceAccountToken: new(false),
						SecurityContext: &corev1.PodSecurityContext{
							RunAsNonRoot: new(true),
							FSGroup:      new(int64(1000)),
						},
						InitContainers: []corev1.Container{
							{
								Name:  "install-sandboxd",
								Image: sandboxdImage,
								Command: []string{
									"/bin/sh", "-c", "cp /usr/local/bin/sandboxd /sandboxd-bin/sandboxd",
								},
								SecurityContext: &corev1.SecurityContext{
									RunAsUser:                new(int64(1000)),
									RunAsGroup:               new(int64(1000)),
									RunAsNonRoot:             new(true),
									AllowPrivilegeEscalation: new(false),
									Capabilities: &corev1.Capabilities{
										Drop: []corev1.Capability{"ALL"},
									},
								},
								VolumeMounts: []corev1.VolumeMount{
									{
										Name:      "sandboxd-bin",
										MountPath: "/sandboxd-bin",
									},
								},
							},
						},
						Containers: []corev1.Container{
							{
								Name:  "sandbox",
								Image: image,
								// tini runs as PID 1 to act as a proper subreaper for child processes
								// spawned by commands executed via sandboxd, ensuring orphan zombie
								// process reaping, signal forwarding to process groups, and graceful cleanup.
								Command: []string{
									"tini", "-g", "--",
									"/sandboxd-bin/sandboxd",
									"--root-dir=/workspace",
									"--listen-host=0.0.0.0",
									"--grpc-port=9090",
									"--rest-port=8080",
									fmt.Sprintf("--auth-public-key=%s", pubKeyBase64),
									fmt.Sprintf("--auth-audience=%s", audience),
								},
								SecurityContext: &corev1.SecurityContext{
									RunAsUser:                new(int64(1000)),
									RunAsGroup:               new(int64(1000)),
									RunAsNonRoot:             new(true),
									AllowPrivilegeEscalation: new(false),
									Capabilities: &corev1.Capabilities{
										Drop: []corev1.Capability{"ALL"},
									},
								},
								Ports: []corev1.ContainerPort{
									{
										Name:          "rest",
										ContainerPort: 8080,
									},
									{
										Name:          "grpc",
										ContainerPort: 9090,
									},
								},
								ReadinessProbe: &corev1.Probe{
									ProbeHandler: corev1.ProbeHandler{
										HTTPGet: &corev1.HTTPGetAction{
											Path: "/v1/health",
											Port: intstr.FromInt32(8080),
										},
									},
									InitialDelaySeconds: 1,
									PeriodSeconds:       1,
								},
								VolumeMounts: volumeMounts,
								Env: []corev1.EnvVar{
									{
										Name:  "HOME",
										Value: homeDir,
									},
								},
							},
						},
						Volumes:       volumes,
						RestartPolicy: corev1.RestartPolicyNever,
					},
				},
			},
			Lifecycle: sandboxv1beta1.Lifecycle{
				ShutdownTime:   &metav1.Time{Time: shutdownTime},
				ShutdownPolicy: &policy,
			},
		},
	}

	var createdSb *sandboxv1beta1.Sandbox
	for {
		var err error
		createdSb, err = agentsClient.AgentsV1beta1().Sandboxes(id.Namespace).Create(ctx, sb, metav1.CreateOptions{})
		if err == nil {
			break
		}
		if !k8serrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("failed to create Sandbox: %w", err)
		}

		existing, getErr := agentsClient.AgentsV1beta1().Sandboxes(id.Namespace).Get(ctx, id.Name, metav1.GetOptions{})
		if getErr != nil {
			if k8serrors.IsNotFound(getErr) {
				continue
			}
			return nil, fmt.Errorf("getting existing Sandbox: %w", getErr)
		}
		if existing.DeletionTimestamp == nil {
			return nil, fmt.Errorf("failed to create Sandbox: %w", err)
		}

		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("timed out waiting for terminating Sandbox %s to be deleted: %w", id.Name, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}

	var sbUID types.UID
	if createdSb != nil {
		sbUID = createdSb.UID
	}

	sandbox := &Sandbox{
		client:                h.sandboxClient,
		id:                    id,
		uid:                   sbUID,
		created:               true,
		signingKey:            h.opts.SigningKey,
		audience:              audience,
		controlPlaneNamespace: cpNamespace,
	}

	h.sandboxClient.mutex.Lock()
	h.sandboxClient.sandboxes[sandbox.NamespacedName()] = sandbox
	h.sandboxClient.mutex.Unlock()

	return sandbox, nil
}

// DeleteSandbox closes sb, deletes its Kubernetes Sandbox resource, and removes
// it from c's tracked sandboxes. When sb does not track a live Sandbox
// resource, DeleteSandbox closes its local connection and returns nil without
// calling Kubernetes. It treats a Kubernetes NotFound error as success.
func (c *SandboxClient) DeleteSandbox(ctx context.Context, sb *Sandbox) error {
	if closeErr := sb.Close(); closeErr != nil {
		scoped.Log(ctx).V(2).Info("error closing sandbox connection", "error", closeErr)
	}

	if !sb.created {
		return nil
	}
	id := sb.NamespacedName()

	// NotFound means the sandbox already expired (ShutdownPolicy Delete),
	// which is success for our purposes.
	if err := c.agentsClient.AgentsV1beta1().Sandboxes(id.Namespace).Delete(ctx, id.Name, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
		return fmt.Errorf("failed to delete Sandbox: %w", err)
	}
	sb.created = false

	c.mutex.Lock()
	delete(c.sandboxes, sb.NamespacedName())
	c.mutex.Unlock()

	return nil
}

// ReleaseSandbox closes sb's local connection and removes it from c's tracked
// sandboxes without deleting the Kubernetes Sandbox resource. It does nothing
// when c or sb is nil.
func (c *SandboxClient) ReleaseSandbox(sb *Sandbox) {
	if c == nil || sb == nil {
		return
	}
	if closeErr := sb.Close(); closeErr != nil {
		scoped.Log(context.Background()).V(2).Info("error closing sandbox connection", "error", closeErr)
	}
	c.mutex.Lock()
	delete(c.sandboxes, sb.NamespacedName())
	c.mutex.Unlock()
}

// TrackedSandboxesCount returns the number of [Sandbox] handles that c
// currently tracks, or 0 when c is nil.
func (c *SandboxClient) TrackedSandboxesCount() int {
	if c == nil {
		return 0
	}
	c.mutex.Lock()
	defer c.mutex.Unlock()
	return len(c.sandboxes)
}

// DeleteSandboxByName deletes the Kubernetes Sandbox resource matching
// namespace and name. When c tracks a matching [Sandbox], it delegates to
// [SandboxClient.DeleteSandbox] to close local connections and untrack the
// handle. It treats a Kubernetes NotFound error as success.
func (c *SandboxClient) DeleteSandboxByName(ctx context.Context, namespace, name string) error {
	id := types.NamespacedName{Namespace: namespace, Name: name}
	c.mutex.Lock()
	sb := c.sandboxes[id]
	c.mutex.Unlock()

	if sb != nil {
		return c.DeleteSandbox(ctx, sb)
	}

	if err := c.agentsClient.AgentsV1beta1().Sandboxes(namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !k8serrors.IsNotFound(err) {
		return fmt.Errorf("failed to delete Sandbox: %w", err)
	}
	return nil
}

// AgentsClient returns the underlying [agentsclientset.Interface] for c, or nil
// when c is nil.
func (c *SandboxClient) AgentsClient() agentsclientset.Interface {
	if c == nil {
		return nil
	}
	return c.agentsClient
}

// GetSandboxResource fetches the Kubernetes [sandboxv1beta1.Sandbox] resource
// matching namespace and name. It returns an error when c or its agent-sandbox
// client is nil.
func (c *SandboxClient) GetSandboxResource(ctx context.Context, namespace, name string) (*sandboxv1beta1.Sandbox, error) {
	if c == nil || c.agentsClient == nil {
		return nil, errors.New("no agentsClient available")
	}
	return c.agentsClient.AgentsV1beta1().Sandboxes(namespace).Get(ctx, name, metav1.GetOptions{})
}

// DeleteAllSandboxes calls [SandboxClient.DeleteSandbox] on every [Sandbox]
// that c currently tracks. It attempts to delete every tracked sandbox even
// when one fails and returns all errors combined with [errors.Join].
func (c *SandboxClient) DeleteAllSandboxes(ctx context.Context) error {
	var errs []error

	c.mutex.Lock()
	sandboxes := make([]*Sandbox, 0, len(c.sandboxes))
	for _, ts := range c.sandboxes {
		sandboxes = append(sandboxes, ts)
	}
	c.mutex.Unlock()

	for _, sb := range sandboxes {
		if err := c.DeleteSandbox(ctx, sb); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(errs...)
}

// RunOptions configures the sandbox environment, model, and execution limits
// for a [Harness].
type RunOptions struct {
	// StateDir names the root directory for session filesystem snapshots.
	// An empty value falls back to $HOME/.local/auto-optimizer.
	StateDir string

	// Namespace names the Kubernetes namespace where the harness creates
	// Sandbox resources.
	Namespace string

	// ControlPlaneNamespace names the Kubernetes namespace running the control
	// plane. Sandbox creation requires a non-empty value.
	ControlPlaneNamespace string

	// Image names the worker container image for sandbox pods.
	// An empty value falls back to [DefaultImage] when creating a sandbox.
	Image string

	// SandboxdImage names the init container image that supplies the sandboxd
	// binary. An empty value falls back to [DefaultSandboxdImage].
	SandboxdImage string

	// HomeDir names the home directory inside the sandbox.
	// Without a workspace claim, snapshot and restore operations persist only
	// this directory across sandbox restarts.
	HomeDir string

	// ModelName names the model that the harness requests from the LLM.
	ModelName string

	// SystemPrompt seeds every new session with instructions from the selected
	// toolset so the prompt matches the registered tools.
	SystemPrompt string

	// ToolTimeout bounds how long a single tool execution may run before
	// cancellation. A non-positive duration disables the timeout.
	// [RunOptions.InitDefaults] sets this field to [DefaultToolTimeout].
	ToolTimeout time.Duration

	// MaxTurns bounds the number of LLM turns in a session when the harness has
	// no shared [TurnBudget]. A non-positive value allows unlimited turns.
	MaxTurns int

	// SigningKey holds the Ed25519 private key that signs per-call bearer
	// tokens for sandboxd. Sandbox creation requires a non-empty key.
	SigningKey ed25519.PrivateKey
}

// DefaultImage names the fallback sandbox container image when flags,
// environment variables, and the selected toolset do not specify one.
const DefaultImage = "auto-optimizer.local/geminicli-toolbox:dev"

// InitDefaults populates Image, Namespace, ControlPlaneNamespace,
// SandboxdImage, HomeDir, ModelName, and ToolTimeout from environment variables
// and built-in defaults. It sets Image directly from SANDBOX_IMAGE so callers
// can distinguish an empty or unset variable from a non-empty override and fall
// back to the toolset default or [DefaultImage].
func (o *RunOptions) InitDefaults() {
	o.Image = os.Getenv("SANDBOX_IMAGE")

	o.Namespace = os.Getenv("SANDBOX_NAMESPACE")
	if o.Namespace == "" {
		o.Namespace = "ao-sandboxes"
	}

	o.ControlPlaneNamespace = os.Getenv("AO_NAMESPACE")
	if o.ControlPlaneNamespace == "" {
		o.ControlPlaneNamespace = "ao-system"
	}

	o.SandboxdImage = os.Getenv("SANDBOXD_IMAGE")
	if o.SandboxdImage == "" {
		o.SandboxdImage = DefaultSandboxdImage
	}

	o.HomeDir = os.Getenv("SANDBOX_HOME_DIR")
	if o.HomeDir == "" {
		o.HomeDir = DefaultHomeDir
	}

	modelName := os.Getenv("OPENAI_MODEL")
	if modelName == "" {
		modelName = os.Getenv("MODEL")
	}
	if modelName == "" {
		modelName = "gemini-3.5-flash"
	}
	o.ModelName = modelName

	o.ToolTimeout = DefaultToolTimeout
}

// TurnEvents receives progress callbacks while [Harness.RunTurn] or
// [Harness.ContinueTurn] runs. Implementations render events to a local console
// or stream them to a remote client.
type TurnEvents interface {
	// AssistantMessage receives the assistant's final text reply for the turn.
	AssistantMessage(ctx context.Context, text string)

	// ApproveToolCall reports whether a requested tool call may execute.
	// Returning false sends a denial message to the LLM instead of running the
	// tool. Returning an error aborts the turn.
	ApproveToolCall(ctx context.Context, call llm.ToolCall) (bool, error)

	// ToolCallStarted runs immediately before an approved tool call starts.
	ToolCallStarted(ctx context.Context, call llm.ToolCall)

	// ToolCallFinished runs after an approved tool call completes.
	// A non-nil err reports a tool failure or a session control-flow sentinel
	// such as [ErrSessionFinished] or [ErrSessionWaiting].
	ToolCallFinished(ctx context.Context, call llm.ToolCall, err error)

	// MessageAppended runs after a turn persists a user, assistant, or tool
	// message to the session transcript.
	MessageAppended(ctx context.Context, msg llm.Message)
}

// TurnBudget coordinates LLM turn limits across one or more sessions.
// All methods are safe for concurrent use and accept a nil receiver.
type TurnBudget struct {
	mu       sync.Mutex
	maxTurns int
	used     int
}

// NewTurnBudget returns a [TurnBudget] with maxTurns as its turn limit.
// A non-positive maxTurns allows unlimited turns.
func NewTurnBudget(maxTurns int) *TurnBudget {
	return &TurnBudget{maxTurns: maxTurns}
}

// Take consumes one turn from the budget and reports whether the turn is
// allowed. It returns true for a nil receiver or an unlimited budget, and false
// when the budget is exhausted.
func (b *TurnBudget) Take() bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.maxTurns > 0 && b.used >= b.maxTurns {
		return false
	}
	b.used++
	return true
}

// Release returns one previously consumed turn to the budget. Callers use it
// when a retryable LLM call fails before completing a turn. It does nothing
// when b is nil or no turns are consumed.
func (b *TurnBudget) Release() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.used > 0 {
		b.used--
	}
}

// MaxTurns returns the configured turn limit, or 0 when b is nil.
func (b *TurnBudget) MaxTurns() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.maxTurns
}

// Used returns the number of turns consumed from the budget, or 0 when b is
// nil.
func (b *TurnBudget) Used() int {
	if b == nil {
		return 0
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

// Harness coordinates an [llm.ChatClient], a [tools.Registry], and a
// [SandboxClient] to run agentic conversation turns inside Kubernetes
// sandboxes.
type Harness struct {
	// llmClient is the client we use to talk to the llm.
	llmClient llm.ChatClient

	// toolsRegistry holds all the tools we have available to the llm.
	toolsRegistry *tools.Registry

	// sandboxClient is the client we use to interact with sandboxes.
	sandboxClient *SandboxClient

	// opts contains the options for the run command.
	opts RunOptions

	// turnBudget bounds LLM turns across sessions sharing this budget.
	turnBudget *TurnBudget

	// sandboxOverride allows substituting a custom tools.Sandbox implementation
	// (e.g. for testing without a Kubernetes cluster).
	sandboxOverride tools.Sandbox

	// extraTools holds run-scoped tools attached to this harness instance.
	extraTools []tools.Tool

	// extraToolHook observes each extra tool invocation after it runs.
	extraToolHook func(ctx context.Context, tool tools.Tool, err error)

	// messageSource delivers pending messages to the session before each model call.
	messageSource MessageSource
}

// MessageSource delivers pending messages to session before each LLM call in
// [Harness.RunTurn] and [Harness.ContinueTurn]. Returning a non-nil error
// aborts the turn before the next LLM call.
type MessageSource func(ctx context.Context, session *Session) error

// SetSandboxOverride configures sb as a substitute [tools.Sandbox] for tool
// execution instead of provisioning a Kubernetes sandbox. Tests use it to run
// turns without a Kubernetes cluster. Passing nil clears the override.
func (h *Harness) SetSandboxOverride(sb tools.Sandbox) {
	h.sandboxOverride = sb
}

// LLMClient returns the [llm.ChatClient] configured on h.
func (h *Harness) LLMClient() llm.ChatClient {
	return h.llmClient
}

// RunOptions returns the [RunOptions] configured on h.
func (h *Harness) RunOptions() RunOptions {
	return h.opts
}

// WithMaxTurns returns a shallow copy of h with [RunOptions.MaxTurns] set to
// maxTurns. It clears any shared [TurnBudget] on the copy so each turn call
// enforces maxTurns directly.
func (h *Harness) WithMaxTurns(maxTurns int) *Harness {
	c := *h
	c.opts.MaxTurns = maxTurns
	c.turnBudget = nil
	return &c
}

// WithModel returns a shallow copy of h with [RunOptions.ModelName] set to
// model.
func (h *Harness) WithModel(model string) *Harness {
	c := *h
	c.opts.ModelName = model
	return &c
}

// WithTurnBudget returns a shallow copy of h configured with budget. When
// budget is non-nil, it also sets [RunOptions.MaxTurns] on the copy to
// budget.MaxTurns(). Passing nil clears the shared budget and leaves
// [RunOptions.MaxTurns] unchanged.
func (h *Harness) WithTurnBudget(budget *TurnBudget) *Harness {
	c := *h
	c.turnBudget = budget
	if budget != nil {
		c.opts.MaxTurns = budget.MaxTurns()
	}
	return &c
}

// TurnBudget returns the shared [TurnBudget] configured on h, or nil when h has
// no shared budget.
func (h *Harness) TurnBudget() *TurnBudget {
	return h.turnBudget
}

// WithExtraTools returns a shallow copy of h that replaces any previous extra
// tools with a clone of extra. During tool execution, extra tools take
// precedence over tools with the same name in h's [tools.Registry]. Extra tools
// do not provision a sandbox on demand. When invoked, they receive h's sandbox
// override or the session's active sandbox, or nil when neither is set. Each
// invocation clones the registered tool struct with exported fields zeroed and
// unexported configuration fields preserved before unmarshaling arguments.
func (h *Harness) WithExtraTools(extra ...tools.Tool) *Harness {
	c := *h
	c.extraTools = slices.Clone(extra)
	return &c
}

// WithExtraToolHook returns a shallow copy of h configured with fn. After an
// extra tool runs, h calls fn with the final per-call [tools.Tool] invocation
// and its error. It skips fn when argument parsing fails, and on a dead-sandbox
// retry it calls fn once with the retried invocation. Passing nil clears the
// hook.
func (h *Harness) WithExtraToolHook(fn func(ctx context.Context, tool tools.Tool, err error)) *Harness {
	c := *h
	c.extraToolHook = fn
	return &c
}

// WithMessageSource returns a shallow copy of h configured with source to
// deliver pending messages before each LLM call. Passing nil disables message
// delivery.
func (h *Harness) WithMessageSource(source MessageSource) *Harness {
	c := *h
	c.messageSource = source
	return &c
}

// tools returns schemas for all tools available to this harness (both registry
// tools and run-scoped extra tools), sorted by function name.
func (h *Harness) tools() []llm.Tool {
	var list []llm.Tool
	if h.toolsRegistry != nil {
		list = append(list, h.toolsRegistry.All()...)
	}
	for _, t := range h.extraTools {
		list = append(list, t.Schema())
	}
	slices.SortFunc(list, func(a, b llm.Tool) int {
		if a.Function.Name < b.Function.Name {
			return -1
		}
		if a.Function.Name > b.Function.Name {
			return 1
		}
		return 0
	})
	return list
}

func (h *Harness) findExtraTool(name string) tools.Tool {
	for _, t := range h.extraTools {
		if t.Schema().Function.Name == name {
			return t
		}
	}
	return nil
}

// GetOrAttachSandbox returns the tracked [Sandbox] named sandboxName in h's
// configured namespace, or creates and tracks a local handle for an existing
// Kubernetes Sandbox resource without calling Kubernetes. It returns nil when
// h has no [SandboxClient].
func (h *Harness) GetOrAttachSandbox(sandboxName string) *Sandbox {
	if h.sandboxClient == nil {
		return nil
	}
	id := types.NamespacedName{
		Namespace: h.opts.Namespace,
		Name:      sandboxName,
	}
	h.sandboxClient.mutex.Lock()
	defer h.sandboxClient.mutex.Unlock()
	if sb, ok := h.sandboxClient.sandboxes[id]; ok {
		return sb
	}
	sb := &Sandbox{
		client:                h.sandboxClient,
		id:                    id,
		created:               true,
		signingKey:            h.opts.SigningKey,
		audience:              fmt.Sprintf("%s/%s", id.Namespace, id.Name),
		controlPlaneNamespace: h.opts.ControlPlaneNamespace,
	}
	h.sandboxClient.sandboxes[id] = sb
	return sb
}

// ReleaseSandbox closes sb's local connection and untracks it from h's
// [SandboxClient] without deleting the Kubernetes Sandbox resource. It does
// nothing when h, its [SandboxClient], or sb is nil.
func (h *Harness) ReleaseSandbox(sb *Sandbox) {
	if h != nil && h.sandboxClient != nil {
		h.sandboxClient.ReleaseSandbox(sb)
	}
}

// TrackedSandboxesCount returns the number of [Sandbox] handles that h's
// [SandboxClient] currently tracks, or 0 when h or its [SandboxClient] is nil.
func (h *Harness) TrackedSandboxesCount() int {
	if h == nil || h.sandboxClient == nil {
		return 0
	}
	return h.sandboxClient.TrackedSandboxesCount()
}

// NewHarness returns a [Harness] configured with llmClient, sandboxClient,
// toolsRegistry, and opts.
func NewHarness(llmClient llm.ChatClient, sandboxClient *SandboxClient, toolsRegistry *tools.Registry, opts RunOptions) *Harness {
	return &Harness{
		llmClient:     llmClient,
		sandboxClient: sandboxClient,
		toolsRegistry: toolsRegistry,
		opts:          opts,
	}
}

// NewSession validates sessionName with [ValidateSessionName], persists a new
// session and metadata to sessionStore, and returns the initialized [Session].
// When metadata.CreatedAt is zero, it sets CreatedAt to the current time before
// persisting. The returned session starts with a standalone [SandboxOwner]
// targeting a sandbox named sessionName in h's configured namespace.
func (h *Harness) NewSession(ctx context.Context, sessionStore Store, sessionName string, metadata Metadata) (*Session, error) {
	// Session names become Kubernetes object names and filesystem path
	// components, so validate here even though front ends generally do too.
	if err := ValidateSessionName(sessionName); err != nil {
		return nil, fmt.Errorf("invalid session name %q: %w", sessionName, err)
	}

	if metadata.CreatedAt.IsZero() {
		metadata.CreatedAt = time.Now()
	}
	if err := sessionStore.NewSession(ctx, sessionName, metadata); err != nil {
		return nil, fmt.Errorf("creating session: %w", err)
	}

	sess := &Session{
		Name:         sessionName,
		harness:      h,
		client:       h.sandboxClient,
		HomeDir:      h.opts.HomeDir,
		stateDir:     h.opts.StateDir,
		sessionStore: sessionStore,
		Metadata:     metadata,
		sandboxID: types.NamespacedName{
			Name:      sessionName,
			Namespace: h.opts.Namespace,
		},
	}
	sess.SetSandboxOwner(sess.newAloneSandboxOwner())
	return sess, nil
}

// LoadSession validates sessionName with [ValidateSessionName] and loads its
// stored transcript and metadata from sessionStore. It returns an error
// wrapping [ErrNotFound] when sessionStore has no session with that name. The
// returned session starts with a standalone [SandboxOwner] targeting a sandbox
// named sessionName in h's configured namespace.
func (h *Harness) LoadSession(ctx context.Context, sessionStore Store, sessionName string) (*Session, error) {
	if err := ValidateSessionName(sessionName); err != nil {
		return nil, fmt.Errorf("invalid session name %q: %w", sessionName, err)
	}

	messages, metadata, err := sessionStore.LoadSession(ctx, sessionName)
	if err != nil {
		return nil, fmt.Errorf("loading session: %w", err)
	}

	var meta Metadata
	if metadata != nil {
		meta = *metadata
	}

	sess := &Session{
		Name:         sessionName,
		harness:      h,
		client:       h.sandboxClient,
		HomeDir:      h.opts.HomeDir,
		stateDir:     h.opts.StateDir,
		sessionStore: sessionStore,
		Metadata:     meta,
		messages:     messages,
		sandboxID: types.NamespacedName{
			Name:      sessionName,
			Namespace: h.opts.Namespace,
		},
	}
	sess.SetSandboxOwner(sess.newAloneSandboxOwner())
	return sess, nil
}

// EnsureSystemPrompt appends [RunOptions.SystemPrompt] as a system message to
// session when its transcript is empty. It returns nil without acting when
// session already has messages. It returns an error when
// [RunOptions.SystemPrompt] is empty.
func (h *Harness) EnsureSystemPrompt(ctx context.Context, session *Session) error {
	if len(session.Messages()) > 0 {
		return nil
	}
	if h.opts.SystemPrompt == "" {
		return fmt.Errorf("SystemPrompt is not configured")
	}
	prompt := h.opts.SystemPrompt
	return session.AddMessages(ctx, llm.Message{Role: "system", Content: &prompt})
}

// RunTurn appends input as a user message to session and drives the
// conversation loop until the LLM produces a final text reply or a turn limit
// or control-flow sentinel stops execution. It delivers progress callbacks to
// events and executes approved tool calls. After a final reply, it snapshots
// the sandbox filesystem when registry tools ran without a workspace claim. It
// returns [ErrMaxTurns] when the turn budget reaches its limit, or
// [ErrSessionFinished], [ErrPullRequestRequested], or [ErrSessionWaiting] when
// a tool signals session control flow.
func (h *Harness) RunTurn(ctx context.Context, session *Session, input string, events TurnEvents) error {
	userMsg := llm.Message{Role: "user", Content: &input}
	if err := session.AddMessages(ctx, userMsg); err != nil {
		return fmt.Errorf("adding user message: %w", err)
	}
	events.MessageAppended(ctx, userMsg)

	return h.runLoop(ctx, session, events, nil)
}

// ContinueTurn resumes an in-flight turn from the tail of session's stored
// transcript without appending a new user message. It returns nil immediately
// when the transcript is empty. When the latest assistant message has no
// subsequent user message and has tool calls missing stored tool results,
// ContinueTurn executes those pending tool calls before continuing the same
// loop as [Harness.RunTurn].
//
// Retrying an interrupted tool call is deliberately naive. A tool call that
// finished in the sandbox before a restart without persisting its result runs
// again, and the model recovers from the new result.
func (h *Harness) ContinueTurn(ctx context.Context, session *Session, events TurnEvents) error {
	msgs := session.Messages()
	if len(msgs) == 0 {
		return nil
	}

	var lastAssistant *llm.Message
	lastAssistantIdx := -1
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Role == "assistant" {
			lastAssistant = &msgs[i]
			lastAssistantIdx = i
			break
		}
		if msgs[i].Role == "user" {
			break
		}
	}

	var pendingCalls []llm.ToolCall
	if lastAssistant != nil && len(lastAssistant.ToolCalls) > 0 {
		existingResults := make(map[string]bool)
		for j := lastAssistantIdx + 1; j < len(msgs); j++ {
			if msgs[j].Role == "tool" && msgs[j].ToolCallID != "" {
				existingResults[msgs[j].ToolCallID] = true
			}
		}
		for _, tc := range lastAssistant.ToolCalls {
			if !existingResults[tc.ID] {
				pendingCalls = append(pendingCalls, tc)
			}
		}
	}

	return h.runLoop(ctx, session, events, pendingCalls)
}

func (h *Harness) runLoop(ctx context.Context, session *Session, events TurnEvents, pendingCalls []llm.ToolCall) error {
	log := scoped.Log(ctx)

	shouldSnapshot := false
	if len(pendingCalls) > 0 {
		if err := h.executeToolCalls(ctx, session, events, pendingCalls, &shouldSnapshot); err != nil {
			return err
		}
	}

	budget := h.turnBudget
	if budget == nil {
		budget = NewTurnBudget(h.opts.MaxTurns)
	}

	for {
		if h.messageSource != nil {
			if err := h.messageSource(ctx, session); err != nil {
				return err
			}
		}

		msgs := session.Messages()
		if len(msgs) > 0 {
			last := msgs[len(msgs)-1]
			if last.Role == "assistant" && len(last.ToolCalls) == 0 {
				return nil
			}
		}

		if !budget.Take() {
			log.Info("maximum turns reached", "maxTurns", budget.MaxTurns())
			return ErrMaxTurns
		}

		req := llm.ChatCompletionRequest{
			Model:    h.opts.ModelName,
			Messages: msgs,
			Tools:    h.tools(),
		}

		assistantResponse, err := h.llmClient.CreateChatCompletion(ctx, req)
		if err != nil {
			if llm.IsRetryable(err) {
				budget.Release()
			}
			return fmt.Errorf("failed to call LLM: %w", err)
		}

		if len(assistantResponse.Choices) == 0 {
			return fmt.Errorf("LLM returned no choices: %v", assistantResponse)
		}

		session.recordTokenUsage(assistantResponse.Usage)

		assistantMessage := assistantResponse.Choices[0].Message
		if err := session.AddMessages(ctx, assistantMessage); err != nil {
			return fmt.Errorf("adding assistant message: %w", err)
		}
		events.MessageAppended(ctx, assistantMessage)

		log.V(1).Info("got message from LLM", "msg", assistantMessage)

		// We keep iterating with the LLM as long as there are tool calls to respond to
		if len(assistantMessage.ToolCalls) == 0 {
			events.AssistantMessage(ctx, valueOf(assistantMessage.Content))

			// We take a snapshot at these "boundaries", rather than after every tool call
			if shouldSnapshot && !session.HasWorkspaceClaim() {
				if active := session.ActiveSandbox(); active != nil {
					log.Info("snapshotting filesystem from sandbox...", "sandbox.name", active.SandboxName())
					if err := session.SnapshotFS(ctx, active); err != nil {
						log.Error(err, "failed to snapshot filesystem")
					}
				}
			}

			return nil
		}

		if err := h.executeToolCalls(ctx, session, events, assistantMessage.ToolCalls, &shouldSnapshot); err != nil {
			return err
		}
	}
}

func (h *Harness) executeToolCalls(ctx context.Context, session *Session, events TurnEvents, calls []llm.ToolCall, shouldSnapshot *bool) error {
	log := scoped.Log(ctx)

	for _, tc := range calls {
		approved, err := events.ApproveToolCall(ctx, tc)
		if err != nil {
			return fmt.Errorf("requesting tool call approval: %w", err)
		}

		var toolMsg llm.Message
		var callErr error
		if !approved {
			log.Info("tool call denied by user", "tool", tc.Function.Name)
			content := fmt.Sprintf("The user denied permission to run tool %q.", tc.Function.Name)
			toolMsg = llm.Message{Role: "tool", ToolCallID: tc.ID, Content: &content}
		} else if extraTool := h.findExtraTool(tc.Function.Name); extraTool != nil {
			events.ToolCallStarted(ctx, tc)
			var sb tools.Sandbox
			if h.sandboxOverride != nil {
				sb = h.sandboxOverride
			} else if active := session.ActiveSandbox(); active != nil {
				sb = active
			}
			var lastInvocation tools.Tool
			toolMsg, callErr = h.callWithSandboxRetry(ctx, session, tc.Function.Name, sb, func(s tools.Sandbox) (llm.Message, error) {
				invocation, err := parseToolInvocation(extraTool, tc.Function.Arguments)
				if err != nil {
					return llm.Message{}, err
				}
				lastInvocation = invocation
				return invocation.Run(ctx, s)
			})
			if h.extraToolHook != nil && lastInvocation != nil {
				h.extraToolHook(ctx, lastInvocation, callErr)
			}
			events.ToolCallFinished(ctx, tc, callErr)
		} else {
			sandbox, err := h.ensureSandbox(ctx, session)
			if err != nil {
				return err
			}

			events.ToolCallStarted(ctx, tc)
			toolMsg, callErr = h.callWithSandboxRetry(ctx, session, tc.Function.Name, sandbox, func(s tools.Sandbox) (llm.Message, error) {
				return h.toolsRegistry.Call(ctx, s, tc)
			})
			events.ToolCallFinished(ctx, tc, callErr)

			// The filesystem may have changed (even on error), so
			// snapshot at the next boundary to keep the persisted
			// filesystem state consistent with the session state.
			*shouldSnapshot = true

			// The tool call could take a while, so extend the lifecycle for interactive sessions.
			// A run's sandbox gets one shutdownTime at creation and is not extended.
			if err := session.SandboxOwner().ExtendLifecycle(ctx); err != nil {
				log.Error(err, "extending sandbox lifecycle")
			}
		}

		if approved {
			if errors.Is(callErr, ErrSessionWaiting) {
				return callErr
			}
			if errors.Is(callErr, ErrSessionFinished) || errors.Is(callErr, ErrPullRequestRequested) {
				if toolMsg.Role == "" {
					toolMsg.Role = "tool"
				}
				toolMsg.ToolCallID = tc.ID
				if toolMsg.Content == nil {
					content := "Session finished."
					if errors.Is(callErr, ErrPullRequestRequested) {
						content = "Pull request requested."
					}
					toolMsg.Content = &content
				}
			} else if callErr != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				log.Error(callErr, "error calling tool", "tool", tc.Function.Name)
				content := fmt.Sprintf("Error calling tool %q: %v", tc.Function.Name, callErr)
				toolMsg = llm.Message{Role: "tool", ToolCallID: tc.ID, Content: &content}
			} else {
				if toolMsg.Role == "" {
					toolMsg.Role = "tool"
				}
				toolMsg.ToolCallID = tc.ID
			}
		}

		if err := session.AddMessages(ctx, toolMsg); err != nil {
			return fmt.Errorf("adding tool response: %w", err)
		}
		events.MessageAppended(ctx, toolMsg)

		if errors.Is(callErr, ErrSessionFinished) || errors.Is(callErr, ErrPullRequestRequested) {
			return callErr
		}
	}

	return nil
}

var errInvalidToolArguments = errors.New("failed to parse arguments")

// parseToolInvocation clones template into a fresh [tools.Tool] instance with
// all exported fields zeroed and unexported configuration fields preserved,
// then unmarshals rawArgs into the clone.
func parseToolInvocation(template tools.Tool, rawArgs string) (tools.Tool, error) {
	if template == nil {
		return nil, errors.New("tool is nil")
	}
	rv := reflect.ValueOf(template)
	isPtr := rv.Kind() == reflect.Pointer
	elem := rv
	if isPtr {
		if rv.IsNil() {
			return nil, fmt.Errorf("tool %T is nil", template)
		}
		elem = rv.Elem()
	}

	clone := reflect.New(elem.Type())
	clone.Elem().Set(elem)
	if elem.Kind() == reflect.Struct {
		dst := clone.Elem()
		t := dst.Type()
		for i := range dst.NumField() {
			if t.Field(i).IsExported() {
				dst.Field(i).SetZero()
			}
		}
	}

	if rawArgs == "" {
		rawArgs = "{}"
	}
	if err := json.Unmarshal([]byte(rawArgs), clone.Interface()); err != nil {
		return nil, fmt.Errorf("%w: %w", errInvalidToolArguments, err)
	}

	if isPtr {
		return clone.Interface().(tools.Tool), nil
	}
	return clone.Elem().Interface().(tools.Tool), nil
}

func isControlFlowErr(err error) bool {
	return errors.Is(err, ErrSessionFinished) ||
		errors.Is(err, ErrPullRequestRequested) ||
		errors.Is(err, ErrSessionWaiting)
}

// callWithSandboxRetry executes a tool call using initialSb and, if the call fails because
// the active sandbox died, drops it, creates a new sandbox on demand, and retries the call once.
func (h *Harness) callWithSandboxRetry(ctx context.Context, session *Session, toolName string, initialSb tools.Sandbox, callFn func(sb tools.Sandbox) (llm.Message, error)) (llm.Message, error) {
	msg, callErr := callFn(initialSb)
	if callErr != nil && ctx.Err() == nil && !isControlFlowErr(callErr) && !errors.Is(callErr, errInvalidToolArguments) {
		if sb, ok := initialSb.(*Sandbox); ok {
			owner := session.SandboxOwner()
			if owner.harness == nil {
				owner.harness = h
			}
			newSb, replaced, err := owner.ReplaceDead(ctx, sb)
			if err != nil {
				return llm.Message{}, err
			}
			if replaced {
				scoped.Log(ctx).Info("sandbox died during tool call; retrying in a new sandbox", "tool", toolName)
				msg, callErr = callFn(newSb)
			}
		}
	}
	return msg, callErr
}

// ensureSandbox returns the session's running sandbox, creating it (and
// restoring its filesystem from the latest snapshot or running preparation) if it does not exist
// or was cleaned up due to inactivity.
func (h *Harness) ensureSandbox(ctx context.Context, session *Session) (tools.Sandbox, error) {
	if h.sandboxOverride != nil {
		return h.sandboxOverride, nil
	}
	owner := session.SandboxOwner()
	if owner.harness == nil {
		owner.harness = h
	}
	return owner.EnsureSandbox(ctx)
}

// IsSandboxFailed reports whether sb has a terminal failure condition and
// returns a diagnostic message describing the failure. It treats Finished=True
// with reason PodFailed and Ready=False with reason InvalidConfiguration,
// MultiplePods, Expired, or PodFailed as terminal failures. When the matching
// condition has an empty Message, it synthesizes a message from the condition
// reason. It returns an empty string and false when sb is nil or has no
// terminal failure condition.
func IsSandboxFailed(sb *sandboxv1beta1.Sandbox) (string, bool) {
	if sb == nil {
		return "", false
	}
	for _, cond := range sb.Status.Conditions {
		if cond.Type == string(sandboxv1beta1.SandboxConditionFinished) && cond.Status == metav1.ConditionTrue {
			if cond.Reason == sandboxv1beta1.SandboxReasonPodFailed {
				msg := cond.Message
				if msg == "" {
					msg = fmt.Sprintf("pod finished (%s)", cond.Reason)
				}
				return msg, true
			}
		}
		if cond.Type == string(sandboxv1beta1.SandboxConditionReady) && cond.Status == metav1.ConditionFalse {
			switch cond.Reason {
			case sandboxv1beta1.SandboxReasonInvalidConfiguration,
				sandboxv1beta1.SandboxReasonMultiplePods,
				sandboxv1beta1.SandboxReasonExpired,
				sandboxv1beta1.SandboxReasonPodFailed:
				msg := cond.Message
				if msg == "" {
					msg = fmt.Sprintf("sandbox readiness failed (%s)", cond.Reason)
				}
				return msg, true
			}
		}
	}
	return "", false
}

// isSandboxDead checks whether a sandbox is missing or failed in Kubernetes.
func isSandboxDead(ctx context.Context, sb *Sandbox) bool {
	if sb == nil {
		return true
	}
	agentsClient := sb.agentsClient()
	if agentsClient == nil {
		return false
	}
	latest, err := agentsClient.AgentsV1beta1().Sandboxes(sb.id.Namespace).Get(ctx, sb.id.Name, metav1.GetOptions{})
	if err != nil {
		if k8serrors.IsNotFound(err) {
			return true
		}
		return false
	}
	if sb.uid != "" && latest.UID != "" && latest.UID != sb.uid {
		return true
	}
	if latest.DeletionTimestamp != nil {
		return true
	}
	if _, failed := IsSandboxFailed(latest); failed {
		return true
	}
	return false
}

// valueOf is a helper that safely gets a value from a pointer,
// if the pointer is nil it returns the default (zero) value.
func valueOf[T any](p *T) T {
	if p == nil {
		var zero T
		return zero
	}
	return *p
}
