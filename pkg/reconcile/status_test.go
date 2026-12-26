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

package reconcile

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func newFake(t *testing.T, phase corev1.PodPhase) (client.Client, *atomic.Int32, *corev1.Pod) {
	t.Helper()
	var writes atomic.Int32
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p1", Namespace: "default"}, Status: corev1.PodStatus{Phase: phase}}
	c := fake.NewClientBuilder().WithStatusSubresource(&corev1.Pod{}).WithObjects(pod).WithInterceptorFuncs(interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			writes.Add(1)
			return c.SubResource(sub).Update(ctx, obj, opts...)
		},
	}).Build()
	var loaded corev1.Pod
	if err := c.Get(t.Context(), client.ObjectKeyFromObject(pod), &loaded); err != nil {
		t.Fatal(err)
	}
	return c, &writes, &loaded
}

func TestStatusOp(t *testing.T) {
	ctx := t.Context()
	c, writes, pod := newFake(t, corev1.PodPending)
	t1, t2 := metav1.NewTime(time.Unix(1700000000, 0).UTC()), metav1.NewTime(time.Unix(1700000060, 0).UTC())
	op := NewStatusOp(c, pod)
	op.BeforeWrite = func(p *corev1.Pod) { p.Status.StartTime = &t1 }

	op.Mutate(func(p *corev1.Pod) { p.Status.Phase = corev1.PodPending })
	if ok, err := op.Flush(ctx); err != nil || ok || writes.Load() != 0 || op.Object().Status.StartTime != nil {
		t.Fatalf("unchanged: ok=%v err=%v writes=%d", ok, err, writes.Load())
	}
	op.Mutate(func(p *corev1.Pod) { p.Status.Phase = corev1.PodRunning })
	if ok, err := op.Flush(ctx); err != nil || !ok || writes.Load() != 1 || pod.Status.Phase != corev1.PodPending {
		t.Fatalf("mid flush: ok=%v err=%v writes=%d", ok, err, writes.Load())
	}
	op.Mutate(func(p *corev1.Pod) { p.Status.Reason = "Done" })
	op.Mutate(func(p *corev1.Pod) { p.Status.Message = "ok" })
	if ok, err := op.Flush(ctx); err != nil || !ok || writes.Load() != 2 {
		t.Fatalf("coalesce: ok=%v err=%v writes=%d", ok, err, writes.Load())
	}
	if ok, err := op.Flush(ctx); err != nil || ok || writes.Load() != 2 {
		t.Fatalf("repeat: ok=%v err=%v writes=%d", ok, err, writes.Load())
	}

	stale := op.Object()
	if _, err := UpdateStatus(ctx, c, stale, func(p *corev1.Pod) bool { p.Status.HostIP = "10.0.0.1"; return true }); err != nil {
		t.Fatal(err)
	}
	writes.Store(0)
	notDone := func(p *corev1.Pod) bool { return p.Status.Phase != corev1.PodSucceeded }
	op = NewStatusOp(c, stale)
	op.Guard = notDone
	op.Mutate(func(p *corev1.Pod) { p.Status.Message = "retried" })
	if ok, err := op.Flush(ctx); err != nil || !ok || writes.Load() != 2 || op.Object().Status.HostIP != "10.0.0.1" || op.Object().Status.Message != "retried" {
		t.Fatalf("retry: ok=%v err=%v writes=%d status=%+v", ok, err, writes.Load(), op.Object().Status)
	}

	stale = op.Object()
	if _, err := UpdateStatus(ctx, c, stale, func(p *corev1.Pod) bool { p.Status.Phase = corev1.PodSucceeded; return true }); err != nil {
		t.Fatal(err)
	}
	noRetry := NewStatusOp(c, stale)
	noRetry.NoConflictRetry, noRetry.BeforeWrite = true, func(p *corev1.Pod) { p.Status.StartTime = &t2 }
	noRetry.Mutate(func(p *corev1.Pod) { p.Status.Message = "stale" })
	if _, err := noRetry.Flush(ctx); !k8serrors.IsConflict(err) || !noRetry.Object().Status.StartTime.Equal(&t1) {
		t.Fatalf("no-retry: err=%v start=%v", err, noRetry.Object().Status.StartTime)
	}
	guarded := NewStatusOp(c, stale)
	guarded.Guard = notDone
	guarded.Mutate(func(p *corev1.Pod) { p.Status.Message = "skip" })
	if ok, err := guarded.Flush(ctx); err != nil || ok || guarded.Object().Status.Phase != corev1.PodSucceeded || guarded.Object().Status.Message == "skip" {
		t.Fatalf("guarded: ok=%v err=%v status=%+v", ok, err, guarded.Object().Status)
	}
}

func TestUpdateStatus(t *testing.T) {
	ctx := t.Context()
	c, writes, in := newFake(t, corev1.PodRunning)
	if _, err := UpdateStatus(ctx, c, in, func(*corev1.Pod) bool { return false }); err != nil || writes.Load() != 0 {
		t.Fatalf("skip: err=%v writes=%d", err, writes.Load())
	}
	var injected bool
	got, err := UpdateStatus(ctx, c, in, func(p *corev1.Pod) bool {
		if !injected {
			injected = true
			other := clone(p)
			other.Status.HostIP = "10.0.0.2"
			if err := c.Status().Update(ctx, other); err != nil {
				t.Fatal(err)
			}
		}
		p.Status.Reason = "Checkpointed"
		return true
	})
	if err != nil || got.Status.HostIP != "10.0.0.2" || got.Status.Reason != "Checkpointed" || in.Status.Reason != "" {
		t.Fatalf("retry: err=%v got=%+v in=%+v", err, got.Status, in.Status)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := UpdateStatus(canceled, c, in, func(p *corev1.Pod) bool { p.Status.Message = "x"; return true }); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected Canceled, got %v", err)
	}
	if got, err = UpdateStatusDetached(canceled, c, in, time.Second, func(p *corev1.Pod) bool { p.Status.Message = "detached"; return true }); err != nil || got.Status.Message != "detached" || in.Status.Message != "" {
		t.Fatalf("detached: err=%v got=%+v in=%+v", err, got.Status, in.Status)
	}
	slow := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{Get: func(ctx context.Context, _ client.WithWatch, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
		<-ctx.Done()
		return ctx.Err()
	}}).Build()
	if _, err := UpdateStatusDetached(canceled, slow, in, 20*time.Millisecond, func(*corev1.Pod) bool { return true }); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}
