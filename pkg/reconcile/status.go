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

// Package reconcile provides Kubernetes status-update helpers for immediate
// checkpoints and deferred per-reconcile flushes.
package reconcile

import (
	"context"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// DefaultDetachedTimeout bounds UpdateStatusDetached when timeout <= 0.
const DefaultDetachedTimeout = 10 * time.Second

func clone[T client.Object](obj T) T { return obj.DeepCopyObject().(T) }

// UpdateStatus fetches a fresh copy of obj, runs mutate, and writes status when
// mutate returns true and the whole object changed. It retries on conflicts,
// never mutates obj, and returns the resulting copy.
func UpdateStatus[T client.Object](ctx context.Context, c client.Client, obj T, mutate func(T) bool) (res T, err error) {
	if mutate == nil {
		return clone(obj), nil
	}
	key := client.ObjectKeyFromObject(obj)
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		cur := clone(obj)
		if err := c.Get(ctx, key, cur); err != nil {
			return err
		}
		before := clone(cur)
		if !mutate(cur) || equality.Semantic.DeepEqual(before, cur) {
			res = before
			return nil
		}
		if err := c.Status().Update(ctx, cur); err != nil {
			return err
		}
		res = cur
		return nil
	})
	return res, err
}

// UpdateStatusDetached runs UpdateStatus detached from caller cancellation and
// bounded by timeout.
func UpdateStatusDetached[T client.Object](ctx context.Context, c client.Client, obj T, timeout time.Duration, mutate func(T) bool) (T, error) {
	if timeout <= 0 {
		timeout = DefaultDetachedTimeout
	}
	detached, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	return UpdateStatus(detached, c, obj, mutate)
}

// StatusOp accumulates status mutations during a reconcile and writes them in
// one Status().Update call on Flush.
type StatusOp[T client.Object] struct {
	Guard           func(T) bool // Precondition checked against the last persisted object.
	BeforeWrite     func(T)      // Hook run on a candidate copy before write when the object changed.
	NoConflictRetry bool         // Disables conflict retries on Flush.

	client         client.Client
	obj, persisted T
	mutations      []func(T)
}

// NewStatusOp creates a StatusOp working on deep copies of obj.
func NewStatusOp[T client.Object](c client.Client, obj T) *StatusOp[T] {
	return &StatusOp[T]{client: c, obj: clone(obj), persisted: clone(obj)}
}

// Object returns the working copy tracked by op. Flush only replays and retries
// changes recorded with Mutate, not direct edits to Object().
func (op *StatusOp[T]) Object() T { return op.obj }

// Mutate applies fn to the working copy and records it for replay on conflict.
func (op *StatusOp[T]) Mutate(fn func(T)) {
	if fn != nil && (op.Guard == nil || op.Guard(op.persisted)) {
		fn(op.obj)
		op.mutations = append(op.mutations, fn)
	}
}

// Flush writes pending changes in one Status().Update call, skipping writes
// when the whole object equals the last persisted snapshot or Guard returns
// false. On conflict, it replays Mutate calls unless NoConflictRetry is set.
func (op *StatusOp[T]) Flush(ctx context.Context) (updated bool, err error) {
	if equality.Semantic.DeepEqual(op.persisted, op.obj) || (op.Guard != nil && !op.Guard(op.persisted)) {
		op.mutations = nil
		return false, nil
	}
	key, attempt := client.ObjectKeyFromObject(op.obj), 0
	canRetry := func(err error) bool { return !op.NoConflictRetry && len(op.mutations) > 0 && k8serrors.IsConflict(err) }
	err = retry.OnError(retry.DefaultRetry, canRetry, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		cand := clone(op.obj)
		if attempt > 0 {
			if err := op.client.Get(ctx, key, cand); err != nil {
				return err
			}
			before := clone(cand)
			if op.Guard == nil || op.Guard(cand) {
				for _, fn := range op.mutations {
					fn(cand)
				}
			}
			if equality.Semantic.DeepEqual(before, cand) {
				op.obj, op.persisted, op.mutations = before, clone(before), nil
				return nil
			}
		}
		attempt++
		if op.BeforeWrite != nil {
			op.BeforeWrite(cand)
		}
		if err := op.client.Status().Update(ctx, cand); err != nil {
			return err
		}
		op.obj, op.persisted, op.mutations, updated = cand, clone(cand), nil, true
		return nil
	})
	return updated, err
}
