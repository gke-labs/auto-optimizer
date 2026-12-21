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

package tools

import (
	"context"
	"fmt"
	"io"
)

// fakeResponse is a canned result for one fakeSandbox.ExecCommand call.
type fakeResponse struct {
	result     *ExecCommandResult
	err        error
	afterWrite func()

	// block, if true, makes ExecCommand ignore result/err and instead block
	// until the call's context is done, then return its Err(). This lets
	// tests deterministically exercise cancellation/timeout behavior without
	// real sleeps or polling.
	block bool
}

// fakeSandbox is a test double for the Sandbox interface. It records every
// call it receives (in order) and returns responses queued up front, one
// per call. Tools that call ExecCommand more than once (e.g. WriteFileTool)
// can be exercised by queueing multiple responses.
type fakeSandbox struct {
	calls     []ExecCommandOptions
	ctxs      []context.Context
	responses []fakeResponse
}

func (f *fakeSandbox) ExecCommand(ctx context.Context, opts ExecCommandOptions) (*ExecCommandResult, error) {
	i := len(f.calls)
	f.calls = append(f.calls, opts)
	f.ctxs = append(f.ctxs, ctx)

	if i >= len(f.responses) {
		return nil, fmt.Errorf("unexpected ExecCommand call %d", i+1)
	}
	resp := f.responses[i]
	if resp.block {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	var res *ExecCommandResult
	if resp.result != nil {
		copied := *resp.result
		for _, s := range []struct {
			w io.Writer
			v *string
		}{{opts.Stdout, &copied.Stdout}, {opts.Stderr, &copied.Stderr}} {
			if s.w != nil {
				if _, err := io.WriteString(s.w, *s.v); err != nil {
					return nil, err
				}
				*s.v = ""
			}
		}
		res = &copied
	}
	if resp.afterWrite != nil {
		resp.afterWrite()
	}
	if resp.err != nil {
		return nil, resp.err
	}
	return res, nil
}
