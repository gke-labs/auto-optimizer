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
	"os"

	"github.com/gke-labs/auto-optimizer/pkg/scoped"
)

// MaxOutputSize bounds stdout and stderr that [ExecBounded] returns per stream.
const MaxOutputSize = 8 * (1 << 20) // 8 MiB

// OutputPolicy controls which spooled output streams [ExecBounded] reads into
// the returned [ExecCommandResult].
type OutputPolicy int

const (
	// CaptureAll reads both stdout and stderr regardless of the command exit code.
	CaptureAll OutputPolicy = iota

	// CaptureStdoutAndError reads stdout on every exit code and reads stderr only
	// when the command exits non-zero.
	CaptureStdoutAndError

	// CaptureOnError reads stdout and stderr only when the command exits non-zero.
	CaptureOnError
)

func closeAndRemoveTempFile(ctx context.Context, f *os.File) {
	if err := f.Close(); err != nil {
		scoped.Log(ctx).V(2).Info("failed to close tool output file", "path", f.Name(), "error", err)
	}
	if err := os.Remove(f.Name()); err != nil && !os.IsNotExist(err) {
		scoped.Log(ctx).V(2).Info("failed to remove tool output file", "path", f.Name(), "error", err)
	}
}

func readOutputPrefix(f *os.File, limit int64) (string, bool, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", false, err
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return "", false, err
	}
	if int64(len(data)) > limit {
		return string(data[:limit]), true, nil
	}
	return string(data), false, nil
}

// ExecBounded runs opts in sandbox while spooling complete stdout and stderr
// streams to temporary files. It reads at most [MaxOutputSize] bytes from each
// stream required by policy, appends a truncation notice when a stream exceeds
// [MaxOutputSize], and logs structured diagnostics. ExecBounded closes and
// removes both temporary files before returning.
func ExecBounded(ctx context.Context, sandbox Sandbox, toolName string, opts ExecCommandOptions, policy OutputPolicy) (*ExecCommandResult, error) {
	stdoutFile, err := os.CreateTemp("", "ao-tool-stdout-*")
	if err != nil {
		return nil, fmt.Errorf("creating tool stdout file: %w", err)
	}
	defer closeAndRemoveTempFile(ctx, stdoutFile)

	stderrFile, err := os.CreateTemp("", "ao-tool-stderr-*")
	if err != nil {
		return nil, fmt.Errorf("creating tool stderr file: %w", err)
	}
	defer closeAndRemoveTempFile(ctx, stderrFile)

	opts.Stdout, opts.Stderr = stdoutFile, stderrFile
	res, err := sandbox.ExecCommand(ctx, opts)
	if err != nil {
		return nil, err
	}

	var stdoutStr, stderrStr string
	var stdoutTrunc, stderrTrunc bool
	if policy != CaptureOnError || res.ExitCode != 0 {
		if stdoutStr, stdoutTrunc, err = readOutputPrefix(stdoutFile, MaxOutputSize); err != nil {
			return nil, fmt.Errorf("reading tool stdout: %w", err)
		}
	}
	if policy == CaptureAll || res.ExitCode != 0 {
		if stderrStr, stderrTrunc, err = readOutputPrefix(stderrFile, MaxOutputSize); err != nil {
			return nil, fmt.Errorf("reading tool stderr: %w", err)
		}
	}
	if stdoutTrunc || stderrTrunc {
		scoped.Log(ctx).Info("truncated tool output", "tool.name", toolName, "exit_code", res.ExitCode, "stdout.truncated", stdoutTrunc, "stderr.truncated", stderrTrunc)
	}
	if stdoutTrunc {
		stdoutStr += fmt.Sprintf("\n[Output truncated at %d bytes]", len(stdoutStr))
	}
	if stderrTrunc {
		stderrStr += fmt.Sprintf("\n[Output truncated at %d bytes]", len(stderrStr))
	}
	return &ExecCommandResult{Stdout: stdoutStr, Stderr: stderrStr, ExitCode: res.ExitCode}, nil
}
