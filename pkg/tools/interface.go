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

// Package tools provides the tool interface and registry for sandboxed tool execution.
// This package forks the upstream implementation from kubernetes-sigs/agent-sandbox/examples/sandboxed-tools
// at commit f83f2d87c1aeeb90407d8cfe9a0c1fad74044304.
package tools

import (
	"context"
	"fmt"
	"io"
	"os"

	"github.com/gke-labs/auto-optimizer/pkg/llm"
	"github.com/gke-labs/auto-optimizer/pkg/scoped"
)

// Tool defines the interface for all tools that an LLM can invoke.
type Tool interface {
	// Schema returns the schema of the tool, including its name, description, and parameters.
	// The LLM uses this schema to understand how and when to invoke the tool.
	Schema() llm.Tool

	// Run executes the tool's action inside the provided sandbox and returns the result message.
	Run(ctx context.Context, sandbox Sandbox) (llm.Message, error)
}

// Sandbox executes commands in an isolated environment.
type Sandbox interface {
	// ExecCommand runs a command inside the sandbox container using the specified options.
	// When options omit Stdout or Stderr, ExecCommand captures those streams and returns them
	// in the returned result. ExecCommand returns command exit codes in the result instead
	// of returning them as errors.
	ExecCommand(ctx context.Context, opts ExecCommandOptions) (*ExecCommandResult, error)
}

// ExecCommandResult holds the output and exit code from an executed command.
type ExecCommandResult struct {
	// Stdout holds the captured standard output.
	// ExecCommand only populates this field when ExecCommandOptions.Stdout is nil.
	Stdout string

	// Stderr holds the captured standard error.
	// ExecCommand only populates this field when ExecCommandOptions.Stderr is nil.
	Stderr string

	// ExitCode is the exit status that the process returned.
	ExitCode int
}

// ExecCommandOptions specifies the execution settings for a sandbox command.
type ExecCommandOptions struct {
	// Command contains the executable name and its arguments, such as []string{"sh", "-c", "uname -a"}.
	Command []string

	// Stdin provides input to the standard input stream of the command.
	Stdin io.Reader

	// Stdout receives the standard output stream of the command.
	// When Stdout is nil, ExecCommand captures the output and returns it in the result.
	Stdout io.Writer

	// Stderr receives the standard error stream of the command.
	// When Stderr is nil, ExecCommand captures the error output and returns it in the result.
	Stderr io.Writer

	// Stream forces streamed execution via the underlying process service even when all stream fields are nil.
	Stream bool
}

// maxToolOutputSize bounds stdout and stderr returned to the model per stream.
const maxToolOutputSize = 8 * (1 << 20) // 8 MiB

type outputPolicy int

const (
	captureAll outputPolicy = iota
	captureStdoutAndError
	captureOnError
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

// execBounded runs opts in sandbox while spooling complete stdout and stderr
// streams to temporary files, then reads at most maxToolOutputSize bytes from
// each stream required by policy. It closes and removes both temporary files
// before returning.
func execBounded(ctx context.Context, sandbox Sandbox, toolName string, opts ExecCommandOptions, policy outputPolicy) (*ExecCommandResult, error) {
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
	if policy != captureOnError || res.ExitCode != 0 {
		if stdoutStr, stdoutTrunc, err = readOutputPrefix(stdoutFile, maxToolOutputSize); err != nil {
			return nil, fmt.Errorf("reading tool stdout: %w", err)
		}
	}
	if policy == captureAll || res.ExitCode != 0 {
		if stderrStr, stderrTrunc, err = readOutputPrefix(stderrFile, maxToolOutputSize); err != nil {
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
