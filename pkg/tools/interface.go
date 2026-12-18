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
// It defines how the LLM interacts with tools that execute inside an isolated sandbox.
// This package is a fork of kubernetes-sigs/agent-sandbox/examples/sandboxed-tools at commit f83f2d87c1aeeb90407d8cfe9a0c1fad74044304.
package tools

import (
	"context"
	"io"

	"github.com/gke-labs/auto-optimizer/pkg/llm"
)

// Tool defines the interface for all tools that an LLM can invoke.
// Implementing this interface allows tools to be registered and automatically discovered by the LLM.
type Tool interface {
	// Schema returns the metadata and parameter definitions of the tool.
	// The LLM uses this schema to understand when to call the tool and what parameters to provide.
	Schema() llm.Tool

	// Run executes the tool's action inside the provided sandbox.
	// It returns a message containing the execution result or an error if the action fails.
	Run(ctx context.Context, sandbox Sandbox) (llm.Message, error)
}

// Sandbox defines the interface for executing commands in an isolated environment.
// This interface decouples tool implementations from the specific sandbox runtime.
type Sandbox interface {
	// ExecCommand runs a command inside the sandbox container using the specified options.
	// When the options omit Stdout or Stderr, ExecCommand captures those streams and returns them in the result.
	// ExecCommand returns command exit codes inside the result instead of returning them as errors.
	// This design choice lets callers inspect failure outputs without handling process exits as system errors.
	ExecCommand(ctx context.Context, opts ExecCommandOptions) (*ExecCommandResult, error)
}

// ExecCommandResult holds the outputs and exit status of a completed sandbox command.
// Callers inspect this result to determine if the command succeeded and to parse its output.
type ExecCommandResult struct {
	// Stdout contains the captured standard output of the executed command.
	// The Sandbox only populates this field when ExecCommandOptions.Stdout is nil.
	Stdout string

	// Stderr contains the captured standard error of the executed command.
	// The Sandbox only populates this field when ExecCommandOptions.Stderr is nil.
	Stderr string

	// ExitCode is the numerical exit status returned by the completed command.
	// A value of zero typically indicates successful execution.
	ExitCode int
}

// ExecCommandOptions specifies the configuration settings for running a command in a sandbox.
// Callers use these options to customize command input, output redirection, and streaming behavior.
type ExecCommandOptions struct {
	// Command contains the executable name followed by its arguments.
	// For example, []string{"sh", "-c", "uname -a"} runs the uname utility via a shell.
	Command []string

	// Stdin provides the standard input stream for the command.
	// Use this field to send interactive input or stream data to the executing process.
	Stdin io.Reader

	// Stdout receives the standard output stream of the command.
	// When this writer is nil, ExecCommand captures the standard output and returns it in ExecCommandResult.
	Stdout io.Writer

	// Stderr receives the standard error stream of the command.
	// When this writer is nil, ExecCommand captures the standard error and returns it in ExecCommandResult.
	Stderr io.Writer

	// Stream forces the execution to use streaming mode even when Stdin, Stdout, and Stderr are nil.
	// This enables real-time interaction and output handling for long-running processes.
	Stream bool
}
