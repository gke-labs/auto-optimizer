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

// Package geminicli provides a toolset that reproduces the gemini-cli tool
// surface in Go. It mirrors the tool names, parameter schemas, and system
// prompt from https://github.com/google-gemini/gemini-cli under the Apache 2.0
// license so sandboxes do not require a Node.js runtime.
//
// This package originates from
// kubernetes-sigs/agent-sandbox/examples/sandboxed-tools at commit
// f83f2d87c1aeeb90407d8cfe9a0c1fad74044304.
//
// The [ToolboxBinary] helper runs inside the sandbox and implements the
// filesystem tools list_directory, read_file, write_file, glob, grep_search,
// replace, and read_many_files. [RunShellCommandTool] executes bash directly
// inside the sandbox. Sandbox images for this toolset must include both bash
// and the [ToolboxBinary] executable built from cmd/geminicli-toolbox and
// packaged in images/geminicli-toolbox.
package geminicli

import (
	"github.com/gke-labs/auto-optimizer/pkg/tools"
)

// DefaultImage names the default sandbox container image for this toolset.
// No public registry hosts this image. Operators build it from the repository
// root with images/geminicli-toolbox/Dockerfile and load it into the cluster.
const DefaultImage = "geminicli-toolbox:latest"

// Toolset implements toolsets.Toolset for the gemini-cli tool surface.
type Toolset struct{}

// New returns a [Toolset] configured with the gemini-cli tools and system
// prompt.
func New() *Toolset {
	return &Toolset{}
}

// Name returns "geminicli", the identifier that selects this toolset.
func (t *Toolset) Name() string {
	return "geminicli"
}

// SystemPrompt returns the autonomous gemini-cli system prompt that seeds new
// sessions.
func (t *Toolset) SystemPrompt() string {
	return systemPrompt
}

// RegisterTools adds the implemented gemini-cli tools to registry. It registers
// [ListDirectoryTool], [ReadFileTool], [WriteFileTool], [GlobTool], [GrepTool],
// [ReplaceTool], [ReadManyFilesTool], and [RunShellCommandTool].
//
// The TODO notes below list the remaining tools from the gemini-cli manifest
// at packages/core/src/tools/definitions/base-declarations.ts.
//
// TODO: web_fetch - fetch URL(s) and process their content with a prompt.
// Needs outbound network access from the sandbox (or host-side fetching) and
// a summarization step; gemini-cli delegates the processing to the model.
//
// TODO: google_web_search - web search via the Gemini API's Google Search
// grounding. Requires Gemini API-specific support; there is no OpenAI-compat
// equivalent, so this would need a separate Gemini API client or a different
// search backend.
//
// TODO: write_todos - subtask/progress tracking. Purely host-side state (no
// sandbox involvement); needs somewhere to store the todo list on the
// Session and a way to render it in the CLI.
//
// TODO: ask_user - structured questions back to the user (choice/text/yesno).
// Needs harness support: a TurnEvents extension so front ends can prompt the
// user and return the answer as the tool result.
//
// TODO: run_shell_command is_background parity - gemini-cli reports
// background PIDs and the process-group PGID and offers wait/kill management
// of background processes; we only report the PID and a log file (see
// shell.go).
//
// TODO: enter_plan_mode / exit_plan_mode - read-only planning mode with a
// plan file and an approval gate. Needs harness support (tool filtering per
// mode and an approval flow), not just a tool implementation.
//
// TODO: activate_skill - agent skills loaded from the workspace
// (.gemini/skills, and .agents/skills in newer layouts). Needs skill
// discovery in the sandbox plus prompt wiring for <available_skills>.
//
// TODO: save_memory / GEMINI.md context files - gemini-cli persists
// long-lived context by loading GEMINI.md files into the prompt and letting
// the model edit them. Our sessions only persist chat history and the
// sandbox filesystem; loading GEMINI.md from the sandbox home directory into
// the system prompt would be the natural equivalent (see prompt.go).
//
// Not planned (gemini-cli-internal or out of scope for this example):
// get_internal_docs, update_topic, complete_task, the subagent/tracker tools
// (agent, tracker_create_task, tracker_list_tasks, tracker_update_task), and
// the MCP tools (read_mcp_resource, list_mcp_resources).
func (t *Toolset) RegisterTools(registry *tools.Registry) {
	registry.Add(&ListDirectoryTool{})
	registry.Add(&ReadFileTool{})
	registry.Add(&WriteFileTool{})
	registry.Add(&GlobTool{})
	registry.Add(&GrepTool{})
	registry.Add(&ReplaceTool{})
	registry.Add(&ReadManyFilesTool{})
	registry.Add(&RunShellCommandTool{})
}

// DefaultImage returns the [DefaultImage] constant for this toolset.
func (t *Toolset) DefaultImage() string {
	return DefaultImage
}
