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
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestRunCommandSchema(t *testing.T) {
	tool := &RunCommand{}
	schema := tool.Schema()

	if schema.Function.Name != "run_command" {
		t.Errorf("Name = %q, want %q", schema.Function.Name, "run_command")
	}

	params, ok := schema.Function.Parameters.(map[string]any)
	if !ok {
		t.Fatalf("Parameters is not a map[string]any: %T", schema.Function.Parameters)
	}
	required, ok := params["required"].([]string)
	if !ok || !cmp.Equal(required, []string{"command"}) {
		t.Errorf("required = %v, want [command]", params["required"])
	}
}

func TestRunCommandRun_Success(t *testing.T) {
	sandbox := &fakeSandbox{
		responses: []fakeResponse{{result: &ExecCommandResult{Stdout: "hello\n", Stderr: "", ExitCode: 0}}},
	}
	tool := &RunCommand{Command: "echo hello"}

	msg, err := tool.Run(t.Context(), sandbox)
	if err != nil {
		t.Fatalf("Run() returned error: %v", err)
	}

	wantCmd := []string{"sh", "-c", "echo hello"}
	if diff := cmp.Diff(wantCmd, sandbox.calls[0].Command); diff != "" {
		t.Errorf("ExecCommand called with wrong command (-want +got):\n%s", diff)
	}

	wantContent := "stdout:\nhello\n\nstderr:\n\nexit_code: 0"
	if msg.Content == nil || *msg.Content != wantContent {
		t.Errorf("Content = %v, want %q", msg.Content, wantContent)
	}
}

func TestRunCommandRun_NonZeroExitIsNotAnError(t *testing.T) {
	sandbox := &fakeSandbox{
		responses: []fakeResponse{{result: &ExecCommandResult{Stdout: "", Stderr: "not found", ExitCode: 127}}},
	}
	tool := &RunCommand{Command: "nonexistent-binary"}

	msg, err := tool.Run(t.Context(), sandbox)
	if err != nil {
		t.Fatalf("Run() returned error for a non-zero exit code: %v", err)
	}
	if msg.Content == nil {
		t.Fatal("Content is nil")
	}
	wantContent := "stdout:\n\nstderr:\nnot found\nexit_code: 127"
	if *msg.Content != wantContent {
		t.Errorf("Content = %q, want %q", *msg.Content, wantContent)
	}
}

func TestRunCommandRun_SandboxError(t *testing.T) {
	sandboxErr := errors.New("exec failed")
	sandbox := &fakeSandbox{responses: []fakeResponse{{err: sandboxErr}}}
	tool := &RunCommand{Command: "echo hello"}

	msg, err := tool.Run(t.Context(), sandbox)
	if !errors.Is(err, sandboxErr) {
		t.Errorf("err = %v, want %v", err, sandboxErr)
	}
	if msg.Content != nil {
		t.Errorf("Content = %v, want nil", msg.Content)
	}
}

func TestToolOutputBounds(t *testing.T) {
	tmpDir := t.TempDir()
	t.Setenv("TMPDIR", tmpDir)
	inspectTmp := func(t *testing.T) (count int, stdoutSize, stderrSize int64) {
		t.Helper()
		entries, err := os.ReadDir(tmpDir)
		if err != nil {
			t.Fatalf("ReadDir(%q): %v", tmpDir, err)
		}
		for _, e := range entries {
			info, err := e.Info()
			if err != nil {
				t.Fatalf("Info(%q): %v", e.Name(), err)
			}
			if strings.HasPrefix(e.Name(), "ao-tool-stdout-") {
				stdoutSize = info.Size()
			} else if strings.HasPrefix(e.Name(), "ao-tool-stderr-") {
				stderrSize = info.Size()
			}
		}
		return len(entries), stdoutSize, stderrSize
	}

	notice := fmt.Sprintf("\n[Output truncated at %d bytes]", maxToolOutputSize)
	execErr := errors.New("sandbox exec failed")
	exactO, exactE := strings.Repeat("o", maxToolOutputSize), strings.Repeat("e", maxToolOutputSize)
	pad := strings.Repeat("x", 4096)
	overO, overE := exactO+pad, exactE+pad
	mkdirResp := []fakeResponse{{result: &ExecCommandResult{Stdout: pad, Stderr: pad}}}

	tests := []struct {
		name        string
		tool        Tool
		prep        []fakeResponse
		resp        fakeResponse
		wantContent string
		wantErr     error
	}{
		{"run_command exact limit", &RunCommand{Command: "cmd"}, nil, fakeResponse{result: &ExecCommandResult{Stdout: exactO, Stderr: exactE}}, fmt.Sprintf("stdout:\n%s\nstderr:\n%s\nexit_code: 0", exactO, exactE), nil},
		{"run_command oversized", &RunCommand{Command: "cmd"}, nil, fakeResponse{result: &ExecCommandResult{Stdout: overO, Stderr: overE, ExitCode: 1}}, fmt.Sprintf("stdout:\n%s%s\nstderr:\n%s%s\nexit_code: 1", exactO, notice, exactE, notice), nil},
		{"run_command exec error", &RunCommand{Command: "cmd"}, nil, fakeResponse{result: &ExecCommandResult{Stdout: "partial"}, err: execErr}, "", execErr},
		{"read exit 0 oversized", &ReadFileTool{Path: "big.txt"}, nil, fakeResponse{result: &ExecCommandResult{Stdout: overO, Stderr: overE}}, exactO + notice, nil},
		{"ls non-zero oversized", &ListFilesTool{Path: "dir"}, nil, fakeResponse{result: &ExecCommandResult{Stdout: overO, Stderr: overE, ExitCode: 2}}, fmt.Sprintf("Failed to list %q:\nstdout:\n%s%s\nstderr:\n%s%s\nexit_code: 2", "dir", exactO, notice, exactE, notice), nil},
		{"write exit 0 cleanup", &WriteFileTool{Path: "dir/ok.txt", Content: "hi"}, mkdirResp, fakeResponse{result: &ExecCommandResult{Stdout: overO, Stderr: overE}}, `Wrote file "dir/ok.txt"`, nil},
		{"write non-zero oversized", &WriteFileTool{Path: "dir/fail.txt", Content: "hi"}, mkdirResp, fakeResponse{result: &ExecCommandResult{Stdout: overO, Stderr: overE, ExitCode: 1}}, fmt.Sprintf("failed to write file %q:\nstdout:\n%s%s\nstderr:\n%s%s\nexit_code: 1", "dir/fail.txt", exactO, notice, exactE, notice), nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var during int
			var outSize, errSize int64
			resp := tc.resp
			resp.afterWrite = func() { during, outSize, errSize = inspectTmp(t) }
			sb := &fakeSandbox{responses: append(append([]fakeResponse(nil), tc.prep...), resp)}

			msg, err := tc.tool.Run(t.Context(), sb)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Run() error = %v, want %v", err, tc.wantErr)
			}
			after, _, _ := inspectTmp(t)
			if during != 2 || after != 0 {
				t.Errorf("temp files during/after exec = %d/%d, want 2/0", during, after)
			}
			if len(tc.prep) > 0 && (sb.calls[0].Stdout != io.Discard || sb.calls[0].Stderr != io.Discard) {
				t.Errorf("mkdir stdout/stderr = %v/%v, want io.Discard", sb.calls[0].Stdout, sb.calls[0].Stderr)
			}
			if wantOut, wantErr := int64(len(tc.resp.result.Stdout)), int64(len(tc.resp.result.Stderr)); outSize != wantOut || errSize != wantErr {
				t.Errorf("spooled sizes stdout/stderr = %d/%d, want %d/%d", outSize, errSize, wantOut, wantErr)
			}
			if tc.wantErr == nil {
				if msg.Content == nil || *msg.Content != tc.wantContent {
					t.Errorf("content mismatch: got nil=%v, want len %d", msg.Content == nil, len(tc.wantContent))
				}
			}
		})
	}
}
