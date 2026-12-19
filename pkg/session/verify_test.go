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

package session

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRunVerify_Passing(t *testing.T) {
	srv := &fakeProcessServer{
		startStdout: [][]byte{
			[]byte("=== RUN   TestSample\n--- PASS: TestSample (0.01s)\nPASS\nok  \tpkg/sample\t0.02s\n"),
		},
		startExit: 0,
	}
	sb, cleanup := setupTestProcessClient(t, srv, nil, "")
	defer cleanup()

	res, err := sb.RunVerify(t.Context(), "/workspace/repo", "go test ./...", 50)
	if err != nil {
		t.Fatalf("RunVerify() error = %v, want nil", err)
	}

	if res.ExitCode != 0 {
		t.Errorf("ExitCode = %d, want 0", res.ExitCode)
	}
	wantTail := "=== RUN   TestSample\n--- PASS: TestSample (0.01s)\nPASS\nok  \tpkg/sample\t0.02s\n"
	if res.Tail != wantTail {
		t.Errorf("Tail = %q, want %q", res.Tail, wantTail)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.startCalls) != 1 {
		t.Fatalf("startCalls count = %d, want 1", len(srv.startCalls))
	}
	wantCmd := []string{"sh", "-c", "cd '/workspace/repo' && go test ./..."}
	if diff := cmp.Diff(wantCmd, srv.startCalls[0].Config.Command); diff != "" {
		t.Errorf("command mismatch (-want +got):\n%s", diff)
	}
}

func TestRunVerify_FailingExitCode(t *testing.T) {
	srv := &fakeProcessServer{
		startStderr: [][]byte{
			[]byte("--- FAIL: TestFail (0.01s)\nFAIL\nexit status 1\n"),
		},
		startExit: 1,
	}
	sb, cleanup := setupTestProcessClient(t, srv, nil, "")
	defer cleanup()

	res, err := sb.RunVerify(t.Context(), "/workspace/repo", "go test ./...", 50)
	if err != nil {
		t.Fatalf("RunVerify() error = %v, want nil (non-zero exit is not an error)", err)
	}

	if res.ExitCode != 1 {
		t.Errorf("ExitCode = %d, want 1", res.ExitCode)
	}
	wantTail := "--- FAIL: TestFail (0.01s)\nFAIL\nexit status 1\n"
	if res.Tail != wantTail {
		t.Errorf("Tail = %q, want %q", res.Tail, wantTail)
	}
}

func TestRunVerify_TailLines_KeepsLastNLinesAcrossStdoutAndStderr(t *testing.T) {
	srv := &fakeProcessServer{
		startStdout: [][]byte{
			[]byte("out 1\nout 2\n"),
			[]byte("out 3\n"),
		},
		startStderr: [][]byte{
			[]byte("err 1\nerr 2\n"),
			[]byte("err 3\n"),
		},
		startExit: 0,
	}
	sb, cleanup := setupTestProcessClient(t, srv, nil, "")
	defer cleanup()

	// 6 lines in total across stdout and stderr. With tailLines = 3, only the last 3 lines should remain.
	res, err := sb.RunVerify(t.Context(), "/workspace/repo", "verify.sh", 3)
	if err != nil {
		t.Fatalf("RunVerify() error = %v", err)
	}

	wantTail := "err 1\nerr 2\nerr 3\n"
	if res.Tail != wantTail {
		t.Errorf("Tail = %q, want %q", res.Tail, wantTail)
	}
}

func TestRunVerify_TailLines_Default50WhenZero(t *testing.T) {
	var lines []string
	var chunks [][]byte
	for i := 1; i <= 60; i++ {
		line := fmt.Sprintf("line %d\n", i)
		lines = append(lines, line)
		chunks = append(chunks, []byte(line))
	}

	srv := &fakeProcessServer{
		startStdout: chunks,
		startExit:   0,
	}
	sb, cleanup := setupTestProcessClient(t, srv, nil, "")
	defer cleanup()

	// tailLines = 0 should default to 50
	res, err := sb.RunVerify(t.Context(), "/workspace/repo", "test.sh", 0)
	if err != nil {
		t.Fatalf("RunVerify() error = %v", err)
	}

	wantTail := strings.Join(lines[10:], "")
	if res.Tail != wantTail {
		t.Errorf("Tail mismatch: got %d lines, want 50 lines", len(strings.Split(res.Tail, "\n"))-1)
	}
}

func TestRunVerify_ExecutionFailure(t *testing.T) {
	srv := &fakeProcessServer{
		startErr: errors.New("sandboxd daemon unavailable"),
	}
	sb, cleanup := setupTestProcessClient(t, srv, nil, "")
	defer cleanup()

	res, err := sb.RunVerify(t.Context(), "/workspace/repo", "go test ./...", 50)
	if err == nil {
		t.Fatal("RunVerify() error = nil, want execution failure error")
	}
	if res != nil {
		t.Errorf("RunVerify() result = %v, want nil", res)
	}
}

func TestRunVerify_TimeoutReturnsPartialTail(t *testing.T) {
	srv := &fakeProcessServer{
		startStdout:  [][]byte{[]byte("step 1 ok\nrunning slow test...\n")},
		startBlockCh: make(chan struct{}),
	}
	sb, cleanup := setupTestProcessClient(t, srv, nil, "")
	defer cleanup()

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()

	res, err := sb.RunVerify(ctx, "/workspace/repo", "go test ./...", 50)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("RunVerify() error = %v, want DeadlineExceeded", err)
	}
	wantTail := "step 1 ok\nrunning slow test...\n"
	if res == nil || res.Tail != wantTail {
		t.Errorf("RunVerify() result = %+v, want Tail=%q", res, wantTail)
	}
}

func TestRunVerify_GRPCDeadlineExceededReturnsPartialTail(t *testing.T) {
	srv := &fakeProcessServer{
		startStdout:    [][]byte{[]byte("step 1 ok\nrunning slow test...\n")},
		startStreamErr: status.Error(codes.DeadlineExceeded, "context deadline exceeded"),
	}
	sb, cleanup := setupTestProcessClient(t, srv, nil, "")
	defer cleanup()

	res, err := sb.RunVerify(t.Context(), "/workspace/repo", "go test ./...", 50)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("RunVerify() error = %v, want DeadlineExceeded", err)
	}
	wantTail := "step 1 ok\nrunning slow test...\n"
	if res == nil || res.Tail != wantTail {
		t.Errorf("RunVerify() result = %+v, want Tail=%q", res, wantTail)
	}
}

func TestRunVerify_ShellQuoting(t *testing.T) {
	srv := &fakeProcessServer{
		startExit: 0,
	}
	sb, cleanup := setupTestProcessClient(t, srv, nil, "")
	defer cleanup()

	repoDir := "/workspace/dir with spaces/and 'single quotes'"
	cmd := "go test -v ./... && echo \"done\""
	_, err := sb.RunVerify(t.Context(), repoDir, cmd, 10)
	if err != nil {
		t.Fatalf("RunVerify() error = %v", err)
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if len(srv.startCalls) != 1 {
		t.Fatalf("startCalls count = %d, want 1", len(srv.startCalls))
	}
	wantCmd := []string{
		"sh",
		"-c",
		"cd '/workspace/dir with spaces/and '\\''single quotes'\\''' && go test -v ./... && echo \"done\"",
	}
	if diff := cmp.Diff(wantCmd, srv.startCalls[0].Config.Command); diff != "" {
		t.Errorf("command mismatch (-want +got):\n%s", diff)
	}
}

func TestTailWriter_ChunkedAndIncompleteLines(t *testing.T) {
	tw := newTailWriter(3)
	// Write chunked without trailing newline at first
	_, _ = tw.Write([]byte("part1-"))
	_, _ = tw.Write([]byte("part2\n"))
	_, _ = tw.Write([]byte("line2\nline3\nline4\nfinal-no-newline"))

	// Total lines:
	// 1: part1-part2\n
	// 2: line2\n
	// 3: line3\n
	// 4: line4\n
	// 5: final-no-newline
	// With tailLines = 3, should keep lines 3, 4, 5:
	want := "line3\nline4\nfinal-no-newline"
	if got := tw.String(); got != want {
		t.Errorf("tw.String() = %q, want %q", got, want)
	}
}

func TestTailWriter_CapsUnboundedSingleLine(t *testing.T) {
	tw := newTailWriter(50)
	chunks := [][]byte{
		bytes.Repeat([]byte("a"), maxTailBytes/2),
		bytes.Repeat([]byte("b"), maxTailBytes+128),
		bytes.Repeat([]byte("c"), maxTailBytes/4),
		[]byte("tail-marker"),
	}
	var all []byte
	for _, chunk := range chunks {
		n, err := tw.Write(chunk)
		if err != nil || n != len(chunk) {
			t.Fatalf("Write(%d) = (%d, %v), want (%d, nil)", len(chunk), n, err, len(chunk))
		}
		all = append(all, chunk...)
	}

	got := tw.String()
	want := string(all[len(all)-maxTailBytes:])
	if len(got) != maxTailBytes {
		t.Fatalf("len(tw.String()) = %d, want %d", len(got), maxTailBytes)
	}
	if got != want {
		t.Errorf("tw.String() tail mismatch: suffix=%q, want %q", got[len(got)-32:], want[len(want)-32:])
	}
	if cap(tw.buf) > maxTailBytes {
		t.Errorf("cap(tw.buf) = %d, want <= %d", cap(tw.buf), maxTailBytes)
	}

	// Completing the oversized line and adding a short line keeps both within maxTailBytes.
	suffix := []byte("\nexit status 1\n")
	if _, err := tw.Write(suffix); err != nil {
		t.Fatalf("Write(suffix) error = %v", err)
	}
	all = append(all, suffix...)
	got = tw.String()
	want = string(all[len(all)-maxTailBytes:])
	if len(got) != maxTailBytes {
		t.Fatalf("len(tw.String()) after newline = %d, want %d", len(got), maxTailBytes)
	}
	if got != want {
		t.Errorf("tw.String() after newline mismatch: suffix=%q, want %q", got[len(got)-32:], want[len(want)-32:])
	}
}

func TestTailWriter_CapsTotalBytesAcrossLinesAndWraps(t *testing.T) {
	tw := newTailWriter(50)
	var all []byte
	for i, ch := range []byte{'a', 'b', 'c', 'd'} {
		line := append(bytes.Repeat([]byte{ch}, maxTailBytes/2-1), '\n')
		if _, err := tw.Write(line); err != nil {
			t.Fatalf("Write line %d error = %v", i, err)
		}
		all = append(all, line...)
	}
	trailing := []byte("pending-tail")
	if _, err := tw.Write(trailing); err != nil {
		t.Fatalf("Write trailing error = %v", err)
	}
	all = append(all, trailing...)

	got := tw.String()
	want := string(all[len(all)-maxTailBytes:])
	if len(got) != maxTailBytes {
		t.Fatalf("len(tw.String()) = %d, want %d", len(got), maxTailBytes)
	}
	if got != want {
		t.Errorf("tw.String() mismatch: suffix=%q, want %q", got[len(got)-20:], want[len(want)-20:])
	}
	if cap(tw.buf) > maxTailBytes {
		t.Errorf("cap(tw.buf) = %d, want <= %d", cap(tw.buf), maxTailBytes)
	}

	// After wrapping the ring buffer, tailLines still trims to the last N lines.
	twShort := newTailWriter(2)
	_, _ = twShort.Write(bytes.Repeat([]byte("z"), maxTailBytes))
	_, _ = twShort.Write([]byte("\nline1\nline2\nline3\n"))
	if got, want := twShort.String(), "line2\nline3\n"; got != want {
		t.Errorf("twShort.String() = %q, want %q", got, want)
	}
}

func TestRunVerify_CapsOversizedOutput(t *testing.T) {
	srv := &fakeProcessServer{
		startStdout: [][]byte{
			bytes.Repeat([]byte("x"), maxTailBytes),
			bytes.Repeat([]byte("y"), maxTailBytes),
		},
		startStderr: [][]byte{
			[]byte("\nFAIL: verify\n"),
		},
		startExit: 1,
	}
	sb, cleanup := setupTestProcessClient(t, srv, nil, "")
	defer cleanup()

	res, err := sb.RunVerify(t.Context(), "/workspace/repo", "verify.sh", 50)
	if err != nil {
		t.Fatalf("RunVerify() error = %v, want nil", err)
	}
	if res.ExitCode != 1 {
		t.Errorf("ExitCode = %d, want 1", res.ExitCode)
	}
	if len(res.Tail) != maxTailBytes {
		t.Fatalf("len(Tail) = %d, want %d", len(res.Tail), maxTailBytes)
	}
	if !strings.HasSuffix(res.Tail, "\nFAIL: verify\n") {
		t.Errorf("Tail suffix = %q, want %q", res.Tail[len(res.Tail)-20:], "\nFAIL: verify\n")
	}
}

type errWriter struct{ err error }

func (w errWriter) Write([]byte) (int, error) { return 0, w.err }

func TestRunVerifyTo(t *testing.T) {
	run := func(srv *fakeProcessServer, tailLines int, out io.Writer) *VerifyResult {
		t.Helper()
		sb, cleanup := setupTestProcessClient(t, srv, nil, "")
		defer cleanup()
		res, err := sb.RunVerifyTo(t.Context(), "/workspace/repo", "test.sh", tailLines, out)
		if err != nil {
			t.Fatalf("RunVerifyTo() error = %v", err)
		}
		return res
	}

	var logBuf bytes.Buffer
	res := run(&fakeProcessServer{startStdout: [][]byte{[]byte("l1\nl2\nl3\nl4\n")}}, 2, &logBuf)
	if res.Tail != "l3\nl4\n" || logBuf.String() != "l1\nl2\nl3\nl4\n" {
		t.Errorf("Tail=%q log=%q, want last 2 lines and full log", res.Tail, logBuf.String())
	}

	logBuf.Reset()
	chunk := bytes.Repeat([]byte("a"), 1<<20)
	chunks := make([][]byte, 11)
	for i := range chunks {
		chunks[i] = chunk
	}
	res = run(&fakeProcessServer{startStdout: chunks, startStderr: [][]byte{[]byte("\nFINAL FAIL\n")}, startExit: 1}, 5, &logBuf)
	got := logBuf.Bytes()
	if res.ExitCode != 1 || !strings.HasSuffix(res.Tail, "\nFINAL FAIL\n") {
		t.Errorf("ExitCode=%d Tail=%q", res.ExitCode, res.Tail[max(0, len(res.Tail)-32):])
	}
	wantLen := maxVerifyLogBytes + len(verifyLogTruncatedNotice)
	if len(got) != wantLen || !bytes.HasSuffix(got, []byte(verifyLogTruncatedNotice)) || bytes.Count(got, []byte(verifyLogTruncatedNotice)) != 1 {
		t.Errorf("capped log len=%d count=%d, want %d with single notice", len(got), bytes.Count(got, []byte(verifyLogTruncatedNotice)), wantLen)
	}

	res = run(&fakeProcessServer{startStdout: [][]byte{[]byte("ok\n")}}, 50, errWriter{err: errors.New("disk full")})
	if res.ExitCode != 0 || res.Tail != "ok\n" {
		t.Errorf("write error affected verify: %+v", res)
	}
}
