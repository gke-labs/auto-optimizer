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
	"sync"

	"github.com/go-logr/logr"

	"github.com/gke-labs/auto-optimizer/pkg/scoped"
	"github.com/gke-labs/auto-optimizer/pkg/tools"
)

const (
	defaultTailLines         = 50
	maxTailBytes             = 64 << 10 // 64 KiB cap on combined verify output tail
	maxVerifyLogBytes        = 10 << 20 // 10 MiB cap on streamed verify output log
	verifyLogTruncatedNotice = "\n[output truncated at 10 MiB]\n"
)

// VerifyResult contains the exit code and the output tail of a verify command.
type VerifyResult struct {
	ExitCode int
	Tail     string // last tailLines lines of combined stdout and stderr, capped at 64 KiB
}

// RunVerify runs a goal's verify command in the sandbox at repoDir and keeps
// the last tailLines lines of combined stdout and stderr, capped at 64 KiB.
// When tailLines is zero or negative, RunVerify defaults to 50 lines.
// If the command fails to complete after producing output, RunVerify returns a
// partial VerifyResult with the captured tail alongside the error.
func (s *Sandbox) RunVerify(ctx context.Context, repoDir, command string, tailLines int) (*VerifyResult, error) {
	return s.RunVerifyTo(ctx, repoDir, command, tailLines, nil)
}

// RunVerifyTo runs a goal's verify command in the sandbox at repoDir, keeps
// the bounded output tail in [VerifyResult], and tees combined stdout and
// stderr to logOut when non-nil up to a 10 MiB cap.
func (s *Sandbox) RunVerifyTo(ctx context.Context, repoDir, command string, tailLines int, logOut io.Writer) (*VerifyResult, error) {
	if s == nil {
		return nil, errors.New("sandbox is nil")
	}
	return RunVerifyTo(ctx, s, repoDir, command, tailLines, logOut)
}

// RunVerify runs a goal's verify command in sb at repoDir and keeps the last
// tailLines lines of combined stdout and stderr, capped at 64 KiB.
func RunVerify(ctx context.Context, sb tools.Sandbox, repoDir, command string, tailLines int) (*VerifyResult, error) {
	return RunVerifyTo(ctx, sb, repoDir, command, tailLines, nil)
}

// RunVerifyTo runs a goal's verify command in sb at repoDir, keeps the bounded
// output tail in [VerifyResult], and tees combined stdout and stderr to logOut
// when non-nil up to a 10 MiB cap.
// Write errors on logOut are logged and do not abort the verify command.
func RunVerifyTo(ctx context.Context, sb tools.Sandbox, repoDir, command string, tailLines int, logOut io.Writer) (*VerifyResult, error) {
	if sb == nil {
		return nil, errors.New("sandbox is nil")
	}

	fullCmd := command
	if repoDir != "" {
		fullCmd = fmt.Sprintf("cd %s && %s", shellQuote(repoDir), command)
	}

	tw := newTailWriter(tailLines)
	var out io.Writer = tw
	if logOut != nil {
		out = io.MultiWriter(tw, newCappedLogWriter(scoped.Log(ctx), logOut, maxVerifyLogBytes))
	}
	opts := tools.ExecCommandOptions{
		Command: []string{"sh", "-c", fullCmd},
		Stdout:  out,
		Stderr:  out,
	}

	res, err := sb.ExecCommand(ctx, opts)
	if err != nil {
		if tail := tw.String(); tail != "" {
			return &VerifyResult{Tail: tail}, err
		}
		return nil, err
	}

	return &VerifyResult{
		ExitCode: res.ExitCode,
		Tail:     tw.String(),
	}, nil
}

// VerifyEventData builds the event data payload for verify_passed and verify_failed events.
func VerifyEventData(res *VerifyResult, includeExitCode bool, logName string) map[string]any {
	data := make(map[string]any, 3)
	if res != nil {
		if includeExitCode {
			data["exitCode"] = res.ExitCode
		}
		if res.Tail != "" {
			data["tail"] = res.Tail
		}
	}
	if logName != "" {
		data["logFile"] = logName
	}
	if len(data) == 0 {
		return nil
	}
	return data
}

type cappedLogWriter struct {
	mu        sync.Mutex
	out       io.Writer
	log       logr.Logger
	limit     int64
	written   int64
	truncated bool
	failed    bool
}

func newCappedLogWriter(log logr.Logger, out io.Writer, limit int64) *cappedLogWriter {
	return &cappedLogWriter{out: out, log: log, limit: limit}
}

func (w *cappedLogWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	n := len(p)
	if n == 0 || w.truncated || w.failed {
		return n, nil
	}

	remaining := w.limit - w.written
	chunk := p
	overflow := int64(n) > remaining
	if overflow {
		chunk = p[:remaining]
	}
	if len(chunk) > 0 {
		if _, err := w.out.Write(chunk); err != nil {
			w.log.Error(err, "failed to write verify output log")
			w.failed = true
			return n, nil
		}
		w.written += int64(len(chunk))
	}
	if overflow {
		w.truncated = true
		if _, err := io.WriteString(w.out, verifyLogTruncatedNotice); err != nil {
			w.log.Error(err, "failed to write verify log truncation notice")
			w.failed = true
		}
	}
	return n, nil
}

// shellQuote wraps s in single quotes and escapes any embedded single quotes.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

type tailWriter struct {
	mu        sync.Mutex
	tailLines int
	buf       []byte
	pos       int
	full      bool
}

func newTailWriter(tailLines int) *tailWriter {
	if tailLines <= 0 {
		tailLines = defaultTailLines
	}
	return &tailWriter{
		tailLines: tailLines,
	}
}

func (w *tailWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	n := len(p)
	if n == 0 {
		return 0, nil
	}
	if n >= maxTailBytes {
		p = p[n-maxTailBytes:]
		if cap(w.buf) < maxTailBytes {
			w.buf = make([]byte, maxTailBytes)
		} else {
			w.buf = w.buf[:maxTailBytes]
		}
		copy(w.buf, p)
		w.pos = 0
		w.full = true
		return n, nil
	}
	if !w.full {
		if needed := len(w.buf) + n; needed < maxTailBytes {
			if needed > cap(w.buf) {
				newCap := min(max(cap(w.buf)*2, needed), maxTailBytes)
				grown := make([]byte, len(w.buf), newCap)
				copy(grown, w.buf)
				w.buf = grown
			}
			w.buf = append(w.buf, p...)
			return n, nil
		}
		buf := w.buf
		if cap(buf) < maxTailBytes {
			buf = make([]byte, len(w.buf), maxTailBytes)
			copy(buf, w.buf)
		}
		first := maxTailBytes - len(buf)
		buf = append(buf, p[:first]...)
		rest := p[first:]
		copy(buf, rest)
		w.buf = buf
		w.pos = len(rest)
		w.full = true
		return n, nil
	}
	first := min(n, maxTailBytes-w.pos)
	copy(w.buf[w.pos:], p[:first])
	if first < n {
		copy(w.buf, p[first:])
	}
	w.pos = (w.pos + n) % maxTailBytes
	return n, nil
}

func (w *tailWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()

	data := w.buf
	if w.full && w.pos != 0 {
		data = make([]byte, maxTailBytes)
		n := copy(data, w.buf[w.pos:])
		copy(data[n:], w.buf[:w.pos])
	}
	if len(data) == 0 {
		return ""
	}

	end := len(data)
	if data[end-1] == '\n' {
		end--
	}
	start := 0
	for remaining := w.tailLines; remaining > 0; remaining-- {
		idx := bytes.LastIndexByte(data[:end], '\n')
		if idx == -1 {
			break
		}
		if remaining == 1 {
			start = idx + 1
			break
		}
		end = idx
	}
	return string(data[start:])
}
