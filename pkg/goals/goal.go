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

// Package goals parses and validates goal definitions from Markdown files.
// The package reads these files from a directory to represent expected outcomes for the optimizer.
package goals

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"math"
	"path"
	"sort"
	"strconv"
	"strings"

	"sigs.k8s.io/yaml"
)

// Kind identifies the evaluation style of a goal.
// A goal can use either automated metric measurements or human judgement.
type Kind string

const (
	// KindMetric indicates that a goal uses a command to measure progress.
	// The system re-runs this command to evaluate performance improvements.
	KindMetric Kind = "metric"
	// KindJudged indicates that a goal relies on maintainer approval.
	// This style does not use an automated measurement command.
	KindJudged Kind = "judged"
)

// Goal represents a parsed and validated goal definition.
// The system uses a Goal to define the optimization target and its constraints.
type Goal struct {
	// Name specifies the unique identifier of the goal.
	// This identifier matches the base name of the Markdown file.
	Name string `json:"name"`

	// Body contains the descriptive text of the goal in Markdown format.
	// This description explains the target and instructions for the agent.
	Body string `json:"body"`

	// Hash represents the SHA-256 checksum of the entire source file.
	// The system uses this hash to detect when the goal definition changes.
	Hash string `json:"hash"`

	// Metric defines the performance measurement parameters.
	// This field is nil for goals that rely on human judgement.
	Metric *Metric `json:"metric,omitempty"`

	// Verify specifies an optional verification command or script.
	// The system runs this command to ensure the workspace is correct.
	Verify string `json:"verify,omitempty"`

	// Budget sets limits on resource usage and execution time.
	// These limits prevent runaway resource consumption during runs.
	Budget *Budget `json:"budget,omitempty"`

	// Schedule determines when the optimizer runs the goal.
	// Valid options include daily, weekly, on-change, and manual.
	Schedule string `json:"schedule,omitempty"`

	// Agents lists the specific optimizer agent types permitted to work on this goal.
	// An empty list allows any available agent type.
	Agents []string `json:"agents,omitempty"`

	// Eternal controls whether the goal run remains active indefinitely.
	// When true, the optimizer continues searching for improvements even after meeting the target.
	Eternal bool `json:"eternal,omitempty"`
}

// Kind determines the evaluation style of the Goal.
// The method returns KindMetric if the Goal includes metric parameters, or KindJudged otherwise.
func (g *Goal) Kind() Kind {
	if g.Metric != nil {
		return KindMetric
	}
	return KindJudged
}

// Metric defines benchmark measurement parameters for a metric goal.
// The system runs the benchmark command to measure performance changes.
type Metric struct {
	// Command specifies the shell command that measures the metric value.
	// This command must output a single floating-point number.
	Command string `json:"command"`

	// Direction controls whether lower or higher values represent better performance.
	// Valid choices are "lower" or "higher".
	Direction string `json:"direction"`

	// Unit describes the measurement unit of the metric.
	// Examples include "ns/op", "bytes", and "seconds".
	Unit string `json:"unit,omitempty"`

	// MinImprovement specifies the threshold for a change to count as an improvement.
	// This value can be a percentage like "5%" or a raw float value like "10".
	MinImprovement string `json:"minImprovement,omitempty"`

	// Runs defines the number of times the system executes the command.
	// The system averages these runs to reduce measurement noise.
	Runs int `json:"runs,omitempty"`

	// Timeout sets the maximum duration permitted for a single run.
	// The system terminates the command if it exceeds this duration.
	Timeout string `json:"timeout,omitempty"`
}

// Budget defines resource and time limits for a goal run.
// The system enforces these limits to control operational costs.
type Budget struct {
	// MaxDuration specifies the maximum time allowed for the goal run.
	// The system stops the run once this limit expires.
	MaxDuration string `json:"maxDuration,omitempty"`

	// MaxCostUSD defines the maximum monetary budget allowed for the goal run in USD.
	// The system stops initiating new LLM calls or sandbox instances if costs exceed this limit.
	MaxCostUSD float64 `json:"maxCostUSD,omitempty"`
}

type rawGoal struct {
	Metric   *rawMetric `json:"metric"`
	Verify   string     `json:"verify"`
	Budget   *rawBudget `json:"budget"`
	Schedule string     `json:"schedule"`
	Agents   []string   `json:"agents"`
	Eternal  bool       `json:"eternal"`
}

type rawMetric struct {
	Command        string `json:"command"`
	Direction      string `json:"direction"`
	Unit           string `json:"unit"`
	MinImprovement string `json:"minImprovement"`
	Runs           *int   `json:"runs"`
	Timeout        string `json:"timeout"`
}

type rawBudget struct {
	MaxDuration string   `json:"maxDuration"`
	MaxCostUSD  *float64 `json:"maxCostUSD"`
}

// Parse parses and validates a goal from raw Markdown content.
// The caller provides a name, which must be safe to use in a branch name.
// The function extracts optional YAML front matter, calculates a content hash, and validates all fields.
func Parse(name string, data []byte) (*Goal, error) {
	if !isSafeGoalName(name) {
		return nil, fmt.Errorf("goals: invalid goal name %q: must be safe in a branch name (lower-case letters, digits, '-', '_', '.')", name)
	}

	h := sha256.Sum256(data)
	hash := hex.EncodeToString(h[:])

	yamlBytes, bodyBytes, hasFrontMatter, err := splitFrontMatter(data)
	if err != nil {
		return nil, err
	}

	g := &Goal{
		Name:     name,
		Body:     string(bodyBytes),
		Hash:     hash,
		Schedule: "on-change",
	}

	if !hasFrontMatter || len(bytes.TrimSpace(yamlBytes)) == 0 {
		return g, nil
	}

	var raw rawGoal
	if err := yaml.UnmarshalStrict(yamlBytes, &raw); err != nil {
		return nil, fmt.Errorf("goals: invalid front matter: %w", err)
	}

	// Schedule validation and defaulting
	if raw.Schedule != "" {
		switch raw.Schedule {
		case "daily", "weekly", "on-change", "manual":
			g.Schedule = raw.Schedule
		default:
			return nil, fmt.Errorf("goals: invalid schedule %q: must be one of daily, weekly, on-change, manual", raw.Schedule)
		}
	}

	g.Verify = raw.Verify
	g.Agents = raw.Agents
	g.Eternal = raw.Eternal

	if raw.Budget != nil {
		b := &Budget{
			MaxDuration: raw.Budget.MaxDuration,
		}
		if raw.Budget.MaxCostUSD != nil {
			b.MaxCostUSD = *raw.Budget.MaxCostUSD
		}
		g.Budget = b
	}

	if raw.Metric != nil {
		if strings.TrimSpace(raw.Metric.Command) == "" {
			return nil, fmt.Errorf("goals: metric section without command is an error")
		}

		if raw.Metric.Direction != "lower" && raw.Metric.Direction != "higher" {
			return nil, fmt.Errorf("goals: invalid metric direction %q: must be 'lower' or 'higher'", raw.Metric.Direction)
		}

		runs := 1
		if raw.Metric.Runs != nil {
			if *raw.Metric.Runs < 1 {
				return nil, fmt.Errorf("goals: invalid metric runs %d: must be at least 1", *raw.Metric.Runs)
			}
			runs = *raw.Metric.Runs
		}

		if raw.Metric.MinImprovement != "" {
			if !isValidMinImprovement(raw.Metric.MinImprovement) {
				return nil, fmt.Errorf("goals: invalid minImprovement %q: must be a number or percentage", raw.Metric.MinImprovement)
			}
		}

		g.Metric = &Metric{
			Command:        raw.Metric.Command,
			Direction:      raw.Metric.Direction,
			Unit:           raw.Metric.Unit,
			MinImprovement: raw.Metric.MinImprovement,
			Runs:           runs,
			Timeout:        raw.Metric.Timeout,
		}
	}

	return g, nil
}

// LoadDir reads every Markdown file in a directory and returns parsed goals.
// The function ignores subdirectories and files that do not end with the .md suffix.
// The returned slice contains the goals sorted alphabetically by name.
func LoadDir(fsys fs.FS, dir string) ([]*Goal, error) {
	if dir == "" {
		dir = "."
	}
	dir = path.Clean(dir)
	entries, err := fs.ReadDir(fsys, dir)
	if err != nil {
		return nil, err
	}

	goals := make([]*Goal, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		fileName := entry.Name()
		if !strings.HasSuffix(fileName, ".md") {
			continue
		}

		goalName := strings.TrimSuffix(fileName, ".md")
		filePath := path.Join(dir, fileName)
		data, err := fs.ReadFile(fsys, filePath)
		if err != nil {
			return nil, err
		}

		g, err := Parse(goalName, data)
		if err != nil {
			return nil, fmt.Errorf("parsing %s: %w", filePath, err)
		}
		goals = append(goals, g)
	}

	sort.Slice(goals, func(i, j int) bool {
		return goals[i].Name < goals[j].Name
	})

	return goals, nil
}

func isSafeGoalName(name string) bool {
	if name == "" {
		return false
	}
	if name[0] == '-' || name[0] == '.' {
		return false
	}
	if strings.HasSuffix(name, ".") || strings.HasSuffix(name, ".lock") {
		return false
	}
	if strings.Contains(name, "..") {
		return false
	}
	for _, r := range name {
		if !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.') {
			return false
		}
	}
	return true
}

func isValidMinImprovement(s string) bool {
	s = strings.TrimSpace(s)
	if s == "" {
		return false
	}
	if strings.HasSuffix(s, "%") {
		numStr := strings.TrimSpace(strings.TrimSuffix(s, "%"))
		if numStr == "" {
			return false
		}
		val, err := strconv.ParseFloat(numStr, 64)
		return err == nil && !math.IsNaN(val) && !math.IsInf(val, 0)
	}
	val, err := strconv.ParseFloat(s, 64)
	return err == nil && !math.IsNaN(val) && !math.IsInf(val, 0)
}

func splitFrontMatter(data []byte) (yamlBytes []byte, bodyBytes []byte, hasFrontMatter bool, err error) {
	content := data
	if bytes.HasPrefix(content, []byte("\xef\xbb\xbf")) {
		content = content[3:]
	}

	if len(content) == 0 {
		return nil, content, false, nil
	}

	firstLine := content
	var rest []byte
	idx := bytes.IndexByte(content, '\n')
	if idx != -1 {
		firstLine = content[:idx]
		rest = content[idx+1:]
	}

	if string(bytes.TrimRight(firstLine, " \t\r")) != "---" {
		return nil, content, false, nil
	}

	// Front matter delimiter found on line 1.
	if rest == nil {
		return nil, nil, true, fmt.Errorf("goals: unclosed front matter")
	}

	lineStart := 0
	for lineStart <= len(rest) {
		if lineStart == len(rest) {
			break
		}
		var line []byte
		var nextLineStart int
		newlineIdx := bytes.IndexByte(rest[lineStart:], '\n')
		if newlineIdx == -1 {
			line = rest[lineStart:]
			nextLineStart = len(rest)
		} else {
			line = rest[lineStart : lineStart+newlineIdx]
			nextLineStart = lineStart + newlineIdx + 1
		}

		if string(bytes.TrimRight(line, " \t\r")) == "---" {
			// Found closing delimiter
			yamlBytes = rest[:lineStart]
			bodyBytes = rest[nextLineStart:]
			return yamlBytes, bodyBytes, true, nil
		}

		lineStart = nextLineStart
	}

	return nil, nil, true, fmt.Errorf("goals: unclosed front matter")
}
