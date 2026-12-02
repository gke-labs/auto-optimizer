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

// Package goals finds, parses, and validates goal definitions from Markdown files.
//
// A goal defines an optimization target for a repository. Users specify goals inside
// the .goals/ directory as Markdown files with optional YAML front matter.
// This package extracts goals, parses their constraints, and produces structured definitions
// that the scheduler and orchestrator use to optimize the repository code.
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

// Kind identifies whether a goal uses automated performance metrics or manual judgement.
type Kind string

const (
	// KindMetric indicates that a goal uses a metric command to measure performance.
	KindMetric Kind = "metric"
	// KindJudged indicates that a goal relies on manual maintainer judgement instead of a metric command.
	KindJudged Kind = "judged"
)

// Goal represents a parsed and validated goal definition.
// The orchestrator uses these properties to manage and run optimization tasks.
type Goal struct {
	// Name is the unique identifier of the goal, which corresponds to the Markdown file name without its .md suffix.
	Name string `json:"name"`
	// Body is the Markdown content of the goal description, excluding the front matter.
	Body string `json:"body"`
	// Hash is the hex-encoded SHA-256 hash of the entire Markdown file.
	Hash string `json:"hash"`
	// Metric optionally defines the metric benchmark measurement parameters for a metric goal.
	Metric *Metric `json:"metric,omitempty"`
	// Verify optionally specifies a command to verify code correctness before and after optimization.
	Verify string `json:"verify,omitempty"`
	// Budget optionally defines resource and time limits for running this goal.
	Budget *Budget `json:"budget,omitempty"`
	// Schedule defines when the goal is scheduled for evaluation (e.g., "on-change", "manual", "daily", "weekly").
	Schedule string `json:"schedule,omitempty"`
	// Agents lists the preferred AI agents authorized or requested to work on this goal.
	Agents []string `json:"agents,omitempty"`
}

// Kind returns KindMetric if the goal has a Metric section, or KindJudged otherwise.
func (g *Goal) Kind() Kind {
	if g.Metric != nil {
		return KindMetric
	}
	return KindJudged
}

// Metric defines benchmark measurement parameters for a metric goal.
type Metric struct {
	// Command is the shell command used to measure the target performance metric.
	Command string `json:"command"`
	// Direction specifies whether a "higher" or "lower" value of the metric represents an improvement.
	Direction string `json:"direction"`
	// Unit is the physical unit of the measurement, such as "ms" or "bytes/op".
	Unit string `json:"unit,omitempty"`
	// MinImprovement is the minimum required relative or absolute improvement to consider the run successful.
	MinImprovement string `json:"minImprovement,omitempty"`
	// Runs is the number of times the command should run to compute a stable average.
	Runs int `json:"runs,omitempty"`
	// Timeout is the maximum duration allowed for each individual benchmark run.
	Timeout string `json:"timeout,omitempty"`
}

// Budget defines resource and time limits for a goal run.
type Budget struct {
	// MaxDuration is the maximum duration the entire goal run is allowed to execute.
	MaxDuration string `json:"maxDuration,omitempty"`
	// MaxCostUSD is the maximum total monetary cost in US Dollars allowed for the run's language model API calls.
	MaxCostUSD float64 `json:"maxCostUSD,omitempty"`
}

type rawGoal struct {
	Metric   *rawMetric `json:"metric"`
	Verify   string     `json:"verify"`
	Budget   *rawBudget `json:"budget"`
	Schedule string     `json:"schedule"`
	Agents   []string   `json:"agents"`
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

// Parse parses raw Markdown content and returns a validated Goal.
// The name argument specifies the unique goal identifier, which corresponds to the Markdown file name without its suffix.
// Parse computes a SHA-256 hash of the input content, extracts optional YAML front matter,
// validates all fields, and populates the resulting Goal structure.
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

// LoadDir reads all Markdown goal definition files in the specified directory and returns sorted Goal instances.
// It searches the directory for files ending in ".md", parses each file, and returns a list of Goal structures sorted alphabetically by name.
// LoadDir ignores directories and files that do not have the ".md" suffix.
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
