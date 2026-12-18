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

// Package goals provides functions and types to find, parse, and validate goal definitions from Markdown files.
// Each goal file contains a YAML front matter section defining metadata and constraints, followed by a Markdown description.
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

// Kind represents the classification of a goal.
// It determines whether a goal requires automatic re-measurement or human evaluation.
type Kind string

const (
	// KindMetric indicates a goal with a metric command that is automatically re-measured.
	KindMetric Kind = "metric"
	// KindJudged indicates a goal evaluated by human judgment without a metric command.
	KindJudged Kind = "judged"
)

// Goal represents a parsed and validated goal definition.
// Goals define the targets that coding agents attempt to achieve.
type Goal struct {
	// Name specifies the unique identifier of the goal.
	// This identifier is derived from the Markdown filename without its extension.
	Name string `json:"name"`

	// Body contains the main Markdown content of the goal description.
	// It explains the objective and context of the goal.
	Body string `json:"body"`

	// Hash stores the SHA-256 hex-encoded hash of the entire source file.
	// This helps identify when the goal contents have changed.
	Hash string `json:"hash"`

	// Metric defines optional parameters for measuring goal achievement.
	// This field is nil for goals evaluated by human judgment.
	Metric *Metric `json:"metric,omitempty"`

	// Verify specifies an optional verification command.
	// The orchestrator runs this command to confirm that the changes did not break basic functionality.
	Verify string `json:"verify,omitempty"`

	// Budget specifies the resource and time limits allocated to a goal run.
	Budget *Budget `json:"budget,omitempty"`

	// Schedule defines how often the scheduler triggers runs for this goal.
	// Supported schedules are "daily", "weekly", "on-change", and "manual".
	Schedule string `json:"schedule,omitempty"`

	// Agents lists the specific names of coding agents authorized to work on this goal.
	Agents []string `json:"agents,omitempty"`

	// Eternal indicates whether the goal run should continue executing indefinitely.
	// Setting this to true disables standard timeout and completion limits.
	Eternal bool `json:"eternal,omitempty"`
}

// Kind returns KindMetric if the goal contains a non-nil Metric section.
// It returns KindJudged if the goal has no Metric section.
func (g *Goal) Kind() Kind {
	if g.Metric != nil {
		return KindMetric
	}
	return KindJudged
}

// Metric defines parameters to measure and benchmark progress toward a goal.
type Metric struct {
	// Command specifies the shell command to run in order to measure the metric.
	// The command must output a single floating-point number representing the result.
	Command string `json:"command"`

	// Direction indicates whether a better result is "lower" or "higher".
	Direction string `json:"direction"`

	// Unit specifies the measurement label of the metric, such as "seconds" or "bytes".
	Unit string `json:"unit,omitempty"`

	// MinImprovement specifies the minimum required improvement to qualify as progress.
	// The value can be a flat number or a percentage like "5%".
	MinImprovement string `json:"minImprovement,omitempty"`

	// Runs specifies how many times to execute the metric command.
	// The orchestrator averages multiple runs to reduce measurement noise.
	Runs int `json:"runs,omitempty"`

	// Timeout specifies the maximum duration allowed for a single metric measurement run.
	// It accepts standard duration strings like "10m" or "2h".
	Timeout string `json:"timeout,omitempty"`
}

// Budget defines resource and duration constraints for a goal run.
type Budget struct {
	// MaxDuration specifies the maximum wall-clock time allowed for a single run.
	// It accepts standard duration strings like "1h" or "24h".
	MaxDuration string `json:"maxDuration,omitempty"`

	// MaxCostUSD specifies the maximum estimated financial cost allowed for a run.
	// The orchestrator terminates the run if API usage costs exceed this threshold.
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

// Parse parses raw Markdown data and its optional YAML front matter into a Goal.
// It computes a SHA-256 hash of the content, validates all fields, and defaults the schedule to "on-change" if not specified.
// The provided name must be safe for use in Git branch names.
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

// LoadDir reads and parses all Markdown goal files from the specified directory.
// It ignores non-Markdown files and subdirectories.
// The function returns the parsed goals sorted alphabetically by name.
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
