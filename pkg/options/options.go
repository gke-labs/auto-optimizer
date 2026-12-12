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

// Package options binds Go option structs to CLI flags, environment variables,
// key-value maps, and programmatic defaults. It delegates option binding and
// resolution to github.com/gke-labs/gke-labs-infra/options with
// auto-optimizer's [DefaultEnvPrefix] prefix.
//
// This package treats empty environment variables as unset by default. That
// prevents empty Kubernetes ConfigMap entries loaded through envFrom from
// erasing defaults.
//
// From highest to lowest precedence, [Resolve] and [Parse] apply explicit CLI
// flags, environment variables, map entries, and defaults from [InitDefaults].
package options

import (
	"flag"
	"os"

	infraoptions "github.com/gke-labs/gke-labs-infra/options"
)

// DefaultEnvPrefix is the prefix that [Resolve] and [Parse] prepend to derived
// environment variable names by default.
const DefaultEnvPrefix = "AO_"

func lookupNonEmptyEnv(key string) (string, bool) {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v, true
	}
	return "", false
}

// Defaulter marks an option struct that populates its own default values
// through an InitDefaults method. [InitDefaults] discovers and invokes this
// interface across nested structs.
type Defaulter = infraoptions.Defaulter

// ResolveOption configures how [Resolve] and [Parse] load configuration
// sources.
type ResolveOption = infraoptions.ResolveOption

// InitDefaults walks struct fields on target recursively and calls InitDefaults
// on every struct that implements [Defaulter]. It initializes nested structs
// before their parent so a parent struct can override child defaults.
func InitDefaults(target any) error {
	return infraoptions.InitDefaults(target)
}

// BindFlags registers CLI flags on flagSet for the exported option fields of
// target.
func BindFlags(flagSet *flag.FlagSet, target any) error {
	return infraoptions.BindFlags(flagSet, target)
}

// LoadEnv applies non-empty environment variables with the given prefix from
// the process environment to target. It treats empty values as unset so empty
// ConfigMap entries preserve defaults. Pass an empty prefix to read unprefixed
// environment variables.
func LoadEnv(target any, prefix string) error {
	return infraoptions.LoadEnvFrom(target, prefix, lookupNonEmptyEnv)
}

// LoadEnvFrom applies environment variables with the given prefix to target
// using lookupEnv. Unlike [LoadEnv], it forwards values from lookupEnv without
// filtering empty strings. When lookupEnv is nil, it uses [os.LookupEnv].
func LoadEnvFrom(target any, prefix string, lookupEnv func(string) (string, bool)) error {
	return infraoptions.LoadEnvFrom(target, prefix, lookupEnv)
}

// LoadMap applies lowerCamelCase key-value entries from data to target, such as
// Kubernetes ConfigMap data. It skips empty and whitespace-only values to
// preserve existing defaults. For string slice fields, the case-insensitive
// value "none" clears the slice to nil.
func LoadMap(target any, data map[string]string) error {
	return infraoptions.LoadMap(target, data)
}

// UnknownMapKeys returns a sorted slice of keys in data that do not match any
// option field on target. It returns nil when data is empty or every key
// matches.
func UnknownMapKeys(target any, data map[string]string) ([]string, error) {
	return infraoptions.UnknownMapKeys(target, data)
}

// WithFlagSet supplies a parsed [flag.FlagSet] to [Resolve]. [Resolve] inspects
// flagSet with [flag.FlagSet.Visit] so only explicitly set flags override
// environment variables, map entries, and defaults.
func WithFlagSet(flagSet *flag.FlagSet) ResolveOption {
	return infraoptions.WithFlagSet(flagSet)
}

// WithEnvPrefix overrides the environment variable prefix that [Resolve] and
// [Parse] use instead of [DefaultEnvPrefix]. Pass an empty string to read
// unprefixed environment variables.
func WithEnvPrefix(prefix string) ResolveOption {
	return infraoptions.WithEnvPrefix(prefix)
}

// WithLookupEnv replaces the environment variable lookup function that
// [Resolve] and [Parse] use. By default, they read the process environment and
// treat empty values as unset. Passing nil falls back to [os.LookupEnv].
func WithLookupEnv(lookupEnv func(string) (string, bool)) ResolveOption {
	return infraoptions.WithLookupEnv(lookupEnv)
}

// WithoutEnv disables environment variable loading during [Resolve] and
// [Parse].
func WithoutEnv() ResolveOption {
	return infraoptions.WithoutEnv()
}

// WithMap supplies a lowerCamelCase key-value map to [Resolve] and [Parse],
// such as Kubernetes ConfigMap data. Map entries override defaults from
// [InitDefaults] while yielding to environment variables and explicit CLI
// flags.
func WithMap(data map[string]string) ResolveOption {
	return infraoptions.WithMap(data)
}

func withDefaultEnv(resolveOptions []ResolveOption) []ResolveOption {
	combined := make([]ResolveOption, 0, len(resolveOptions)+2)
	combined = append(combined,
		infraoptions.WithEnvPrefix(DefaultEnvPrefix),
		infraoptions.WithLookupEnv(lookupNonEmptyEnv),
	)
	combined = append(combined, resolveOptions...)
	return combined
}

// Resolve populates target from highest to lowest precedence using explicit CLI
// flags, environment variables, map entries, and defaults from [InitDefaults].
// It resolves into a fresh struct instance so removed map keys revert to
// defaults and errors leave target unchanged. By default, Resolve reads
// non-empty environment variables with [DefaultEnvPrefix] unless callers pass
// [WithEnvPrefix], [WithLookupEnv], or [WithoutEnv].
func Resolve(target any, resolveOptions ...ResolveOption) error {
	return infraoptions.Resolve(target, withDefaultEnv(resolveOptions)...)
}

// Parse initializes defaults on target, registers flags on flagSet, parses
// arguments, and calls [Resolve] with flagSet and resolveOptions. It applies
// the same precedence and default environment behavior as [Resolve].
func Parse(flagSet *flag.FlagSet, arguments []string, target any, resolveOptions ...ResolveOption) error {
	return infraoptions.Parse(flagSet, arguments, target, withDefaultEnv(resolveOptions)...)
}
