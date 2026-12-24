// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Command jsonrpcmethods generates the JSON-RPC method catalogue of package
// jsonrpc from the CCU WebUI's method table, www/api/methods.conf in
// OpenCCU-Base. It takes the method names, the access levels, the
// argument names and the German descriptions as they stand there.
//
// The effect of each method and whether a second identical call leaves the
// state of the first come from effects.json, which states them per method
// with the line of the method's script that decides it. The table and
// effects.json must name the same methods at the same revision.
//
//	go run ./internal/gen/jsonrpcmethods -src ../OpenCCU-Base -effects internal/gen/jsonrpcmethods/effects.json -out jsonrpc/methods_gen.go
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"go/format"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

type method struct {
	name       string
	level      string
	info       string
	args       []string
	effect     string
	resendSafe bool
}

// effectFile is the shape of effects.json.
type effectFile struct {
	Source   string        `json:"source"`
	Revision string        `json:"revision"`
	Methods  []effectEntry `json:"methods"`
}

type effectEntry struct {
	Name       string `json:"name"`
	Effect     string `json:"effect"`
	ResendSafe bool   `json:"resend_safe"`
	Source     string `json:"source"`
	Note       string `json:"note"`
}

var (
	blockStart = regexp.MustCompile(`^([A-Za-z_]+\.[A-Za-z0-9_]+)\s*\{\s*$`)
	levelLine  = regexp.MustCompile(`^\s*LEVEL\s+([A-Z]+)\s*$`)
	argsLine   = regexp.MustCompile(`^\s*ARGUMENTS\s*\{([^}]*)\}\s*$`)
	infoLine   = regexp.MustCompile(`^\s*INFO\s*\{([^{}]*)\}\s*$`)
)

func main() {
	src := flag.String("src", "../OpenCCU-Base", "OpenCCU-Base checkout")
	effects := flag.String("effects", "internal/gen/jsonrpcmethods/effects.json", "per-method effects")
	out := flag.String("out", "jsonrpc/methods_gen.go", "output file")
	flag.Parse()
	if err := run(*src, *effects, *out); err != nil {
		fmt.Fprintln(os.Stderr, "jsonrpcmethods:", err)
		os.Exit(1)
	}
}

func run(src, effects, out string) error {
	conf := filepath.Join(src, "www", "api", "methods.conf")
	raw, err := os.ReadFile(conf) //nolint:gosec // a developer-supplied path
	if err != nil {
		return err
	}
	methods, err := parse(raw)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(context.Background(), "git", "-C", src, "log", "-1", "--format=%h") //nolint:gosec // a developer-supplied path
	cmd.Env = gitEnv()
	rev, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("read the OpenCCU-Base revision: %w", err)
	}
	revision := strings.TrimSpace(string(rev))
	effRaw, err := os.ReadFile(effects) //nolint:gosec // a developer-supplied path
	if err != nil {
		return err
	}
	if err := merge(methods, effRaw, revision); err != nil {
		return err
	}
	code, err := render(methods, revision)
	if err != nil {
		return err
	}
	return os.WriteFile(out, code, 0o600)
}

// gitEnv is the environment without the variables git sets for a hook.
// Inside a hook, GIT_DIR and its companions point at the committing
// repository and would override -C, so the revision read would be that
// repository's rather than the source tree's.
func gitEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "GIT_") {
			env = append(env, kv)
		}
	}
	return env
}

func parse(raw []byte) ([]method, error) {
	var (
		all  []method
		cur  *method
		seen = map[string]bool{}
	)
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for n := 1; sc.Scan(); n++ {
		line := sc.Text()
		switch {
		case cur == nil:
			m := blockStart.FindStringSubmatch(line)
			if m == nil {
				if strings.TrimSpace(line) != "" {
					return nil, fmt.Errorf("line %d: unexpected %q outside a block", n, line)
				}
				continue
			}
			if seen[m[1]] {
				return nil, fmt.Errorf("line %d: %s declared twice", n, m[1])
			}
			seen[m[1]] = true
			cur = &method{name: m[1]}
		case strings.TrimSpace(line) == "}":
			if cur.level == "" {
				return nil, fmt.Errorf("line %d: %s has no LEVEL", n, cur.name)
			}
			all = append(all, *cur)
			cur = nil
		default:
			if m := levelLine.FindStringSubmatch(line); m != nil {
				cur.level = m[1]
			} else if m := argsLine.FindStringSubmatch(line); m != nil {
				cur.args = strings.Fields(m[1])
			} else if m := infoLine.FindStringSubmatch(line); m != nil {
				cur.info = latin1(m[1])
			}
		}
	}
	if cur != nil {
		return nil, fmt.Errorf("unterminated block %s", cur.name)
	}
	sort.Slice(all, func(i, j int) bool { return all[i].name < all[j].name })
	return all, sc.Err()
}

// latin1 decodes s, read byte for byte from the ISO-8859-1 method table,
// into UTF-8.
func latin1(s string) string {
	r := make([]rune, len(s))
	for i := range len(s) {
		r[i] = rune(s[i])
	}
	return string(r)
}

// merge adds the effect of every method from effects.json. Both files must
// describe the same revision and the same methods: a method the table
// gains is not resent until someone has read its script.
func merge(ms []method, raw []byte, revision string) error {
	var f effectFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return fmt.Errorf("effects: %w", err)
	}
	if !strings.HasPrefix(revision, f.Revision) && !strings.HasPrefix(f.Revision, revision) || f.Revision == "" {
		return fmt.Errorf("effects: revision %q, method table %q", f.Revision, revision)
	}
	byName := make(map[string]effectEntry, len(f.Methods))
	for _, e := range f.Methods {
		if _, dup := byName[e.Name]; dup {
			return fmt.Errorf("effects: %s listed twice", e.Name)
		}
		switch {
		case e.Effect != "read" && e.Effect != "write" && e.Effect != "unknown":
			return fmt.Errorf("effects: %s: effect %q", e.Name, e.Effect)
		case e.Effect == "read" && !e.ResendSafe:
			return fmt.Errorf("effects: %s: a read is resend safe", e.Name)
		case e.Effect == "unknown" && e.ResendSafe:
			return fmt.Errorf("effects: %s: an unknown effect is not resend safe", e.Name)
		case e.Source == "":
			return fmt.Errorf("effects: %s: no source", e.Name)
		}
		byName[e.Name] = e
	}
	for i := range ms {
		e, ok := byName[ms[i].name]
		if !ok {
			return fmt.Errorf("effects: %s is in the method table but not in effects.json", ms[i].name)
		}
		ms[i].effect, ms[i].resendSafe = e.Effect, e.ResendSafe
		delete(byName, ms[i].name)
	}
	for name := range byName {
		return fmt.Errorf("effects: %s is not in the method table", name)
	}
	return nil
}

var effects = map[string]string{"read": "hmrpc.EffectRead", "write": "hmrpc.EffectWrite", "unknown": "hmrpc.EffectUnknown"}

var levels = map[string]string{"NONE": "LevelNone", "GUEST": "LevelGuest", "USER": "LevelUser", "ADMIN": "LevelAdmin"}

func render(ms []method, rev string) ([]byte, error) {
	var b bytes.Buffer
	fmt.Fprintf(&b, "// Code generated by internal/gen/jsonrpcmethods from OpenCCU-Base www/api/methods.conf at %s. DO NOT EDIT.\n\n", rev)
	b.WriteString("// SPDX-License-Identifier: MIT\n// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from OpenCCU-Base WebUI, Copyright eQ-3 AG and OpenCCU Contributors, Apache-2.0.\n\n")
	b.WriteString("package jsonrpc\n\nimport hmrpc \"sukramj.dev/go-hmrpc\"\n\n")
	fmt.Fprintf(&b, "// catalogueRevision is the OpenCCU-Base revision the catalogue was read from.\nconst catalogueRevision = %q\n\n", rev)
	b.WriteString("var catalogue = []Method{\n")
	for _, m := range ms {
		lvl, ok := levels[m.level]
		if !ok {
			return nil, fmt.Errorf("%s: unknown level %q", m.name, m.level)
		}
		session := false
		var args []string
		for _, a := range m.args {
			if a == "_session_id_" {
				session = true
				continue
			}
			args = append(args, fmt.Sprintf("%q", a))
		}
		eff, ok := effects[m.effect]
		if !ok {
			return nil, fmt.Errorf("%s: no effect", m.name)
		}
		fmt.Fprintf(&b, "\t{Name: %q, Level: %s, Info: %q, Session: %t, Args: []string{%s}, Effect: %s, ResendSafe: %t},\n",
			m.name, lvl, m.info, session, strings.Join(args, ", "), eff, m.resendSafe)
	}
	b.WriteString("}\n")
	return format.Source(b.Bytes())
}
