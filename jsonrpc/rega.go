// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"

	hmrpc "sukramj.dev/go-hmrpc"
)

// ErrScriptParam marks a script parameter [Substitute] refused: missing, or
// carrying a control character or one ReGa cannot store. Nothing was sent.
var ErrScriptParam = errors.New("jsonrpc: unusable script parameter")

// placeholder matches a ##NAME## token in a script template.
var placeholder = regexp.MustCompile(`##([A-Za-z_][A-Za-z0-9_]*)##`)

// RunScript runs a ReGa script through ReGa.runScript and returns what it
// wrote to its output. A script the CCU cannot parse does not fail the call;
// it yields empty output.
//
// ReGa.runScript is one method for reading and writing scripts, so a lost
// reply is resent only when opts carry [RepeatAfterLostReply].
func (c *Client) RunScript(ctx context.Context, script string, opts ...CallOption) (string, error) {
	var out string
	if err := c.Call(ctx, "ReGa.runScript", Params{"script": script}, &out, opts...); err != nil {
		return "", err
	}
	return out, nil
}

// RunScriptJSON runs a script whose output is a JSON document and decodes it
// into out, after [SanitizeJSON] has escaped the raw control characters ReGa
// leaves in strings. Output that is still not JSON fails with
// [hmrpc.ErrClientException].
func (c *Client) RunScriptJSON(ctx context.Context, script string, out any, opts ...CallOption) error {
	raw, err := c.RunScript(ctx, script, opts...)
	if err != nil {
		return err
	}
	if err := json.Unmarshal([]byte(SanitizeJSON(raw)), out); err != nil {
		return fmt.Errorf("parse script output: %w: %w", decodeCause(err), hmrpc.ErrClientException)
	}
	return nil
}

// Substitute fills the ##NAME## placeholders of a script template. Every
// placeholder needs an entry in params or lists; unused entries are allowed.
// A value is escaped with [EscapeString] for a double-quoted ReGa string
// literal. A list is joined with LF, the one control character a list
// value may contain, for a script that splits it.
//
// A value carrying any other control character is refused with
// [ErrScriptParam]: templates interpolate placeholders into `!# …` line
// comments and string literals, and a line break ends both, so the rest of
// the value would run as script on the CCU. Escaping cannot prevent that,
// and no encoding of a line break is known to survive the ReGa tokeniser,
// so the value is refused rather than re-encoded.
//
// So is a value with a character outside ISO-8859-1, which also matches
// [hmrpc.ErrUnencodableString]. A script is ISO-8859-1 (docs/rega.md), so ReGa
// cannot get the character as it is, and no capture shows what the CCU's JSON-RPC
// API makes of it. A conversion that keeps the low byte would turn U+0122 into a
// double quote and U+010A into a line break, after the escaping. Only values are
// checked: such a character in the template, in a comment as a rule, is the
// author's own.
func Substitute(template string, params map[string]string, lists map[string][]string) (string, error) {
	values := make(map[string]string, len(params)+len(lists))
	unsafe, foreign := map[string]rune{}, map[string]rune{}
	check := func(k, v string) {
		if r, bad := firstControl(v); bad {
			unsafe[k] = r
		}
		if r, bad := firstForeign(v); bad {
			foreign[k] = r
		}
	}
	for k, v := range params {
		check(k, v)
		values[k] = v
	}
	for k, elems := range lists {
		for _, e := range elems {
			check(k, e)
		}
		values[k] = strings.Join(elems, "\n")
	}
	missing := map[string]bool{}
	out := placeholder.ReplaceAllStringFunc(template, func(m string) string {
		name := m[2 : len(m)-2]
		v, ok := values[name]
		if !ok {
			missing[name] = true
			return m
		}
		return EscapeString(v)
	})
	if len(missing) > 0 {
		return "", fmt.Errorf("%w: missing %s", ErrScriptParam, strings.Join(sortedKeys(missing), ", "))
	}
	if len(unsafe) > 0 {
		return "", fmt.Errorf("%w: control character in %s", ErrScriptParam, namesWithRunes(unsafe))
	}
	if len(foreign) > 0 {
		return "", fmt.Errorf("%w: %s: %w", ErrScriptParam, namesWithRunes(foreign), hmrpc.ErrUnencodableString)
	}
	return out, nil
}

// namesWithRunes lists each parameter with the character it was refused for.
func namesWithRunes(m map[string]rune) string {
	names := make([]string, 0, len(m))
	for n, r := range m {
		names = append(names, fmt.Sprintf("%s (U+%04X)", n, r))
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// EscapeString makes v safe inside a double-quoted ReGa string literal by
// escaping the backslash and the double quote. It leaves control characters
// alone; [Substitute] refuses them before they get here.
func EscapeString(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	return strings.ReplaceAll(v, `"`, `\"`)
}

// firstControl reports the first C0 control character or DEL in v.
func firstControl(v string) (rune, bool) {
	for _, r := range v {
		if r < 0x20 || r == 0x7f {
			return r, true
		}
	}
	return 0, false
}

// firstForeign reports the first character of v ISO-8859-1 has no form for; a
// byte that is not UTF-8 counts as U+FFFD.
func firstForeign(v string) (rune, bool) {
	for _, r := range v {
		if r > 0xFF {
			return r, true
		}
	}
	return 0, false
}

// SanitizeJSON escapes the control characters inside the string values of
// a JSON document as \u00XX and leaves whitespace between values alone.
// ReGa writes object names verbatim, and a name may contain a line break or
// a tab, which JSON forbids inside a string.
func SanitizeJSON(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	inString, escaped := false, false
	for _, r := range s {
		switch {
		case escaped:
			b.WriteRune(r)
			escaped = false
		case r == '\\' && inString:
			b.WriteRune(r)
			escaped = true
		case r == '"':
			b.WriteRune(r)
			inString = !inString
		case inString && r < 0x20:
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}
