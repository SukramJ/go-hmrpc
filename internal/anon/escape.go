// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package anon

import (
	"bytes"
	"fmt"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

// JSON and XML text can write one string in many ways: a CCU escapes the slash
// in JSON, encoding/json the characters <, > and &, an XML writer uses names or
// numbers. Which characters are escaped is the writer's choice, so an original
// is matched rune by rune, each in any of its forms, instead of against a list
// of whole forms.

// hasEscapes reports whether raw can hold an escaped character at all.
func hasEscapes(raw []byte) bool { return bytes.ContainsAny(raw, `\&`) }

// replaceEscaped replaces orig in raw wherever it is written with escapes. A
// rune the pseudonym keeps stays as it is written; one it changes is written
// the way its original was. A replacement of another length (a credential's)
// is written plainly.
func replaceEscaped(raw []byte, orig, pseudo string) []byte {
	from, to := []rune(orig), []rune(pseudo)
	var out []byte
	for {
		start, spans, ok := findEscaped(raw, orig)
		if !ok {
			return append(out, raw...)
		}
		out = append(out, raw[:start]...)
		raw = raw[start:]
		if len(from) != len(to) {
			out = append(out, pseudo...)
		}
		for i, n := range spans {
			switch {
			case len(from) != len(to):
			case from[i] == to[i]:
				out = append(out, raw[:n]...)
			default:
				out = append(out, writeLike(raw[:n], to[i])...)
			}
			raw = raw[n:]
		}
	}
}

// findEscaped returns where orig starts in raw and how many bytes each of its
// runes takes there.
func findEscaped(raw []byte, orig string) (start int, spans []int, ok bool) {
	if orig == "" {
		return 0, nil, false
	}
	first, _ := utf8.DecodeRuneInString(orig)
	for i, c := range raw {
		// The first rune starts with an escape, with its first UTF-8 byte or
		// as its own ISO-8859-1 byte.
		if c != '\\' && c != '&' && c != orig[0] && rune(c) != first {
			continue
		}
		if spans, ok := match(raw[i:], orig, nil); ok {
			return i, spans, true
		}
	}
	return 0, nil, false
}

// match reports whether b starts with orig, each rune in any of its forms, and
// appends the length of each to spans. The forms of one rune can be prefixes
// of each other (`\` and `\\`), so a longer one that leads nowhere is given up
// for the next.
func match(b []byte, orig string, spans []int) ([]int, bool) {
	if orig == "" {
		return spans, true
	}
	r, size := utf8.DecodeRuneInString(orig)
	for _, n := range [...]int{escapeOf(b, r), plainUTF8(b, r), plainLatin1(b, r)} {
		if n == 0 {
			continue
		}
		if all, ok := match(b[n:], orig[size:], append(spans, n)); ok {
			return all, true
		}
	}
	return nil, false
}

// plainUTF8 returns the length of r at the start of b in UTF-8, or 0.
func plainUTF8(b []byte, r rune) int {
	if got, n := utf8.DecodeRune(b); got == r && (r != utf8.RuneError || n > 1) {
		return n
	}
	return 0
}

// plainLatin1 returns 1 when b starts with r as an ISO-8859-1 byte outside
// ASCII, else 0.
func plainLatin1(b []byte, r rune) int {
	if len(b) > 0 && r >= utf8.RuneSelf && r == rune(b[0]) {
		return 1
	}
	return 0
}

// escapeOf returns the length of the escape at the start of b when it stands
// for r, else 0.
func escapeOf(b []byte, r rune) int {
	if len(b) < 2 {
		return 0
	}
	got, n := utf8.RuneError, 0
	switch b[0] {
	case '\\':
		got, n = jsonEscape(b)
	case '&':
		got, n = xmlReference(b)
	}
	if n > 0 && got == r {
		return n
	}
	return 0
}

// jsonShort maps the letter of a two-character JSON escape to its character.
var jsonShort = map[byte]rune{'"': '"', '\\': '\\', '/': '/', 'b': '\b', 'f': '\f', 'n': '\n', 'r': '\r', 't': '\t'}

// jsonEscape decodes the escape at the start of b, which begins with a
// backslash; n is 0 when it is none.
func jsonEscape(b []byte) (r rune, n int) {
	if r, ok := jsonShort[b[1]]; ok {
		return r, 2
	}
	r, ok := jsonHex(b)
	if !ok {
		return 0, 0
	}
	if utf16.IsSurrogate(r) {
		low, ok := jsonHex(b[6:])
		if !ok {
			return 0, 0
		}
		return utf16.DecodeRune(r, low), 12
	}
	return r, 6
}

// jsonHex decodes \uXXXX at the start of b.
func jsonHex(b []byte) (rune, bool) {
	if len(b) < 6 || b[0] != '\\' || b[1] != 'u' {
		return 0, false
	}
	v, err := strconv.ParseUint(string(b[2:6]), 16, 16)
	return rune(v), err == nil
}

// xmlNames are the entities XML predefines.
var xmlNames = map[string]rune{"amp": '&', "lt": '<', "gt": '>', "quot": '"', "apos": '\''}

// maxReference bounds the length of a character reference that is looked at;
// &#1114111; names the last code point.
const maxReference = len("&#1114111;")

// xmlReference decodes the entity or character reference at the start of b,
// which begins with an ampersand; n is 0 when it is none.
func xmlReference(b []byte) (r rune, n int) {
	end := bytes.IndexByte(b[:min(len(b), maxReference)], ';')
	if end < 0 {
		return 0, 0
	}
	name := string(b[1:end])
	if r, ok := xmlNames[name]; ok {
		return r, end + 1
	}
	var digits string
	base := 10
	switch {
	case len(name) > 2 && name[0] == '#' && (name[1] == 'x' || name[1] == 'X'):
		digits, base = name[2:], 16
	case len(name) > 1 && name[0] == '#':
		digits = name[1:]
	default:
		return 0, 0
	}
	v, err := strconv.ParseUint(digits, base, 21)
	if err != nil {
		return 0, 0
	}
	return rune(v), end + 1
}

// writeLike writes r, a letter or a digit, the way was writes its character: a
// numeric escape stays one, anything else becomes the character itself.
func writeLike(was []byte, r rune) string {
	switch {
	case bytes.HasPrefix(was, []byte(`\u`)):
		return fmt.Sprintf(`\u%04x`, r)
	case bytes.HasPrefix(was, []byte("&#x")), bytes.HasPrefix(was, []byte("&#X")):
		return fmt.Sprintf("&#x%x;", r)
	case bytes.HasPrefix(was, []byte("&#")):
		return fmt.Sprintf("&#%d;", r)
	default:
		return string(r)
	}
}
