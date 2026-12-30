// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package clip

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestNameKeepsShortTextAndMarksWhatItCuts(t *testing.T) {
	t.Parallel()
	x := func(n int) string { return strings.Repeat("x", n) }
	for _, tc := range []struct{ name, in, want string }{
		{"empty", "", ""},
		{"short", "system.listMethods", "system.listMethods"},
		{"at the bound", x(64), x(64)},
		{"one over", x(65), x(64) + "...(65 bytes)"},
		{"two-byte character on the bound", x(63) + "ä" + x(10), x(63) + "...(75 bytes)"},
		{"four-byte character on the bound", x(61) + "\U0001F600" + x(10), x(61) + "...(75 bytes)"},
		{"character ending at the bound", x(62) + "ä" + x(10), x(62) + "ä...(74 bytes)"},
		{"invalid, short", "a\xffb", "a?b"},
		{"invalid, long", x(10) + "\xff" + x(90), x(10) + "?" + x(53) + "...(101 bytes)"},
		{"continuation bytes only", strings.Repeat("\x80", 100), "?...(100 bytes)"},
	} {
		got := Name(tc.in)
		if got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
		if !utf8.ValidString(got) {
			t.Errorf("%s: %q is no valid UTF-8", tc.name, got)
		}
	}
}

func TestMessageHasAWiderBound(t *testing.T) {
	t.Parallel()
	if s := strings.Repeat("x", 512); Message(s) != s {
		t.Error("a message of 512 bytes was cut")
	}
	if got := Message(strings.Repeat("x", 1<<20)); got != strings.Repeat("x", 512)+"...(1048576 bytes)" {
		t.Errorf("message of %d bytes", len(got))
	}
}
