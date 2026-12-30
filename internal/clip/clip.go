// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package clip shortens text a peer sent before it goes into a log record,
// an error or a fault message. A peer may send names of any length up to
// the request limit; a log that keeps its records and an answer that
// repeats the name must not grow with them.
package clip

import (
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// maxName bounds a name: a method, an interface id, a path, an XML
	// element. It bounds diagnostics only; dispatch compares the full name.
	maxName = 64
	// maxMessage bounds a whole message, which may be a handler's own text.
	maxMessage = 512
)

// Name returns s, at most 64 bytes of it followed by a mark with its full
// length ("abc...(1048576 bytes)") when it is longer. The result is valid
// UTF-8 and does not keep a longer s in memory. The mark and the
// replacement of invalid bytes ("?") are ASCII, because a fault message goes
// out in ISO-8859-1.
func Name(s string) string { return text(s, maxName) }

// Message is [Name] for a whole message, with a bound of 512 bytes.
func Message(s string) string { return text(s, maxMessage) }

func text(s string, limit int) string {
	if len(s) <= limit {
		return strings.ToValidUTF8(s, "?")
	}
	cut := limit
	// Step back to the start of a character the bound would split; one
	// takes at most utf8.UTFMax bytes.
	for i := range utf8.UTFMax {
		if utf8.RuneStart(s[limit-i]) {
			cut = limit - i
			break
		}
	}
	return strings.ToValidUTF8(s[:cut], "?") + "...(" + strconv.Itoa(len(s)) + " bytes)"
}
