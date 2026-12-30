// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package anon pseudonymises identifying strings in captured wire bytes
// without changing anything else about them.
//
// A captured response is a test oracle only while its bytes are the
// server's: re-encoding an anonymised value would replace the server's
// formatting with this module's own. So the replacement happens on the raw
// bytes, and each pseudonym keeps the byte length and the character classes
// of its original: an ASCII letter becomes a letter of the same case, a
// digit a digit, and every other byte, punctuation and the non-ASCII bytes
// of ISO-8859-1 or UTF-8 text among them, stays. Length prefixes in BIN-RPC
// frames and the charset of a response remain valid.
package anon

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"slices"

	"sukramj.dev/go-hmrpc/internal/latin1"
)

// Mapper assigns each original a stable pseudonym, keyed so the mapping
// cannot be reversed without the key.
type Mapper struct {
	key   []byte
	names map[string]string
}

// New returns a mapper keyed with key.
func New(key []byte) *Mapper { return &Mapper{key: key, names: map[string]string{}} }

// Add records s as identifying and returns its pseudonym.
func (m *Mapper) Add(s string) string {
	if s == "" {
		return s
	}
	if p, ok := m.names[s]; ok {
		return p
	}
	p := m.pseudonym(s)
	m.names[s] = p
	return p
}

// AddFixed records s as identifying with a fixed replacement instead of a
// derived pseudonym. A credential needs this: a class-preserving pseudonym
// would still disclose its length and the position of every digit and
// capital. Use it only where the bytes carry no length prefix, as in a
// JSON-RPC body.
func (m *Mapper) AddFixed(s, replacement string) {
	if s != "" {
		m.names[s] = replacement
	}
}

// Len reports how many originals the mapper holds.
func (m *Mapper) Len() int { return len(m.names) }

func (m *Mapper) pseudonym(s string) string {
	mac := hmac.New(sha256.New, m.key)
	mac.Write([]byte(s))
	stream := mac.Sum(nil)
	out := []byte(s)
	for i, c := range out {
		if i%len(stream) == 0 && i > 0 {
			mac.Reset()
			mac.Write(stream)
			stream = mac.Sum(nil)
		}
		r := stream[i%len(stream)]
		switch {
		case c >= 'a' && c <= 'z':
			out[i] = 'a' + r%26
		case c >= 'A' && c <= 'Z':
			out[i] = 'A' + r%26
		case c >= '0' && c <= '9':
			out[i] = '0' + r%10
		}
	}
	return string(out)
}

// Apply replaces every recorded original in raw, in its UTF-8 form, in its
// ISO-8859-1 form where that differs, and in every form with JSON or XML
// escapes. An escape stays where the replacement keeps its character. Longer
// originals go first, so an address is replaced before a shorter original it
// contains.
func (m *Mapper) Apply(raw []byte) []byte {
	keys := make([]string, 0, len(m.names))
	for k := range m.names {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b string) int {
		if len(a) != len(b) {
			return len(b) - len(a)
		}
		if a < b {
			return -1
		}
		return 1
	})
	out, escapes := raw, hasEscapes(raw)
	for _, k := range keys {
		for _, f := range forms(k, m.names[k]) {
			out = bytes.ReplaceAll(out, f[0], f[1])
		}
		if escapes {
			out = replaceEscaped(out, k, m.names[k])
		}
	}
	return out
}

// forms returns the (original, pseudonym) byte pairs without escapes: UTF-8,
// and ISO-8859-1 when the original has a non-ASCII rune that encoding can
// carry.
func forms(orig, pseudo string) [][2][]byte {
	out := [][2][]byte{{[]byte(orig), []byte(pseudo)}}
	lo, err1 := latin1.Encode(orig)
	lp, err2 := latin1.Encode(pseudo)
	if err1 == nil && err2 == nil && !bytes.Equal(lo, []byte(orig)) {
		out = append(out, [2][]byte{lo, lp})
	}
	return out
}

// Leaks returns the originals still present in raw, in any form [Mapper.Apply]
// replaces.
func (m *Mapper) Leaks(raw []byte) []string {
	var out []string
	escapes := hasEscapes(raw)
	for k, p := range m.names {
		found := slices.ContainsFunc(forms(k, p), func(f [2][]byte) bool { return bytes.Contains(raw, f[0]) })
		if !found && escapes {
			_, _, found = findEscaped(raw, k)
		}
		if found {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	return out
}
