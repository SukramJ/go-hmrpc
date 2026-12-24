// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package anon_test

import (
	"bytes"
	"strings"
	"testing"

	"sukramj.dev/go-hmrpc/internal/anon"
	"sukramj.dev/go-hmrpc/internal/latin1"
)

func TestPseudonymKeepsLengthAndClasses(t *testing.T) {
	m := anon.New([]byte("k"))
	orig := "00021BE9957782:4 Bücherregal-x" + strings.Repeat("Z", 40)
	p := m.Add(orig)
	if len(p) != len(orig) || p == orig {
		t.Fatalf("pseudonym %q for %q", p, orig)
	}
	for i := range len(orig) {
		o, q := orig[i], p[i]
		switch {
		case o >= 'a' && o <= 'z':
			if q < 'a' || q > 'z' {
				t.Fatalf("byte %d: %q -> %q", i, o, q)
			}
		case o >= 'A' && o <= 'Z':
			if q < 'A' || q > 'Z' {
				t.Fatalf("byte %d: %q -> %q", i, o, q)
			}
		case o >= '0' && o <= '9':
			if q < '0' || q > '9' {
				t.Fatalf("byte %d: %q -> %q", i, o, q)
			}
		default:
			if o != q {
				t.Fatalf("byte %d: %q changed to %q", i, o, q)
			}
		}
	}
	if m.Add(orig) != p || anon.New([]byte("k")).Add(orig) != p {
		t.Fatal("pseudonym not stable for one key")
	}
	if anon.New([]byte("other")).Add(orig) == p {
		t.Fatal("pseudonym does not depend on the key")
	}
	if m.Add("") != "" || m.Len() != 1 {
		t.Fatal("empty string must not be recorded")
	}
}

func TestApplyReplacesBothEncodingsAndLongestFirst(t *testing.T) {
	m := anon.New([]byte("k"))
	m.Add("ABC1234567")
	m.Add("ABC1234567:1")
	name := m.Add("Küche")
	lat, _ := latin1.Encode("Küche")
	raw := []byte("<value>ABC1234567:1</value><value>ABC1234567</value>Küche|")
	raw = append(raw, lat...)
	out := m.Apply(raw)
	if leaks := m.Leaks(out); len(leaks) != 0 {
		t.Fatalf("leaks %v in %q", leaks, out)
	}
	if len(out) != len(raw) {
		t.Fatalf("length changed %d -> %d", len(raw), len(out))
	}
	nameLat, _ := latin1.Encode(name)
	if !bytes.Contains(out, []byte(name)) || !bytes.Contains(out, nameLat) {
		t.Fatalf("pseudonym missing in %q", out)
	}
	if got := m.Leaks(raw); len(got) != 3 {
		t.Fatalf("Leaks(raw) = %v", got)
	}
}

func TestAddFixedReplacesVerbatim(t *testing.T) {
	m := anon.New([]byte("k"))
	m.AddFixed("Geheim42!", "password")
	m.AddFixed("", "x")
	out := m.Apply([]byte(`{"password":"Geheim42!"}`))
	if string(out) != `{"password":"password"}` || m.Len() != 1 {
		t.Fatalf("out = %s, len = %d", out, m.Len())
	}
	if len(m.Leaks([]byte("Geheim42!"))) != 1 {
		t.Fatal("fixed original not reported as leak")
	}
}
