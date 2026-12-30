// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package anon_test

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"sukramj.dev/go-hmrpc/internal/anon"
	"sukramj.dev/go-hmrpc/internal/latin1"
)

// perRune writes s with f applied to every rune.
func perRune(s string, f func(rune) string) string {
	var sb strings.Builder
	for _, r := range s {
		sb.WriteString(f(r))
	}
	return sb.String()
}

// slashed writes s as the CCU's JSON does, with an escaped slash.
func slashed(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, "/", `\/`).Replace(s) + `"`
}

func decodeJSON(b []byte) (string, error) {
	if !json.Valid(b) {
		return "", fmt.Errorf("not JSON: %s", b)
	}
	var s string
	err := json.Unmarshal([]byte(latin1Text(b)), &s)
	return s, err
}

func decodeXML(b []byte) (string, error) {
	var s string
	err := xml.Unmarshal([]byte(latin1Text(b)), &s)
	return s, err
}

// latin1Text reads b as ISO-8859-1 when it is not UTF-8.
func latin1Text(b []byte) string {
	if !utf8.Valid(b) {
		return latin1.Decode(b)
	}
	return string(b)
}

// writings are the ways a server or an encoder writes a string into JSON or
// XML text.
var writings = []struct {
	name   string
	write  func(t *testing.T, s string) []byte
	decode func([]byte) (string, error)
}{
	{"json.Marshal", func(t *testing.T, s string) []byte {
		t.Helper()
		b, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}, decodeJSON},
	{"JSON without HTML escapes", func(t *testing.T, s string) []byte {
		t.Helper()
		var b bytes.Buffer
		enc := json.NewEncoder(&b)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(s); err != nil {
			t.Fatal(err)
		}
		return b.Bytes()
	}, decodeJSON},
	{"JSON with an escaped slash", func(_ *testing.T, s string) []byte { return []byte(slashed(s)) }, decodeJSON},
	{"JSON with an escaped slash in ISO-8859-1", func(t *testing.T, s string) []byte {
		t.Helper()
		b, err := latin1.Encode(slashed(s))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}, decodeJSON},
	{"JSON with every rune as \\u00xx", func(_ *testing.T, s string) []byte {
		return []byte(`"` + perRune(s, func(r rune) string { return fmt.Sprintf(`\u%04x`, r) }) + `"`)
	}, decodeJSON},
	{"JSON with every rune as \\u00XX", func(_ *testing.T, s string) []byte {
		return []byte(`"` + perRune(s, func(r rune) string { return fmt.Sprintf(`\u%04X`, r) }) + `"`)
	}, decodeJSON},
	{"xml.EscapeText", func(t *testing.T, s string) []byte {
		t.Helper()
		var b bytes.Buffer
		if err := xml.EscapeText(&b, []byte(s)); err != nil {
			t.Fatal(err)
		}
		return []byte("<v>" + b.String() + "</v>")
	}, decodeXML},
	{"XML named entities", func(_ *testing.T, s string) []byte {
		return []byte("<v>" + strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;", "'", "&apos;").Replace(s) + "</v>")
	}, decodeXML},
	{"XML decimal references", func(_ *testing.T, s string) []byte {
		return []byte("<v>" + perRune(s, func(r rune) string { return fmt.Sprintf("&#%d;", r) }) + "</v>")
	}, decodeXML},
	{"XML hexadecimal references", func(_ *testing.T, s string) []byte {
		return []byte("<v>" + perRune(s, func(r rune) string { return fmt.Sprintf("&#x%X;", r) }) + "</v>")
	}, decodeXML},
}

// TestApplyFindsEscapedForms: whichever way the text writes an original, the
// reader of the replaced text gets the replacement, and the original is
// reported until then.
func TestApplyFindsEscapedForms(t *testing.T) {
	const (
		name       = `Keller/Süd "Ost" & <Tor> 'B\7'`
		credential = `Ab1&"\/<x>ü'`
	)
	for _, w := range writings {
		t.Run(w.name, func(t *testing.T) {
			m := anon.New([]byte("k"))
			pseudonym := m.Add(name)
			m.AddFixed(credential, "password")
			for orig, want := range map[string]string{name: pseudonym, credential: "password"} {
				raw := w.write(t, orig)
				if leaks := m.Leaks(raw); len(leaks) != 1 || leaks[0] != orig {
					t.Errorf("Leaks(%q) = %q", raw, leaks)
				}
				out := m.Apply(raw)
				if got, err := w.decode(out); err != nil || got != want {
					t.Errorf("%q became %q, read as %q (%v), want %q", raw, out, got, err, want)
				}
				if leaks := m.Leaks(out); len(leaks) != 0 {
					t.Errorf("Leaks(%q) = %q", out, leaks)
				}
			}
		})
	}
}

// TestApplyKeepsTheEscapesOfTheText: a name written with an escape keeps it,
// and with it the length of the text; text beside it stays as it is.
func TestApplyKeepsTheEscapesOfTheText(t *testing.T) {
	m := anon.New([]byte("k"))
	p := m.Add("Bad/WC Süd")
	raw := []byte(`{"name":"Bad\/WC S\u00fcd","type":"A\/B \u00fc & C"}`)
	want := `{"name":"` + strings.NewReplacer("/", `\/`, "ü", `\u00fc`).Replace(p) + `","type":"A\/B \u00fc & C"}`
	if out := string(m.Apply(raw)); out != want {
		t.Errorf("Apply = %s, want %s", out, want)
	}
}

// TestEscapedFormsBeyondTheBasicPlane covers a surrogate pair, and a text that
// ends or changes inside a would-be match.
func TestEscapedFormsBeyondTheBasicPlane(t *testing.T) {
	m := anon.New([]byte("k"))
	p := m.Add("Tor 😀 1")
	out := m.Apply([]byte(`"Tor \ud83d\ude00 1"`))
	if got, err := decodeJSON(out); err != nil || got != p {
		t.Errorf("read as %q (%v), want %q", got, err, p)
	}
	for _, other := range []string{`Tor \`, `Tor \u`, `Tor \ud83d`, `Tor \ud83d\ude01 1`, `Tor \uzzzz 1`, "Tor &", "Tor &#", "Tor &#x1F600", "Tor &#x; 1", "Tor &#99999999999999999999; 1"} {
		if got := string(m.Apply([]byte(other))); got != other || len(m.Leaks([]byte(other))) != 0 {
			t.Errorf("Apply(%q) = %q", other, got)
		}
	}
}
