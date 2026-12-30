// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package latin1_test

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/latin1"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	s := "Bücherregal Wohnzimmer °C ß ÿ"
	b, err := latin1.Encode(s)
	if err != nil {
		t.Fatal(err)
	}
	if len(b) != len([]rune(s)) {
		t.Fatalf("encoded %d bytes for %d runes", len(b), len([]rune(s)))
	}
	if !bytes.Contains(b, []byte{0xFC}) { // ü
		t.Fatalf("ü not encoded as 0xFC: % x", b)
	}
	if got := latin1.Decode(b); got != s {
		t.Fatalf("Decode = %q, want %q", got, s)
	}
	if got := latin1.DecodeBytes(b); string(got) != s || cap(got) > len(s)+8 {
		t.Fatalf("DecodeBytes = %q (cap %d), want %q", got, cap(got), s)
	}
}

func TestEncodeRefusesRunesAboveFF(t *testing.T) {
	for _, s := range []string{"€", "emoji 😀", "\xff\xfe"} {
		if _, err := latin1.Encode(s); !errors.Is(err, hmrpc.ErrUnencodableString) {
			t.Errorf("Encode(%q): err = %v", s, err)
		}
		if err := latin1.Check(s); !errors.Is(err, hmrpc.ErrUnencodableString) {
			t.Errorf("Check(%q): err = %v", s, err)
		}
	}
	if err := latin1.Check("plain ä"); err != nil {
		t.Fatalf("Check(plain): %v", err)
	}
	long := strings.Repeat("x", 100) + "€"
	_, err := latin1.Encode(long)
	if err == nil || strings.Count(err.Error(), "x") > 40 {
		t.Fatalf("error echoes too much: %v", err)
	}
}

func TestWriterCarriesSplitRunes(t *testing.T) {
	var out bytes.Buffer
	w := latin1.NewWriter(&out)
	src := []byte("aüb")
	for i := range src { // one byte per Write splits ü across two calls
		if n, err := w.Write(src[i : i+1]); err != nil || n != 1 {
			t.Fatalf("Write byte %d: n=%d err=%v", i, n, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(out.Bytes(), []byte{'a', 0xFC, 'b'}) {
		t.Fatalf("got % x", out.Bytes())
	}
}

func TestWriterRefuses(t *testing.T) {
	if _, err := latin1.NewWriter(io.Discard).Write([]byte("€")); !errors.Is(err, hmrpc.ErrUnencodableString) {
		t.Fatalf("rune above FF: err = %v", err)
	}
	if _, err := latin1.NewWriter(io.Discard).Write([]byte{0xC3, 0x28}); !errors.Is(err, hmrpc.ErrUnencodableString) {
		t.Fatalf("invalid UTF-8: err = %v", err)
	}
	w := latin1.NewWriter(io.Discard)
	_, _ = w.Write([]byte{0xC3})
	if err := w.Close(); !errors.Is(err, hmrpc.ErrUnencodableString) {
		t.Fatalf("truncated at close: err = %v", err)
	}
	failing := latin1.NewWriter(errWriter{})
	if _, err := failing.Write([]byte("x")); err == nil {
		t.Fatal("underlying write error swallowed")
	}
}

type errWriter struct{}

func (errWriter) Write([]byte) (int, error) { return 0, errors.New("broken") }

func TestReader(t *testing.T) {
	src := []byte{'a', 0xE4, 'b', 0xDF}
	got, err := io.ReadAll(latin1.NewReader(iotest.OneByteReader(bytes.NewReader(src))))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "aäbß" {
		t.Fatalf("got %q", got)
	}
	got, err = io.ReadAll(latin1.NewReader(iotest.DataErrReader(bytes.NewReader(src))))
	if err != nil || string(got) != "aäbß" {
		t.Fatalf("data+EOF reader: %q, %v", got, err)
	}
	if _, err := io.ReadAll(latin1.NewReader(iotest.ErrReader(errors.New("boom")))); err == nil {
		t.Fatal("read error swallowed")
	}
}

func TestCharsetReader(t *testing.T) {
	for _, label := range []string{"ISO-8859-1", "latin1", " iso8859-1 "} {
		r, err := latin1.CharsetReader(label, bytes.NewReader([]byte{0xFC}))
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if b, _ := io.ReadAll(r); string(b) != "ü" {
			t.Fatalf("%s: got %q", label, b)
		}
	}
	for _, label := range []string{"UTF-8", "us-ascii"} {
		if _, err := latin1.CharsetReader(label, strings.NewReader("x")); err != nil {
			t.Fatalf("%s: %v", label, err)
		}
	}
	if _, err := latin1.CharsetReader("shift_jis", strings.NewReader("x")); !errors.Is(err, hmrpc.ErrMalformed) {
		t.Fatalf("unknown charset: err = %v", err)
	}
}

func TestRefWriterWritesRunesBeyondLatin1AsReferences(t *testing.T) {
	t.Parallel()
	var b bytes.Buffer
	w := latin1.NewRefWriter(&b)
	// The euro sign split across two writes is carried over.
	euro := []byte("€")
	if _, err := w.Write(append([]byte("ü "), euro[:1]...)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(append(euro[1:], '!')); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if got, want := b.String(), "\xfc &#8364;!"; got != want {
		t.Fatalf("wrote %q, want %q", got, want)
	}
	if _, err := latin1.NewRefWriter(io.Discard).Write([]byte{0xff, 'a'}); !errors.Is(err, hmrpc.ErrUnencodableString) {
		t.Fatalf("invalid UTF-8: err = %v, want ErrUnencodableString", err)
	}
}

func TestCheckUTF8RefusesOnlyInvalidUTF8(t *testing.T) {
	t.Parallel()
	if err := latin1.CheckUTF8("Küche € ✓"); err != nil {
		t.Fatalf("valid UTF-8 refused: %v", err)
	}
	if err := latin1.CheckUTF8("a\xffb"); !errors.Is(err, hmrpc.ErrUnencodableString) {
		t.Fatalf("invalid UTF-8: err = %v, want ErrUnencodableString", err)
	}
}
