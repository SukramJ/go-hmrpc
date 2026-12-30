// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package latin1 converts between Go's UTF-8 strings and ISO-8859-1, the
// character set the CCU interface processes speak on XML-RPC and BIN-RPC.
//
// ISO-8859-1 maps each byte to the Unicode code point of the same number,
// so the conversion needs no table: a rune up to U+00FF is one byte, and a
// rune above it has no ISO-8859-1 form. The standard library carries no
// ISO-8859-1 codec, and the module takes no dependency for a mapping this
// small.
package latin1

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	hmrpc "sukramj.dev/go-hmrpc"
)

// maxEcho bounds how much of an unencodable string an error repeats.
const maxEcho = 32

// Check reports whether s can be encoded, wrapping
// [hmrpc.ErrUnencodableString] with the start of s when it cannot.
func Check(s string) error {
	for _, r := range s {
		if r > 0xFF || r == utf8.RuneError {
			return unencodable(s)
		}
	}
	return nil
}

// CheckUTF8 reports whether s is valid UTF-8, wrapping
// [hmrpc.ErrUnencodableString] when it is not. It is the check for a
// [NewRefWriter], which writes every valid rune.
func CheckUTF8(s string) error {
	for _, r := range s {
		if r == utf8.RuneError {
			return unencodable(s)
		}
	}
	return nil
}

func unencodable(s string) error {
	rs := []rune(s)
	if len(rs) > maxEcho {
		rs = rs[:maxEcho]
	}
	return fmt.Errorf("%w: %q", hmrpc.ErrUnencodableString, string(rs))
}

// Encode returns s in ISO-8859-1.
func Encode(s string) ([]byte, error) {
	out := make([]byte, 0, len(s))
	for _, r := range s {
		if r > 0xFF || r == utf8.RuneError {
			return nil, unencodable(s)
		}
		out = append(out, byte(r)) //nolint:gosec // r <= 0xFF was checked above
	}
	return out, nil
}

// Decode returns the ISO-8859-1 bytes b as a UTF-8 string. Every byte
// sequence is valid ISO-8859-1, so Decode cannot fail.
func Decode(b []byte) string {
	var sb strings.Builder
	sb.Grow(len(b))
	for _, c := range b {
		sb.WriteRune(rune(c))
	}
	return sb.String()
}

// DecodeBytes is [Decode] into a byte slice, allocated once at its final size.
func DecodeBytes(b []byte) []byte {
	n := len(b)
	for _, c := range b {
		if c >= utf8.RuneSelf {
			n++ // U+0080 to U+00FF take two bytes
		}
	}
	out := make([]byte, 0, n)
	for _, c := range b {
		out = utf8.AppendRune(out, rune(c))
	}
	return out
}

// Writer encodes the UTF-8 written to it as ISO-8859-1 on the underlying
// writer. A rune split across two Write calls is carried over. A rune
// without an ISO-8859-1 form fails the Write with
// [hmrpc.ErrUnencodableString].
type Writer struct {
	w       io.Writer
	pending []byte
	buf     []byte
	refs    bool
}

// NewWriter returns a Writer on w.
func NewWriter(w io.Writer) *Writer { return &Writer{w: w} }

// NewRefWriter returns a Writer on w that writes a rune without an
// ISO-8859-1 form as an XML numeric character reference (&#8364;) instead
// of failing. Use it only for XML text, where the reference is read back as
// the rune.
func NewRefWriter(w io.Writer) *Writer { return &Writer{w: w, refs: true} }

// Write implements io.Writer. It reports len(p) on success, the number of
// UTF-8 bytes consumed, not the number of bytes written below.
func (w *Writer) Write(p []byte) (int, error) {
	data := p
	if len(w.pending) > 0 {
		data = append(append(make([]byte, 0, len(w.pending)+len(p)), w.pending...), p...)
		w.pending = nil
	}
	w.buf = w.buf[:0]
	for len(data) > 0 {
		r, size := utf8.DecodeRune(data)
		if r == utf8.RuneError && size <= 1 {
			if !utf8.FullRune(data) {
				w.pending = append([]byte(nil), data...)
				break
			}
			return 0, fmt.Errorf("%w: invalid UTF-8", hmrpc.ErrUnencodableString)
		}
		if r > 0xFF {
			if !w.refs {
				return 0, fmt.Errorf("%w: %q", hmrpc.ErrUnencodableString, string(r))
			}
			w.buf = fmt.Appendf(w.buf, "&#%d;", r)
			data = data[size:]
			continue
		}
		w.buf = append(w.buf, byte(r)) //nolint:gosec // r <= 0xFF was checked above
		data = data[size:]
	}
	if _, err := w.w.Write(w.buf); err != nil {
		return 0, err
	}
	return len(p), nil
}

// Close reports an error when the stream ended inside a UTF-8 sequence.
func (w *Writer) Close() error {
	if len(w.pending) > 0 {
		return fmt.Errorf("%w: truncated UTF-8 at end of stream", hmrpc.ErrUnencodableString)
	}
	return nil
}

// Reader decodes ISO-8859-1 from the underlying reader into UTF-8.
type Reader struct {
	r   io.Reader
	in  []byte
	out bytes.Buffer
}

// NewReader returns a Reader on r.
func NewReader(r io.Reader) *Reader { return &Reader{r: r, in: make([]byte, 4096)} }

// Read implements io.Reader.
func (r *Reader) Read(p []byte) (int, error) {
	for r.out.Len() == 0 {
		n, err := r.r.Read(r.in)
		for _, c := range r.in[:n] {
			r.out.WriteRune(rune(c))
		}
		if err != nil {
			if r.out.Len() == 0 {
				return 0, err
			}
			break
		}
	}
	return r.out.Read(p)
}

// CharsetReader is an [encoding/xml.Decoder] CharsetReader for the
// character sets a Homematic XML-RPC peer declares: ISO-8859-1 (the CCU
// interface processes) under its common labels, and UTF-8 and US-ASCII,
// which encoding/xml reads natively. Any other label is refused.
func CharsetReader(label string, input io.Reader) (io.Reader, error) {
	switch strings.ToLower(strings.TrimSpace(label)) {
	case "iso-8859-1", "iso8859-1", "iso_8859-1", "latin1", "latin-1", "l1", "iso-ir-100", "cp819", "ibm819":
		return NewReader(input), nil
	case "utf-8", "utf8", "us-ascii", "ascii":
		return input, nil
	default:
		return nil, fmt.Errorf("%w: unsupported charset %q", hmrpc.ErrMalformed, label)
	}
}
