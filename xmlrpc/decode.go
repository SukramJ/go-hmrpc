// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"sukramj.dev/go-hmrpc/internal/clip"
	"sukramj.dev/go-hmrpc/value"
)

// MaxDecodeDepth bounds how deeply <struct> and <array> values may nest in
// one decoded value. Without the bound a crafted document drives the
// recursive decoder into a stack overflow, which kills the process instead
// of failing the call. The answers in the golden corpus nest three levels
// at most. Package binrpc has a constant of the same name and value.
const MaxDecodeDepth = 64

// DecodeValue reads a single <value>…</value> element from d, starting
// at start. The returned value.Value is one of the concrete types of
// package value.
//
// The function is tolerant of the two string shapes CCU emits:
//   - <value><string>abc</string></value>
//   - <value>abc</value>
//
// It is strict about everything else: unknown inner elements produce an
// error rather than silently decoding as a value.String.
func DecodeValue(d *xml.Decoder, start xml.StartElement) (value.Value, error) {
	return decodeValue(d, start, 0)
}

// decodeValue is the depth-tracking implementation behind [DecodeValue].
// depth counts <struct>/<array> nesting so a crafted deeply-nested
// payload cannot drive unbounded recursion into a stack-overflow crash;
// see [MaxDecodeDepth].
func decodeValue(d *xml.Decoder, start xml.StartElement, depth int) (value.Value, error) {
	if start.Name.Local != "value" {
		return nil, fmt.Errorf("xmlrpc: expected <value>, got <%s>", clip.Name(start.Name.Local))
	}
	if depth > MaxDecodeDepth {
		return nil, fmt.Errorf("xmlrpc: nesting exceeds max depth %d", MaxDecodeDepth)
	}

	var chardata strings.Builder
	for {
		tok, err := nextToken(d)
		if err != nil {
			return nil, fmt.Errorf("xmlrpc: read value token: %w", err)
		}

		switch t := tok.(type) {
		case xml.StartElement:
			v, err := decodeTypedValue(d, t, depth)
			if err != nil {
				return nil, err
			}
			// Consume the closing </value>.
			if err := expectEnd(d, "value"); err != nil {
				return nil, err
			}
			return v, nil
		case xml.CharData:
			chardata.Write(t)
		case xml.EndElement:
			if t.Name.Local != "value" {
				return nil, fmt.Errorf("xmlrpc: expected </value>, got </%s>", clip.Name(t.Name.Local))
			}
			return value.String(chardata.String()), nil
		case xml.Comment, xml.ProcInst, xml.Directive:
			// ignore
		}
	}
}

// decodeTypedValue dispatches on the inner element's local name and
// reads its contents, assuming the caller has already consumed the
// StartElement.
func decodeTypedValue(d *xml.Decoder, start xml.StartElement, depth int) (value.Value, error) { //nolint:funlen // wire/dispatch table over many attribute/opcode cases
	switch start.Name.Local {
	case "nil":
		if err := consumeCloseOrSelfClose(d, start); err != nil {
			return nil, err
		}
		return value.Nil{}, nil

	case "i4", "int":
		s, err := readChardata(d, start)
		if err != nil {
			return nil, err
		}
		n, err := strconv.ParseInt(strings.TrimSpace(s), 10, 32)
		if err != nil {
			return nil, fmt.Errorf("xmlrpc: invalid int %q: %w", clip.Name(s), numberCause(err))
		}
		return value.Int(n), nil

	case "boolean":
		s, err := readChardata(d, start)
		if err != nil {
			return nil, err
		}
		switch strings.TrimSpace(s) {
		case "0", "false":
			return value.Bool(false), nil
		case "1", "true":
			return value.Bool(true), nil
		default:
			return nil, fmt.Errorf("xmlrpc: invalid boolean %q", clip.Name(s))
		}

	case "string":
		s, err := readChardata(d, start)
		if err != nil {
			return nil, err
		}
		return value.String(s), nil

	case "double":
		s, err := readChardata(d, start)
		if err != nil {
			return nil, err
		}
		f, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			return nil, fmt.Errorf("xmlrpc: invalid double %q: %w", clip.Name(s), numberCause(err))
		}
		// ParseFloat accepts "nan"/"inf" as valid float text, but a
		// non-finite value has no JSON representation: it reaches the
		// model, then breaks every north-bound JSON encoding of whatever
		// batch or paramset carries it alongside healthy values. Reject
		// it here, at the wire boundary, mirroring the write-side guard
		// in binrpc encodeDouble.
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return nil, fmt.Errorf("xmlrpc: non-finite double %q", clip.Name(s))
		}
		return value.Double(f), nil

	case "dateTime.iso8601":
		s, err := readChardata(d, start)
		if err != nil {
			return nil, err
		}
		s = strings.TrimSpace(s)
		// Accept both the compact and the RFC 3339 form; the first layout
		// that parses wins.
		layouts := []string{ISO8601CompactLayout, time.RFC3339}
		for _, l := range layouts {
			t, err := time.Parse(l, s)
			if err != nil {
				continue
			}
			if !hasJSONForm(t) {
				return nil, fmt.Errorf("xmlrpc: dateTime.iso8601 out of range %q", clip.Name(s))
			}
			return value.DateTime(t), nil
		}
		return nil, fmt.Errorf("xmlrpc: invalid dateTime.iso8601 %q", clip.Name(s))

	case "base64":
		s, err := readChardata(d, start)
		if err != nil {
			return nil, err
		}
		raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(s))
		if err != nil {
			return nil, fmt.Errorf("xmlrpc: invalid base64: %w", err)
		}
		return value.Base64(raw), nil

	case "struct":
		return decodeStruct(d, start, depth)

	case "array":
		return decodeArray(d, start, depth)

	default:
		return nil, fmt.Errorf("xmlrpc: unknown value kind <%s>", clip.Name(start.Name.Local))
	}
}

// decodeStruct reads the contents of a <struct> element, consuming the
// closing </struct>. Members are preserved in source order.
func decodeStruct(d *xml.Decoder, start xml.StartElement, depth int) (value.Struct, error) {
	var out value.Struct
	for {
		tok, err := nextToken(d)
		if err != nil {
			return value.Struct{}, fmt.Errorf("xmlrpc: read struct: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local != "member" {
				return value.Struct{}, fmt.Errorf("xmlrpc: struct: unexpected <%s>", clip.Name(t.Name.Local))
			}
			m, err := decodeMember(d, depth)
			if err != nil {
				return value.Struct{}, err
			}
			out.Members = append(out.Members, m)
		case xml.EndElement:
			if t.Name.Local != start.Name.Local {
				return value.Struct{}, fmt.Errorf("xmlrpc: struct: unexpected </%s>", clip.Name(t.Name.Local))
			}
			return out, nil
		case xml.CharData, xml.Comment, xml.ProcInst, xml.Directive:
			// ignore whitespace between members
		}
	}
}

func decodeMember(d *xml.Decoder, depth int) (value.Member, error) {
	var m value.Member
	haveName := false
	haveValue := false
	for {
		tok, err := nextToken(d)
		if err != nil {
			return value.Member{}, fmt.Errorf("xmlrpc: read member: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "name":
				s, err := readChardata(d, t)
				if err != nil {
					return value.Member{}, err
				}
				m.Name = s
				haveName = true
			case "value":
				v, err := decodeValue(d, t, depth+1)
				if err != nil {
					return value.Member{}, err
				}
				m.Value = v
				haveValue = true
			default:
				return value.Member{}, fmt.Errorf("xmlrpc: member: unexpected <%s>", clip.Name(t.Name.Local))
			}
		case xml.EndElement:
			if t.Name.Local != "member" {
				return value.Member{}, fmt.Errorf("xmlrpc: member: unexpected </%s>", clip.Name(t.Name.Local))
			}
			if !haveName {
				return value.Member{}, errors.New("xmlrpc: struct member missing <name>")
			}
			if !haveValue {
				return value.Member{}, errors.New("xmlrpc: struct member missing <value>")
			}
			return m, nil
		}
	}
}

// decodeArray reads the contents of an <array>, expecting a single
// <data> child element.
func decodeArray(d *xml.Decoder, start xml.StartElement, depth int) (value.Array, error) {
	for {
		tok, err := nextToken(d)
		if err != nil {
			return nil, fmt.Errorf("xmlrpc: read array: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local != "data" {
				return nil, fmt.Errorf("xmlrpc: array: unexpected <%s>", clip.Name(t.Name.Local))
			}
			return decodeArrayData(d, depth)
		case xml.EndElement:
			if t.Name.Local != start.Name.Local {
				return nil, fmt.Errorf("xmlrpc: array: unexpected </%s>", clip.Name(t.Name.Local))
			}
			return nil, nil
		}
	}
}

func decodeArrayData(d *xml.Decoder, depth int) (value.Array, error) {
	var out value.Array
	for {
		tok, err := nextToken(d)
		if err != nil {
			return nil, fmt.Errorf("xmlrpc: read array data: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local != "value" {
				return nil, fmt.Errorf("xmlrpc: array data: unexpected <%s>", clip.Name(t.Name.Local))
			}
			v, err := decodeValue(d, t, depth+1)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		case xml.EndElement:
			if t.Name.Local == "data" {
				// The next token should be </array>; let the array-level
				// loop observe it.
				if err := expectEnd(d, "array"); err != nil {
					return nil, err
				}
				return out, nil
			}
		}
	}
}

// readChardata reads text content up to the matching EndElement. start is
// an element the caller matched by name.
func readChardata(d *xml.Decoder, start xml.StartElement) (string, error) {
	var b strings.Builder
	for {
		tok, err := nextToken(d)
		if err != nil {
			return "", fmt.Errorf("xmlrpc: read <%s>: %w", start.Name.Local, err)
		}
		switch t := tok.(type) {
		case xml.CharData:
			b.Write(t)
		case xml.EndElement:
			if t.Name.Local != start.Name.Local {
				return "", fmt.Errorf("xmlrpc: expected </%s>, got </%s>", start.Name.Local, clip.Name(t.Name.Local))
			}
			return b.String(), nil
		case xml.Comment, xml.ProcInst, xml.Directive:
			// ignore
		case xml.StartElement:
			return "", fmt.Errorf("xmlrpc: <%s> must be text-only, saw <%s>", start.Name.Local, clip.Name(t.Name.Local))
		}
	}
}

// consumeCloseOrSelfClose absorbs the closing tag of start. For a
// self-closing element (<nil/>) encoding/xml reports an EndElement too, so
// both forms end the same way.
func consumeCloseOrSelfClose(d *xml.Decoder, start xml.StartElement) error {
	for {
		tok, err := nextToken(d)
		if err != nil {
			return fmt.Errorf("xmlrpc: close <%s>: %w", start.Name.Local, err)
		}
		switch t := tok.(type) {
		case xml.EndElement:
			if t.Name.Local != start.Name.Local {
				return fmt.Errorf("xmlrpc: expected </%s>, got </%s>", start.Name.Local, clip.Name(t.Name.Local))
			}
			return nil
		case xml.CharData, xml.Comment, xml.ProcInst, xml.Directive:
			// ignore
		case xml.StartElement:
			return fmt.Errorf("xmlrpc: <%s/> must be empty, saw <%s>", start.Name.Local, clip.Name(t.Name.Local))
		}
	}
}

// expectEnd skips trivia until the matching EndElement is seen.
func expectEnd(d *xml.Decoder, local string) error {
	for {
		tok, err := nextToken(d)
		if err != nil {
			return fmt.Errorf("xmlrpc: expect </%s>: %w", local, err)
		}
		switch t := tok.(type) {
		case xml.EndElement:
			if t.Name.Local != local {
				return fmt.Errorf("xmlrpc: expected </%s>, got </%s>", local, clip.Name(t.Name.Local))
			}
			return nil
		case xml.CharData, xml.Comment, xml.ProcInst, xml.Directive:
			// ignore
		case xml.StartElement:
			return fmt.Errorf("xmlrpc: stray <%s> before </%s>", clip.Name(t.Name.Local), local)
		}
	}
}

// nextToken returns the decoder's next token. An error of encoding/xml may
// repeat an element name or a declaration of any length; it is returned with
// its text shortened.
func nextToken(d *xml.Decoder) (xml.Token, error) {
	tok, err := d.Token()
	if err == nil {
		return tok, nil
	}
	if se, ok := errors.AsType[*xml.SyntaxError](err); ok {
		return nil, &xml.SyntaxError{Msg: clip.Message(se.Msg), Line: se.Line}
	}
	text := err.Error()
	if short := clip.Message(text); short != text {
		return nil, &shortenedError{text: short, err: err}
	}
	return nil, err
}

// shortenedError is an error whose own text is replaced by a shorter one.
type shortenedError struct {
	text string
	err  error
}

func (e *shortenedError) Error() string { return e.text }
func (e *shortenedError) Unwrap() error { return e.err }

// hasJSONForm reports whether t can be written as JSON, as it is and in UTC.
// An offset of 24 hours, or one that moves the first or last day of the
// range into another year in UTC, parses but has no such form, and would
// break the encoding of everything around it, as a non-finite double does.
func hasJSONForm(t time.Time) bool {
	_, errRead := t.MarshalJSON()
	_, errUTC := t.UTC().MarshalJSON()
	return errRead == nil && errUTC == nil
}

// numberCause returns why strconv refused a number, [strconv.ErrSyntax] or
// [strconv.ErrRange], without the number, which the error's own text
// repeats in full.
func numberCause(err error) error {
	if ne, ok := errors.AsType[*strconv.NumError](err); ok {
		return ne.Err
	}
	return err
}
