// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/clip"
	"sukramj.dev/go-hmrpc/internal/latin1"
	"sukramj.dev/go-hmrpc/value"
)

// DefaultResponseLimit bounds how many bytes a client accepts in one
// response. A full listDevices of a large installation stays well below it.
const DefaultResponseLimit = 10 * 1024 * 1024

// MethodCall is the client-side request envelope.
type MethodCall struct {
	Method string
	Params []value.Value
}

// MethodResponse is the server-side reply envelope. At most one
// of Params and Fault is set; a void response has neither.
type MethodResponse struct {
	Params []value.Value
	Fault  *hmrpc.Fault
}

// EncodeCall writes mc to w using the CCU-canonical ISO-8859-1 encoding.
// Strings are UTF-8 in Go and converted to ISO-8859-1 as they are written;
// a rune outside ISO-8859-1 fails with [hmrpc.ErrUnencodableString].
func EncodeCall(w io.Writer, mc *MethodCall) error { return encodeCall(w, mc, false) }

// encodeCall is [EncodeCall]; with refs a rune outside ISO-8859-1 is
// written as a numeric character reference instead of refused.
func encodeCall(w io.Writer, mc *MethodCall, refs bool) error {
	if mc == nil {
		return errors.New("xmlrpc: EncodeCall: nil MethodCall")
	}
	if mc.Method == "" {
		return errors.New("xmlrpc: EncodeCall: Method is empty")
	}
	if err := checkEncodable(mc.Method, refs); err != nil {
		return err
	}
	for _, p := range mc.Params {
		if err := checkValueEncodable(p, refs); err != nil {
			return err
		}
	}
	ew := newLatin1Writer(w, refs)
	if _, err := io.WriteString(ew, xmlPreamble); err != nil {
		return err
	}
	enc := xml.NewEncoder(ew)
	root := xml.StartElement{Name: xml.Name{Local: "methodCall"}}
	if err := enc.EncodeToken(root); err != nil {
		return err
	}
	if err := writeBareElement(enc, "methodName", mc.Method); err != nil {
		return err
	}
	if err := encodeParams(enc, mc.Params); err != nil {
		return err
	}
	if err := enc.EncodeToken(root.End()); err != nil {
		return err
	}
	return enc.Flush()
}

// EncodeResponse writes mr to w. If Fault is set, Params is ignored; if
// both are nil, an empty <params/> is emitted.
func EncodeResponse(w io.Writer, mr *MethodResponse) error {
	return encodeResponse(w, mr, false)
}

// encodeResponse is [EncodeResponse]; with refs a rune outside ISO-8859-1
// is written as a numeric character reference instead of refused.
func encodeResponse(w io.Writer, mr *MethodResponse, refs bool) error {
	if mr == nil {
		return errors.New("xmlrpc: EncodeResponse: nil MethodResponse")
	}
	if mr.Fault != nil {
		if err := checkEncodable(mr.Fault.Message, refs); err != nil {
			return err
		}
	}
	for _, p := range mr.Params {
		if err := checkValueEncodable(p, refs); err != nil {
			return err
		}
	}
	ew := newLatin1Writer(w, refs)
	if _, err := io.WriteString(ew, xmlPreamble); err != nil {
		return err
	}
	enc := xml.NewEncoder(ew)
	root := xml.StartElement{Name: xml.Name{Local: "methodResponse"}}
	if err := enc.EncodeToken(root); err != nil {
		return err
	}
	if mr.Fault != nil {
		if err := encodeFault(enc, mr.Fault); err != nil {
			return err
		}
	} else if err := encodeParams(enc, mr.Params); err != nil {
		return err
	}
	if err := enc.EncodeToken(root.End()); err != nil {
		return err
	}
	return enc.Flush()
}

// DecodeCall reads a <methodCall> from r. Charset handling accepts both
// UTF-8 and the ISO-8859-1 the CCU emits by default.
func DecodeCall(r io.Reader) (*MethodCall, error) {
	mc, err := decodeCall(r)
	if err != nil {
		return nil, malformed(err)
	}
	return mc, nil
}

func decodeCall(r io.Reader) (*MethodCall, error) {
	dec := newDecoder(r)
	start, err := findStart(dec, "methodCall")
	if err != nil {
		return nil, err
	}

	var out MethodCall
	for {
		tok, err := nextToken(dec)
		if err != nil {
			return nil, fmt.Errorf("xmlrpc: decode methodCall: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "methodName":
				s, err := readChardata(dec, t)
				if err != nil {
					return nil, err
				}
				out.Method = s
			case "params":
				out.Params, err = decodeParams(dec, t)
				if err != nil {
					return nil, err
				}
			default:
				return nil, fmt.Errorf("xmlrpc: methodCall: unexpected <%s>", clip.Name(t.Name.Local))
			}
		case xml.EndElement:
			if t.Name.Local != start.Name.Local {
				return nil, fmt.Errorf("xmlrpc: methodCall: unexpected </%s>", clip.Name(t.Name.Local))
			}
			if out.Method == "" {
				return nil, errors.New("xmlrpc: methodCall missing <methodName>")
			}
			return &out, nil
		}
	}
}

// DecodeResponse reads a <methodResponse> from r. A fault maps to a
// populated [MethodResponse.Fault]; callers typically propagate it as
// an error.
func DecodeResponse(r io.Reader) (*MethodResponse, error) {
	mr, err := decodeResponse(r)
	if err != nil {
		return nil, malformed(err)
	}
	return mr, nil
}

// malformed marks a decode failure as [hmrpc.ErrMalformed].
func malformed(err error) error {
	if errors.Is(err, hmrpc.ErrMalformed) {
		return err
	}
	return fmt.Errorf("%w: %w", hmrpc.ErrMalformed, err)
}

func decodeResponse(r io.Reader) (*MethodResponse, error) {
	dec := newDecoder(r)
	start, err := findStart(dec, "methodResponse")
	if err != nil {
		return nil, err
	}

	var out MethodResponse
	for {
		tok, err := nextToken(dec)
		if err != nil {
			return nil, fmt.Errorf("xmlrpc: decode methodResponse: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			switch t.Name.Local {
			case "params":
				out.Params, err = decodeParams(dec, t)
				if err != nil {
					return nil, err
				}
			case "fault":
				out.Fault, err = decodeFault(dec, t)
				if err != nil {
					return nil, err
				}
			default:
				return nil, fmt.Errorf("xmlrpc: methodResponse: unexpected <%s>", clip.Name(t.Name.Local))
			}
		case xml.EndElement:
			if t.Name.Local != start.Name.Local {
				return nil, fmt.Errorf("xmlrpc: methodResponse: unexpected </%s>", clip.Name(t.Name.Local))
			}
			return &out, nil
		}
	}
}

// checkEncodable refuses a string carrying a rune outside ISO-8859-1. The
// interface processes store strings as ISO-8859-1, so there is no faithful
// form for such a rune; the refusal is a sentinel the caller can match
// before anything reaches the wire.
// With refs only invalid UTF-8 is refused: every rune has a reference.
func checkEncodable(s string, refs bool) error {
	if refs {
		return latin1.CheckUTF8(s)
	}
	return latin1.Check(s)
}

func newLatin1Writer(w io.Writer, refs bool) *latin1.Writer {
	if refs {
		return latin1.NewRefWriter(w)
	}
	return latin1.NewWriter(w)
}

// checkValueEncodable walks a value's string carriers — including struct
// member names and nested arrays — and applies [checkEncodable] to each.
func checkValueEncodable(v value.Value, refs bool) error {
	switch t := v.(type) {
	case value.String:
		return checkEncodable(string(t), refs)
	case value.Struct:
		for _, m := range t.Members {
			if err := checkEncodable(m.Name, refs); err != nil {
				return err
			}
			if err := checkValueEncodable(m.Value, refs); err != nil {
				return err
			}
		}
	case value.Array:
		for _, item := range t {
			if err := checkValueEncodable(item, refs); err != nil {
				return err
			}
		}
	}
	return nil
}

// ---------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------

const xmlPreamble = `<?xml version="1.0" encoding="ISO-8859-1"?>` + "\n"

// newDecoder returns an xml.Decoder with CCU-friendly charset handling.
func newDecoder(r io.Reader) *xml.Decoder {
	d := xml.NewDecoder(r)
	d.CharsetReader = latin1.CharsetReader
	return d
}

// findStart advances d to the first StartElement whose local name
// matches expected. Anything but whitespace/comments/prolog raises.
func findStart(d *xml.Decoder, expected string) (xml.StartElement, error) {
	for {
		tok, err := nextToken(d)
		if err != nil {
			return xml.StartElement{}, fmt.Errorf("xmlrpc: find <%s>: %w", expected, err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local != expected {
				return xml.StartElement{}, fmt.Errorf("xmlrpc: expected <%s>, got <%s>", expected, clip.Name(t.Name.Local))
			}
			return t, nil
		case xml.CharData, xml.Comment, xml.ProcInst, xml.Directive:
			// ignore
		case xml.EndElement:
			return xml.StartElement{}, fmt.Errorf("xmlrpc: unexpected </%s> while looking for <%s>", clip.Name(t.Name.Local), expected)
		}
	}
}

// encodeParams writes <params><param><value>…</value></param>…</params>.
func encodeParams(e *xml.Encoder, params []value.Value) error {
	paramsStart := xml.StartElement{Name: xml.Name{Local: "params"}}
	if err := e.EncodeToken(paramsStart); err != nil {
		return err
	}
	for i, p := range params {
		paramStart := xml.StartElement{Name: xml.Name{Local: "param"}}
		if err := e.EncodeToken(paramStart); err != nil {
			return err
		}
		if p == nil {
			return fmt.Errorf("xmlrpc: param %d is nil", i)
		}
		if err := encodeValue(e, p); err != nil {
			return err
		}
		if err := e.EncodeToken(paramStart.End()); err != nil {
			return err
		}
	}
	return e.EncodeToken(paramsStart.End())
}

// decodeParams reads the interior of a <params> element up to its closing tag.
func decodeParams(d *xml.Decoder, start xml.StartElement) ([]value.Value, error) {
	var out []value.Value
	for {
		tok, err := nextToken(d)
		if err != nil {
			return nil, fmt.Errorf("xmlrpc: decode params: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local != "param" {
				return nil, fmt.Errorf("xmlrpc: params: unexpected <%s>", clip.Name(t.Name.Local))
			}
			v, err := decodeParam(d)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		case xml.EndElement:
			if t.Name.Local != start.Name.Local {
				return nil, fmt.Errorf("xmlrpc: params: unexpected </%s>", clip.Name(t.Name.Local))
			}
			return out, nil
		}
	}
}

func decodeParam(d *xml.Decoder) (value.Value, error) {
	for {
		tok, err := nextToken(d)
		if err != nil {
			return nil, fmt.Errorf("xmlrpc: decode param: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local != "value" {
				return nil, fmt.Errorf("xmlrpc: param: unexpected <%s>", clip.Name(t.Name.Local))
			}
			v, err := DecodeValue(d, t)
			if err != nil {
				return nil, err
			}
			if err := expectEnd(d, "param"); err != nil {
				return nil, err
			}
			return v, nil
		case xml.EndElement:
			if t.Name.Local == "param" {
				// An empty <param/> decodes as value.Nil.
				return value.Nil{}, nil
			}
		}
	}
}

// encodeFault writes a <fault> with a struct containing faultCode and
// faultString, as the XML-RPC specification asks.
func encodeFault(e *xml.Encoder, f *hmrpc.Fault) error {
	faultStart := xml.StartElement{Name: xml.Name{Local: "fault"}}
	if err := e.EncodeToken(faultStart); err != nil {
		return err
	}
	payload := value.Struct{Members: []value.Member{
		{Name: "faultCode", Value: value.Int(int32(f.Code))}, //nolint:gosec // fault codes are int32 on the wire
		{Name: "faultString", Value: value.String(f.Message)},
	}}
	if err := encodeValue(e, payload); err != nil {
		return err
	}
	return e.EncodeToken(faultStart.End())
}

func decodeFault(d *xml.Decoder, start xml.StartElement) (*hmrpc.Fault, error) {
	for {
		tok, err := nextToken(d)
		if err != nil {
			return nil, fmt.Errorf("xmlrpc: decode fault: %w", err)
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if t.Name.Local != "value" {
				return nil, fmt.Errorf("xmlrpc: fault: unexpected <%s>", clip.Name(t.Name.Local))
			}
			v, err := DecodeValue(d, t)
			if err != nil {
				return nil, err
			}
			code, err := value.Field[value.Int](v, "faultCode")
			if err != nil {
				return nil, fmt.Errorf("xmlrpc: fault: %w", err)
			}
			msg, err := value.Field[value.String](v, "faultString")
			if err != nil {
				return nil, fmt.Errorf("xmlrpc: fault: %w", err)
			}
			if err := expectEnd(d, "fault"); err != nil {
				return nil, err
			}
			return &hmrpc.Fault{Code: hmrpc.FaultCode(code), Message: string(msg)}, nil
		case xml.EndElement:
			if t.Name.Local == start.Name.Local {
				return nil, errors.New("xmlrpc: <fault> missing <value>")
			}
		}
	}
}

// MarshalBytes is a convenience wrapper around EncodeCall returning the
// serialised request as a byte slice.
func MarshalBytes(mc *MethodCall) ([]byte, error) {
	var buf bytes.Buffer
	if err := EncodeCall(&buf, mc); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
