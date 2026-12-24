// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"bytes"
	"encoding/xml"
	"errors"
	"strings"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// seedValue returns the <value> element EncodeCall writes for v.
func seedValue(f *testing.F, v value.Value) []byte {
	f.Helper()
	var buf bytes.Buffer
	if err := EncodeCall(&buf, &MethodCall{Method: "m", Params: []value.Value{v}}); err != nil {
		f.Fatalf("EncodeCall: %v", err)
	}
	_, rest, _ := strings.Cut(buf.String(), "<param>")
	inner, _, _ := strings.Cut(rest, "</param>")
	return []byte(inner)
}

func seedResponse(f *testing.F, mr *MethodResponse) []byte {
	f.Helper()
	var buf bytes.Buffer
	if err := EncodeResponse(&buf, mr); err != nil {
		f.Fatalf("EncodeResponse: %v", err)
	}
	return buf.Bytes()
}

// decodeValueBytes decodes the first element of data as a <value>; ok is
// false when data does not start with one or does not decode.
func decodeValueBytes(data []byte) (value.Value, bool) {
	dec := xml.NewDecoder(bytes.NewReader(data))
	tok, err := dec.Token()
	if err != nil {
		return nil, false
	}
	start, isStart := tok.(xml.StartElement)
	if !isStart {
		return nil, false
	}
	v, err := DecodeValue(dec, start)
	return v, err == nil
}

// FuzzDecodeValue feeds the value parser arbitrary bytes. Errors are fine;
// a panic is not, and neither is a decoded value the stringifier chokes on.
func FuzzDecodeValue(f *testing.F) {
	ts := time.Date(2024, 1, 2, 15, 4, 5, 0, time.UTC)
	for _, v := range []value.Value{
		value.Nil{},
		value.Int(0), value.Int(-1_000_000), value.Bool(true), value.Bool(false),
		value.String(""), value.String("Türöffner"), value.Double(0), value.Double(-9999),
		value.Double(3.14159265358979), value.DateTime(ts), value.Base64("openccu"),
		value.Struct{Members: []value.Member{
			{Name: "ADDRESS", Value: value.String("ABC:1")},
			{Name: "LEVEL", Value: value.Double(0.75)},
		}},
		value.Array{value.Int(1), value.Int(2), value.String("x")},
	} {
		f.Add(seedValue(f, v))
	}
	for _, s := range []string{
		`<value></value>`, `<value><unknown>x</unknown></value>`, `<value><int>not-a-number</int></value>`,
		`<value><boolean>2</boolean></value>`, `<value><double>NaN</double></value>`,
		`<value><base64>!!!not base64!!!</base64></value>`, `<value><struct></struct></value>`,
		`<value><array><data></data></array></value>`, `<value>`, `<value><int>`, ``, `garbage input here`,
		`<value><nil/></value>`, `<value>implicit</value>`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		v, ok := decodeValueBytes(data)
		if !ok {
			return
		}
		_ = value.Format(v)
	})
}

// FuzzDecodeStruct aims the same property at <struct> bodies: nesting,
// duplicate keys, missing parts, long names.
func FuzzDecodeStruct(f *testing.F) {
	for _, v := range []value.Value{
		value.Struct{Members: []value.Member{{Name: "a", Value: value.Struct{Members: []value.Member{
			{Name: "b", Value: value.Struct{Members: []value.Member{{Name: "c", Value: value.Int(1)}}}},
		}}}}},
		value.Struct{},
		value.Struct{Members: []value.Member{
			{Name: "ADDRESS", Value: value.String("ABC:1")},
			{Name: "LEVEL", Value: value.Double(0.75)},
			{Name: "STATE", Value: value.Bool(false)},
			{Name: "COUNT", Value: value.Int(99)},
		}},
		value.Struct{Members: []value.Member{{Name: "tags", Value: value.Array{value.String("a"), value.String("b")}}}},
	} {
		f.Add(seedValue(f, v))
	}
	for _, s := range []string{
		`<value><struct><member><name>x</name></member></struct></value>`,
		`<value><struct><member><value><int>1</int></value></member></struct></value>`,
		`<value><struct><member><name>dup</name><value><int>1</int></value></member><member><name>dup</name><value><int>2</int></value></member></struct></value>`,
		`<value><struct>`,
		`<value><struct><member><name>` + strings.Repeat("x", 1000) + `</name><value><int>1</int></value></member></struct></value>`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		v, ok := decodeValueBytes(data)
		if !ok {
			return
		}
		if s, serr := value.AsStruct(v); serr == nil {
			_ = s.Map()
		}
		_ = value.Format(v)
	})
}

// FuzzDecodeResponse feeds the <methodResponse> envelope parser. Every
// failure must be classified as ErrMalformed.
func FuzzDecodeResponse(f *testing.F) {
	f.Add(seedResponse(f, &MethodResponse{Params: []value.Value{value.Int(42)}}))
	f.Add(seedResponse(f, &MethodResponse{Params: []value.Value{value.String("ok"), value.Bool(true), value.Double(1.5)}}))
	f.Add(seedResponse(f, &MethodResponse{}))
	f.Add(seedResponse(f, &MethodResponse{Fault: &hmrpc.Fault{Code: -3, Message: "not found"}}))
	f.Add(seedResponse(f, &MethodResponse{Fault: &hmrpc.Fault{Code: -8, Message: "duty cycle limit"}}))
	for _, s := range []string{
		`<?xml version="1.0"?><methodResponse><params/></methodResponse>`,
		`<?xml version="1.0" encoding="ISO-8859-1"?><methodResponse><params><param><value><string>hello</string></value></param></params></methodResponse>`,
		`<methodResponse>`, `<methodResponse><params><param></param></params></methodResponse>`,
		`<methodResponse><fault></fault></methodResponse>`, `<methodResponse><unknown/></methodResponse>`,
		`<methodResponse></methodResponse>`, `not xml at all`, ``,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if _, err := DecodeResponse(bytes.NewReader(data)); err != nil && !isMalformed(err) {
			t.Fatalf("DecodeResponse(%q) = %v, want ErrMalformed", data, err)
		}
	})
}

// FuzzDecodeCall feeds the <methodCall> envelope parser; whatever it accepts
// must survive a re-encode attempt without panicking.
func FuzzDecodeCall(f *testing.F) {
	for _, mc := range []*MethodCall{
		{Method: "ping"},
		{Method: "setValue", Params: []value.Value{value.String("ABC:1"), value.String("LEVEL"), value.Double(0.25)}},
		{Method: "putParamset", Params: []value.Value{value.Struct{Members: []value.Member{{Name: "K", Value: value.Array{value.Nil{}}}}}}},
	} {
		raw, err := MarshalBytes(mc)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(raw)
	}
	for _, s := range []string{
		`<methodCall><methodName>x</methodName><params><param/></params></methodCall>`,
		`<methodCall><params/></methodCall>`, `<methodCall>`, ``, `garbage`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		call, err := DecodeCall(bytes.NewReader(data))
		if err != nil {
			if !isMalformed(err) {
				t.Fatalf("DecodeCall(%q) = %v, want ErrMalformed", data, err)
			}
			return
		}
		var buf bytes.Buffer
		_ = EncodeCall(&buf, call)
	})
}

func isMalformed(err error) bool {
	return errors.Is(err, hmrpc.ErrMalformed)
}
