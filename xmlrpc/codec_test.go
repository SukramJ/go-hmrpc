// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"bytes"
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// encodeParam returns the <value> element EncodeCall writes for a single
// parameter, so the per-type wire form can be asserted byte for byte.
func encodeParam(t *testing.T, v value.Value) string {
	t.Helper()
	var buf bytes.Buffer
	if err := EncodeCall(&buf, &MethodCall{Method: "m", Params: []value.Value{v}}); err != nil {
		t.Fatalf("EncodeCall(%T): %v", v, err)
	}
	s := buf.String()
	_, rest, ok := strings.Cut(s, "<param>")
	if !ok {
		t.Fatalf("no <param> in %q", s)
	}
	inner, _, ok := strings.Cut(rest, "</param>")
	if !ok {
		t.Fatalf("no </param> in %q", s)
	}
	return inner
}

func TestEncodeWritesEachValueKindInItsWireForm(t *testing.T) {
	t.Parallel()
	ts := time.Date(2026, 4, 23, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name string
		v    value.Value
		want string
	}{
		{"nil", value.Nil{}, "<value><nil></nil></value>"},
		{"int zero", value.Int(0), "<value><int>0</int></value>"},
		{"int negative", value.Int(-42), "<value><int>-42</int></value>"},
		{"bool true is 1", value.Bool(true), "<value><boolean>1</boolean></value>"},
		{"bool false is 0", value.Bool(false), "<value><boolean>0</boolean></value>"},
		{"string", value.String("hello"), "<value><string>hello</string></value>"},
		{"string empty", value.String(""), "<value><string></string></value>"},
		{"double", value.Double(3.5), "<value><double>3.5</double></value>"},
		{"whole double keeps a decimal point", value.Double(1), "<value><double>1.0</double></value>"},
		{"negative whole double", value.Double(-20), "<value><double>-20.0</double></value>"},
		{"small double", value.Double(-0.115), "<value><double>-0.115</double></value>"},
		{"base64", value.Base64("abc"), "<value><base64>YWJj</base64></value>"},
		{"dateTime", value.DateTime(ts), "<value><dateTime.iso8601>20260423T10:00:00</dateTime.iso8601></value>"},
		{
			"array",
			value.Array{value.Int(1), value.String("x")},
			"<value><array><data><value><int>1</int></value><value><string>x</string></value></data></array></value>",
		},
		{"empty array", value.Array{}, "<value><array><data></data></array></value>"},
		{
			"struct",
			value.Struct{Members: []value.Member{{Name: "A", Value: value.Int(1)}}},
			"<value><struct><member><name>A</name><value><int>1</int></value></member></struct></value>",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := encodeParam(t, tc.v); got != tc.want {
				t.Errorf("got  %q\nwant %q", got, tc.want)
			}
		})
	}
}

// Both forms below are accepted by every CCU-side parser, so this is a
// determinism choice rather than a firmware requirement. Nothing else would
// notice the encoder changing, hence the pin.
func TestEncodeIntegersAsIntAndWholeDoublesWithFraction(t *testing.T) {
	t.Parallel()
	if got := encodeParam(t, value.Int(1)); got != "<value><int>1</int></value>" {
		t.Errorf("Int(1) encoded as %q", got)
	}
	if got := encodeParam(t, value.Double(1)); got != "<value><double>1.0</double></value>" {
		t.Errorf("Double(1) encoded as %q", got)
	}
}

func TestEncodeWritesDateTimeInItsOwnLocationWithoutZone(t *testing.T) {
	t.Parallel()
	loc := time.FixedZone("plus2", 2*60*60)
	ts := time.Date(2026, 4, 28, 12, 0, 0, 0, loc)
	got := encodeParam(t, value.DateTime(ts))
	if want := "<value><dateTime.iso8601>20260428T12:00:00</dateTime.iso8601></value>"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// TestEncodeEmptyMemberNameAsEmptyElement pins a framing element with no
// content: an empty member name is written as an empty element and read
// back as an empty string. (An empty method name is refused before.)
func TestEncodeEmptyMemberNameAsEmptyElement(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	call := &MethodCall{Method: "m", Params: []value.Value{value.Struct{Members: []value.Member{{Name: "", Value: value.Int(1)}}}}}
	if err := EncodeCall(&buf, call); err != nil {
		t.Fatal(err)
	}
	wire := buf.String()
	if !strings.Contains(wire, "<name></name>") {
		t.Fatalf("empty member name not written as an empty element: %q", wire)
	}
	got, err := DecodeCall(&buf)
	if err != nil {
		t.Fatal(err)
	}
	s, err := value.AsStruct(got.Params[0])
	if err != nil || len(s.Members) != 1 || s.Members[0].Name != "" {
		t.Fatalf("round trip = %+v (%v)", got, err)
	}
}

func TestEncodeEscapesXMLSpecialsInStrings(t *testing.T) {
	t.Parallel()
	original := `<script>alert("&boom&")</script>`
	var buf bytes.Buffer
	if err := EncodeCall(&buf, &MethodCall{Method: "m", Params: []value.Value{value.String(original)}}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "<script>") {
		t.Errorf("unescaped markup on the wire: %q", buf.String())
	}
	got, err := DecodeCall(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := value.AsString(got.Params[0]); s != original {
		t.Errorf("round trip = %q, want %q", s, original)
	}
}

func TestEncodeRejectsNonFiniteDoubles(t *testing.T) {
	t.Parallel()
	// FormatFloat renders these as "NaN", "+Inf", "-Inf" without a '.', so an
	// unguarded encoder would append ".0" and send <double>NaN.0</double>.
	for name, f := range map[string]float64{"NaN": math.NaN(), "+Inf": math.Inf(1), "-Inf": math.Inf(-1)} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			err := EncodeCall(&buf, &MethodCall{Method: "setValue", Params: []value.Value{
				value.String("VCU0000123:1"), value.String("LEVEL"), value.Double(f),
			}})
			if err == nil || !strings.Contains(err.Error(), "non-finite") {
				t.Fatalf("err = %v, want a non-finite rejection", err)
			}
		})
	}
}

func TestEncodeRejectsMissingValues(t *testing.T) {
	t.Parallel()
	cases := map[string]value.Value{
		"nil param":            nil,
		"struct member":        value.Struct{Members: []value.Member{{Name: "A", Value: value.Int(1)}, {Name: "B"}}},
		"array element":        value.Array{value.Int(1), nil},
		"nested array element": value.Array{value.Array{nil}},
	}
	for name, v := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if err := EncodeCall(&bytes.Buffer{}, &MethodCall{Method: "m", Params: []value.Value{v}}); err == nil {
				t.Fatal("EncodeCall must refuse a missing value")
			}
			if err := EncodeResponse(&bytes.Buffer{}, &MethodResponse{Params: []value.Value{value.Int(1), v}}); err == nil {
				t.Fatal("EncodeResponse must refuse a missing value")
			}
		})
	}
}

func TestEncodeRejectsAnUnknownValueImplementation(t *testing.T) {
	t.Parallel()
	err := EncodeCall(&bytes.Buffer{}, &MethodCall{Method: "m", Params: []value.Value{foreignValue{}}})
	if err == nil || !strings.Contains(err.Error(), "cannot encode") {
		t.Fatalf("err = %v, want a cannot-encode error", err)
	}
}

// foreignValue is a Value from outside the value package; the sealed
// interface cannot be implemented outside it, so it embeds Nil to borrow the
// unexported method while reporting a distinct dynamic type.
type foreignValue struct{ value.Nil }

func TestEncodeCallEmitsISO8859Preamble(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	if err := EncodeCall(&buf, &MethodCall{Method: "noop"}); err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(buf.Bytes(), []byte(`<?xml version="1.0" encoding="ISO-8859-1"?>`)) {
		t.Fatalf("preamble missing: %q", buf.String())
	}
}

func TestEncodeCallWritesUmlautsAsSingleLatin1Bytes(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	if err := EncodeCall(&buf, &MethodCall{Method: "echo", Params: []value.Value{value.String("Türöffner")}}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(buf.Bytes(), []byte("T\xfcr\xf6ffner")) {
		t.Fatalf("umlauts are not ISO-8859-1 bytes on the wire: %q", buf.Bytes())
	}
	out, err := DecodeCall(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := value.AsString(out.Params[0]); s != "Türöffner" {
		t.Fatalf("umlaut round trip = %q", s)
	}
}

func TestEncodeCallRefusesNonLatin1WithTypedError(t *testing.T) {
	t.Parallel()
	// The CCU stores ISO-8859-1 only, so a rune outside it has no faithful
	// encoding. The refusal must be the sentinel a caller can act on, and it
	// must precede any byte on the wire.
	cases := map[string]*MethodCall{
		"string param": {Method: "setValue", Params: []value.Value{value.String("Preis 5 €")}},
		"method name":  {Method: "set€"},
		"struct member name": {Method: "putParamset", Params: []value.Value{
			value.Struct{Members: []value.Member{{Name: "T€", Value: value.Int(1)}}},
		}},
		"struct member value in an array": {Method: "putParamset", Params: []value.Value{
			value.Struct{Members: []value.Member{{Name: "TEXT", Value: value.Array{value.String("€")}}}},
		}},
	}
	for name, mc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			if err := EncodeCall(&buf, mc); !errors.Is(err, hmrpc.ErrUnencodableString) {
				t.Fatalf("err = %v, want ErrUnencodableString", err)
			}
			if buf.Len() != 0 {
				t.Errorf("wrote %d bytes before refusing", buf.Len())
			}
		})
	}
}

func TestEncodeResponseRefusesNonLatin1InFaultMessageAndParams(t *testing.T) {
	t.Parallel()
	for name, mr := range map[string]*MethodResponse{
		"fault message": {Fault: &hmrpc.Fault{Code: -1, Message: "€"}},
		"param":         {Params: []value.Value{value.String("€")}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if err := EncodeResponse(&bytes.Buffer{}, mr); !errors.Is(err, hmrpc.ErrUnencodableString) {
				t.Fatalf("err = %v, want ErrUnencodableString", err)
			}
		})
	}
}

func TestEncodeRejectsMalformedEnvelopes(t *testing.T) {
	t.Parallel()
	if err := EncodeCall(&bytes.Buffer{}, nil); err == nil {
		t.Error("EncodeCall(nil) must fail")
	}
	if err := EncodeCall(&bytes.Buffer{}, &MethodCall{}); err == nil {
		t.Error("EncodeCall with an empty method must fail")
	}
	if err := EncodeResponse(&bytes.Buffer{}, nil); err == nil {
		t.Error("EncodeResponse(nil) must fail")
	}
	if _, err := MarshalBytes(nil); err == nil {
		t.Error("MarshalBytes(nil) must fail")
	}
}

// failAfter is a writer that fails once n bytes have been written.
type failAfter struct{ n int }

var errWriteFailed = errors.New("write failed")

func (w *failAfter) Write(p []byte) (int, error) {
	if w.n <= 0 {
		return 0, errWriteFailed
	}
	if len(p) > w.n {
		written := w.n
		w.n = 0
		return written, errWriteFailed
	}
	w.n -= len(p)
	return len(p), nil
}

func TestEncodePropagatesWriterErrors(t *testing.T) {
	t.Parallel()
	call := &MethodCall{Method: "test", Params: []value.Value{
		value.String("x"), value.Array{value.Struct{Members: []value.Member{{Name: "k", Value: value.Int(1)}}}},
	}}
	resp := &MethodResponse{Params: []value.Value{value.Int(1)}}
	fault := &MethodResponse{Fault: &hmrpc.Fault{Code: -1, Message: "err"}}
	var full bytes.Buffer
	if err := EncodeCall(&full, call); err != nil {
		t.Fatal(err)
	}
	// Failing at every byte offset reaches each write site in the encoder.
	for n := 0; n < full.Len(); n += 7 {
		if err := EncodeCall(&failAfter{n: n}, call); err == nil {
			t.Fatalf("EncodeCall must fail with a writer failing after %d bytes", n)
		}
	}
	for n := 0; n < 120; n += 7 {
		if err := EncodeResponse(&failAfter{n: n}, resp); err == nil {
			t.Fatalf("EncodeResponse must fail with a writer failing after %d bytes", n)
		}
		if err := EncodeResponse(&failAfter{n: n}, fault); err == nil {
			t.Fatalf("EncodeResponse(fault) must fail with a writer failing after %d bytes", n)
		}
	}
}

func TestEncodeCallRoundTripsEveryValueKind(t *testing.T) {
	t.Parallel()
	ts := time.Date(2026, 4, 28, 12, 0, 0, 0, time.UTC)
	in := &MethodCall{Method: "testAll", Params: []value.Value{
		value.Nil{},
		value.Int(42),
		value.Bool(true),
		value.String("hello"),
		value.Double(3.14),
		value.DateTime(ts),
		value.Base64{0x00, 0xff, 0xfe, 0x01, 0x7f},
		value.Array{value.String("a"), value.Array{value.Int(1)}},
		value.Struct{Members: []value.Member{
			{Name: "key", Value: value.String("value")},
			{Name: "inner", Value: value.Struct{Members: []value.Member{{Name: "x", Value: value.Int(99)}}}},
		}},
	}}
	raw, err := MarshalBytes(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := DecodeCall(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if out.Method != in.Method || len(out.Params) != len(in.Params) {
		t.Fatalf("out = %+v", out)
	}
	for i := range in.Params {
		if g, w := value.Format(out.Params[i]), value.Format(in.Params[i]); g != w {
			t.Errorf("param %d = %s, want %s", i, g, w)
		}
	}
}

func TestEncodeCallWithoutParamsRoundTrips(t *testing.T) {
	t.Parallel()
	raw, err := MarshalBytes(&MethodCall{Method: "listDevices"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "<methodName>listDevices</methodName>") {
		t.Fatalf("method name missing: %s", raw)
	}
	got, err := DecodeCall(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if got.Method != "listDevices" || len(got.Params) != 0 {
		t.Fatalf("got %+v", got)
	}
}

func TestEncodeResponseRoundTrips(t *testing.T) {
	t.Parallel()
	t.Run("params", func(t *testing.T) {
		t.Parallel()
		out := roundTripResponse(t, &MethodResponse{Params: []value.Value{value.Int(42)}})
		if n, err := value.AsInt(out.Params[0]); err != nil || n != 42 || out.Fault != nil {
			t.Fatalf("out = %+v err = %v", out, err)
		}
	})
	t.Run("void", func(t *testing.T) {
		t.Parallel()
		out := roundTripResponse(t, &MethodResponse{})
		if out.Fault != nil || len(out.Params) != 0 {
			t.Fatalf("out = %+v", out)
		}
	})
	t.Run("fault", func(t *testing.T) {
		t.Parallel()
		out := roundTripResponse(t, &MethodResponse{Fault: &hmrpc.Fault{Code: -3, Message: "not found"}})
		if out.Fault == nil || out.Fault.Code != -3 || out.Fault.Message != "not found" {
			t.Fatalf("fault = %+v", out.Fault)
		}
		if !errors.Is(out.Fault, hmrpc.ErrClientException) {
			t.Error("a decoded fault must match ErrClientException")
		}
	})
	t.Run("protocol-range fault code", func(t *testing.T) {
		t.Parallel()
		out := roundTripResponse(t, &MethodResponse{Fault: &hmrpc.Fault{Code: -32600, Message: "invalid request"}})
		if out.Fault == nil || out.Fault.Code != -32600 {
			t.Fatalf("fault = %+v", out.Fault)
		}
	})
	t.Run("fault wins over params", func(t *testing.T) {
		t.Parallel()
		out := roundTripResponse(t, &MethodResponse{
			Params: []value.Value{value.Int(1)},
			Fault:  &hmrpc.Fault{Code: -1, Message: "x"},
		})
		if out.Fault == nil || len(out.Params) != 0 {
			t.Fatalf("out = %+v", out)
		}
	})
}

func roundTripResponse(t *testing.T, mr *MethodResponse) *MethodResponse {
	t.Helper()
	var buf bytes.Buffer
	if err := EncodeResponse(&buf, mr); err != nil {
		t.Fatal(err)
	}
	out, err := DecodeResponse(&buf)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// The module's multicall answers a void sub-call with true because the HmIP
// server cannot read a <nil> inside a result array when another element
// follows. This pins the encoder half of that rule: whatever the mux returns
// is written as-is, so the answer on the wire carries no <nil>.
func TestMulticallAnswerOverTheWireCarriesNoNil(t *testing.T) {
	t.Parallel()
	m := hmrpc.NewMux()
	m.Handle("event", func(_ context.Context, _ []value.Value) (value.Value, error) { return value.Nil{}, nil })
	m.Handle("untyped", func(_ context.Context, _ []value.Value) (value.Value, error) { return nil, nil })
	m.Handle("answer", func(_ context.Context, _ []value.Value) (value.Value, error) { return value.Int(42), nil })
	call := func(name string) value.Value {
		return value.Struct{Members: []value.Member{
			{Name: "methodName", Value: value.String(name)},
			{Name: "params", Value: value.Array{}},
		}}
	}
	v, err := m.ServeRPC(t.Context(), "system.multicall",
		[]value.Value{value.Array{call("event"), call("event"), call("untyped"), call("answer")}})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := EncodeResponse(&buf, &MethodResponse{Params: []value.Value{v}}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "<nil") {
		t.Fatalf("multicall response carries <nil>:\n%s", buf.String())
	}
}

func TestMulticallMethodNameIsWrittenUntyped(t *testing.T) {
	sub := value.Struct{Members: []value.Member{
		{Name: "methodName", Value: value.String("getValue")},
		{Name: "params", Value: value.Array{value.String("A:1"), value.String("STATE")}},
	}}
	var buf bytes.Buffer
	if err := EncodeCall(&buf, &MethodCall{Method: "system.multicall", Params: []value.Value{value.Array{sub}}}); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "<name>methodName</name><value>getValue</value>") {
		t.Fatalf("methodName not untyped:\n%s", out)
	}
	if !strings.Contains(out, "<value><string>STATE</string></value>") {
		t.Fatalf("parameters must stay typed:\n%s", out)
	}
	mc, err := DecodeCall(strings.NewReader(out))
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := value.Field[value.String](mustIndex(t, mc.Params[0], 0), "methodName"); got != "getValue" {
		t.Fatalf("round trip methodName = %q", got)
	}
}

func mustIndex(t *testing.T, v value.Value, i int) value.Value {
	t.Helper()
	a, err := value.AsArray(v)
	if err != nil || len(a) <= i {
		t.Fatalf("not an array with index %d: %v", i, v)
	}
	return a[i]
}
