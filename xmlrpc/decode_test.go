// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"encoding/xml"
	"errors"
	"strings"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// decodeFragment decodes the first <value> element of an XML fragment.
func decodeFragment(t *testing.T, fragment string) (value.Value, error) {
	t.Helper()
	d := xml.NewDecoder(strings.NewReader(fragment))
	tok, err := d.Token()
	if err != nil {
		t.Fatalf("read token: %v", err)
	}
	start, ok := tok.(xml.StartElement)
	if !ok || start.Name.Local != "value" {
		t.Fatalf("expected <value>, got %T", tok)
	}
	return DecodeValue(d, start)
}

func nestedArrays(n int) string {
	var open, closing strings.Builder
	for range n {
		open.WriteString("<value><array><data>")
		closing.WriteString("</data></array></value>")
	}
	return open.String() + "<value><i4>1</i4></value>" + closing.String()
}

func TestDecodeValueReadsEachWireForm(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		xml  string
		want string // value.Format of the decoded value
	}{
		{"i4", `<value><i4>7</i4></value>`, "7"},
		{"int", `<value><int>-7</int></value>`, "-7"},
		{"int with whitespace", "<value><int> 5 \n</int></value>", "5"},
		{"boolean 1", `<value><boolean>1</boolean></value>`, "true"},
		{"boolean 0", `<value><boolean>0</boolean></value>`, "false"},
		{"boolean true word", `<value><boolean>true</boolean></value>`, "true"},
		{"boolean false word", `<value><boolean>false</boolean></value>`, "false"},
		{"string", `<value><string>abc</string></value>`, `"abc"`},
		{"implicit string", `<value>implicit</value>`, `"implicit"`},
		{"empty value is an empty string", `<value></value>`, `""`},
		{"double", `<value><double>-0.115</double></value>`, "-0.115"},
		{"double without fraction", `<value><double>1</double></value>`, "1"},
		{"nil self-closing", `<value><nil/></value>`, "nil"},
		{"nil with end tag", `<value><nil></nil></value>`, "nil"},
		{"comment between tokens is ignored", `<value><!-- c --><int>3</int></value>`, "3"},
		{"empty array", `<value><array><data/></array></value>`, "[]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := decodeFragment(t, tc.xml)
			if err != nil {
				t.Fatal(err)
			}
			if f := value.Format(got); f != tc.want {
				t.Errorf("Format = %s, want %s", f, tc.want)
			}
		})
	}
}

func TestDecodeValueKeepsTypesAndMemberOrder(t *testing.T) {
	t.Parallel()
	got, err := decodeFragment(t, `<value><struct>
  <member><name>b</name><value><i4>1</i4></value></member>
  <member><name>a</name><value><array><data><value><string>x</string></value><value><boolean>1</boolean></value></data></array></value></member>
</struct></value>`)
	if err != nil {
		t.Fatal(err)
	}
	s, err := value.AsStruct(got)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Members) != 2 || s.Members[0].Name != "b" || s.Members[1].Name != "a" {
		t.Fatalf("members = %+v, want source order b, a", s.Members)
	}
	arr, _ := value.AsArray(s.Members[1].Value)
	if len(arr) != 2 || arr[0].Kind() != value.KindString || arr[1].Kind() != value.KindBool {
		t.Fatalf("array = %v", arr)
	}
}

func TestDecodeValueArrayWithoutDataIsNil(t *testing.T) {
	t.Parallel()
	got, err := decodeFragment(t, `<value><array></array></value>`)
	if err != nil {
		t.Fatal(err)
	}
	if arr, err := value.AsArray(got); err != nil || arr != nil {
		t.Fatalf("arr = %v err = %v, want nil array", arr, err)
	}
}

func TestDecodeValueDateTime(t *testing.T) {
	t.Parallel()
	want := time.Date(2026, 4, 28, 12, 0, 0, 0, time.UTC)
	for name, text := range map[string]string{
		"compact": "20260428T12:00:00",
		"rfc3339": "2026-04-28T12:00:00Z",
		"padded":  " 20260428T12:00:00 ",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			got, err := decodeFragment(t, `<value><dateTime.iso8601>`+text+`</dateTime.iso8601></value>`)
			if err != nil {
				t.Fatal(err)
			}
			dt, ok := got.(value.DateTime)
			if !ok || !dt.Time().Equal(want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}

func TestDecodeValueBase64KeepsBinaryBytes(t *testing.T) {
	t.Parallel()
	got, err := decodeFragment(t, `<value><base64>AP/+AX8=</base64></value>`)
	if err != nil {
		t.Fatal(err)
	}
	b, err := value.AsBytes(got)
	if err != nil || string(b) != "\x00\xff\xfe\x01\x7f" {
		t.Fatalf("bytes = %v err = %v", b, err)
	}
}

func TestDecodeValueRejectsMalformedScalars(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"unknown kind":          `<value><foo>x</foo></value>`,
		"int not numeric":       `<value><i4>not-a-number</i4></value>`,
		"int beyond 32 bits":    `<value><i4>2147483648</i4></value>`,
		"double not numeric":    `<value><double>abc</double></value>`,
		"double nan":            `<value><double>nan</double></value>`,
		"double NaN":            `<value><double>NaN</double></value>`,
		"double inf":            `<value><double>inf</double></value>`,
		"double +Inf":           `<value><double>+Inf</double></value>`,
		"double -Inf":           `<value><double>-Inf</double></value>`,
		"double infinity":       `<value><double>infinity</double></value>`,
		"base64 invalid":        `<value><base64>!!!notbase64!!!</base64></value>`,
		"boolean invalid":       `<value><boolean>maybe</boolean></value>`,
		"boolean 2":             `<value><boolean>2</boolean></value>`,
		"dateTime invalid":      `<value><dateTime.iso8601>not-a-date</dateTime.iso8601></value>`,
		"nil with child":        `<value><nil><x/></nil></value>`,
		"string with child":     `<value><string><child/></string></value>`,
		"int with child":        `<value><int><child/></int></value>`,
		"truncated":             `<value><int>`,
		"value closed by other": `<value></other>`,
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := decodeFragment(t, raw); err == nil {
				t.Fatalf("%s must be rejected", raw)
			}
		})
	}
}

// A non-finite double has no JSON form: it would pass the wire boundary and
// then break every JSON encoding of the batch that carries it next to healthy
// values, so the decoder refuses it where it enters.
func TestDecodeValueNonFiniteDoubleNamesTheProblem(t *testing.T) {
	t.Parallel()
	_, err := decodeFragment(t, `<value><double>NaN</double></value>`)
	if err == nil || !strings.Contains(err.Error(), "non-finite") {
		t.Fatalf("err = %v, want a non-finite error", err)
	}
}

func TestDecodeValueRejectsMalformedContainers(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"struct closed by wrong tag":    `<value><struct><member><name>A</name><value><i4>1</i4></value></member></wrongstruct></value>`,
		"struct with non-member child":  `<value><struct><foo/></struct></value>`,
		"member with unknown child":     `<value><struct><member><foo/></member></struct></value>`,
		"member without name":           `<value><struct><member><value><i4>1</i4></value></member></struct></value>`,
		"member without value":          `<value><struct><member><name>x</name></member></struct></value>`,
		"member closed by wrong tag":    `<value><struct><member><name>x</name></wrong></struct></value>`,
		"array with non-data child":     `<value><array><foo/></array></value>`,
		"array data with non-value":     `<value><array><data><notvalue/></data></array></value>`,
		"array closed by wrong tag":     `<value><array><data><value>1</value></data></wrongtag></value>`,
		"array closed by wrong data":    `<value><array></wrong></value>`,
		"stray element after data":      `<value><array><data/><stray/></array></value>`,
		"typed value followed by stray": `<value><int>1</int><stray/></value>`,
		"typed value wrong close":       `<value><int>1</int></wrong>`,
		"truncated struct":              `<value><struct>`,
		"truncated array":               `<value><array><data>`,
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			if _, err := decodeFragment(t, raw); err == nil {
				t.Fatalf("%s must be rejected", raw)
			}
		})
	}
}

func TestDecodeValueRejectsAWrongStartElement(t *testing.T) {
	t.Parallel()
	d := xml.NewDecoder(strings.NewReader(`<param/>`))
	tok, err := d.Token()
	if err != nil {
		t.Fatal(err)
	}
	start, ok := tok.(xml.StartElement)
	if !ok {
		t.Fatalf("token = %T", tok)
	}
	if _, err := DecodeValue(d, start); err == nil {
		t.Fatal("DecodeValue must refuse a non-<value> start element")
	}
}

func TestDecodeValueBoundsNestingDepth(t *testing.T) {
	t.Parallel()
	// Unbounded recursion on a crafted payload ends in a stack overflow the
	// process cannot recover from.
	if _, err := decodeFragment(t, nestedArrays(MaxDecodeDepth+50)); err == nil {
		t.Fatal("deeply nested array must be rejected")
	}
	if _, err := decodeFragment(t, nestedArrays(4)); err != nil {
		t.Fatalf("realistic nesting must decode: %v", err)
	}
	// A struct nests through members, which count toward the same bound.
	deep := strings.Repeat("<value><struct><member><name>a</name>", MaxDecodeDepth+10) +
		"<value><i4>1</i4></value>" + strings.Repeat("</member></struct></value>", MaxDecodeDepth+10)
	if _, err := decodeFragment(t, deep); err == nil {
		t.Fatal("deeply nested struct must be rejected")
	}
}

func TestDecodeCallReadsMethodAndParams(t *testing.T) {
	t.Parallel()
	raw := `<?xml version="1.0"?><methodCall><methodName>setValue</methodName><params>
<param><value><string>ABC:1</string></value></param>
<param><value><double>0.25</double></value></param></params></methodCall>`
	call, err := DecodeCall(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if call.Method != "setValue" || len(call.Params) != 2 {
		t.Fatalf("call = %+v", call)
	}
	if call.Params[1].Kind() != value.KindDouble {
		t.Errorf("param 1 = %v", call.Params[1])
	}
}

func TestDecodeCallToleratesPrologAndLeadingTrivia(t *testing.T) {
	t.Parallel()
	raw := "\n  <!-- c --><?xml version=\"1.0\"?>\n<methodCall><methodName>x</methodName></methodCall>"
	if call, err := DecodeCall(strings.NewReader(raw)); err != nil || call.Method != "x" {
		t.Fatalf("call = %+v err = %v", call, err)
	}
}

// A CCU answers a void call with a bare <param/>; the decoder keeps the slot
// as nil instead of failing the whole reply.
func TestDecodeReadsAnEmptyParamAsNil(t *testing.T) {
	t.Parallel()
	call, err := DecodeCall(strings.NewReader(
		`<methodCall><methodName>x</methodName><params><param/></params></methodCall>`,
	))
	if err != nil || len(call.Params) != 1 {
		t.Fatalf("call = %+v err = %v", call, err)
	}
	if _, ok := call.Params[0].(value.Nil); !ok {
		t.Fatalf("param = %T, want value.Nil", call.Params[0])
	}
	resp, err := DecodeResponse(strings.NewReader(
		`<?xml version="1.0"?><methodResponse><params><param/></params></methodResponse>`,
	))
	if err != nil || len(resp.Params) != 1 || resp.Params[0].Kind() != value.KindNil {
		t.Fatalf("resp = %+v err = %v", resp, err)
	}
}

func TestDecodeResponseWithEmptyParamsIsVoid(t *testing.T) {
	t.Parallel()
	out, err := DecodeResponse(strings.NewReader(`<?xml version="1.0"?><methodResponse><params/></methodResponse>`))
	if err != nil || out.Fault != nil || len(out.Params) != 0 {
		t.Fatalf("out = %+v err = %v", out, err)
	}
}

func TestDecodeResponseDecodesAFault(t *testing.T) {
	t.Parallel()
	raw := `<?xml version="1.0"?><methodResponse><fault><value><struct>
<member><name>faultCode</name><value><i4>-8</i4></value></member>
<member><name>faultString</name><value><string>INSUFFICIENT_DUTYCYCLE</string></value></member>
</struct></value></fault></methodResponse>`
	out, err := DecodeResponse(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if out.Fault == nil || out.Fault.Code != hmrpc.FaultDutyCycle || out.Fault.Message != "INSUFFICIENT_DUTYCYCLE" {
		t.Fatalf("fault = %+v", out.Fault)
	}
}

func TestDecodeFailuresWrapErrMalformed(t *testing.T) {
	t.Parallel()
	calls := map[string]string{
		"empty body":              ``,
		"not xml":                 `not xml at all`,
		"wrong root":              `<?xml version="1.0"?><methodResponse/>`,
		"closing tag first":       `<?xml version="1.0"?></methodCall>`,
		"missing method name":     `<?xml version="1.0"?><methodCall><params/></methodCall>`,
		"unknown child":           `<?xml version="1.0"?><methodCall><unknown/></methodCall>`,
		"stray end tag":           `<?xml version="1.0"?><methodCall><methodName>noop</methodName></extra></methodCall>`,
		"unknown params child":    `<methodCall><methodName>x</methodName><params><foo/></params></methodCall>`,
		"params wrong end":        `<methodCall><methodName>x</methodName><params></wrong></methodCall>`,
		"param with unknown":      `<methodCall><methodName>x</methodName><params><param><foo/></param></params></methodCall>`,
		"param with stray":        `<methodCall><methodName>x</methodName><params><param><value><i4>1</i4></value><stray/></param></params></methodCall>`,
		"bad value in param":      `<methodCall><methodName>x</methodName><params><param><value><int>z</int></value></param></params></methodCall>`,
		"truncated":               `<methodCall><methodName>x`,
		"method name with child":  `<methodCall><methodName><a/></methodName></methodCall>`,
		"methodCall unclosed end": `<methodCall><methodName>x</methodName>`,
	}
	for name, raw := range calls {
		t.Run("call/"+name, func(t *testing.T) {
			t.Parallel()
			_, err := DecodeCall(strings.NewReader(raw))
			if !errors.Is(err, hmrpc.ErrMalformed) || !errors.Is(err, hmrpc.ErrClientException) {
				t.Fatalf("err = %v, want ErrMalformed (and so ErrClientException)", err)
			}
		})
	}
	responses := map[string]string{
		"empty body":               ``,
		"wrong root":               `<?xml version="1.0"?><methodCall/>`,
		"unknown child":            `<?xml version="1.0"?><methodResponse><unknown/></methodResponse>`,
		"params wrong end":         `<?xml version="1.0"?><methodResponse><params></wrongtag></methodResponse>`,
		"stray after value":        `<?xml version="1.0"?><methodResponse><params><param><value><i4>1</i4></value><stray/></param></params></methodResponse>`,
		"empty fault":              `<?xml version="1.0"?><methodResponse><fault></fault></methodResponse>`,
		"fault with unknown child": `<?xml version="1.0"?><methodResponse><fault><badchild/></fault></methodResponse>`,
		"fault code not an int": `<?xml version="1.0"?><methodResponse><fault><value><struct>
<member><name>faultCode</name><value><string>bad</string></value></member>
<member><name>faultString</name><value><string>msg</string></value></member>
</struct></value></fault></methodResponse>`,
		"fault without string": `<?xml version="1.0"?><methodResponse><fault><value><struct>
<member><name>faultCode</name><value><i4>-1</i4></value></member>
</struct></value></fault></methodResponse>`,
		"fault without code": `<?xml version="1.0"?><methodResponse><fault><value><struct>
<member><name>faultString</name><value><string>msg</string></value></member>
</struct></value></fault></methodResponse>`,
		"fault string not a string": `<?xml version="1.0"?><methodResponse><fault><value><struct>
<member><name>faultCode</name><value><i4>-1</i4></value></member>
<member><name>faultString</name><value><i4>7</i4></value></member>
</struct></value></fault></methodResponse>`,
		"fault value not a struct": `<?xml version="1.0"?><methodResponse><fault><value><i4>1</i4></value></fault></methodResponse>`,
		"fault with trailing stray": `<?xml version="1.0"?><methodResponse><fault><value><struct>
<member><name>faultCode</name><value><i4>-1</i4></value></member>
<member><name>faultString</name><value><string>m</string></value></member>
</struct></value><stray/></fault></methodResponse>`,
		"truncated": `<methodResponse>`,
	}
	for name, raw := range responses {
		t.Run("response/"+name, func(t *testing.T) {
			t.Parallel()
			_, err := DecodeResponse(strings.NewReader(raw))
			if !errors.Is(err, hmrpc.ErrMalformed) {
				t.Fatalf("err = %v, want ErrMalformed", err)
			}
		})
	}
}

func TestDecodeReadsISO88591AndUTF8Bodies(t *testing.T) {
	t.Parallel()
	latin1Body := "<?xml version=\"1.0\" encoding=\"ISO-8859-1\"?><methodResponse><params><param><value><string>K\xfcche</string></value></param></params></methodResponse>"
	utf8Body := `<?xml version="1.0" encoding="UTF-8"?><methodResponse><params><param><value><string>Küche</string></value></param></params></methodResponse>`
	for name, body := range map[string]string{"latin-1": latin1Body, "utf-8": utf8Body} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out, err := DecodeResponse(strings.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			if s, _ := value.AsString(out.Params[0]); s != "Küche" {
				t.Fatalf("string = %q", s)
			}
		})
	}
}

func TestDecodeRejectsAnUnknownCharset(t *testing.T) {
	t.Parallel()
	_, err := DecodeResponse(strings.NewReader(
		`<?xml version="1.0" encoding="EBCDIC-XYZ"?><methodResponse><params/></methodResponse>`,
	))
	if !errors.Is(err, hmrpc.ErrMalformed) {
		t.Fatalf("err = %v, want ErrMalformed", err)
	}
}

func TestDecodeHelpersRejectMisplacedTokens(t *testing.T) {
	t.Parallel()
	t.Run("consumeCloseOrSelfClose sees a child", func(t *testing.T) {
		t.Parallel()
		d := xml.NewDecoder(strings.NewReader(`<nil><unexpected/></nil>`))
		tok, err := d.Token()
		if err != nil {
			t.Fatal(err)
		}
		start, ok := tok.(xml.StartElement)
		if !ok {
			t.Fatalf("token = %T", tok)
		}
		if err := consumeCloseOrSelfClose(d, start); err == nil {
			t.Fatal("a child inside <nil> must be rejected")
		}
	})
	t.Run("findStart on a different root", func(t *testing.T) {
		t.Parallel()
		d := newDecoder(strings.NewReader(`<?xml version="1.0"?><methodResponse/>`))
		if _, err := findStart(d, "methodCall"); err == nil {
			t.Fatal("findStart must reject a different root element")
		}
	})
}
