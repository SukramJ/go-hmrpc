// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"sukramj.dev/go-hmrpc/value"
)

// ISO8601CompactLayout is the dateTime.iso8601 form XML-RPC uses: no
// separators in the date, no zone. A [value.DateTime] is written in its own
// location; the decoder reads it as UTC.
const ISO8601CompactLayout = "20060102T15:04:05"

var valueElement = xml.StartElement{Name: xml.Name{Local: "value"}}

// encodeValue writes v as a <value> element.
func encodeValue(e *xml.Encoder, v value.Value) error {
	switch x := v.(type) {
	case nil:
		return fmt.Errorf("xmlrpc: cannot encode a missing value")
	case value.Nil:
		return writeTagged(e, "nil", "")
	case value.Int:
		return writeTagged(e, "int", strconv.FormatInt(int64(x), 10))
	case value.Bool:
		if x {
			return writeTagged(e, "boolean", "1")
		}
		return writeTagged(e, "boolean", "0")
	case value.String:
		return writeTagged(e, "string", string(x))
	case value.Double:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("xmlrpc: non-finite double %v has no wire form", f)
		}
		s := strconv.FormatFloat(f, 'f', -1, 64)
		if !strings.ContainsRune(s, '.') {
			s += ".0"
		}
		return writeTagged(e, "double", s)
	case value.DateTime:
		return writeTagged(e, "dateTime.iso8601", time.Time(x).Format(ISO8601CompactLayout))
	case value.Base64:
		return writeTagged(e, "base64", base64.StdEncoding.EncodeToString(x))
	case value.Struct:
		return encodeStruct(e, x)
	case value.Array:
		return encodeArray(e, x)
	default:
		return fmt.Errorf("xmlrpc: cannot encode %T", v)
	}
}

func encodeStruct(e *xml.Encoder, s value.Struct) error {
	structEl := xml.StartElement{Name: xml.Name{Local: "struct"}}
	memberEl := xml.StartElement{Name: xml.Name{Local: "member"}}
	if err := encodeTokens(e, valueElement, structEl); err != nil {
		return err
	}
	for _, m := range s.Members {
		if m.Value == nil {
			return fmt.Errorf("xmlrpc: struct member %q has no value", m.Name)
		}
		if err := e.EncodeToken(memberEl); err != nil {
			return err
		}
		if err := writeBareElement(e, "name", m.Name); err != nil {
			return err
		}
		if err := encodeMember(e, m); err != nil {
			return err
		}
		if err := e.EncodeToken(memberEl.End()); err != nil {
			return err
		}
	}
	return encodeTokens(e, structEl.End(), valueElement.End())
}

// encodeMember writes a member's value. The method name of a
// system.multicall entry goes out untyped, <value>name</value>: the HmIP-RF
// and VirtualDevices processes never answer a batch whose methodName is a
// typed <string>, while the same batch with the name untyped is answered at
// once. Typed strings elsewhere, sub-call parameters included, are read
// fine. Witnessed against a live CCU; the fixtures under
// hmrpctest/golden/xmlrpc pin the answered form.
func encodeMember(e *xml.Encoder, m value.Member) error {
	if s, ok := m.Value.(value.String); ok && m.Name == "methodName" {
		return writeUntyped(e, string(s))
	}
	return encodeValue(e, m.Value)
}

// writeUntyped writes <value>content</value>, a string without a type tag.
func writeUntyped(e *xml.Encoder, content string) error {
	if err := e.EncodeToken(valueElement); err != nil {
		return err
	}
	if content != "" {
		if err := e.EncodeToken(xml.CharData(content)); err != nil {
			return err
		}
	}
	return e.EncodeToken(valueElement.End())
}

func encodeArray(e *xml.Encoder, a value.Array) error {
	arrayEl := xml.StartElement{Name: xml.Name{Local: "array"}}
	dataEl := xml.StartElement{Name: xml.Name{Local: "data"}}
	if err := encodeTokens(e, valueElement, arrayEl, dataEl); err != nil {
		return err
	}
	for i, v := range a {
		if v == nil {
			return fmt.Errorf("xmlrpc: array element %d has no value", i)
		}
		if err := encodeValue(e, v); err != nil {
			return err
		}
	}
	return encodeTokens(e, dataEl.End(), arrayEl.End(), valueElement.End())
}

func encodeTokens(e *xml.Encoder, toks ...xml.Token) error {
	for _, t := range toks {
		if err := e.EncodeToken(t); err != nil {
			return err
		}
	}
	return nil
}

// writeTagged writes <value><tag>content</tag></value>.
func writeTagged(e *xml.Encoder, tag, content string) error {
	inner := xml.StartElement{Name: xml.Name{Local: tag}}
	if err := encodeTokens(e, valueElement, inner); err != nil {
		return err
	}
	if content != "" {
		if err := e.EncodeToken(xml.CharData(content)); err != nil {
			return err
		}
	}
	return encodeTokens(e, inner.End(), valueElement.End())
}

// writeBareElement writes <tag>content</tag> without a <value> wrapper, for
// framing elements such as <methodName> and a member's <name>.
func writeBareElement(e *xml.Encoder, tag, content string) error {
	el := xml.StartElement{Name: xml.Name{Local: tag}}
	if err := e.EncodeToken(el); err != nil {
		return err
	}
	if content != "" {
		if err := e.EncodeToken(xml.CharData(content)); err != nil {
			return err
		}
	}
	return e.EncodeToken(el.End())
}
