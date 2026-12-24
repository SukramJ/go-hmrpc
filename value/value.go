// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package value is the value model shared by XML-RPC and BIN-RPC.
//
// Both protocols carry the same small set of types: integers, booleans,
// strings, doubles, date-times, binary blobs, structs and arrays. The model
// here is protocol-neutral; the codecs in the xmlrpc and binrpc packages
// translate it to and from their wire forms, and each codec documents which
// kinds its wire form can carry.
//
// [Value] is a closed set: only the types of this package implement it, so
// a type switch over a decoded value is exhaustive.
package value

import (
	"time"
)

// Kind names the type of a [Value].
type Kind int

// The kinds of the value model.
const (
	KindNil Kind = iota
	KindInt
	KindBool
	KindString
	KindDouble
	KindDateTime
	KindBase64
	KindStruct
	KindArray
)

// String returns the kind's XML-RPC type name, which is also the name the
// protocol documentation uses for it.
func (k Kind) String() string {
	switch k {
	case KindNil:
		return "nil"
	case KindInt:
		return "int"
	case KindBool:
		return "boolean"
	case KindString:
		return "string"
	case KindDouble:
		return "double"
	case KindDateTime:
		return "dateTime.iso8601"
	case KindBase64:
		return "base64"
	case KindStruct:
		return "struct"
	case KindArray:
		return "array"
	default:
		return "unknown"
	}
}

// Value is one value of the model. The set of implementations is closed.
type Value interface {
	Kind() Kind
	isValue()
}

// Nil is the explicit absence of a value. XML-RPC carries it as the <nil/>
// extension; BIN-RPC has no form for it and sends an empty string.
type Nil struct{}

// Int is a 32-bit signed integer, the only integer width both protocols
// carry.
type Int int32

// Bool is a boolean.
type Bool bool

// String is a string. Its bytes are UTF-8 in Go; the codecs convert to the
// wire's character set and report a character the wire cannot carry.
type String string

// Double is a 64-bit floating-point number. Non-finite values have no wire
// form in either protocol.
type Double float64

// DateTime is a point in time. XML-RPC carries it without a zone; the
// decoder interprets it in UTC.
type DateTime time.Time

// Base64 is a binary blob.
type Base64 []byte

// Member is one named member of a [Struct].
type Member struct {
	Name  string
	Value Value
}

// Struct is an ordered list of named members. The order is the wire order:
// it is kept so that an encoded struct reproduces the bytes it was decoded
// from, which the golden-fixture tests rely on.
type Struct struct {
	Members []Member
}

// Array is an ordered list of values.
type Array []Value

// Kind implements [Value].
func (Nil) Kind() Kind { return KindNil }

// Kind implements [Value].
func (Int) Kind() Kind { return KindInt }

// Kind implements [Value].
func (Bool) Kind() Kind { return KindBool }

// Kind implements [Value].
func (String) Kind() Kind { return KindString }

// Kind implements [Value].
func (Double) Kind() Kind { return KindDouble }

// Kind implements [Value].
func (DateTime) Kind() Kind { return KindDateTime }

// Kind implements [Value].
func (Base64) Kind() Kind { return KindBase64 }

// Kind implements [Value].
func (Struct) Kind() Kind { return KindStruct }

// Kind implements [Value].
func (Array) Kind() Kind { return KindArray }

func (Nil) isValue()      {}
func (Int) isValue()      {}
func (Bool) isValue()     {}
func (String) isValue()   {}
func (Double) isValue()   {}
func (DateTime) isValue() {}
func (Base64) isValue()   {}
func (Struct) isValue()   {}
func (Array) isValue()    {}

// Time returns the date-time as a [time.Time].
func (v DateTime) Time() time.Time { return time.Time(v) }

// Get returns the first member named name.
func (s Struct) Get(name string) (Value, bool) {
	for _, m := range s.Members {
		if m.Name == name {
			return m.Value, true
		}
	}
	return nil, false
}

// Set replaces the value of the first member named name, or appends a new
// member when there is none.
func (s *Struct) Set(name string, v Value) {
	for i := range s.Members {
		if s.Members[i].Name == name {
			s.Members[i].Value = v
			return
		}
	}
	s.Members = append(s.Members, Member{Name: name, Value: v})
}

// Map returns the members as a map. A name that occurs more than once maps
// to its first value, the same member [Struct.Get] returns.
func (s Struct) Map() map[string]Value {
	out := make(map[string]Value, len(s.Members))
	for _, m := range s.Members {
		if _, dup := out[m.Name]; !dup {
			out[m.Name] = m.Value
		}
	}
	return out
}
