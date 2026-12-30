// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package proc

import (
	"fmt"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// malformed reports a result whose shape does not match what the method
// returns.
func malformed(what string, v value.Value) error {
	return fmt.Errorf("proc: %s: unexpected %s: %w", what, kindOf(v), hmrpc.ErrMalformed)
}

func kindOf(v value.Value) string {
	if v == nil {
		return "absent value"
	}
	return v.Kind().String()
}

// members reads typed members of one struct. The first member of an
// unexpected kind is recorded in err; a missing member leaves the zero value.
type members struct {
	what string
	s    value.Struct
	err  error
}

func newMembers(what string, v value.Value) (*members, error) {
	s, ok := v.(value.Struct)
	if !ok {
		return nil, malformed(what, v)
	}
	return &members{what: what, s: s}, nil
}

func (m *members) fail(name string, v value.Value) {
	if m.err == nil {
		m.err = malformed(m.what+" member "+name, v)
	}
}

func (m *members) str(name string) string {
	v, ok := m.s.Get(name)
	if !ok {
		return ""
	}
	s, ok := v.(value.String)
	if !ok {
		m.fail(name, v)
	}
	return string(s)
}

func (m *members) int(name string) int {
	v, ok := m.s.Get(name)
	if !ok {
		return 0
	}
	i, ok := v.(value.Int)
	if !ok {
		m.fail(name, v)
	}
	return int(i)
}

// boolish reads a member that one process sends as a boolean and another as
// an integer; a non-zero integer is true. Where it is used, the caller cites
// the witnesses of both kinds.
func (m *members) boolish(name string) bool {
	v, ok := m.s.Get(name)
	if !ok {
		return false
	}
	switch x := v.(type) {
	case value.Bool:
		return bool(x)
	case value.Int:
		return x != 0
	default:
		m.fail(name, v)
		return false
	}
}

// strings reads a list of strings. An empty string stands for an empty
// list: VirtualDevices sends CHILDREN of a channel that way where HmIP-RF
// sends an empty array (hmrpctest/golden/xmlrpc/VirtualDevices/listDevices.response).
func (m *members) strings(name string) []string {
	v, ok := m.s.Get(name)
	if !ok {
		return nil
	}
	if s, ok := v.(value.String); ok && s == "" {
		return nil
	}
	out, err := value.AsStrings(v)
	if err != nil {
		m.fail(name, v)
	}
	return out
}

func (m *members) strct(name string) (value.Struct, bool) {
	v, ok := m.s.Get(name)
	if !ok {
		return value.Struct{}, false
	}
	s, ok := v.(value.Struct)
	if !ok {
		m.fail(name, v)
	}
	return s, ok
}

func (m *members) val(name string) value.Value {
	v, _ := m.s.Get(name)
	return v
}

// asArray returns v as an array or reports it malformed.
func asArray(what string, v value.Value) (value.Array, error) {
	a, ok := v.(value.Array)
	if !ok {
		return nil, malformed(what, v)
	}
	return a, nil
}

// arrayOf returns v as an array whose every element is a T, or reports what it
// is instead. A decoded entry takes many times the memory of the element it is
// read from, so a list is checked before its result is allocated.
func arrayOf[T value.Value](what, element string, v value.Value) (value.Array, error) {
	a, err := asArray(what, v)
	if err != nil {
		return nil, err
	}
	for _, e := range a {
		if _, ok := e.(T); !ok {
			return nil, malformed(element, e)
		}
	}
	return a, nil
}

// emptyOrArray reads a list result that a process sends as an empty value
// when it has nothing to list: the decoder sees an empty string there.
func emptyOrArray(what string, v value.Value) (value.Array, error) {
	if s, ok := v.(value.String); ok && s == "" {
		return nil, nil
	}
	return asArray(what, v)
}

// asBool returns a boolean result.
func asBool(what string, v value.Value) (bool, error) {
	b, ok := v.(value.Bool)
	if !ok {
		return false, malformed(what, v)
	}
	return bool(b), nil
}

// asBoolOrSingleton reads a boolean result that one process sends bare and
// another as an array holding one boolean.
func asBoolOrSingleton(what string, v value.Value) (bool, error) {
	if a, ok := v.(value.Array); ok && len(a) == 1 {
		return asBool(what, a[0])
	}
	return asBool(what, v)
}

func asInt(what string, v value.Value) (int, error) {
	i, ok := v.(value.Int)
	if !ok {
		return 0, malformed(what, v)
	}
	return int(i), nil
}

func asString(what string, v value.Value) (string, error) {
	s, ok := v.(value.String)
	if !ok {
		return "", malformed(what, v)
	}
	return string(s), nil
}

func asStruct(what string, v value.Value) (value.Struct, error) {
	s, ok := v.(value.Struct)
	if !ok {
		return value.Struct{}, malformed(what, v)
	}
	return s, nil
}

func asStrings(what string, v value.Value) ([]string, error) {
	out, err := value.AsStrings(v)
	if err != nil {
		return nil, malformed(what, v)
	}
	return out, nil
}
