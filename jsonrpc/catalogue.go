// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

//go:generate go run ../internal/gen/jsonrpcmethods -src ../../OpenCCU-Base -effects ../internal/gen/jsonrpcmethods/effects.json -out methods_gen.go

import (
	"slices"
	"sort"

	hmrpc "sukramj.dev/go-hmrpc"
)

// Level is the WebUI user level a method requires.
type Level int

// The levels of the CCU's method table, lowest first. A session at a lower
// level is refused with code 400.
const (
	LevelNone Level = iota
	LevelGuest
	LevelUser
	LevelAdmin
)

// String returns the level's name as the method table writes it.
func (l Level) String() string {
	switch l {
	case LevelNone:
		return "NONE"
	case LevelGuest:
		return "GUEST"
	case LevelUser:
		return "USER"
	case LevelAdmin:
		return "ADMIN"
	default:
		return "UNKNOWN"
	}
}

// Method describes one JSON-RPC method as the CCU's method table
// (www/api/methods.conf) declares it.
type Method struct {
	Name string
	// Level is the user level the method requires.
	Level Level
	// Info is the method's description from the table (INFO), in the
	// German the CCU publishes it in; empty where the table has none.
	Info string
	// Session reports whether the method takes the _session_id_ argument.
	Session bool
	// Args are the other declared argument names, in declaration order.
	// The API refuses a call that leaves one of them unset
	// ([CodeMissingArgument]). They are a minimum: further arguments are
	// passed to the method's script, which may read more than it declares
	// (Channel.setName declares only id and reads name as well).
	Args []string
	// Effect says whether the method's script changes state, read from
	// the script itself.
	Effect hmrpc.Effect
	// ResendSafe reports that a second identical call leaves the state of
	// the first, so [Client.Call] sends it once more after a lost reply.
	// Every read is; a write only when it sets an absolute state.
	ResendSafe bool
}

// Methods returns the catalogue, sorted by name. The slice is a copy.
func Methods() []Method {
	out := make([]Method, len(catalogue))
	for i, m := range catalogue {
		m.Args = slices.Clone(m.Args)
		out[i] = m
	}
	return out
}

// Lookup returns the catalogue entry for name.
func Lookup(name string) (Method, bool) {
	i := sort.Search(len(catalogue), func(i int) bool { return catalogue[i].Name >= name })
	if i < len(catalogue) && catalogue[i].Name == name {
		m := catalogue[i]
		m.Args = slices.Clone(m.Args)
		return m, true
	}
	return Method{}, false
}

// CatalogueRevision names the OpenCCU-Base revision the catalogue was
// generated from.
func CatalogueRevision() string { return catalogueRevision }
