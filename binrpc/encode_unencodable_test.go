// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package binrpc

import (
	"bytes"
	"errors"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// TestWriteRequestRefusesNonLatin1WithTypedError pins the same typed
// refusal on BIN-RPC as on XML-RPC: CUxD stores ISO-8859-1 only, and a
// caller must be able to tell "the CCU cannot store this text" from a
// transport failure.
func TestWriteRequestRefusesNonLatin1WithTypedError(t *testing.T) {
	t.Parallel()

	var frame bytes.Buffer
	err := WriteRequest(&frame, "setValue", []value.Value{
		value.String("CUX0001:1"),
		value.String("STATE"),
		value.String("Preis 5 €"),
	})
	if !errors.Is(err, hmrpc.ErrUnencodableString) {
		t.Fatalf("err = %v, want ErrUnencodableString", err)
	}
}

// TestWriteRequestAcceptsLatin1Runes keeps the umlauts CUxD does store.
func TestWriteRequestAcceptsLatin1Runes(t *testing.T) {
	t.Parallel()

	var frame bytes.Buffer
	if err := WriteRequest(&frame, "setValue", []value.Value{value.String("Küche Vorräte")}); err != nil {
		t.Fatalf("WriteRequest with Latin-1 runes: %v", err)
	}
	if frame.Len() == 0 {
		t.Error("nothing encoded")
	}
}

// TestClientCallSurfacesUnencodableStringSentinel proves the wrap survives
// the client's error decoration, where callers match it.
func TestClientCallSurfacesUnencodableStringSentinel(t *testing.T) {
	t.Parallel()

	c, err := NewClient("127.0.0.1:1", WithInterface("CUxD"))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	_, err = c.Call(t.Context(), "setValue", value.String("€"))
	if !errors.Is(err, hmrpc.ErrUnencodableString) {
		t.Fatalf("err = %v, want ErrUnencodableString at the call boundary", err)
	}
}
