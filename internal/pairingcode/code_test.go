// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package pairingcode_test

import (
	"crypto/sha256"
	"testing"

	"sukramj.dev/go-hmrpc/internal/pairingcode"
)

// ascending returns n bytes counting up from first.
func ascending(first byte, n int) []byte {
	out := make([]byte, n)
	for i := range out {
		out[i] = first + byte(i)
	}
	return out
}

// TestBindingCode checks the derivation against vectors computed with
// Python's hashlib. The comments give the digest's first four bytes. Two
// codes start with a zero and pin the padding.
func TestBindingCode(t *testing.T) {
	t.Parallel()
	certificate := sha256.Sum256([]byte("certificate"))
	for _, tc := range []struct {
		name    string
		binding pairingcode.Binding
		want    string
	}{
		{"full-size parts", pairingcode.Binding{ // 8614dc3d
			BoxNonce: ascending(0, 16), ClientNonce: ascending(0x80, 32), Certificate: certificate[:],
		}, "514045"},
		{"plain HTTP", pairingcode.Binding{ // a6a6d475
			BoxNonce: []byte{0, 1, 2}, ClientNonce: []byte("client-nonce"),
		}, "951221"},
		{"leading zero", pairingcode.Binding{ // 2b5678a8
			BoxNonce: []byte("box"), ClientNonce: []byte("client"), Certificate: []byte("fp"),
		}, "087272"},
		{"nothing bound", pairingcode.Binding{}, "012610"}, // e3b0c442
	} {
		if got := tc.binding.Code(); got != tc.want {
			t.Errorf("%s: code %s, want %s", tc.name, got, tc.want)
		}
	}
}

// TestBindingCodeDependsOnEveryPart: another nonce on either side or
// another certificate gives another code.
func TestBindingCodeDependsOnEveryPart(t *testing.T) {
	t.Parallel()
	original := pairingcode.Binding{BoxNonce: []byte("box"), ClientNonce: []byte("client"), Certificate: []byte("fp")}
	for part, swap := range map[string]func(*pairingcode.Binding){
		"BoxNonce":    func(b *pairingcode.Binding) { b.BoxNonce = []byte("box2") },
		"ClientNonce": func(b *pairingcode.Binding) { b.ClientNonce = []byte("client2") },
		"Certificate": func(b *pairingcode.Binding) { b.Certificate = []byte("fp2") },
	} {
		changed := original
		swap(&changed)
		if changed.Code() == original.Code() {
			t.Errorf("another %s leaves the code at %s", part, original.Code())
		}
	}
}
