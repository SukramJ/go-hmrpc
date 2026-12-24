// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package pairingcode

import "testing"

// TestCodePinsTheFormula pins the derivation with vectors computed as one
// SHA-256 over the concatenated inputs: the first four digest bytes read
// big-endian, modulo one million. Two vectors land below 100000 and pin the
// zero padding; the empty one pins that no input is required.
func TestCodePinsTheFormula(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		nonce, clientNonce, fingerprint string
		want                            string
	}{
		{"\x00\x01\x02", "client-nonce", "", "951221"}, // digest a6a6d475
		{"box", "client", "fp", "087272"},              // digest 2b5678a8
		{"", "", "", "012610"},                         // digest e3b0c442
	} {
		if got := Code([]byte(tc.nonce), []byte(tc.clientNonce), []byte(tc.fingerprint)); got != tc.want {
			t.Errorf("Code(%q, %q, %q) = %s, want %s", tc.nonce, tc.clientNonce, tc.fingerprint, got, tc.want)
		}
	}
}

// TestCodeBindsEveryInput: changing any one input changes the code, so
// neither the box's nonce, the client's nonce nor the certificate can be
// swapped unnoticed.
func TestCodeBindsEveryInput(t *testing.T) {
	t.Parallel()
	base := Code([]byte("box"), []byte("client"), []byte("fp"))
	for name, got := range map[string]string{
		"nonce":       Code([]byte("box2"), []byte("client"), []byte("fp")),
		"clientNonce": Code([]byte("box"), []byte("client2"), []byte("fp")),
		"fingerprint": Code([]byte("box"), []byte("client"), []byte("fp2")),
	} {
		if got == base {
			t.Errorf("changing %s left the code at %s", name, got)
		}
	}
}
