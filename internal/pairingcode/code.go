// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package pairingcode computes the six digits a person compares when a
// program pairs with an openccu-lite box. It needs the standard library
// alone, so a client and a server that answers pairings can both use it.
package pairingcode

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"slices"
)

// codeSpace is the number of different codes: six decimal digits.
const codeSpace = 1_000_000

// Binding is what a code vouches for, each part as raw bytes, not as the
// hex text the messages carry.
type Binding struct {
	// BoxNonce is the random half the box contributes.
	BoxNonce []byte
	// ClientNonce is the random half the program contributes. The program
	// commits to it by its hash before it sees BoxNonce.
	ClientNonce []byte
	// Certificate is the SHA-256 fingerprint of the server certificate
	// (DER); empty when the pairing runs over plain HTTP.
	Certificate []byte
}

// Code returns the binding's code as the client pairing in occulited's
// system API documentation defines it: SHA-256 over the three parts joined
// in field order, of which the first four bytes, big-endian, are reduced
// to six digits. Leading zeros stay.
func (b Binding) Code() string {
	joined := slices.Concat(b.BoxNonce, b.ClientNonce, b.Certificate)
	digest := sha256.Sum256(joined)
	number := binary.BigEndian.Uint32(digest[:])
	return fmt.Sprintf("%06d", number%codeSpace)
}
