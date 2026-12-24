// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package xmlrpc implements XML-RPC as the Homematic interface processes
// speak it: the codec, a [Client] for calls into a CCU's interface
// processes (HmIP-RF, BidCos-RF, BidCos-Wired, VirtualDevices) and a
// [Server] for the callbacks a CCU sends back.
//
// Values are the protocol-neutral model of package value. On the wire:
//
//   - Requests and responses are written in ISO-8859-1, the character set
//     the interface processes store strings in. A string with a rune outside
//     it fails with [hmrpc.ErrUnencodableString] before anything is sent.
//   - The decoder accepts ISO-8859-1 and UTF-8 documents, an untyped
//     <value>text</value> as a string, <i4> and <int>, the <nil/>
//     extension, and an empty <param/> as nil.
//   - Integers are 32-bit; dateTime.iso8601 uses the compact form without
//     a zone ([ISO8601CompactLayout]) and also accepts RFC 3339.
//   - Nesting deeper than [MaxDecodeDepth] is refused.
//
// Every error the client returns wraps a sentinel of package hmrpc and
// carries an [hmrpc.ContextError]; a fault arrives as an [*hmrpc.Fault].
// Retry, circuit breaking and routing are the caller's.
package xmlrpc
