// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package hmrpc is the root of go-hmrpc, a Go implementation of the
// Homematic RPC interfaces: XML-RPC, BIN-RPC and the CCU's JSON-RPC API,
// the callback protocol a CCU pushes events through, and the HTTP API of an
// openccu-lite box.
//
// The root package carries what every transport shares: the error model,
// the transport observer and the method catalogue. Each protocol lives in
// its own package and is importable on its own; see docs/architecture.md
// for the package map and the layering.
package hmrpc
