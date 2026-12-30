// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package httpx holds the HTTP plumbing the protocol clients share.
package httpx

import "net/http"

// OwnTransport returns a transport of the caller's own, cloned from
// [http.DefaultTransport] so it keeps the standard dial and idle settings, but
// without its proxy, which the environment names (HTTP_PROXY): a CCU stands in
// the local network, and a proxy would see the credentials of a plain HTTP call.
//
// A client must not use http.DefaultTransport itself: anything else in
// the process may call its CloseIdleConnections (httptest.Server.Close
// does), and a POST that picked up a connection being closed that way
// fails with "CloseIdleConnections called" and is not retried, because a
// POST is not idempotent.
func OwnTransport() *http.Transport {
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		own := t.Clone()
		own.Proxy = nil
		return own
	}
	// A program that replaced http.DefaultTransport with another type
	// still gets a transport of the client's own, never a shared one.
	return &http.Transport{}
}
