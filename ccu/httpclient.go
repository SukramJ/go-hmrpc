// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"crypto/tls"
	"net/http"

	"sukramj.dev/go-hmrpc/internal/httpx"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// newHTTPClient builds the client of a connection without a
// [Config.HTTPClient]. It is shared by calls of every kind, so its timeout
// is the longest of the protocol clients' own defaults: without one, a call
// whose context has no deadline would keep its place in the throttle for as
// long as a silent process holds the connection open.
func newHTTPClient(cfg *tls.Config) *http.Client {
	tr := httpx.OwnTransport()
	tr.TLSClientConfig = cfg
	return &http.Client{Transport: tr, Timeout: xmlrpc.DefaultTimeout, CheckRedirect: httpx.StayOnHost}
}
