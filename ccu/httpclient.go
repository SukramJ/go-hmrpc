// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"crypto/tls"
	"net/http"
	"strings"

	"sukramj.dev/go-hmrpc/internal/httpx"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// maxRedirects bounds the requests one call makes, the number net/http
// itself allows.
const maxRedirects = 10

// newHTTPClient builds the client of a connection without a
// [Config.HTTPClient]. It is shared by calls of every kind, so its timeout
// is the longest of the protocol clients' own defaults: without one, a call
// whose context has no deadline would keep its place in the throttle for as
// long as a silent process holds the connection open.
func newHTTPClient(cfg *tls.Config) *http.Client {
	tr := httpx.OwnTransport()
	tr.TLSClientConfig = cfg
	return &http.Client{Transport: tr, Timeout: xmlrpc.DefaultTimeout, CheckRedirect: checkRedirect}
}

// checkRedirect follows a redirect to the same server and one from http to
// https on the same host, which a CCU answers on its WebUI port when its
// HTTPS redirect is switched on (OpenCCU
// buildroot-external/overlay/base/etc/lighttpd/conf.d/httpsredirect.conf:1-3).
// Any other would take the call, and with it the credentials it carries, to
// a server nobody configured or out of TLS. A 301 to 303 to a call, which is a
// POST, is not followed either: net/http would turn it into a GET without the
// body, whose answer is none to the call. The redirect itself is then the
// answer: the server was reached, so it is no transport failure.
func checkRedirect(req *http.Request, via []*http.Request) error {
	from, to := via[len(via)-1].URL, req.URL
	same := from.Scheme == to.Scheme && strings.EqualFold(from.Host, to.Host)
	upgrade := from.Scheme == "http" && to.Scheme == "https" && strings.EqualFold(from.Hostname(), to.Hostname())
	if len(via) >= maxRedirects || req.Method != via[0].Method || (!same && !upgrade) {
		return http.ErrUseLastResponse
	}
	return nil
}
