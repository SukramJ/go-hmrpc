// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package httpx

import (
	"net/http"
	"net/url"
	"strings"
)

// maxRedirects bounds the requests one call makes, the number net/http
// itself allows.
const maxRedirects = 10

// StayOnHost is a [http.Client.CheckRedirect] that follows a redirect to the
// same server and one from http to https on the same host, which a CCU and an
// openccu-lite box answer on port 80 when their HTTPS redirect is switched on
// (buildroot-external/overlay/base/etc/lighttpd/conf.d/httpsredirect.conf:1-3
// of OpenCCU, :12-16 of openccu-lite at 67ae1da08).
//
// Any other would take the call, and with it the credentials it carries, to a
// server nobody configured or out of TLS: a transport that adds a credential
// does so below net/http, which would drop it on the way to another host. A
// 301 to 303 to a POST is not followed either: net/http would turn it into a
// GET without the body, whose answer is none to the call. The redirect itself
// is then the answer: the server was reached, so it is no transport failure.
func StayOnHost(req *http.Request, via []*http.Request) error {
	if len(via) >= maxRedirects || req.Method != via[0].Method || !sameHost(via[len(via)-1].URL, req.URL) {
		return http.ErrUseLastResponse
	}
	return nil
}

func sameHost(from, to *url.URL) bool {
	if !strings.EqualFold(from.Hostname(), to.Hostname()) {
		return false
	}
	if from.Scheme == "http" && to.Scheme == "https" {
		return true
	}
	return from.Scheme == to.Scheme && port(from) == port(to)
}

// port is the port of an http or https URL, the scheme's own when it names
// none.
func port(u *url.URL) string {
	switch p := u.Port(); {
	case p != "":
		return p
	case u.Scheme == "https":
		return "443"
	default:
		return "80"
	}
}
