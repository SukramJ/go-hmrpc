// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package httpx

import "net/http"

// WithoutRedirects returns a copy of hc that returns a redirect as the answer
// instead of following it. A client whose CheckRedirect the consumer set keeps
// that policy.
//
// The standard policy would carry a call away from the endpoint the consumer
// named: 307 and 308 send the body again, with the password of a login or the
// session of a call in it, to whatever host the answer names; Basic credentials
// follow to another port and from https to http; and 301 to 303 turn the POST
// into a GET, whose answer is not the answer to the call.
func WithoutRedirects(hc *http.Client) *http.Client {
	own := *hc
	if own.CheckRedirect == nil {
		own.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	}
	return &own
}
