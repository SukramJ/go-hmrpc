// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package httpx

import (
	"errors"
	"fmt"
	"net/url"
)

// ParseEndpoint parses the http or https URL of an endpoint. Its errors do not
// repeat the URL, nor the text of [url.Parse], which quotes parts of it: the
// URL may carry a password, and one that does not parse gives no safe way to
// cut it out.
func ParseEndpoint(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	switch {
	case err != nil:
		return nil, errors.New("endpoint is not an http(s) URL: it does not parse")
	case u.Host == "":
		return nil, errors.New("endpoint is not an http(s) URL: it names no host")
	case u.Scheme != "http" && u.Scheme != "https":
		return nil, fmt.Errorf("endpoint is not an http(s) URL: its scheme is %q", u.Scheme)
	}
	return u, nil
}
