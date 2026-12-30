// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package httpx

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestStayOnHost pins which redirect stays on the host, the one from HTTP to
// HTTPS included, that a POST does not become a GET, and that a chain ends.
func TestStayOnHost(t *testing.T) {
	t.Parallel()
	const page = "/api/x"
	for _, tc := range []struct {
		from, to string
		want     bool
	}{
		{"http://box", "http://box", true},
		{"http://box", "http://BOX:80", true},
		{"https://box:8443", "https://box:8443", true},
		{"http://box", "https://box", true},
		{"http://[2001:db8::1]", "https://[2001:db8::1]", true},
		{"https://box", "http://box", false},
		{"http://box", "https://box:8443", true},
		{"http://box:8080", "https://box:8443", true},
		{"http://box", "http://box:8080", false},
		{"http://box", "https://box.example", false},
		{"https://box", "https://sub.box", false},
	} {
		from := httptest.NewRequest(http.MethodGet, tc.from+page, http.NoBody)
		to := httptest.NewRequest(http.MethodGet, tc.to+page, http.NoBody)
		if got := StayOnHost(to, []*http.Request{from}) == nil; got != tc.want {
			t.Errorf("%s to %s followed: %v, want %v", tc.from, tc.to, got, tc.want)
		}
	}
	post := httptest.NewRequest(http.MethodPost, "http://box"+page, http.NoBody)
	if StayOnHost(httptest.NewRequest(http.MethodGet, "http://box"+page, http.NoBody), []*http.Request{post}) == nil {
		t.Error("a POST is followed as a GET")
	}
	if StayOnHost(post, []*http.Request{post}) != nil {
		t.Error("a POST that stays one is not followed")
	}
	same := httptest.NewRequest(http.MethodGet, "http://box"+page, http.NoBody)
	via := make([]*http.Request, maxRedirects)
	for i := range via {
		via[i] = same
	}
	if StayOnHost(same, via) == nil {
		t.Error("an endless chain of redirects is followed")
	}
}
