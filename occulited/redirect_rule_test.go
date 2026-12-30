// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestStayOnBox pins which redirect counts as the same box, the box's own one
// from port 80 to HTTPS included, and that a chain of them ends.
func TestStayOnBox(t *testing.T) {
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
		{"http://box", "https://box:8443", false},
		{"http://box:8080", "https://box", false},
		{"http://box", "https://box.example", false},
		{"https://box", "https://sub.box", false},
	} {
		from := httptest.NewRequest(http.MethodGet, tc.from+page, http.NoBody)
		to := httptest.NewRequest(http.MethodGet, tc.to+page, http.NoBody)
		if got := stayOnBox(to, []*http.Request{from}) == nil; got != tc.want {
			t.Errorf("%s to %s followed: %v, want %v", tc.from, tc.to, got, tc.want)
		}
	}
	same := httptest.NewRequest(http.MethodGet, "http://box"+page, http.NoBody)
	via := make([]*http.Request, maxRedirects)
	for i := range via {
		via[i] = same
	}
	if stayOnBox(same, via) == nil {
		t.Error("an endless chain of redirects is followed")
	}
}
