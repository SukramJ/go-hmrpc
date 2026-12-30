// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
)

// The credentials go to the configured endpoint only: net/http would also send
// them to another port of the same host, which is what the second server is.
func TestClientFollowsNoRedirect(t *testing.T) {
	t.Parallel()
	var reached atomic.Int32
	second := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached.Add(1) }))
	defer second.Close()
	for _, status := range []int{302, 307} {
		first := httptest.NewServer(http.RedirectHandler(second.URL, status))
		c, err := NewClient(first.URL, WithBasicAuth("u", "p"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.Call(context.Background(), "ping")
		first.Close()
		if !errors.Is(err, hmrpc.ErrClientException) || reached.Load() != 0 {
			t.Errorf("%d: err %v, %d requests followed the redirect", status, err, reached.Load())
		}
	}
}

func TestNewClientErrorHoldsNoPassword(t *testing.T) {
	t.Parallel()
	if _, err := NewClient("htp://user:pa55@ccu/"); err == nil || strings.Contains(err.Error(), "pa55") {
		t.Errorf("err = %v", err)
	}
}
