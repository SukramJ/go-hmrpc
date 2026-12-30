// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package httpx

import (
	"net/http"
	"testing"
)

func TestOwnTransportIsNeverTheSharedOne(t *testing.T) {
	a, b := OwnTransport(), OwnTransport()
	if http.RoundTripper(a) == http.DefaultTransport || a == b {
		t.Fatal("OwnTransport returned a shared transport")
	}
	if a.Proxy != nil {
		t.Error("OwnTransport takes a proxy from the environment")
	}
	saved := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = saved })
	http.DefaultTransport = http.NewFileTransport(http.Dir("."))
	if OwnTransport() == nil {
		t.Fatal("no transport when DefaultTransport is replaced")
	}
}
