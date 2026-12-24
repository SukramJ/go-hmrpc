// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc

import (
	"net/http"
	"testing"
)

// A client on http.DefaultTransport loses an in-flight POST whenever
// anything else in the process calls its CloseIdleConnections.
func TestDefaultClientOwnsItsTransport(t *testing.T) {
	c, err := NewClient("http://ccu:2001/")
	if err != nil {
		t.Fatal(err)
	}
	if tr := c.hc.Transport; tr == nil || tr == http.DefaultTransport {
		t.Fatalf("transport %v is the process-wide default", tr)
	}
}
