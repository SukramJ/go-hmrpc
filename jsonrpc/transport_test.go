// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"net/http"
	"testing"
)

// A client on http.DefaultTransport loses an in-flight POST whenever
// anything else in the process calls its CloseIdleConnections.
func TestDefaultClientOwnsItsTransport(t *testing.T) {
	c, err := NewClient("http://ccu/api/homematic.cgi")
	if err != nil {
		t.Fatal(err)
	}
	if tr := c.httpClient.Transport; tr == nil || tr == http.DefaultTransport {
		t.Fatalf("transport %v is the process-wide default", tr)
	}
}
