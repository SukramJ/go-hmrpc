// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpctest

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
)

// NewFixtureServer starts an HTTP server that answers the captured
// XML-RPC requests of one golden target ("BidCoS-RF", "HmIP-RF" or
// "VirtualDevices") with the captured status, Content-Type and bytes. A request is
// matched by its exact bytes, so a client encoding a call differently from
// the capture gets an HTTP 404 instead of a plausible answer. Close the
// server when done.
func NewFixtureServer(target string) (*httptest.Server, error) {
	all, err := Exchanges()
	if err != nil {
		return nil, err
	}
	byRequest := map[string]Exchange{}
	for i := range all {
		e := all[i]
		if e.Protocol != "xmlrpc" || e.Target != target {
			continue
		}
		req, err := e.Request()
		if err != nil {
			return nil, err
		}
		byRequest[string(req)] = e
	}
	if len(byRequest) == 0 {
		return nil, fmt.Errorf("hmrpctest: no XML-RPC fixtures for %q", target)
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		e, ok := byRequest[string(body)]
		if !ok {
			http.Error(w, "hmrpctest: no fixture for this request", http.StatusNotFound)
			return
		}
		resp, err := e.Response()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if e.ContentType != "" {
			w.Header().Set("Content-Type", e.ContentType)
		} else {
			w.Header()["Content-Type"] = nil
		}
		w.WriteHeader(e.Status)
		_, _ = io.Copy(w, bytes.NewReader(resp))
	})), nil
}
