// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package sendtrack_test

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/sendtrack"
)

func TestErrBeforeTheWriteIsNoConnection(t *testing.T) {
	var tr sendtrack.Tracker
	err := tr.Err(errors.New("dial refused"))
	if !errors.Is(err, hmrpc.ErrNoConnection) || errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("err = %v", err)
	}
}

func TestErrAfterTheWriteIsReplyLost(t *testing.T) {
	var tr sendtrack.Tracker
	tr.MarkWritten()
	if err := tr.Err(errors.New("reset")); !errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("err = %v", err)
	}
}

func TestTraceMarksACompleteHTTPWrite(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hj, _ := w.(http.Hijacker)
		conn, _, _ := hj.Hijack()
		_ = conn.Close() // the request arrived; the reply never does
	}))
	defer srv.Close()
	var tr sendtrack.Tracker
	req, _ := http.NewRequest(http.MethodPost, srv.URL, strings.NewReader("body"))
	resp, err := http.DefaultClient.Do(tr.Trace(req))
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("want an error from a closed connection")
	}
	if !tr.Written() {
		t.Fatal("tracker did not record the complete write")
	}
	if !errors.Is(tr.Err(err), hmrpc.ErrReplyLost) {
		t.Fatal("a reply lost after the write must be ErrReplyLost")
	}
}

func TestTraceStaysUnmarkedWhenTheDialFails(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close() // nothing listens any more
	var tr sendtrack.Tracker
	req, _ := http.NewRequest(http.MethodPost, "http://"+addr, strings.NewReader("body"))
	resp, err := http.DefaultClient.Do(tr.Trace(req))
	if err == nil {
		_ = resp.Body.Close()
		t.Fatal("want a dial error")
	}
	if tr.Written() {
		t.Fatal("tracker marked a write that never happened")
	}
}
