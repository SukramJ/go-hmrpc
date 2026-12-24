// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/receiver"
)

func goldenOf(t *testing.T, protocol string) []hmrpctest.Exchange {
	t.Helper()
	all, err := hmrpctest.Exchanges()
	if err != nil {
		t.Fatal(err)
	}
	var out []hmrpctest.Exchange
	for i := range all {
		if all[i].Protocol == protocol {
			out = append(out, all[i])
		}
	}
	if len(out) == 0 {
		t.Fatalf("no %s fixtures", protocol)
	}
	return out
}

func mustBytes(t *testing.T, f func() ([]byte, error)) []byte {
	t.Helper()
	b, err := f()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// captureID is the interface id the capture tool passed to init for target.
func captureID(target string) string { return "hmrpc-capture-" + target }

// TestGoldenXMLRPCCallbacksReachTheirRoute posts every captured XML-RPC
// callback to /RPC2/<process>, one route per interface process: each must
// be answered with the captured bytes and land on its own route only.
func TestGoldenXMLRPCCallbacksReachTheirRoute(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local()})
	routes := map[string]*rec{}
	for _, e := range goldenOf(t, "callback-xmlrpc") {
		if routes[e.Target] == nil {
			routes[e.Target] = newRec()
			if err := r.Register(e.Target, routes[e.Target]); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, e := range goldenOf(t, "callback-xmlrpc") {
		if e.AtMillis != nil {
			// A timed probe round, under its own interface ids and with
			// the device list its receiver answered; package callback
			// replays those.
			continue
		}
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
			"http://"+r.XMLRPCAddr().String()+"/RPC2/"+e.Target, bytes.NewReader(mustBytes(t, e.Request)))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", e.ContentType)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		if want := mustBytes(t, e.Response); resp.StatusCode != http.StatusOK || !bytes.Equal(body, want) {
			t.Errorf("%s/%s: status %d, answer\n%s\nwant\n%s", e.Target, e.Name, resp.StatusCode, body, want)
		}
	}
	for target, h := range routes {
		own := captureID(target)
		if h.newDevices[own] == 0 {
			t.Errorf("%s: no device announcement reached its route", target)
		}
		for id := range h.newDevices {
			if id != own {
				t.Errorf("route %s received devices of %s", target, id)
			}
		}
		for _, ev := range h.got() {
			if !strings.HasPrefix(ev, own+" ") {
				t.Errorf("route %s received %q", target, ev)
			}
		}
	}
	if h := routes["HmIP-RF"]; h == nil || len(h.got()) == 0 {
		t.Error("HmIP-RF: captured events did not reach the route")
	}
}

// TestGoldenBINRPCCallbacksReachTheirRoute replays rfd's and CUxD's
// captured BIN-RPC callbacks, CUxD's system.multicall batches among them,
// on one connection to routes registered under their interface ids.
func TestGoldenBINRPCCallbacksReachTheirRoute(t *testing.T) {
	r := start(t, receiver.Config{BINRPC: local()})
	bidcos, cuxd := newRec(), newRec()
	if err := r.RegisterBINRPC(captureID("BidCoS-RF"), bidcos); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterBINRPC(captureID("CUxD"), cuxd); err != nil {
		t.Fatal(err)
	}
	var d net.Dialer
	conn, err := d.DialContext(context.Background(), "tcp", r.BINRPCAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	multicalls := 0
	for _, e := range goldenOf(t, "callback-binrpc") {
		if e.Method == "not_binrpc" || strings.HasPrefix(e.Name, "not_binrpc") {
			continue
		}
		raw := mustBytes(t, e.Request)
		req, err := binrpc.ReadRequest(bytes.NewReader(raw))
		if err != nil || req.Method != e.Method {
			t.Fatalf("%s/%s: request %v, %v", e.Target, e.Name, req, err)
		}
		if e.Target == "CUxD" && e.Method == "system.multicall" {
			multicalls++
		}
		if _, err := conn.Write(raw); err != nil {
			t.Fatal(err)
		}
		hdr := make([]byte, 8)
		if _, err := io.ReadFull(conn, hdr); err != nil {
			t.Fatal(err)
		}
		got := make([]byte, 8+binary.BigEndian.Uint32(hdr[4:]))
		copy(got, hdr)
		if _, err := io.ReadFull(conn, got[8:]); err != nil {
			t.Fatal(err)
		}
		if want := mustBytes(t, e.Response); !bytes.Equal(got, want) {
			t.Errorf("%s/%s: answer % x, want % x", e.Target, e.Name, got, want)
		}
	}
	if multicalls == 0 {
		t.Fatal("no CUxD system.multicall fixture replayed")
	}
	// The capture switched a CUxD switch, dimmer and blind and set each
	// back; every event of those batches belongs to the CUxD route.
	want := []string{"STATE=true", "STATE=false", "SET_STATE=0.5", "LEVEL=0.5", "SET_STATE=0", "LEVEL=0"}
	var values []string
	for _, ev := range cuxd.got() {
		if !strings.HasPrefix(ev, captureID("CUxD")+" ") {
			t.Errorf("CUxD route received %q", ev)
		}
		if !strings.Contains(ev, "PONG") {
			values = append(values, ev[strings.LastIndex(ev, " ")+1:])
		}
	}
	if len(values) < len(want) || !slices.Equal(values[:len(want)], want) {
		t.Errorf("CUxD route values %q, want prefix %q", values, want)
	}
	for _, ev := range bidcos.got() {
		if !strings.HasPrefix(ev, captureID("BidCoS-RF")+" ") {
			t.Errorf("BidCoS-RF route received %q", ev)
		}
	}
	if bidcos.newDevices[captureID("BidCoS-RF")] == 0 {
		t.Error("BidCoS-RF: no device announcement reached its route")
	}
}
