// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package callback_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// seen records what the captured callbacks delivered, per interface id.
type seen struct {
	callback.Unimplemented
	mu         sync.Mutex
	pong       map[string]bool
	newDevices map[string]int
	// values holds "parameter=value" of every event that is not a PONG.
	values map[string][]string
}

func newSeen() *seen {
	return &seen{pong: map[string]bool{}, newDevices: map[string]int{}, values: map[string][]string{}}
}

// Event records a PONG answering this client's own ping: the process sends
// every client's PONG to all clients, with the pinging client's id as the
// value.
func (s *seen) Event(_ context.Context, id, address, parameter string, v value.Value) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.HasPrefix(address, "CENTRAL") && parameter == "PONG" {
		if v == value.String(id) {
			s.pong[id] = true
		}
		return nil
	}
	s.values[id] = append(s.values[id], parameter+"="+value.Format(v))
	return nil
}

func (s *seen) NewDevices(_ context.Context, id string, d []value.Value) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.newDevices[id] += len(d)
	return nil
}

func (s *seen) ListDevices(context.Context, string) ([]value.Value, error) {
	return []value.Value{}, nil
}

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

// TestGoldenXMLRPCCallbacksReplay sends every callback a CCU's interface
// processes made over XML-RPC through the server again: each must be
// answered with the bytes the processes accepted, and together they must
// deliver the device announcements and the PONG that ping requested.
func TestGoldenXMLRPCCallbacksReplay(t *testing.T) {
	h := newSeen()
	srv := xmlrpc.NewServer(callback.NewMux(h))
	for _, e := range goldenOf(t, "callback-xmlrpc") {
		if e.AtMillis != nil {
			// A timed probe round; TestGoldenProbeCallbacksReplay
			// replays it with the device list its receiver answered.
			continue
		}
		req := httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(mustBytes(t, e.Request)))
		req.Header.Set("Content-Type", e.ContentType)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if want := mustBytes(t, e.Response); rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), want) {
			t.Errorf("%s/%s: status %d, answer\n%s\nwant\n%s", e.Target, e.Name, rec.Code, rec.Body.Bytes(), want)
		}
	}
	for _, iface := range []string{"BidCoS-RF", "HmIP-RF", "VirtualDevices"} {
		id := "hmrpc-capture-" + iface
		if !h.pong[id] || h.newDevices[id] == 0 {
			t.Errorf("%s: pong %v, %d device descriptions", iface, h.pong[id], h.newDevices[id])
		}
	}
}

// TestGoldenBINRPCCallbacksReplay does the same for the callbacks rfd made
// over BIN-RPC after an init with an xmlrpc_bin:// URL, on one connection
// as rfd keeps it open.
func TestGoldenBINRPCCallbacksReplay(t *testing.T) {
	h := newSeen()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := binrpc.NewServer(callback.NewMux(h))
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	for _, e := range goldenOf(t, "callback-binrpc") {
		if e.Name == "not_binrpc" || e.Method == "not_binrpc" {
			continue
		}
		raw := mustBytes(t, e.Request)
		req, err := binrpc.ReadRequest(bytes.NewReader(raw))
		if err != nil || req.Method != e.Method {
			t.Fatalf("%s/%s: request %v, %v", e.Target, e.Name, req, err)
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
	if id := "hmrpc-capture-BidCoS-RF"; !h.pong[id] || h.newDevices[id] == 0 {
		t.Errorf("BidCoS-RF: pong %v, %d device descriptions", h.pong[id], h.newDevices[id])
	}
	// CUxD answers ping with a PONG over BIN-RPC but neither asks for
	// listDevices nor announces devices.
	if id := "hmrpc-capture-CUxD"; !h.pong[id] || h.newDevices[id] != 0 {
		t.Errorf("CUxD: pong %v, %d device descriptions", h.pong[id], h.newDevices[id])
	}
	// The capture switched a virtual CUxD switch, dimmer and blind and set
	// each back. A dimmer or blind reports SET_STATE beside LEVEL, and the
	// BIN-RPC double of 0.3 arrives as its nearest mantissa/exponent value.
	want := []string{
		"STATE=true", "STATE=false",
		"SET_STATE=0.5", "LEVEL=0.5", "SET_STATE=0", "LEVEL=0",
		"SET_STATE=0.2999999998137355", "LEVEL=0.2999999998137355", "SET_STATE=0", "LEVEL=0",
	}
	if got := h.values["hmrpc-capture-CUxD"]; !slices.Equal(got, want) {
		t.Errorf("CUxD events %q\nwant %q", got, want)
	}
}

// TestGoldenCUxDCallsBackOnlyOverBINRPC pins that CUxD, registered with an
// http:// URL, never called back: the corpus holds its init over BIN-RPC
// for both URL kinds, and callbacks only from the xmlrpc_bin:// round.
func TestGoldenCUxDCallsBackOnlyOverBINRPC(t *testing.T) {
	var inits int
	for _, e := range goldenOf(t, "binrpc") {
		if e.Target == "CUxD" && e.Name == "init_xmlrpc" && e.Error == "" {
			inits++
		}
	}
	if inits != 1 {
		t.Fatalf("CUxD init with an http:// URL recorded %d times", inits)
	}
	for _, e := range goldenOf(t, "callback-xmlrpc") {
		if e.Target == "CUxD" {
			t.Fatalf("CUxD called back over XML-RPC: %s", e.Name)
		}
	}
}

// TestGoldenHmIPProcessesIgnoreTheBinScheme pins what the HmIP-RF and
// VirtualDevices processes did with an xmlrpc_bin:// callback URL: they
// accepted the init and then called back with XML-RPC over HTTP, so a
// BIN-RPC callback server never hears from them.
func TestGoldenHmIPProcessesIgnoreTheBinScheme(t *testing.T) {
	targets := map[string]bool{}
	for _, e := range goldenOf(t, "callback-binrpc") {
		raw := mustBytes(t, e.Request)
		if e.Method != "not_binrpc" {
			if e.Target != "BidCoS-RF" && e.Target != "CUxD" {
				t.Errorf("%s sent a BIN-RPC callback", e.Target)
			}
			continue
		}
		if !bytes.HasPrefix(raw, []byte("POST ")) {
			t.Errorf("%s/%s: % x is not an HTTP request", e.Target, e.Name, raw)
		}
		targets[e.Target] = true
	}
	if !targets["HmIP-RF"] || !targets["VirtualDevices"] {
		t.Fatalf("HTTP callbacks on the bin URL from %v", targets)
	}
}

// ReGaHss serves the callback interface on its XML-RPC port (1999, TLS
// 41999), the endpoint the interface processes call for the CCU itself.
// The lists differ, pinned here so a change on either side shows:
// ReGaHss lists reportValueUsage, which this package does not serve; this
// package also serves readdedDevice, error and firmwareUpdateStatusChanged,
// and its mux adds system.methodSignature.
func TestGoldenReGaHssCallbackMethods(t *testing.T) {
	t.Parallel()
	raw, err := fs.ReadFile(hmrpctest.Golden(), "xmlrpc/ReGaHss/system.listMethods.response")
	if err != nil {
		t.Fatal(err)
	}
	mr, err := xmlrpc.DecodeResponse(bytes.NewReader(raw))
	if err != nil || len(mr.Params) != 1 {
		t.Fatal(err, mr)
	}
	list, ok := mr.Params[0].(value.Array)
	if !ok {
		t.Fatalf("%T", mr.Params[0])
	}
	rega := make([]string, 0, len(list))
	for _, v := range list {
		rega = append(rega, string(v.(value.String)))
	}
	ours := callback.NewMux(callback.Unimplemented{}).Methods()
	var onlyReGa, onlyOurs []string
	for _, m := range rega {
		if !slices.Contains(ours, m) {
			onlyReGa = append(onlyReGa, m)
		}
	}
	for _, m := range ours {
		if !slices.Contains(rega, m) {
			onlyOurs = append(onlyOurs, m)
		}
	}
	slices.Sort(onlyReGa)
	slices.Sort(onlyOurs)
	if want := []string{"reportValueUsage"}; !slices.Equal(onlyReGa, want) {
		t.Errorf("only ReGaHss serves %v, want %v", onlyReGa, want)
	}
	if want := []string{"error", "firmwareUpdateStatusChanged", "readdedDevice", "system.methodSignature"}; !slices.Equal(onlyOurs, want) {
		t.Errorf("only this package serves %v, want %v", onlyOurs, want)
	}
}
