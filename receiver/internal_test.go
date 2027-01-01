// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver

import (
	"context"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"
)

type fakeAddr string

func (a fakeAddr) Network() string { return "tcp" }
func (a fakeAddr) String() string  { return string(a) }

func TestPeerAllowed(t *testing.T) {
	lan := func() []netip.Prefix { return []netip.Prefix{netip.MustParsePrefix("192.168.1.0/24")} }
	none := func() []netip.Prefix { return nil }
	for _, tc := range []struct {
		allow  func() []netip.Prefix
		remote string
		want   bool
	}{
		{nil, "203.0.113.1:1", true},
		{none, "203.0.113.1:1", true},
		{lan, "192.168.1.20:4000", true},
		{lan, "[::ffff:192.168.1.20]:4000", true},
		{lan, "192.168.2.20:4000", false},
		{lan, "no-port", false},
		{lan, "host.example:1", false},
	} {
		if got := peerAllowed(tc.allow, fakeAddr(tc.remote)); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.remote, got, tc.want)
		}
	}
}

func TestRemoteAddrPortIsUnmapped(t *testing.T) {
	for _, tc := range []struct {
		remote net.Addr
		want   netip.AddrPort
	}{
		{fakeAddr("192.168.1.20:4000"), netip.MustParseAddrPort("192.168.1.20:4000")},
		{fakeAddr("[::ffff:192.168.1.20]:4000"), netip.MustParseAddrPort("192.168.1.20:4000")},
		{fakeAddr("[fe80::1]:4000"), netip.MustParseAddrPort("[fe80::1]:4000")},
		{&net.TCPAddr{IP: net.ParseIP("::ffff:10.0.0.1"), Port: 2001}, netip.MustParseAddrPort("10.0.0.1:2001")},
		{fakeAddr("no-port"), netip.AddrPort{}},
		{fakeAddr("host.example:1"), netip.AddrPort{}},
	} {
		if got := remoteAddrPort(tc.remote); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.remote, got, tc.want)
		}
	}
	// Without an observer the refusal hook is a no-op, never nil.
	(&Receiver{}).refusedFunc(nil, ListenerXMLRPC)(fakeAddr("192.0.2.1:1"))
}

func TestListenerKindString(t *testing.T) {
	for k, want := range map[ListenerKind]string{ListenerXMLRPC: "xmlrpc", ListenerBINRPC: "binrpc", 0: "unknown"} {
		if got := k.String(); got != want {
			t.Errorf("%d: %q, want %q", k, got, want)
		}
	}
}

func TestAddrPortOfANonTCPListener(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "unix", t.TempDir()+"/s")
	if err != nil {
		t.Skip("no unix sockets:", err)
	}
	defer func() { _ = ln.Close() }()
	if a := addrPort(ln); a.IsValid() {
		t.Errorf("addrPort %v, want zero", a)
	}
}

// TestListenerThatStopsOnItsOwnIsReported closes the BIN-RPC socket under
// the serving loop: Close must report that the listener had stopped.
func TestListenerThatStopsOnItsOwnIsReported(t *testing.T) {
	r, err := New(Config{BINRPC: &Listen{Host: "127.0.0.1"}, XMLRPC: &Listen{Host: "127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = r.binrpcLn.Close()
	_ = r.xmlrpcLn.Close()
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.mu.RLock()
		n := len(r.serveErrs)
		r.mu.RUnlock()
		if n == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d listener failures recorded, want 2", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	err = r.Close()
	if err == nil || !strings.Contains(err.Error(), "binrpc") || !strings.Contains(err.Error(), "xmlrpc") {
		t.Errorf("Close: %v, want both listener failures", err)
	}
}
