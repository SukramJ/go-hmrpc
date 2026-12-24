// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/receiver"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// rec records the callbacks one route received.
type rec struct {
	callback.Unimplemented
	mu         sync.Mutex
	events     []string // "<id> <address> <parameter>=<value>"
	newDevices map[string]int
	fail       error
	block      bool
}

func newRec() *rec { return &rec{newDevices: map[string]int{}} }

func (r *rec) Event(ctx context.Context, id, address, parameter string, v value.Value) error {
	if r.block {
		<-ctx.Done()
		return ctx.Err()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, id+" "+address+" "+parameter+"="+value.Format(v))
	return r.fail
}

func (r *rec) NewDevices(_ context.Context, id string, d []value.Value) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.newDevices[id] += len(d)
	return nil
}

func (r *rec) ListDevices(context.Context, string) ([]value.Value, error) {
	return []value.Value{}, nil
}

func (r *rec) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

func local() *receiver.Listen { return &receiver.Listen{Host: "127.0.0.1"} }

// start returns a started receiver closed at the end of the test.
func start(t *testing.T, cfg receiver.Config) *receiver.Receiver {
	t.Helper()
	r, err := receiver.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func xmlClient(t *testing.T, r *receiver.Receiver, name string) *xmlrpc.Client {
	t.Helper()
	u, err := r.XMLRPCURL("127.0.0.1", name)
	if err != nil {
		t.Fatal(err)
	}
	c, err := xmlrpc.NewClient(u)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func binClient(t *testing.T, r *receiver.Receiver) *binrpc.Client {
	t.Helper()
	c, err := binrpc.NewClient(r.BINRPCAddr().String(), binrpc.WithIOTimeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func event(ctx context.Context, c hmrpc.Caller, id, addr string) error {
	_, err := c.Call(ctx, "event", value.String(id), value.String(addr), value.String("STATE"), value.Bool(true))
	return err
}

func TestXMLRPCRoutesByPath(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local()})
	a, b := newRec(), newRec()
	if err := r.Register("ccu-a", a); err != nil {
		t.Fatal(err)
	}
	if err := r.Register("ccu_b", b); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := event(ctx, xmlClient(t, r, "ccu-a"), "ccu-a-HmIP-RF", "A:1"); err != nil {
		t.Fatal(err)
	}
	if err := event(ctx, xmlClient(t, r, "ccu_b"), "ccu_b-BidCos-RF", "B:1"); err != nil {
		t.Fatal(err)
	}
	if got, want := a.got(), []string{"ccu-a-HmIP-RF A:1 STATE=true"}; !slices.Equal(got, want) {
		t.Errorf("route ccu-a got %q, want %q", got, want)
	}
	if got, want := b.got(), []string{"ccu_b-BidCos-RF B:1 STATE=true"}; !slices.Equal(got, want) {
		t.Errorf("route ccu_b got %q, want %q", got, want)
	}

	// A deregistered route is gone at once.
	r.Deregister("ccu-a")
	if err := event(ctx, xmlClient(t, r, "ccu-a"), "x", "A:2"); err == nil {
		t.Error("call on a deregistered route succeeded")
	}
	s := r.Stats()
	if s.XMLRPCRequests != 3 || s.XMLRPCUnroutable != 1 || !slices.Equal(s.XMLRPCRoutes, []string{"ccu_b"}) {
		t.Errorf("stats %+v", s)
	}
}

// eventCall is an XML-RPC event callback.
const eventCall = `<?xml version="1.0"?><methodCall><methodName>event</methodName><params>` +
	`<param><value>id</value></param><param><value>A:1</value></param>` +
	`<param><value>STATE</value></param><param><value><boolean>1</boolean></value></param>` +
	`</params></methodCall>`

func post(t *testing.T, r *receiver.Receiver, path string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		"http://"+r.XMLRPCAddr().String()+path, strings.NewReader(eventCall))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode
}

func TestXMLRPCRefusesPathsThatAreNotOneValidSegment(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local()})
	a := newRec()
	if err := r.Register("ccu1", a); err != nil {
		t.Fatal(err)
	}
	if err := r.Register("ccu2", newRec()); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"/RPC2/", "/RPC2/ccu1/x", "/RPC2/ccu1%2fx", "/RPC2/%2e%2e", "/RPC2/ccu3", "/", "/RPC2", "/health"} {
		if code := post(t, r, p); code != http.StatusNotFound {
			t.Errorf("%s: status %d, want 404", p, code)
		}
	}
	if code := post(t, r, "/RPC2/ccu1"); code != http.StatusOK {
		t.Errorf("/RPC2/ccu1: status %d", code)
	}
	if n := len(a.got()); n != 1 {
		t.Errorf("ccu1 got %d events, want 1", n)
	}
}

func TestXMLRPCBareRootGoesToTheOnlyRoute(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local()})
	a := newRec()
	if err := r.Register("ccu1", a); err != nil {
		t.Fatal(err)
	}
	if code := post(t, r, "/"); code != http.StatusOK || len(a.got()) != 1 {
		t.Fatalf("bare root with one route: status %d, %d events", code, len(a.got()))
	}
	if err := r.Register("ccu2", newRec()); err != nil {
		t.Fatal(err)
	}
	if code := post(t, r, "/"); code != http.StatusNotFound {
		t.Errorf("bare root with two routes: status %d, want 404", code)
	}
}

func TestXMLRPCFallbackServesOtherPaths(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local(), Fallback: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})})
	if code := post(t, r, "/health"); code != http.StatusTeapot {
		t.Errorf("/health: status %d, want the fallback's 418", code)
	}
	if code := post(t, r, "/RPC2/none"); code != http.StatusNotFound {
		t.Errorf("/RPC2/none: status %d, want 404 from the router", code)
	}
}

func TestBINRPCRoutesByInterfaceID(t *testing.T) {
	r := start(t, receiver.Config{BINRPC: local()})
	a, b := newRec(), newRec()
	if err := r.RegisterBINRPC("ccu1-CUxD", a); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterBINRPC("ccu2-CUxD", b); err != nil {
		t.Fatal(err)
	}
	c := binClient(t, r)
	ctx := context.Background()
	if err := event(ctx, c, "ccu1-CUxD", "CUX:1"); err != nil {
		t.Fatal(err)
	}
	if err := event(ctx, c, "ccu2-CUxD", "CUX:2"); err != nil {
		t.Fatal(err)
	}
	if got := a.got(); !slices.Equal(got, []string{"ccu1-CUxD CUX:1 STATE=true"}) {
		t.Errorf("ccu1-CUxD got %q", got)
	}
	if got := b.got(); !slices.Equal(got, []string{"ccu2-CUxD CUX:2 STATE=true"}) {
		t.Errorf("ccu2-CUxD got %q", got)
	}

	for _, tc := range []struct {
		name   string
		params []value.Value
		want   string
	}{
		{"unknown id", []value.Value{value.String("other"), value.String("A"), value.String("P"), value.Int(1)}, "no route registered: other"},
		{"no params", nil, "missing interface_id"},
		{"id not a string", []value.Value{value.Int(1)}, "first arg must be interface_id"},
	} {
		_, err := c.Call(ctx, "event", tc.params...)
		f, ok := errors.AsType[*hmrpc.Fault](err)
		if !ok || f.Code != hmrpc.FaultGeneral || !strings.Contains(f.Message, tc.want) {
			t.Errorf("%s: %v, want fault -1 containing %q", tc.name, err, tc.want)
		}
	}
	if s := r.Stats(); s.BINRPCCalls != 5 || s.BINRPCUnroutable != 3 {
		t.Errorf("stats %+v", s)
	}

	r.DeregisterBINRPC("ccu1-CUxD")
	if err := event(ctx, c, "ccu1-CUxD", "CUX:1"); err == nil {
		t.Error("call to a deregistered interface id succeeded")
	}
}

// TestBINRPCMulticallRoutesEachEntry sends one batch whose entries belong to
// different interface ids: each must reach its own route, and an entry for
// an unknown id must fail alone.
func TestBINRPCMulticallRoutesEachEntry(t *testing.T) {
	r := start(t, receiver.Config{BINRPC: local()})
	a, b := newRec(), newRec()
	if err := r.RegisterBINRPC("ccu1-CUxD", a); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterBINRPC("ccu2-CUxD", b); err != nil {
		t.Fatal(err)
	}
	ev := func(id, addr string) hmrpc.MulticallCall {
		return hmrpc.MulticallCall{Method: "event", Params: []value.Value{
			value.String(id), value.String(addr), value.String("LEVEL"), value.Double(0.5),
		}}
	}
	res, err := hmrpc.Multicall(context.Background(), binClient(t, r), []hmrpc.MulticallCall{
		ev("ccu1-CUxD", "CUX:1"), ev("ccu2-CUxD", "CUX:2"), ev("nobody", "CUX:3"), ev("ccu1-CUxD", "CUX:4"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 4 || res[0].Err != nil || res[1].Err != nil || res[3].Err != nil || res[2].Err == nil {
		t.Fatalf("results %+v", res)
	}
	if res[0].Value != value.Bool(true) {
		t.Errorf("void sub-call answered %v, want true", res[0].Value)
	}
	if got, want := a.got(), []string{"ccu1-CUxD CUX:1 LEVEL=0.5", "ccu1-CUxD CUX:4 LEVEL=0.5"}; !slices.Equal(got, want) {
		t.Errorf("ccu1-CUxD got %q, want %q", got, want)
	}
	if got, want := b.got(), []string{"ccu2-CUxD CUX:2 LEVEL=0.5"}; !slices.Equal(got, want) {
		t.Errorf("ccu2-CUxD got %q, want %q", got, want)
	}
}

func TestBINRPCMulticallMalformed(t *testing.T) {
	r := start(t, receiver.Config{BINRPC: local()})
	c := binClient(t, r)
	ctx := context.Background()
	entry := func(m ...value.Member) value.Value { return value.Struct{Members: m} }
	badParams := entry(
		value.Member{Name: "methodName", Value: value.String("event")},
		value.Member{Name: "params", Value: value.Int(1)},
	)
	for _, tc := range []struct {
		name   string
		params []value.Value
	}{
		{"no params", nil},
		{"not an array", []value.Value{value.Int(1)}},
		{"entry not a struct", []value.Value{value.Array{value.Int(1)}}},
		{"no methodName", []value.Value{value.Array{entry(value.Member{Name: "params", Value: value.Array{}})}}},
		{"methodName not a string", []value.Value{value.Array{entry(value.Member{Name: "methodName", Value: value.Int(1)})}}},
		{"params not an array", []value.Value{value.Array{badParams}}},
	} {
		if _, err := c.Call(ctx, "system.multicall", tc.params...); err == nil {
			t.Errorf("%s: accepted", tc.name)
		}
	}
	// An entry without params is a call without parameters, refused for
	// its missing interface id alone.
	res, err := c.Call(ctx, "system.multicall", value.Array{entry(value.Member{Name: "methodName", Value: value.String("event")})})
	if err != nil {
		t.Fatal(err)
	}
	if arr, _ := value.AsArray(res); len(arr) != 1 || !strings.Contains(value.Format(arr[0]), "missing interface_id") {
		t.Errorf("answer %s", value.Format(res))
	}
}

func TestBINRPCIntrospectionNeedsNoInterfaceID(t *testing.T) {
	r := start(t, receiver.Config{BINRPC: local()})
	res, err := binClient(t, r).Call(context.Background(), "system.listMethods")
	if err != nil {
		t.Fatal(err)
	}
	names, err := value.AsStrings(res)
	if err != nil {
		t.Fatal(err)
	}
	if want := callback.NewMux(callback.Unimplemented{}).Methods(); !slices.Equal(names, want) {
		t.Errorf("system.listMethods %q, want %q", names, want)
	}
}

// listenerPort returns a port bound on 127.0.0.1 and held until the test ends.
func listenerPort(t *testing.T) int {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().(*net.TCPAddr).Port
}

// TestPortRangeReportsTheEffectivePort holds the first port of a range: the
// receiver must bind a later one, report it, and announce it in the URL a
// client then reaches.
func TestPortRangeReportsTheEffectivePort(t *testing.T) {
	px, pb := listenerPort(t), listenerPort(t)
	r := start(t, receiver.Config{
		XMLRPC: &receiver.Listen{Host: "127.0.0.1", Port: 1, PortRange: &receiver.PortRange{Lo: px, Hi: min(px+50, 65535)}},
		BINRPC: &receiver.Listen{Host: "127.0.0.1", PortRange: &receiver.PortRange{Lo: pb, Hi: min(pb+50, 65535)}},
	})
	if got := int(r.XMLRPCAddr().Port()); got <= px || got > px+50 {
		t.Errorf("xmlrpc port %d, want within (%d, %d]", got, px, px+50)
	}
	if got := int(r.BINRPCAddr().Port()); got <= pb || got > pb+50 {
		t.Errorf("binrpc port %d, want within (%d, %d]", got, pb, pb+50)
	}
	a, b := newRec(), newRec()
	if err := r.Register("ccu1", a); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterBINRPC("ccu1-CUxD", b); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := event(ctx, xmlClient(t, r, "ccu1"), "ccu1-HmIP-RF", "A:1"); err != nil {
		t.Fatal(err)
	}
	u, err := r.BINRPCURL("127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	c, err := binrpc.NewClient(strings.TrimPrefix(u, "xmlrpc_bin://"), binrpc.WithIOTimeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := event(ctx, c, "ccu1-CUxD", "CUX:1"); err != nil {
		t.Fatal(err)
	}
	if len(a.got()) != 1 || len(b.got()) != 1 {
		t.Errorf("events %q, %q", a.got(), b.got())
	}
}

func TestPortRangeExhausted(t *testing.T) {
	p := listenerPort(t)
	_, err := receiver.New(receiver.Config{BINRPC: &receiver.Listen{Host: "127.0.0.1", PortRange: &receiver.PortRange{Lo: p, Hi: p}}})
	if !errors.Is(err, receiver.ErrNoPortInRange) {
		t.Errorf("err %v, want ErrNoPortInRange", err)
	}
}

func TestPortZeroBindsAnEphemeralPort(t *testing.T) {
	r, err := receiver.New(receiver.Config{XMLRPC: local(), BINRPC: local()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = r.Close() }()
	if r.XMLRPCAddr().Port() == 0 || r.BINRPCAddr().Port() == 0 || r.XMLRPCAddr() == r.BINRPCAddr() {
		t.Errorf("addresses %v, %v", r.XMLRPCAddr(), r.BINRPCAddr())
	}
}

func TestFixedPortInUseReleasesTheOtherListener(t *testing.T) {
	pb := listenerPort(t)
	free := freePort(t)
	_, err := receiver.New(receiver.Config{
		XMLRPC: &receiver.Listen{Host: "127.0.0.1", Port: free},
		BINRPC: &receiver.Listen{Host: "127.0.0.1", Port: pb},
	})
	if err == nil {
		t.Fatal("bound a port in use")
	}
	// The XML-RPC port bound before the failure is free again.
	r, err := receiver.New(receiver.Config{XMLRPC: &receiver.Listen{Host: "127.0.0.1", Port: free}})
	if err != nil {
		t.Fatalf("port %d not released: %v", free, err)
	}
	if int(r.XMLRPCAddr().Port()) != free {
		t.Errorf("port %v, want %d", r.XMLRPCAddr(), free)
	}
	_ = r.Close()
}

func freePort(t *testing.T) int {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return p
}

func TestConfigValidation(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  receiver.Config
	}{
		{"no listener", receiver.Config{}},
		{"negative port", receiver.Config{XMLRPC: &receiver.Listen{Port: -1}}},
		{"port too large", receiver.Config{BINRPC: &receiver.Listen{Port: 65536}}},
		{"range reversed", receiver.Config{XMLRPC: &receiver.Listen{PortRange: &receiver.PortRange{Lo: 9000, Hi: 8999}}}},
		{"range from zero", receiver.Config{XMLRPC: &receiver.Listen{PortRange: &receiver.PortRange{Lo: 0, Hi: 10}}}},
		{"range too large", receiver.Config{BINRPC: &receiver.Listen{PortRange: &receiver.PortRange{Lo: 1, Hi: 65536}}}},
		{"bad host", receiver.Config{XMLRPC: &receiver.Listen{Host: "no such host."}}},
	} {
		if r, err := receiver.New(tc.cfg); err == nil {
			_ = r.Close()
			t.Errorf("%s: accepted", tc.name)
		}
	}
}

// TestPeerAllowlistIsReadPerConnection starts with an allow-list that
// excludes loopback, then changes it while the receiver runs.
func TestPeerAllowlistIsReadPerConnection(t *testing.T) {
	var allowLoopback atomic.Bool
	allow := func() []netip.Prefix {
		if allowLoopback.Load() {
			return []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}
		}
		return []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}
	}
	r := start(t, receiver.Config{XMLRPC: local(), BINRPC: local(), PeerAllowlist: allow})
	if err := r.Register("ccu1", newRec()); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterBINRPC("ccu1-CUxD", newRec()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	xc, bc := xmlClient(t, r, "ccu1"), binClient(t, r)
	if err := event(ctx, xc, "ccu1-HmIP-RF", "A:1"); err == nil {
		t.Error("xmlrpc: refused peer was served")
	}
	if err := event(ctx, bc, "ccu1-CUxD", "A:1"); err == nil {
		t.Error("binrpc: refused peer was served")
	}
	allowLoopback.Store(true)
	if err := event(ctx, xc, "ccu1-HmIP-RF", "A:1"); err != nil {
		t.Errorf("xmlrpc: admitted peer refused: %v", err)
	}
	if err := event(ctx, bc, "ccu1-CUxD", "A:1"); err != nil {
		t.Errorf("binrpc: admitted peer refused: %v", err)
	}
}

// TestOnPeerRefusedReportsEveryRefusalOnBothListeners opens refused
// connections to each listener: each is reported once, with the listener
// and the peer's own address; an admitted call afterwards reports nothing.
func TestOnPeerRefusedReportsEveryRefusalOnBothListeners(t *testing.T) {
	var (
		mu      sync.Mutex
		refused []receiver.RefusedPeer
	)
	var allowLoopback atomic.Bool
	allow := func() []netip.Prefix {
		if allowLoopback.Load() {
			return []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}
		}
		return []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")}
	}
	r := start(t, receiver.Config{
		XMLRPC: local(), BINRPC: local(), PeerAllowlist: allow,
		OnPeerRefused: func(p receiver.RefusedPeer) {
			mu.Lock()
			refused = append(refused, p)
			mu.Unlock()
		},
	})
	reported := func() []receiver.RefusedPeer {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(refused)
	}
	// dial opens a connection and waits until the receiver has closed it.
	dial := func(addr netip.AddrPort) netip.AddrPort {
		t.Helper()
		var d net.Dialer
		c, err := d.DialContext(context.Background(), "tcp", addr.String())
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = c.Close() }()
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		if n, err := c.Read(make([]byte, 1)); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("refused connection read %d bytes, err %v; want EOF", n, err)
		}
		return c.LocalAddr().(*net.TCPAddr).AddrPort()
	}
	before := time.Now()
	want := []receiver.RefusedPeer{
		{Remote: dial(r.XMLRPCAddr()), Listener: receiver.ListenerXMLRPC},
		{Remote: dial(r.BINRPCAddr()), Listener: receiver.ListenerBINRPC},
		{Remote: dial(r.XMLRPCAddr()), Listener: receiver.ListenerXMLRPC},
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(reported()) < len(want) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	got := reported()
	if len(got) != len(want) {
		t.Fatalf("reported %d refusals, want %d: %+v", len(got), len(want), got)
	}
	for i, g := range got {
		if g.Remote != want[i].Remote || g.Listener != want[i].Listener {
			t.Errorf("refusal %d = %v on %s, want %v on %s", i, g.Remote, g.Listener, want[i].Remote, want[i].Listener)
		}
		if g.Time.Before(before) || g.Time.After(time.Now()) {
			t.Errorf("refusal %d at %v, outside the test", i, g.Time)
		}
	}

	// Admitted peers are not reported.
	allowLoopback.Store(true)
	if err := r.RegisterBINRPC("ccu1-CUxD", newRec()); err != nil {
		t.Fatal(err)
	}
	if err := r.Register("ccu1", newRec()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := event(ctx, xmlClient(t, r, "ccu1"), "ccu1-HmIP-RF", "A:1"); err != nil {
		t.Fatal(err)
	}
	if err := event(ctx, binClient(t, r), "ccu1-CUxD", "A:1"); err != nil {
		t.Fatal(err)
	}
	if n := len(reported()); n != len(want) {
		t.Fatalf("admitted peers reported: %d refusals, want %d", n, len(want))
	}
}

// TestRefusedPeerWithoutObserverIsStillRefused is the control of the test
// above: without OnPeerRefused the refusal works as before.
func TestRefusedPeerWithoutObserverIsStillRefused(t *testing.T) {
	allow := func() []netip.Prefix { return []netip.Prefix{netip.MustParsePrefix("192.0.2.0/24")} }
	r := start(t, receiver.Config{XMLRPC: local(), BINRPC: local(), PeerAllowlist: allow})
	if err := r.Register("ccu1", newRec()); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterBINRPC("ccu1-CUxD", newRec()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := event(ctx, xmlClient(t, r, "ccu1"), "ccu1-HmIP-RF", "A:1"); err == nil {
		t.Error("xmlrpc: refused peer was served")
	}
	if err := event(ctx, binClient(t, r), "ccu1-CUxD", "A:1"); err == nil {
		t.Error("binrpc: refused peer was served")
	}
}

// TestMaxConnectionsCapsTheXMLRPCListener holds the only slot with an idle
// connection: a call must wait until it is closed.
func TestMaxConnectionsCapsTheXMLRPCListener(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local(), MaxConnections: 1})
	if err := r.Register("ccu1", newRec()); err != nil {
		t.Fatal(err)
	}
	var d net.Dialer
	hold, err := d.DialContext(context.Background(), "tcp", r.XMLRPCAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	xc := xmlClient(t, r, "ccu1")
	short, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := event(short, xc, "id", "A:1"); err == nil {
		t.Fatal("call served while the only slot was held")
	}
	_ = hold.Close()
	ctx, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	if err := event(ctx, xc, "id", "A:1"); err != nil {
		t.Errorf("call after the slot was freed: %v", err)
	}
	// A Close while Accept waits for a slot must not hang.
	hold2, err := d.DialContext(context.Background(), "tcp", r.XMLRPCAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold2.Close() }()
	done := make(chan error, 1)
	go func() { done <- r.Close() }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close hangs with every slot held")
	}
}

type obsCall struct {
	route, method string
	err           bool
}

type observer struct {
	mu       sync.Mutex
	started  []string
	finished []obsCall
}

func (o *observer) CallbackStarted(route, method string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.started = append(o.started, route+" "+method)
}

func (o *observer) CallbackFinished(route, method string, _ time.Duration, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.finished = append(o.finished, obsCall{route, method, err != nil})
}

func TestObserverSeesEveryRoutedCall(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local(), BINRPC: local()})
	ox, ob := &observer{}, &observer{}
	failing := newRec()
	failing.fail = errors.New("refused")
	if err := r.Register("ccu1", failing, receiver.WithObserver(ox)); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterBINRPC("ccu1-CUxD", newRec(), receiver.WithObserver(ob)); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := event(ctx, xmlClient(t, r, "ccu1"), "ccu1-HmIP-RF", "A:1"); err == nil {
		t.Error("failing handler answered without a fault")
	}
	ev := hmrpc.MulticallCall{Method: "event", Params: []value.Value{
		value.String("ccu1-CUxD"), value.String("CUX:1"), value.String("STATE"), value.Bool(true),
	}}
	unrouted := hmrpc.MulticallCall{Method: "event", Params: []value.Value{
		value.String("nobody"), value.String("CUX:1"), value.String("STATE"), value.Bool(true),
	}}
	if _, err := hmrpc.Multicall(ctx, binClient(t, r), []hmrpc.MulticallCall{ev, unrouted, ev}); err != nil {
		t.Fatal(err)
	}
	if want := []string{"ccu1 event"}; !slices.Equal(ox.started, want) {
		t.Errorf("xmlrpc started %q, want %q", ox.started, want)
	}
	if want := []obsCall{{"ccu1", "event", true}}; !slices.Equal(ox.finished, want) {
		t.Errorf("xmlrpc finished %+v, want %+v", ox.finished, want)
	}
	if want := []string{"ccu1-CUxD event", "ccu1-CUxD event"}; !slices.Equal(ob.started, want) {
		t.Errorf("binrpc started %q, want %q", ob.started, want)
	}
	if want := []obsCall{{"ccu1-CUxD", "event", false}, {"ccu1-CUxD", "event", false}}; !slices.Equal(ob.finished, want) {
		t.Errorf("binrpc finished %+v, want %+v", ob.finished, want)
	}
}

func TestRegisterErrors(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local()})
	for _, n := range []string{"", "a/b", "a.b", "..", "ccu 1", "ccü"} {
		if err := r.Register(n, newRec()); !errors.Is(err, receiver.ErrInvalidName) {
			t.Errorf("Register(%q): %v, want ErrInvalidName", n, err)
		}
	}
	if err := r.Register("ccu1", newRec()); err != nil {
		t.Fatal(err)
	}
	if err := r.Register("ccu1", newRec()); !errors.Is(err, receiver.ErrRouteExists) {
		t.Errorf("duplicate: %v, want ErrRouteExists", err)
	}
	if err := r.RegisterBINRPC("ccu1-CUxD", newRec()); !errors.Is(err, receiver.ErrListenerDisabled) {
		t.Errorf("RegisterBINRPC without listener: %v", err)
	}
	if _, err := r.BINRPCURL("127.0.0.1"); !errors.Is(err, receiver.ErrListenerDisabled) {
		t.Errorf("BINRPCURL without listener: %v", err)
	}

	rb := start(t, receiver.Config{BINRPC: local()})
	if err := rb.RegisterBINRPC("", newRec()); !errors.Is(err, receiver.ErrInvalidName) {
		t.Errorf("empty interface id: %v", err)
	}
	if err := rb.RegisterBINRPC("x", newRec()); err != nil {
		t.Fatal(err)
	}
	if err := rb.RegisterBINRPC("x", newRec()); !errors.Is(err, receiver.ErrRouteExists) {
		t.Errorf("duplicate interface id: %v", err)
	}
	if err := rb.Register("ccu1", newRec()); !errors.Is(err, receiver.ErrListenerDisabled) {
		t.Errorf("Register without listener: %v", err)
	}
	if _, err := rb.XMLRPCURL("h", "ccu1"); !errors.Is(err, receiver.ErrListenerDisabled) {
		t.Errorf("XMLRPCURL without listener: %v", err)
	}
}

func TestCallbackURLs(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local(), BINRPC: local(), AdvertisedHost: "192.0.2.7"})
	xp, bp := strconv.Itoa(int(r.XMLRPCAddr().Port())), strconv.Itoa(int(r.BINRPCAddr().Port()))
	for _, tc := range []struct {
		got  func() (string, error)
		want string
	}{
		{func() (string, error) { return r.XMLRPCURL("", "ccu1") }, "http://192.0.2.7:" + xp + "/RPC2/ccu1"},
		{func() (string, error) { return r.XMLRPCURL("10.0.0.2", "ccu1") }, "http://10.0.0.2:" + xp + "/RPC2/ccu1"},
		{func() (string, error) { return r.XMLRPCURL("fd00::1", "ccu1") }, "http://[fd00::1]:" + xp + "/RPC2/ccu1"},
		{func() (string, error) { return r.BINRPCURL("") }, "xmlrpc_bin://192.0.2.7:" + bp},
		{func() (string, error) { return r.BINRPCURL("loom.local") }, "xmlrpc_bin://loom.local:" + bp},
	} {
		if got, err := tc.got(); err != nil || got != tc.want {
			t.Errorf("got %q, %v; want %q", got, err, tc.want)
		}
	}
	if _, err := r.XMLRPCURL("h", "a/b"); !errors.Is(err, receiver.ErrInvalidName) {
		t.Errorf("invalid name: %v", err)
	}

	bare := start(t, receiver.Config{XMLRPC: local(), BINRPC: local()})
	if _, err := bare.XMLRPCURL("", "ccu1"); !errors.Is(err, receiver.ErrNoHost) {
		t.Errorf("xmlrpc without host: %v", err)
	}
	if _, err := bare.BINRPCURL(""); !errors.Is(err, receiver.ErrNoHost) {
		t.Errorf("binrpc without host: %v", err)
	}
}

func TestAdvertisedHost(t *testing.T) {
	ctx := context.Background()
	fixed := start(t, receiver.Config{XMLRPC: local(), AdvertisedHost: "192.0.2.7"})
	if got := fixed.AdvertisedHost(ctx, "127.0.0.1"); got != "192.0.2.7" {
		t.Errorf("configured host: %q", got)
	}
	r := start(t, receiver.Config{XMLRPC: local()})
	if got := r.AdvertisedHost(ctx, "127.0.0.1"); got != "127.0.0.1" {
		t.Errorf("toward loopback: %q, want 127.0.0.1", got)
	}
	for _, peer := range []string{"127.0.0.1:2001", "[::1]:2001"} {
		want := "127.0.0.1"
		if peer[0] == '[' {
			want = "::1"
		}
		if got := r.AdvertisedHost(ctx, peer); got != want {
			t.Errorf("peer as host:port %s: %q, want %s", peer, got, want)
		}
	}
	if got := r.AdvertisedHost(ctx, ""); got != "" {
		t.Errorf("no peer: %q", got)
	}
	if got := r.AdvertisedHost(ctx, "bad host name"); got != "" {
		t.Errorf("unresolvable peer: %q", got)
	}
}

func TestLifecycle(t *testing.T) {
	r, err := receiver.New(receiver.Config{XMLRPC: local(), BINRPC: local()})
	if err != nil {
		t.Fatal(err)
	}
	if r.Stats().Started {
		t.Error("started before Start")
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !r.Stats().Started {
		t.Error("not started after Start")
	}
	if err := r.Start(context.Background()); !errors.Is(err, receiver.ErrStarted) {
		t.Errorf("second Start: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	if err := r.Start(context.Background()); !errors.Is(err, receiver.ErrClosed) {
		t.Errorf("Start after Close: %v", err)
	}
	if r.Stats().Started {
		t.Error("started after Close")
	}
}

// TestCloseWithoutStartReleasesThePorts binds, closes without serving, and
// binds the same ports again.
func TestCloseWithoutStartReleasesThePorts(t *testing.T) {
	r, err := receiver.New(receiver.Config{XMLRPC: local(), BINRPC: local()})
	if err != nil {
		t.Fatal(err)
	}
	xp, bp := int(r.XMLRPCAddr().Port()), int(r.BINRPCAddr().Port())
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := receiver.New(receiver.Config{
		XMLRPC: &receiver.Listen{Host: "127.0.0.1", Port: xp},
		BINRPC: &receiver.Listen{Host: "127.0.0.1", Port: bp},
	})
	if err != nil {
		t.Fatalf("ports not released: %v", err)
	}
	_ = again.Close()
}

func TestStartContextEndStopsTheReceiver(t *testing.T) {
	r, err := receiver.New(receiver.Config{XMLRPC: local(), BINRPC: local()})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := r.Start(ctx); err != nil {
		t.Fatal(err)
	}
	cancel()
	deadline := time.Now().Add(5 * time.Second)
	for r.Stats().Started {
		if time.Now().After(deadline) {
			t.Fatal("receiver still started after its context ended")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := r.Close(); err != nil {
		t.Errorf("Close after context end: %v", err)
	}
	var d net.Dialer
	for _, a := range []netip.AddrPort{r.XMLRPCAddr(), r.BINRPCAddr()} {
		if c, err := d.DialContext(context.Background(), "tcp", a.String()); err == nil {
			_ = c.Close()
			t.Errorf("%v still accepts", a)
		}
	}
}

// TestCloseLeavesNoGoroutine serves traffic on both listeners, closes, and
// waits for the goroutine count to return to where it started.
func TestCloseLeavesNoGoroutine(t *testing.T) {
	before := runtime.NumGoroutine()
	r, err := receiver.New(receiver.Config{XMLRPC: local(), BINRPC: local(), MaxConnections: 4})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := r.Register("ccu1", newRec()); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterBINRPC("ccu1-CUxD", newRec()); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	xc, bc := xmlClient(t, r, "ccu1"), binClient(t, r)
	for i := range 5 {
		if err := event(ctx, xc, "ccu1-HmIP-RF", fmt.Sprint("A:", i)); err != nil {
			t.Fatal(err)
		}
		if err := event(ctx, bc, "ccu1-CUxD", fmt.Sprint("A:", i)); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	http.DefaultClient.CloseIdleConnections()
	deadline := time.Now().Add(5 * time.Second)
	for {
		// The XML-RPC client keeps idle connections of its own; its
		// goroutines end once the server side has closed them.
		if n := runtime.NumGoroutine(); n <= before {
			return
		}
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<16)
			t.Fatalf("goroutines %d after Close, %d before\n%s", runtime.NumGoroutine(), before, buf[:runtime.Stack(buf, true)])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestCloseForcesAHandlerThatOutlivesTheTimeout blocks one handler on each
// listener until its context ends: Close must cut both off after the
// shutdown timeout and say so.
func TestCloseForcesAHandlerThatOutlivesTheTimeout(t *testing.T) {
	r, err := receiver.New(receiver.Config{XMLRPC: local(), BINRPC: local(), ShutdownTimeout: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	blocking := newRec()
	blocking.block = true
	if err := r.Register("ccu1", blocking); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterBINRPC("ccu1-CUxD", blocking); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	ctx := context.Background()
	wg.Go(func() { _ = event(ctx, xmlClient(t, r, "ccu1"), "id", "A:1") })
	wg.Go(func() { _ = event(ctx, binClient(t, r), "ccu1-CUxD", "A:1") })
	deadline := time.Now().Add(5 * time.Second)
	for r.Stats().XMLRPCRequests == 0 || r.Stats().BINRPCCalls == 0 {
		if time.Now().After(deadline) {
			t.Fatal("calls did not arrive")
		}
		time.Sleep(5 * time.Millisecond)
	}
	err = r.Close()
	if err == nil || !strings.Contains(err.Error(), "xmlrpc shutdown") || !strings.Contains(err.Error(), "binrpc shutdown") {
		t.Errorf("Close: %v, want both shutdowns reported as forced", err)
	}
	wg.Wait()
}

func TestXMLRPCRequestLimit(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local(), RequestLimit: 64})
	if err := r.Register("ccu1", newRec()); err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
		"http://"+r.XMLRPCAddr().String()+"/RPC2/ccu1", bytes.NewReader(bytes.Repeat([]byte(" "), 1024)))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status %d, want 400", resp.StatusCode)
	}
}
