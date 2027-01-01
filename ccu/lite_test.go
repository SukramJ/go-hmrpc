// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/occulited"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// fakeBox is an openccu-lite box: an event stream whose frames a test
// sends, and an XML-RPC proxy per interface that answers description
// reads from a table.
type fakeBox struct {
	srv    *httptest.Server
	frames chan string
	drop   chan struct{}
	conns  atomic.Int64
	seq    atomic.Int64
	// queries are the query strings the event stream was opened with.
	queries chan string
	// types: address -> parameter -> TYPE; descs: address -> CHILDREN.
	mu         sync.Mutex
	types      map[string]map[string]string
	children   map[string][]string
	paramReads map[string]int
	calls      []string
	// inventory is the listDevices answer: address -> VERSION; failList
	// makes listDevices fail with a transport error, down every proxy call.
	inventory map[string]int32
	failList  atomic.Int64
	proxyDown atomic.Bool
	// refuse answers the event stream with 401.
	refuse atomic.Bool
	// descDelay is how long a getDeviceDescription takes; descReads counts
	// them, and failDesc fails the next ones with a transport error.
	descDelay atomic.Int64
	descReads atomic.Int64
	failDesc  atomic.Int64
	// holdTypes, when set, holds getParamsetDescription of the addresses
	// that start with holdAddr until it is closed.
	holdTypes chan struct{}
	holdAddr  string
}

func newFakeBox(t *testing.T) *fakeBox {
	t.Helper()
	b := &fakeBox{
		frames: make(chan string, 64), drop: make(chan struct{}, 1), queries: make(chan string, 16),
		types: map[string]map[string]string{}, children: map[string][]string{}, paramReads: map[string]int{},
		inventory: map[string]int32{},
	}
	mux := hmrpc.NewMux()
	mux.Handle("getParamsetDescription", b.paramsetDescription)
	mux.Handle("getDeviceDescription", b.deviceDescription)
	mux.Handle("listDevices", func(context.Context, []value.Value) (value.Value, error) {
		if b.failList.Load() > 0 {
			b.failList.Add(-1)
			return nil, &hmrpc.Fault{Code: -1, Message: "busy"}
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		b.calls = append(b.calls, "listDevices")
		var out value.Array
		for _, a := range slices.Sorted(maps.Keys(b.inventory)) {
			out = append(out, value.Struct{Members: []value.Member{
				{Name: "ADDRESS", Value: value.String(a)}, {Name: "VERSION", Value: value.Int(b.inventory[a])},
			}})
		}
		return out, nil
	})
	mux.Handle("setValue", func(context.Context, []value.Value) (value.Value, error) {
		b.record("setValue")
		return nil, &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "not permitted: setValue needs rpc:operate"}
	})
	mux.Handle("getValue", func(_ context.Context, p []value.Value) (value.Value, error) {
		b.record(fmt.Sprintf("getValue %v", p))
		return value.Bool(true), nil
	})
	x := xmlrpc.NewServer(mux)
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/rpc/v1/events" && b.refuse.Load():
			http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		case r.URL.Path == "/api/rpc/v1/events":
			b.serveEvents(w, r)
		case strings.HasPrefix(r.URL.Path, "/api/rpc/v1/xmlrpc/"):
			if b.proxyDown.Load() {
				http.Error(w, `{"error":"down"}`, http.StatusServiceUnavailable)
				return
			}
			x.ServeHTTP(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *fakeBox) record(s string) {
	b.mu.Lock()
	b.calls = append(b.calls, s)
	b.mu.Unlock()
}

// hello is the first frame of every connection.
func (b *fakeBox) hello(states map[string]string) string {
	type hi struct {
		Name       string `json:"name"`
		State      string `json:"state"`
		Registered bool   `json:"registered"`
	}
	list := make([]hi, 0, len(states))
	for _, n := range slices.Sorted(maps.Keys(states)) {
		list = append(list, hi{Name: n, State: states[n], Registered: true})
	}
	data, _ := json.Marshal(map[string]any{"boot_id": "b", "seq": b.seq.Load(), "interfaces": list, "buffer": map[string]int{"seconds": 60, "events": 100}})
	return b.frame("hello", string(data))
}

func (b *fakeBox) frame(event, data string) string {
	return fmt.Sprintf("id: b-%d\nevent: %s\ndata: %s\n\n", b.seq.Add(1), event, data)
}

func (b *fakeBox) send(event, data string) { b.frames <- b.frame(event, data) }

func (b *fakeBox) serveEvents(w http.ResponseWriter, r *http.Request) {
	b.conns.Add(1)
	select {
	case b.queries <- r.URL.RawQuery:
	default:
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	fl := w.(http.Flusher)
	_, _ = fmt.Fprint(w, ": connected\n\n")
	fl.Flush()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-b.drop:
			return
		case f := <-b.frames:
			_, _ = fmt.Fprint(w, f)
			fl.Flush()
		}
	}
}

func (b *fakeBox) paramsetDescription(_ context.Context, p []value.Value) (value.Value, error) {
	addr, _ := p[0].(value.String)
	if b.holdTypes != nil && strings.HasPrefix(string(addr), b.holdAddr) {
		<-b.holdTypes
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.paramReads[string(addr)]++
	types, ok := b.types[string(addr)]
	if !ok {
		return nil, &hmrpc.Fault{Code: -2, Message: "Invalid device"}
	}
	var s value.Struct
	for name, typ := range types {
		s.Set(name, value.Struct{Members: []value.Member{{Name: "TYPE", Value: value.String(typ)}}})
	}
	return s, nil
}

func (b *fakeBox) deviceDescription(_ context.Context, p []value.Value) (value.Value, error) {
	addr, _ := p[0].(value.String)
	b.descReads.Add(1)
	time.Sleep(time.Duration(b.descDelay.Load()))
	if b.failDesc.Load() > 0 {
		b.failDesc.Add(-1)
		return nil, hmrpc.ErrDropConnection
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	kids := make(value.Array, 0, len(b.children[string(addr)]))
	for _, k := range b.children[string(addr)] {
		kids = append(kids, value.String(k))
	}
	return value.Struct{Members: []value.Member{
		{Name: "ADDRESS", Value: addr},
		{Name: "CHILDREN", Value: kids},
	}}, nil
}

func (b *fakeBox) reads(addr string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.paramReads[addr]
}

// typedRecorder records events with their wire kind and device messages.
type typedRecorder struct {
	callback.Unimplemented
	mu       sync.Mutex
	events   []string
	devices  []string
	firmware []string
}

func (r *typedRecorder) Event(_ context.Context, id, address, parameter string, v value.Value) error {
	r.mu.Lock()
	r.events = append(r.events, fmt.Sprintf("%s %s %s %T(%v)", id, address, parameter, v, v))
	r.mu.Unlock()
	return nil
}

func (r *typedRecorder) NewDevices(_ context.Context, id string, d []value.Value) error {
	var addrs []string
	for _, v := range d {
		if s, ok := v.(value.Struct); ok {
			a, _ := s.Get("ADDRESS")
			addrs = append(addrs, fmt.Sprint(a))
		}
	}
	r.mu.Lock()
	r.devices = append(r.devices, "new "+id+" "+strings.Join(addrs, ","))
	r.mu.Unlock()
	return nil
}

func (r *typedRecorder) DeleteDevices(_ context.Context, id string, a []string) error {
	r.mu.Lock()
	r.devices = append(r.devices, "delete "+id+" "+strings.Join(a, ","))
	r.mu.Unlock()
	return nil
}

func (r *typedRecorder) UpdateDevice(_ context.Context, id, a string, hint int) error {
	r.mu.Lock()
	r.devices = append(r.devices, fmt.Sprintf("update %s %s %d", id, a, hint))
	r.mu.Unlock()
	return nil
}

func (r *typedRecorder) ReplaceDevice(_ context.Context, id, o, n string) error {
	r.mu.Lock()
	r.devices = append(r.devices, "replace "+id+" "+o+">"+n)
	r.mu.Unlock()
	return nil
}

func (r *typedRecorder) FirmwareUpdateStateChanged(_ context.Context, id, a, st string) error {
	r.mu.Lock()
	r.firmware = append(r.firmware, id+" "+a+" "+st)
	r.mu.Unlock()
	return nil
}

func (r *typedRecorder) snapshot() (events, devices, firmware []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events), slices.Clone(r.devices), slices.Clone(r.firmware)
}

func liteConfig(t *testing.T, b *fakeBox, h callback.Handler, w Watcher, ifaces ...string) Config {
	t.Helper()
	client, err := occulited.New(occulited.Config{BaseURL: b.srv.URL, Token: "t"})
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Name: "lite", SystemType: SystemLite, Handler: h, Watcher: w, Policy: fastPolicy(),
		Lite: &Lite{Client: client, Events: occulited.EventsOptions{
			HeartbeatTimeout: 5 * time.Second,
			Backoff:          occulited.Backoff{Initial: 10 * time.Millisecond, Max: 20 * time.Millisecond, Jitter: 0},
		}},
	}
	for _, n := range ifaces {
		cfg.Interfaces = append(cfg.Interfaces, Interface{Name: n})
	}
	return cfg
}

func TestLiteInterfaceConnectsOnHelloAfterBeforeRegister(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	cfg := liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF", "BidCos-RF")
	var hookRan atomic.Bool
	cfg.Hooks.BeforeRegister = func(context.Context) error { hookRan.Store(true); return nil }
	c := startConn(t, cfg)
	if s, _ := c.State("HmIP-RF"); s != StateWaitingForCCU {
		t.Fatalf("state before hello = %s", s)
	}
	if _, err := c.Interface("HmIP-RF"); err != nil {
		t.Fatal(err)
	}
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "BidCos-RF": "down"})
	eventually(t, "HmIP-RF connected", stateIs(c, "HmIP-RF", StateConnected))
	if !hookRan.Load() {
		t.Fatal("connected before BeforeRegister ran")
	}
	eventually(t, "BidCos-RF in recovery", stateIs(c, "BidCos-RF", StateReconnecting))
	p, _ := c.Interface("HmIP-RF")
	if _, err := p.GetValue(t.Context(), "X:1", "STATE"); err != nil {
		t.Fatalf("call through the proxy: %v", err)
	}
	pb, _ := c.Interface("BidCos-RF")
	if _, err := pb.GetValue(t.Context(), "X:1", "STATE"); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("call on a down interface: %v", err)
	}
	if c.JSONRPC() != nil || c.ReGa() != nil {
		t.Fatal("lite connection offers JSON-RPC or ReGa")
	}
}

func TestLiteEventsAreTypedFromTheValuesDescriptionAndPongsDropped(t *testing.T) {
	b := newFakeBox(t)
	b.types["0001:1"] = map[string]string{"LEVEL": "FLOAT", "STATE": "BOOL", "MODE": "ENUM", "COUNT": "INTEGER", "NAME": "STRING", "PRESS": "ACTION"}
	rec := &typedRecorder{}
	c := startConn(t, liteConfig(t, b, rec, nil, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	for _, e := range []string{
		`{"interface":"HmIP-RF","address":"0001:1","key":"LEVEL","value":1}`,
		`{"interface":"HmIP-RF","address":"0001:1","key":"STATE","value":true}`,
		`{"interface":"HmIP-RF","address":"0001:1","key":"MODE","value":2}`,
		`{"interface":"HmIP-RF","address":"0001:1","key":"COUNT","value":7}`,
		`{"interface":"HmIP-RF","address":"0001:1","key":"NAME","value":"x"}`,
		`{"interface":"HmIP-RF","address":"0001:1","key":"PRESS","value":true}`,
		`{"interface":"HmIP-RF","address":"CENTRAL:0","key":"PONG","value":"someone-HmIP-RF"}`,
		`{"interface":"HmIP-RF","address":"0009:1","key":"LEVEL","value":0.5}`,
	} {
		b.send("event", e)
	}
	want := []string{
		"lite-HmIP-RF 0001:1 LEVEL value.Double(1)",
		"lite-HmIP-RF 0001:1 STATE value.Bool(true)",
		"lite-HmIP-RF 0001:1 MODE value.Int(2)",
		"lite-HmIP-RF 0001:1 COUNT value.Int(7)",
		"lite-HmIP-RF 0001:1 NAME value.String(x)",
		"lite-HmIP-RF 0001:1 PRESS value.Bool(true)",
		"lite-HmIP-RF 0009:1 LEVEL value.Double(0.5)",
	}
	eventually(t, "events", func() bool { e, _, _ := rec.snapshot(); return len(e) >= len(want) })
	if got, _, _ := rec.snapshot(); !slices.Equal(got, want) {
		t.Fatalf("events =\n%q\nwant\n%q", got, want)
	}
	if n := b.reads("0001:1"); n != 1 {
		t.Fatalf("VALUES description of 0001:1 read %d times, want once", n)
	}
	if n := b.reads("CENTRAL:0"); n != 0 {
		t.Fatalf("a PONG was typed: %d reads", n)
	}
}

func TestLiteTypeCacheIsDroppedWhenTheDeviceChanges(t *testing.T) {
	b := newFakeBox(t)
	b.types["0001:1"] = map[string]string{"LEVEL": "FLOAT"}
	rec := &typedRecorder{}
	c := startConn(t, liteConfig(t, b, rec, nil, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	ev := `{"interface":"HmIP-RF","address":"0001:1","key":"LEVEL","value":1}`
	b.send("event", ev)
	b.send("updateDevice", `{"interface":"HmIP-RF","addresses":["0001"],"hint":0}`)
	b.send("event", ev)
	eventually(t, "two events", func() bool { e, _, _ := rec.snapshot(); return len(e) == 2 })
	if n := b.reads("0001:1"); n != 2 {
		t.Fatalf("description read %d times, want again after updateDevice", n)
	}
}

func TestLiteCustomTypeValueReplacesTheDescriptionRead(t *testing.T) {
	b := newFakeBox(t)
	rec := &typedRecorder{}
	cfg := liteConfig(t, b, rec, nil, "HmIP-RF")
	cfg.Lite.TypeValue = func(_ context.Context, iface, _, _ string, raw json.RawMessage) (value.Value, error) {
		return value.String(iface + "=" + string(raw)), nil
	}
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	b.send("event", `{"interface":"HmIP-RF","address":"0001:1","key":"LEVEL","value":1}`)
	eventually(t, "event", func() bool { e, _, _ := rec.snapshot(); return len(e) == 1 })
	if e, _, _ := rec.snapshot(); e[0] != "lite-HmIP-RF 0001:1 LEVEL value.String(HmIP-RF=1)" {
		t.Fatalf("event = %q", e[0])
	}
	if n := b.reads("0001:1"); n != 0 {
		t.Fatalf("description read %d times with a TypeValue hook", n)
	}
}

func TestLiteDeviceMessagesReachTheHandler(t *testing.T) {
	b := newFakeBox(t)
	b.children["0002"] = []string{"0002:0", "0002:1"}
	rec := &typedRecorder{}
	c := startConn(t, liteConfig(t, b, rec, nil, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	b.send("newDevices", `{"interface":"HmIP-RF","addresses":["0002"]}`)
	b.send("deleteDevices", `{"interface":"HmIP-RF","addresses":["0003"]}`)
	b.send("updateDevice", `{"interface":"HmIP-RF","addresses":["0004"],"hint":1}`)
	b.send("updateDevice", `{"interface":"HmIP-RF","addresses":["0005"]}`)
	b.send("replaceDevice", `{"interface":"HmIP-RF","addresses":["A","B"]}`)
	b.send("firmware", `{"interface":"HmIP-RF","address":"0004","update_state":"READY_FOR_UPDATE"}`)
	want := []string{
		"new lite-HmIP-RF 0002,0002:0,0002:1",
		"delete lite-HmIP-RF 0003",
		"update lite-HmIP-RF 0004 1",
		"replace lite-HmIP-RF A>B",
	}
	eventually(t, "device messages", func() bool { _, d, f := rec.snapshot(); return len(d) >= len(want) && len(f) == 1 })
	_, devices, fw := rec.snapshot()
	if !slices.Equal(devices, want) {
		t.Fatalf("device messages =\n%q\nwant\n%q (an updateDevice without hint is dropped)", devices, want)
	}
	if fw[0] != "lite-HmIP-RF 0004 READY_FOR_UPDATE" {
		t.Fatalf("firmware = %q", fw)
	}
}

func TestLiteStreamLossAndReconnectRunAfterReconnect(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	cfg := liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF")
	var hooks atomic.Int64
	cfg.Hooks.AfterReconnect = func(context.Context, string) error { hooks.Add(1); return nil }
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	if hooks.Load() != 0 {
		t.Fatal("AfterReconnect ran on the first connect")
	}

	b.drop <- struct{}{}
	eventually(t, "lost", func() bool { return len(eventsOf[ConnectionLost](w)) == 1 })
	assertLossCause(t, w, "HmIP-RF", CauseStreamClosed)
	if s, _ := c.State("HmIP-RF"); s != StateReconnecting {
		t.Fatalf("state after the stream closed = %s", s)
	}
	eventually(t, "reconnected stream", func() bool { return b.conns.Load() >= 2 })
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected again", stateIs(c, "HmIP-RF", StateConnected))
	if n := hooks.Load(); n != 1 {
		t.Fatalf("AfterReconnect ran %d times after the reconnect", n)
	}
	if got := eventsOf[RecoveryCompleted](w); len(got) != 1 {
		t.Fatalf("RecoveryCompleted = %+v", got)
	}
}

func TestLiteInterfaceDownUpRestartedAndResync(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	cfg := liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF")
	var hooks atomic.Int64
	cfg.Hooks.AfterReconnect = func(context.Context, string) error { hooks.Add(1); return nil }
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))

	b.send("interface", `{"interface":"HmIP-RF","state":"down"}`)
	eventually(t, "reconnecting", stateIs(c, "HmIP-RF", StateReconnecting))
	b.send("interface", `{"interface":"HmIP-RF","state":"up"}`)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	eventually(t, "hook after up", func() bool { return hooks.Load() == 1 })

	b.send("interface", `{"interface":"HmIP-RF","state":"restarted"}`)
	eventually(t, "hook after restart", func() bool { return hooks.Load() == 2 })
	// resync frames carry no id (occulited rejects one that does).
	b.frames <- "event: resync\ndata: {\"reason\":\"gap\"}\n\n"
	eventually(t, "hook after resync", func() bool { return hooks.Load() == 3 })
	if s, _ := c.State("HmIP-RF"); s != StateConnected {
		t.Fatalf("state after resync = %s", s)
	}
}

func TestLiteFailingAfterReconnectIsRetried(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	cfg := liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF")
	var hooks atomic.Int64
	cfg.Hooks.AfterReconnect = func(context.Context, string) error {
		if hooks.Add(1) < 3 {
			return errHook
		}
		return nil
	}
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	b.send("interface", `{"interface":"HmIP-RF","state":"down"}`)
	eventually(t, "reconnecting", stateIs(c, "HmIP-RF", StateReconnecting))
	b.send("interface", `{"interface":"HmIP-RF","state":"up"}`)
	eventually(t, "recovered", func() bool { return len(eventsOf[RecoveryCompleted](w)) == 1 })
	if n := hooks.Load(); n != 3 {
		t.Fatalf("hook ran %d times, want 3", n)
	}
	if got := eventsOf[RecoveryCompleted](w)[0].Attempts; got != 3 {
		t.Fatalf("attempts = %d", got)
	}
	if got := len(eventsOf[HookFailed](w)); got != 2 {
		t.Fatalf("HookFailed = %d", got)
	}
}

func TestLiteConfigValidation(t *testing.T) {
	b := newFakeBox(t)
	cases := []struct {
		name string
		mut  func(*Config)
	}{
		{"no client", func(c *Config) { c.Lite = nil }},
		{"url set", func(c *Config) { c.Interfaces[0].URL = "http://x/" }},
		{"rega port", func(c *Config) { c.ReGaPort = 8181 }},
		{"no handler", func(c *Config) { c.Handler = nil }},
		{"duplicate", func(c *Config) { c.Interfaces = append(c.Interfaces, Interface{Name: "hmip-rf"}) }},
		{"credentials", func(c *Config) { c.Credentials = &Credentials{Username: "u"} }},
		{"http client", func(c *Config) { c.HTTPClient = http.DefaultClient }},
	}
	for _, tc := range cases {
		cfg := liteConfig(t, b, callback.Unimplemented{}, nil, "HmIP-RF")
		tc.mut(&cfg)
		if _, err := New(cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	ccu := liteConfig(t, b, callback.Unimplemented{}, nil, "HmIP-RF")
	ccu.SystemType = SystemCCU
	if _, err := New(ccu); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("Lite on a CCU: %v", err)
	}
	if SystemLite.String() != "openccu-lite" {
		t.Errorf("String = %q", SystemLite.String())
	}
}

func TestJSONValueFallsBackToTheJSONKind(t *testing.T) {
	cases := []struct {
		raw, typ, want string
	}{
		{`3`, "", "value.Int(3)"},
		{`3.5`, "", "value.Double(3.5)"},
		{`true`, "", "value.Bool(true)"},
		{`"a"`, "FLOAT", "value.String(a)"},
		{`1`, "BOOL", "value.Bool(true)"},
		{`0`, "ACTION", "value.Bool(false)"},
		{`2.5`, "INTEGER", "value.Double(2.5)"},
		{`5000000000`, "", "value.Double(5e+09)"},
	}
	for _, c := range cases {
		v, err := jsonValue(json.RawMessage(c.raw), c.typ)
		if err != nil || fmt.Sprintf("%T(%v)", v, v) != c.want {
			t.Errorf("jsonValue(%s, %q) = %T(%v), %v; want %s", c.raw, c.typ, v, v, err, c.want)
		}
	}
	for _, raw := range []string{`null`, `[1]`, `{`} {
		if _, err := jsonValue(json.RawMessage(raw), ""); err == nil {
			t.Errorf("jsonValue(%s) accepted", raw)
		}
	}
}

func TestLiteHelloCountsSilentAsUp(t *testing.T) {
	b := newFakeBox(t)
	c := startConn(t, liteConfig(t, b, callback.Unimplemented{}, nil, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "silent"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
}

func TestLiteFailingAfterReconnectOnAResyncIsRetriedWhileConnected(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	cfg := liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF")
	var hooks atomic.Int64
	cfg.Hooks.AfterReconnect = func(context.Context, string) error {
		if hooks.Add(1) < 3 {
			return errHook
		}
		return nil
	}
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	b.frames <- "event: resync\ndata: {\"reason\":\"gap\"}\n\n"
	eventually(t, "hook retried until it succeeds", func() bool { return hooks.Load() == 3 })
	if s, _ := c.State("HmIP-RF"); s != StateConnected {
		t.Fatalf("state = %s, want connected throughout a resync", s)
	}
}

// inventoryRecorder knows some devices and records what NewDevices brings.
type inventoryRecorder struct {
	typedRecorder
	known map[string]int32
	mu2   sync.Mutex
	asked atomic.Int64
	added [][]string
}

func (r *inventoryRecorder) ListDevices(context.Context, string) ([]value.Value, error) {
	r.asked.Add(1)
	out := make([]value.Value, 0, len(r.known))
	for a, v := range r.known {
		out = append(out, value.Struct{Members: []value.Member{{Name: "ADDRESS", Value: value.String(a)}, {Name: "VERSION", Value: value.Int(v)}}})
	}
	return out, nil
}

func (r *inventoryRecorder) NewDevices(_ context.Context, _ string, d []value.Value) error {
	addrs := make([]string, 0, len(d))
	for _, v := range d {
		a, _ := v.(value.Struct).Get("ADDRESS")
		addrs = append(addrs, string(a.(value.String)))
	}
	r.mu2.Lock()
	r.added = append(r.added, addrs)
	r.mu2.Unlock()
	return nil
}

func (r *inventoryRecorder) additions() [][]string {
	r.mu2.Lock()
	defer r.mu2.Unlock()
	return slices.Clone(r.added)
}

func TestLiteAnnouncesTheDevicesTheHandlerDoesNotKnowOnEveryConnect(t *testing.T) {
	b := newFakeBox(t)
	b.inventory = map[string]int32{"A": 1, "B": 2, "C": 1}
	rec := &inventoryRecorder{known: map[string]int32{"A": 1, "B": 1}}
	cfg := liteConfig(t, b, rec, nil, "HmIP-RF", "BidCos-RF")
	c := startConn(t, cfg)
	// BidCos-RF is down at the first hello and comes up later: it gets the
	// exchange too.
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "BidCos-RF": "down"})
	eventually(t, "HmIP-RF connected", stateIs(c, "HmIP-RF", StateConnected))
	if got := rec.additions(); len(got) != 1 || !slices.Equal(got[0], []string{"B", "C"}) {
		t.Fatalf("announced = %v, want [B C] (B's VERSION differs, C is unknown)", got)
	}
	b.send("interface", `{"interface":"BidCos-RF","state":"up"}`)
	eventually(t, "BidCos-RF connected", stateIs(c, "BidCos-RF", StateConnected))
	if got := rec.additions(); len(got) != 2 {
		t.Fatalf("BidCos-RF coming up late got no inventory: %v", got)
	}
}

func TestLiteDownThenUpWhileBusyIsStillALoss(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	cfg := liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF")
	release := make(chan struct{})
	var hooks atomic.Int64
	cfg.Hooks.AfterReconnect = func(context.Context, string) error {
		if hooks.Add(1) == 1 {
			<-release
		}
		return nil
	}
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	// A resync keeps the goroutine in the hook; a down and an up arrive
	// meanwhile.
	b.frames <- "event: resync\ndata: {\"reason\":\"gap\"}\n\n"
	eventually(t, "hook running", func() bool { return hooks.Load() == 1 })
	b.send("interface", `{"interface":"HmIP-RF","state":"down"}`)
	b.send("interface", `{"interface":"HmIP-RF","state":"up"}`)
	time.Sleep(50 * time.Millisecond)
	close(release)
	eventually(t, "loss reported", func() bool { return len(eventsOf[ConnectionLost](w)) == 1 })
	// The up that followed the down does not overwrite why it was lost.
	assertLossCause(t, w, "HmIP-RF", CauseInterfaceDown)
	eventually(t, "read back after the bounce", func() bool { return hooks.Load() == 2 })
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
}

func TestLiteReconnectOnRequestIsALossAndAReadBack(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	cfg := liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF")
	var hooks atomic.Int64
	cfg.Hooks.AfterReconnect = func(context.Context, string) error { hooks.Add(1); return nil }
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	if err := c.Reconnect("HmIP-RF"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "recovered", func() bool { return len(eventsOf[RecoveryCompleted](w)) == 1 })
	if hooks.Load() != 1 || len(eventsOf[ConnectionLost](w)) != 1 {
		t.Fatalf("hooks = %d, losses = %d", hooks.Load(), len(eventsOf[ConnectionLost](w)))
	}
	assertLossCause(t, w, "HmIP-RF", CauseReconnectRequested)
}

func TestLiteResyncWhileConnectedNeverFailsTheInterface(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	cfg := liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF")
	var hooks atomic.Int64
	cfg.Hooks.AfterReconnect = func(context.Context, string) error {
		if hooks.Add(1) <= 5 {
			return errHook
		}
		return nil
	}
	c := startConn(t, cfg) // fastPolicy: MaxAttempts 3
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	b.frames <- "event: resync\ndata: {\"reason\":\"gap\"}\n\n"
	eventually(t, "hook succeeded", func() bool { return hooks.Load() == 6 })
	if got := eventsOf[RecoveryFailed](w); len(got) != 0 {
		t.Fatalf("RecoveryFailed on a resync: %+v", got)
	}
	if s, _ := c.State("HmIP-RF"); s != StateConnected {
		t.Fatalf("state = %s", s)
	}
}

func TestLiteRecoveryFailsAfterMaxAttemptsAndComesBack(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	cfg := liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF")
	var hooks atomic.Int64
	cfg.Hooks.AfterReconnect = func(context.Context, string) error {
		if hooks.Add(1) <= 3 {
			return errHook
		}
		return nil
	}
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	b.send("interface", `{"interface":"HmIP-RF","state":"down"}`)
	b.send("interface", `{"interface":"HmIP-RF","state":"up"}`)
	eventually(t, "failed", func() bool { return len(eventsOf[RecoveryFailed](w)) == 1 })
	eventually(t, "back after the heartbeat", stateIs(c, "HmIP-RF", StateConnected))
	if got := eventsOf[RecoveryCompleted](w); len(got) != 1 || got[0].Duration > time.Minute {
		t.Fatalf("RecoveryCompleted = %+v", got)
	}
}

func TestLiteTypeReadIsRetriedAfterATransportFailureButNotAfterAFault(t *testing.T) {
	b := newFakeBox(t)
	b.types["0001:1"] = map[string]string{"LEVEL": "FLOAT"}
	rec := &typedRecorder{}
	cfg := liteConfig(t, b, rec, nil, "HmIP-RF")
	cfg.Policy.Calls.Retry.MaxAttempts = 1
	c := startConn(t, cfg)
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	b.proxyDown.Store(true)
	b.send("event", `{"interface":"HmIP-RF","address":"0001:1","key":"LEVEL","value":1}`)
	eventually(t, "untyped event", func() bool { e, _, _ := rec.snapshot(); return len(e) == 1 })
	b.proxyDown.Store(false)
	b.send("event", `{"interface":"HmIP-RF","address":"0001:1","key":"LEVEL","value":1}`)
	b.send("event", `{"interface":"HmIP-RF","address":"0099:1","key":"LEVEL","value":1}`)
	b.send("event", `{"interface":"HmIP-RF","address":"0099:1","key":"LEVEL","value":1}`)
	eventually(t, "events", func() bool { e, _, _ := rec.snapshot(); return len(e) == 4 })
	e, _, _ := rec.snapshot()
	if e[0] != "lite-HmIP-RF 0001:1 LEVEL value.Int(1)" || e[1] != "lite-HmIP-RF 0001:1 LEVEL value.Double(1)" {
		t.Fatalf("events = %q: the description was not read again after the transport failure", e)
	}
	if n := b.reads("0099:1"); n != 1 {
		t.Fatalf("an address refused with a fault was read %d times", n)
	}
}

// TestLiteTierRefusalIsAScopeRefusalAndSentOnce pins that the proxy's
// tier refusal, a -1 fault, reaches a consumer of Connection.Caller as
// hmrpc.ErrScopeMissing and is not retried.
func TestLiteTierRefusalIsAScopeRefusalAndSentOnce(t *testing.T) {
	b := newFakeBox(t)
	c := startConn(t, liteConfig(t, b, &typedRecorder{}, nil, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	caller, err := c.Caller("HmIP-RF")
	if err != nil {
		t.Fatal(err)
	}
	_, err = caller.Call(context.Background(), "setValue", value.String("0001:1"), value.String("STATE"), value.Bool(true))
	if !errors.Is(err, hmrpc.ErrScopeMissing) {
		t.Fatalf("setValue = %v, want hmrpc.ErrScopeMissing", err)
	}
	b.mu.Lock()
	n := 0
	for _, call := range b.calls {
		if call == "setValue" {
			n++
		}
	}
	b.mu.Unlock()
	if n != 1 {
		t.Fatalf("the proxy saw setValue %d times, want 1", n)
	}
}

func TestLiteRestartDropsTheTypeCacheAndReaddedReachesTheHandler(t *testing.T) {
	b := newFakeBox(t)
	b.types["0001:1"] = map[string]string{"LEVEL": "FLOAT"}
	rec := &readdedRecorder{}
	c := startConn(t, liteConfig(t, b, rec, nil, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	ev := `{"interface":"HmIP-RF","address":"0001:1","key":"LEVEL","value":1}`
	b.send("event", ev)
	b.send("interface", `{"interface":"HmIP-RF","state":"restarted"}`)
	b.send("event", ev)
	b.send("readdedDevice", `{"interface":"HmIP-RF","addresses":["0007"]}`)
	eventually(t, "readded", func() bool { return rec.readded.Load() == 1 })
	if n := b.reads("0001:1"); n != 2 {
		t.Fatalf("description read %d times, want again after the restart", n)
	}
}

type readdedRecorder struct {
	typedRecorder
	readded atomic.Int64
}

func (r *readdedRecorder) ReaddedDevice(context.Context, string, []string) error {
	r.readded.Add(1)
	return nil
}

// receiptRecorder records the receipt every event arrives with.
type receiptRecorder struct {
	callback.Unimplemented
	mu    sync.Mutex
	at    []time.Time
	batch []uint64
}

func (r *receiptRecorder) Event(ctx context.Context, _, _, _ string, _ value.Value) error {
	at, _ := hmrpc.ReceivedAt(ctx)
	b, _ := hmrpc.Batch(ctx)
	r.mu.Lock()
	r.at, r.batch = append(r.at, at), append(r.batch, b)
	r.mu.Unlock()
	return nil
}

// A lite event carries the box's receive time and batch, not the time the
// stream was read.
func TestLiteEventCarriesTheBoxReceipt(t *testing.T) {
	b := newFakeBox(t)
	b.types["0001:1"] = map[string]string{"LEVEL": "FLOAT", "STATE": "BOOL"}
	rec := &receiptRecorder{}
	c := startConn(t, liteConfig(t, b, rec, nil, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	b.send("event", `{"interface":"HmIP-RF","address":"0001:1","key":"LEVEL","value":1,"ts":"2026-01-02T03:04:05.5Z","batch":17}`)
	b.send("event", `{"interface":"HmIP-RF","address":"0001:1","key":"STATE","value":true,"ts":"2026-01-02T03:04:05.5Z","batch":17}`)
	eventually(t, "events", func() bool { rec.mu.Lock(); defer rec.mu.Unlock(); return len(rec.at) == 2 })
	want := time.Date(2026, 1, 2, 3, 4, 5, 5e8, time.UTC)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for i := range rec.at {
		if !rec.at[i].Equal(want) || rec.batch[i] != 17 {
			t.Fatalf("event %d: received %v batch %d, want %v batch 17", i, rec.at[i], rec.batch[i], want)
		}
	}
}
