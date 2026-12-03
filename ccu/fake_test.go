// SPDX-License-Identifier: MIT
// Copyright (C) 2026 SukramJ.

package ccu

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/receiver"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// fakeCCU is a CCU with a WebUI side (checkrega.cgi, JSON-RPC) and one
// XML-RPC server per interface process. Each process keeps its
// registrations like a real one: init(url, id) registers, init(url)
// unregisters, ping answers with a PONG event to every registered client.
type fakeCCU struct {
	t     *testing.T
	web   *httptest.Server
	ready atomic.Bool
	// webHits counts every request to the WebUI side.
	webHits atomic.Int64
	// listed are the interface names Interface.listInterfaces answers.
	mu     sync.Mutex
	listed []string
	procs  map[string]*fakeProc
}

type fakeProc struct {
	name string
	srv  *httptest.Server
	// binAddr is set for a BIN-RPC process instead of srv.
	binAddr string
	down    atomic.Bool
	// silent drops every PONG, as a process does that lost the
	// registration but still answers ping.
	silent atomic.Bool
	// foreignPong makes every PONG carry another client's id.
	foreignPong atomic.Bool
	// initDelay holds every init(url, id) this long before it registers.
	initDelay atomic.Int64
	// callbackInInit registers at once and calls the new client back
	// before the initDelay, as a process does that asks a new client for
	// its devices before it answers init.
	callbackInInit atomic.Bool
	// hangup closes every connection without an answer once the request
	// was read: the reply is lost.
	hangup atomic.Bool

	mu    sync.Mutex
	regs  map[string]string // callback URL -> interface id
	calls []string          // "init <url> <id>", "deinit <url>", "ping <id>"
}

func newFakeCCU(t *testing.T, procs ...string) *fakeCCU {
	t.Helper()
	f := &fakeCCU{t: t, procs: map[string]*fakeProc{}, listed: slices.Clone(procs)}
	f.ready.Store(true)
	f.web = httptest.NewServer(http.HandlerFunc(f.serveWeb))
	t.Cleanup(f.web.Close)
	for _, name := range procs {
		p := &fakeProc{name: name, regs: map[string]string{}}
		mux := hmrpc.NewMux()
		mux.Handle("init", p.init)
		mux.Handle("ping", p.ping)
		x := xmlrpc.NewServer(mux)
		p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if p.down.Load() {
				http.Error(w, "down", http.StatusServiceUnavailable)
				return
			}
			if p.hangup.Load() {
				_, _ = io.Copy(io.Discard, r.Body)
				if conn, _, err := http.NewResponseController(w).Hijack(); err == nil {
					_ = conn.Close()
				}
				return
			}
			x.ServeHTTP(w, r)
		}))
		t.Cleanup(p.srv.Close)
		f.procs[name] = p
	}
	return f
}

func (f *fakeCCU) proc(name string) *fakeProc { return f.procs[name] }

// addBINProc adds a BIN-RPC interface process, as CUxD is: it keeps
// registrations and answers ping with a PONG like the others, and calls
// back over BIN-RPC.
func (f *fakeCCU) addBINProc(t *testing.T, name string) *fakeProc {
	t.Helper()
	p := &fakeProc{name: name, regs: map[string]string{}}
	mux := hmrpc.NewMux()
	mux.Handle("init", p.init)
	mux.Handle("ping", p.ping)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := binrpc.NewServer(hmrpc.HandlerFunc(func(ctx context.Context, method string, params []value.Value) (value.Value, error) {
		if p.down.Load() {
			return nil, &hmrpc.Fault{Code: -1, Message: "down"}
		}
		return mux.ServeRPC(ctx, method, params)
	}))
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = ln.Close() })
	p.binAddr = ln.Addr().String()
	f.procs[name] = p
	return p
}

// url is the endpoint a connection is configured with.
func (p *fakeProc) url() string {
	if p.binAddr != "" {
		return "xmlrpc_bin://" + p.binAddr
	}
	return p.srv.URL + "/"
}

// callbackClient calls a registered client back, over BIN-RPC for an
// xmlrpc_bin:// URL.
func callbackClient(u string) (hmrpc.Caller, error) {
	if addr, ok := strings.CutPrefix(u, "xmlrpc_bin://"); ok {
		return binrpc.NewClient(addr)
	}
	return xmlrpc.NewClient(u)
}

func (f *fakeCCU) setListed(names ...string) {
	f.mu.Lock()
	f.listed = names
	f.mu.Unlock()
}

func (f *fakeCCU) serveWeb(w http.ResponseWriter, r *http.Request) {
	f.webHits.Add(1)
	switch r.URL.Path {
	case checkRegaPath:
		if f.ready.Load() {
			_, _ = io.WriteString(w, "OK")
			return
		}
		_, _ = io.WriteString(w, "can't read \"result(STDOUT)\"")
	case "/api/homematic.cgi":
		var env struct {
			Method string `json:"method"`
			ID     any    `json:"id"`
		}
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &env)
		var result any
		switch env.Method {
		case "Session.login":
			result = "fake-session"
		case "Session.logout":
			result = true
		case "Interface.listInterfaces":
			f.mu.Lock()
			list := make([]map[string]any, 0, len(f.listed))
			for _, n := range f.listed {
				list = append(list, map[string]any{"name": n, "port": 0, "info": n})
			}
			f.mu.Unlock()
			result = list
		default:
			http.Error(w, "unknown", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": env.ID, "result": result, "error": nil})
	default:
		http.NotFound(w, r)
	}
}

func (p *fakeProc) record(s string) {
	p.mu.Lock()
	p.calls = append(p.calls, s)
	p.mu.Unlock()
}

func (p *fakeProc) callLog() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.calls)
}

func (p *fakeProc) count(prefix string) int {
	n := 0
	for _, c := range p.callLog() {
		if strings.HasPrefix(c, prefix) {
			n++
		}
	}
	return n
}

func (p *fakeProc) registrations() map[string]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make(map[string]string, len(p.regs))
	for k, v := range p.regs {
		out[k] = v
	}
	return out
}

// forget drops every registration without telling the client, as a
// restarted process does.
func (p *fakeProc) forget() {
	p.mu.Lock()
	clear(p.regs)
	p.mu.Unlock()
}

func (p *fakeProc) init(_ context.Context, params []value.Value) (value.Value, error) {
	u, _ := params[0].(value.String)
	if len(params) == 1 {
		p.record("deinit " + string(u))
		p.mu.Lock()
		delete(p.regs, string(u))
		p.mu.Unlock()
		return value.String(""), nil
	}
	id, _ := params[1].(value.String)
	p.record("init " + string(u) + " " + string(id))
	if p.callbackInInit.Load() {
		p.mu.Lock()
		p.regs[string(u)] = string(id)
		p.mu.Unlock()
		if c, err := callbackClient(string(u)); err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_, _ = c.Call(ctx, "event", id, value.String("0001:1"), value.String("STATE"), value.Bool(true))
			cancel()
		}
	}
	if d := p.initDelay.Load(); d > 0 {
		time.Sleep(time.Duration(d))
	}
	p.mu.Lock()
	p.regs[string(u)] = string(id)
	p.mu.Unlock()
	return value.String(""), nil
}

// ping answers like an interface process: the PONG goes to every
// registered client, carrying the pinger's id as value.
func (p *fakeProc) ping(_ context.Context, params []value.Value) (value.Value, error) {
	caller, _ := params[0].(value.String)
	p.record("ping " + string(caller))
	if p.silent.Load() {
		return value.Bool(true), nil
	}
	pongValue := string(caller)
	if p.foreignPong.Load() {
		pongValue = "someone-else-" + p.name
	}
	for u, id := range p.registrations() {
		go func() {
			c, err := callbackClient(u)
			if err != nil {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_, _ = c.Call(ctx, "event", value.String(id), value.String("CENTRAL"), value.String("PONG"), value.String(pongValue))
		}()
	}
	return value.Bool(true), nil
}

// sendEvent delivers a device event to every registered client.
func (p *fakeProc) sendEvent(t *testing.T, address, parameter string, v value.Value) {
	t.Helper()
	for u, id := range p.registrations() {
		c, err := callbackClient(u)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Call(context.Background(), "event", value.String(id), value.String(address), value.String(parameter), v); err != nil {
			t.Fatalf("event to %s: %v", u, err)
		}
	}
}

// recorder is a callback handler that records events.
type recorder struct {
	callback.Unimplemented
	mu     sync.Mutex
	events []string
}

func (r *recorder) Event(_ context.Context, id, address, parameter string, v value.Value) error {
	r.mu.Lock()
	r.events = append(r.events, id+" "+address+" "+parameter)
	r.mu.Unlock()
	return nil
}

func (r *recorder) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

// watch collects events.
type watch struct {
	mu     sync.Mutex
	events []Event
}

func (w *watch) Notify(e Event) {
	w.mu.Lock()
	w.events = append(w.events, e)
	w.mu.Unlock()
}

func (w *watch) all() []Event {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.events)
}

// states returns the state sequence of one interface.
func (w *watch) states(iface string) []State {
	var out []State
	for _, e := range w.all() {
		if sc, ok := e.(StateChanged); ok && sc.Interface == iface {
			out = append(out, sc.To)
		}
	}
	return out
}

func eventsOf[T Event](w *watch) []T {
	var out []T
	for _, e := range w.all() {
		if v, ok := e.(T); ok {
			out = append(out, v)
		}
	}
	return out
}

// fastPolicy keeps every wait short enough for a unit test.
func fastPolicy() Policy {
	return Policy{
		Readiness: ReadinessPolicy{Interval: 10 * time.Millisecond, ProbeTimeout: time.Second, RecoveryTimeout: 200 * time.Millisecond},
		Supervision: SupervisionPolicy{
			CheckInterval:        40 * time.Millisecond,
			CallbackFreshness:    5 * time.Second,
			MissedPongs:          3,
			ReGaLivenessInterval: -1,
		},
		Recovery: RecoveryPolicy{
			MaxAttempts:       3,
			InitialBackoff:    10 * time.Millisecond,
			MaxBackoff:        40 * time.Millisecond,
			Jitter:            -1,
			Cooldown:          -1,
			HeartbeatInterval: 80 * time.Millisecond,
		},
		DeinitTimeout: time.Second,
		CallTimeout:   time.Second,
	}
}

func newReceiver(t *testing.T) *receiver.Receiver {
	t.Helper()
	return startReceiver(t, receiver.Config{XMLRPC: &receiver.Listen{Host: "127.0.0.1"}, AdvertisedHost: "127.0.0.1"})
}

// newBothReceiver has an XML-RPC and a BIN-RPC listener.
func newBothReceiver(t *testing.T) *receiver.Receiver {
	t.Helper()
	return startReceiver(t, receiver.Config{
		XMLRPC: &receiver.Listen{Host: "127.0.0.1"}, BINRPC: &receiver.Listen{Host: "127.0.0.1"},
		AdvertisedHost: "127.0.0.1",
	})
}

func startReceiver(t *testing.T, rc receiver.Config) *receiver.Receiver {
	t.Helper()
	r, err := receiver.New(rc)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	return r
}

// testConfig is a configuration against f with every process of f.
func testConfig(t *testing.T, f *fakeCCU, r *receiver.Receiver, h callback.Handler, w Watcher) Config {
	t.Helper()
	host := strings.TrimPrefix(f.web.URL, "http://")
	h1, port, _ := strings.Cut(host, ":")
	cfg := Config{
		Name:     "test",
		Host:     h1,
		Receiver: r,
		Handler:  h,
		Watcher:  w,
		Policy:   fastPolicy(),
	}
	var err error
	if cfg.JSONRPCPort, err = strconv.Atoi(port); err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(f.procs))
	for n := range f.procs {
		names = append(names, n)
	}
	slices.Sort(names)
	for _, n := range names {
		cfg.Interfaces = append(cfg.Interfaces, Interface{Name: n, URL: f.procs[n].url()})
	}
	return cfg
}

// eventually polls cond until it holds or the deadline passes.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// startConn starts a connection and closes it at the end of the test.
func startConn(t *testing.T, cfg Config) *Connection {
	t.Helper()
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func stateIs(c *Connection, iface string, s State) func() bool {
	return func() bool {
		got, err := c.State(iface)
		return err == nil && got == s
	}
}

var errHook = errors.New("hook failed")
