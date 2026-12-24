// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/receiver"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// hangCall is one callback the proxy read, each sub-call of a
// system.multicall on its own.
type hangCall struct {
	at     time.Time
	hung   bool
	method string
	id     string // first parameter, the interface id; "" when there is none
	detail string // address, key and value of an event
	key    string // the key of an event
	val    string // the value of an event, when it is a string
}

// hangGiveUp is a held connection the peer closed while the proxy held it.
type hangGiveUp struct {
	id    string
	at    time.Time
	after time.Duration
}

// hangProxy stands between the CCU and a receiver bound to loopback: it
// listens on this host's LAN address at the receiver's port, so the
// callback URL the connection announces leads to it. Passing, it forwards
// each request and its answer. Hanging, it accepts the connection and reads
// the request but never answers, until released.
type hangProxy struct {
	t      *testing.T
	ln     net.Listener
	target string
	hung   atomic.Bool
	wg     sync.WaitGroup

	mu     sync.Mutex
	held   map[net.Conn]struct{}
	calls  []hangCall
	gaveUp []hangGiveUp
}

func newHangProxy(t *testing.T, listen, target string) *hangProxy {
	t.Helper()
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		t.Fatal(err)
	}
	p := &hangProxy{t: t, ln: ln, target: target, held: map[net.Conn]struct{}{}}
	p.wg.Go(p.accept)
	t.Cleanup(func() {
		_ = ln.Close()
		p.release()
		p.wg.Wait()
	})
	return p
}

func (p *hangProxy) accept() {
	for {
		conn, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.wg.Go(func() { p.serve(conn) })
	}
}

func (p *hangProxy) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	br := bufio.NewReader(conn)
	for {
		req, err := http.ReadRequest(br)
		if err != nil {
			return
		}
		body, err := io.ReadAll(io.LimitReader(req.Body, 32<<20))
		_ = req.Body.Close()
		if err != nil {
			return
		}
		hung := p.hung.Load()
		p.record(body, hung)
		if hung {
			p.hold(conn, br, body)
			return
		}
		if !p.forward(conn, req, body) || req.Close {
			return
		}
	}
}

// hold keeps conn open without answering until the peer closes it or the
// proxy is released.
func (p *hangProxy) hold(conn net.Conn, br *bufio.Reader, body []byte) {
	p.mu.Lock()
	p.held[conn] = struct{}{}
	p.mu.Unlock()
	since := time.Now()
	_, _ = io.Copy(io.Discard, br)
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, ok := p.held[conn]; !ok {
		return // released
	}
	delete(p.held, conn)
	id := ""
	if calls := parseCalls(body); len(calls) > 0 {
		id = calls[0].id
	}
	p.gaveUp = append(p.gaveUp, hangGiveUp{id: id, at: time.Now(), after: time.Since(since)})
}

func (p *hangProxy) forward(conn net.Conn, req *http.Request, body []byte) bool {
	up, err := net.Dial("tcp", p.target)
	if err != nil {
		return false
	}
	defer func() { _ = up.Close() }()
	req.Body = io.NopCloser(bytes.NewReader(body))
	req.ContentLength = int64(len(body))
	if err := req.Write(up); err != nil {
		return false
	}
	resp, err := http.ReadResponse(bufio.NewReader(up), req)
	if err != nil {
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.Write(conn) == nil && !resp.Close
}

func (p *hangProxy) setHung(on bool) { p.hung.Store(on) }

// release stops hanging and closes every held connection unanswered.
func (p *hangProxy) release() {
	p.hung.Store(false)
	p.mu.Lock()
	held := p.held
	p.held = map[net.Conn]struct{}{}
	p.mu.Unlock()
	for c := range held {
		_ = c.Close()
	}
}

func (p *hangProxy) record(body []byte, hung bool) {
	calls := parseCalls(body)
	now := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range calls {
		c.at, c.hung = now, hung
		p.calls = append(p.calls, c)
	}
}

// parseCalls reads the calls of one XML-RPC request.
func parseCalls(body []byte) []hangCall {
	mc, err := xmlrpc.DecodeCall(bytes.NewReader(body))
	if err != nil {
		return []hangCall{{method: "<undecodable>"}}
	}
	if mc.Method != "system.multicall" || len(mc.Params) == 0 {
		return []hangCall{callOf(mc.Method, mc.Params)}
	}
	arr, err := value.AsArray(mc.Params[0])
	if err != nil {
		return []hangCall{callOf(mc.Method, mc.Params)}
	}
	out := make([]hangCall, 0, len(arr))
	for _, sub := range arr {
		method, _ := value.Field[value.String](sub, "methodName")
		params, _ := value.Field[value.Array](sub, "params")
		out = append(out, callOf(string(method), params))
	}
	return out
}

func callOf(method string, params []value.Value) hangCall {
	c := hangCall{method: method}
	if len(params) > 0 {
		c.id, _ = value.AsString(params[0])
	}
	if method == "event" && len(params) == 4 {
		c.detail = fmt.Sprintf("%s %s %s", value.Format(params[1]), value.Format(params[2]), value.Format(params[3]))
		c.key, _ = value.AsString(params[2])
		c.val, _ = value.AsString(params[3])
	}
	return c
}

// pongSince reports whether a PONG carrying id reached the receiver,
// passed by the proxy, after since.
func (p *hangProxy) pongSince(id string, since time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.calls {
		if !c.hung && c.at.After(since) && c.method == "event" && c.id == id && c.key == "PONG" && c.val == id {
			return true
		}
	}
	return false
}

// report logs, per interface id, what the proxy saw between from and to.
func (p *hangProxy) report(t *testing.T, ids map[string]string, from, to time.Time) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	names := make([]string, 0, len(ids))
	for n := range ids {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		id := ids[n]
		var count, own int
		var first, last time.Time
		methods := map[string]int{}
		for _, c := range p.calls {
			if c.id != id || c.at.Before(from) || c.at.After(to) {
				continue
			}
			if count == 0 {
				first = c.at
			}
			last = c.at
			count++
			methods[c.method]++
			if c.key == "PONG" && c.val == id {
				own++
			}
		}
		var gave []string
		for _, g := range p.gaveUp {
			if g.id == id && !g.at.Before(from) && !g.at.After(to) {
				gave = append(gave, fmt.Sprintf("+%s after %s", g.at.Sub(from).Round(time.Second), g.after.Round(100*time.Millisecond)))
			}
		}
		if count == 0 {
			t.Logf("hang report %s: no call", n)
		} else {
			// Calls count every callback under this interface id: other
			// clients' PONGs and a retried batch's calls again included.
			t.Logf("hang report %s: %d calls %v (%d of them this client's PONG), first +%s, last +%s", n, count, methods, own,
				first.Sub(from).Round(time.Second), last.Sub(from).Round(time.Second))
		}
		// The time is from reading the request to the CCU closing the
		// connection: the process's wait for an answer, not when it drops
		// the client.
		t.Logf("hang report %s: %d connections closed by the CCU unanswered: %s", n, len(gave), strings.Join(gave, ", "))
	}
	var anon int
	for _, c := range p.calls {
		if c.id == "" && !c.at.Before(from) && !c.at.After(to) {
			anon++
		}
	}
	t.Logf("hang report: %d calls without an interface id (system.listMethods and the like)", anon)
}

// hangConnection starts a connection whose callbacks pass a hangProxy.
func hangConnection(t *testing.T, env liveEnv, name string, pol Policy, names []string) (*Connection, *liveWatch, *hangProxy) {
	t.Helper()
	r := liveReceiver(t, receiver.Config{XMLRPC: &receiver.Listen{Host: "127.0.0.1"}})
	me := r.AdvertisedHost(context.Background(), env.host)
	if me == "" || me == "127.0.0.1" {
		t.Fatalf("no LAN address toward %s: %q", env.host, me)
	}
	port := fmt.Sprint(r.XMLRPCAddr().Port())
	p := newHangProxy(t, net.JoinHostPort(me, port), r.XMLRPCAddr().String())
	ifs := make([]Interface, 0, len(names))
	for _, n := range names {
		ifs = append(ifs, Interface{Name: n})
	}
	cfg := Config{
		Name: name, Host: env.host, Interfaces: ifs,
		Receiver: r, CallbackHost: me, Handler: callback.Unimplemented{}, Policy: pol,
	}
	if env.user != "" {
		cfg.Credentials = &Credentials{Username: env.user, Password: env.pass}
	}
	c, w := liveStart(t, cfg, names...)
	return c, w, p
}

// pingAndAwaitPong pings name through c and waits for a PONG carrying its
// id at the proxy. A PONG of an earlier ping still queued counts too, so the
// time logged is not a round trip.
func pingAndAwaitPong(t *testing.T, c *Connection, p *hangProxy, name string, d time.Duration) bool {
	t.Helper()
	id, err := c.InterfaceID(name)
	if err != nil {
		t.Fatal(err)
	}
	pc, err := c.Interface(name)
	if err != nil {
		t.Fatal(err)
	}
	sent := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	err = pc.Ping(ctx, id)
	cancel()
	if err != nil {
		t.Logf("ping %s: %v", name, err)
		return false
	}
	for time.Since(sent) < d {
		if p.pongSince(id, sent) {
			t.Logf("%s: PONG %s after the ping", name, time.Since(sent).Round(time.Millisecond))
			return true
		}
		time.Sleep(200 * time.Millisecond)
	}
	p.dump(t, sent)
	return false
}

// dump logs every call the proxy read after since.
func (p *hangProxy) dump(t *testing.T, since time.Time) {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.calls {
		if c.at.After(since) {
			t.Logf("seen +%s hung=%v %s id=%q %s", c.at.Sub(since).Round(time.Millisecond), c.hung, c.method, c.id, c.detail)
		}
	}
}

// hangDuration is how long the measuring phase holds the callbacks:
// HMRPC_LIVE_HANG, default 10 minutes.
func hangDuration(t *testing.T) time.Duration {
	t.Helper()
	s := os.Getenv("HMRPC_LIVE_HANG")
	if s == "" {
		return 10 * time.Minute
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		t.Fatalf("HMRPC_LIVE_HANG: %v", err)
	}
	return d
}

// A callback receiver that accepts the CCU's connections and reads its
// requests but never answers. The first phase measures, with supervision
// off, how long each process keeps calling such a client, whether it still
// delivers once the receiver answers again, and whether a new init brings
// it back. The second asserts that a supervised connection notices the hang
// on every interface and recovers once it ends. It registers callbacks and
// pings; it stops no service.
func TestConnectionLiveHangingReceiver(t *testing.T) {
	env := liveSetup(t)
	names := []string{"BidCos-RF", "HmIP-RF", "VirtualDevices"}

	t.Run("processes facing a hanging receiver", func(t *testing.T) {
		hang := hangDuration(t)
		pol := livePolicy()
		pol.Supervision.CheckInterval = -1
		c, w, p := hangConnection(t, env, "hmrpclivehang", pol, names)
		ids := map[string]string{}
		for _, n := range names {
			ids[n], _ = c.InterfaceID(n)
			// The control: through the passing proxy every PONG arrives.
			if !pingAndAwaitPong(t, c, p, n, 30*time.Second) {
				t.Fatalf("%s: no PONG through the passing proxy", n)
			}
		}

		p.setHung(true)
		start := time.Now()
		released := false
		defer func() {
			if !released {
				p.release()
			}
		}()
		t.Logf("hanging for %s", hang)
		pings := map[string]int{}
		for time.Since(start) < hang {
			for _, n := range names {
				pings[n]++
				pc, _ := c.Interface(n)
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				if err := pc.Ping(ctx, ids[n]); err != nil {
					t.Logf("+%s ping %s: %v", time.Since(start).Round(time.Second), n, err)
				}
				cancel()
			}
			time.Sleep(5 * time.Second)
		}
		p.release()
		released = true
		end := time.Now()
		t.Logf("pings sent while hanging: %v", pings)
		p.report(t, ids, start, end)

		// Without a new init: does the process still deliver?
		for _, n := range names {
			if pingAndAwaitPong(t, c, p, n, 30*time.Second) {
				t.Logf("verdict %s: still delivers after the hang, without a new init", n)
			} else {
				t.Logf("verdict %s: delivers nothing after the hang without a new init", n)
			}
		}
		// After a new init every process must deliver again.
		for _, n := range names {
			m := w.mark()
			if err := c.Reconnect(n); err != nil {
				t.Fatal(err)
			}
			w.waitFor(t, m, 2*time.Minute, n+" registered again", recoveredOn(n))
			if !pingAndAwaitPong(t, c, p, n, 30*time.Second) {
				t.Errorf("%s: no PONG after a new init", n)
			}
		}
	})

	t.Run("supervised connection recovers from a hanging receiver", func(t *testing.T) {
		pol := livePolicy()
		check := pol.Supervision.CheckInterval
		c, w, p := hangConnection(t, env, "hmrpclivehangsup", pol, names)
		m := w.mark()
		p.setHung(true)
		released := false
		defer func() {
			if !released {
				p.release()
			}
		}()
		for _, n := range names {
			w.waitFor(t, m, 3*time.Minute, n+" loss", lostOn(n))
		}
		// Recovery runs against the hanging receiver for a while.
		time.Sleep(2 * time.Minute)
		mr := w.mark()
		p.release()
		released = true
		for _, n := range names {
			w.waitFor(t, mr, 4*time.Minute, n+" PONG after the release", func(e Event) bool {
				r, ok := e.(PongReceived)
				return ok && r.Interface == n
			})
		}
		settle(t, c, w, check)
	})
}
