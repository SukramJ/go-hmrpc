// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package binrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, d time.Duration, cond func() bool) bool {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return cond()
}

// expectClosed fails the test unless the server closes conn within two
// seconds without sending anything.
func expectClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := conn.Read(make([]byte, 64))
	if n != 0 || err == nil || isTimeout(err) {
		t.Fatalf("server did not close the connection: n=%d err=%v", n, err)
	}
}

func echoMux() *hmrpc.Mux {
	mux := hmrpc.NewMux()
	mux.Handle("echo", func(_ context.Context, params []value.Value) (value.Value, error) {
		return params[0], nil
	})
	return mux
}

func TestServerClosesAConnectionThatSendsNoBINRPC(t *testing.T) {
	t.Parallel()
	_, addr := startServer(t, echoMux())
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_, _ = conn.Write([]byte("JUNK_BYTES_NOT_BINRPC"))
	expectClosed(t, conn)
}

func TestServerSurvivesAPeerThatLeavesBeforeTheAnswer(t *testing.T) {
	t.Parallel()
	s, addr := startServer(t, echoMux())
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteRequest(conn, "echo", []value.Value{value.Int(1)}); err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	if !waitFor(t, 2*time.Second, func() bool { return s.ActiveConnections() == 0 }) {
		t.Fatalf("handler still active: %d", s.ActiveConnections())
	}
}

// A result BIN-RPC cannot carry ends the connection without an answer.
func TestServerClosesTheConnectionWhenTheResultCannotBeEncoded(t *testing.T) {
	t.Parallel()
	mux := hmrpc.NewMux()
	mux.Handle("when", func(context.Context, []value.Value) (value.Value, error) {
		return value.DateTime(time.Unix(-1, 0)), nil
	})
	_, addr := startServer(t, mux)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := WriteRequest(conn, "when", nil); err != nil {
		t.Fatal(err)
	}
	expectClosed(t, conn)
}

// A fault whose text has no ISO-8859-1 form cannot be sent either.
func TestServerClosesTheConnectionWhenTheFaultCannotBeEncoded(t *testing.T) {
	t.Parallel()
	mux := hmrpc.NewMux()
	mux.Handle("euro", func(context.Context, []value.Value) (value.Value, error) {
		return nil, errors.New("costs 5 €")
	})
	_, addr := startServer(t, mux)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := WriteRequest(conn, "euro", nil); err != nil {
		t.Fatal(err)
	}
	expectClosed(t, conn)
}

// TestServerServesEveryRequestOnOneConnection pins that a peer which keeps
// its socket open across calls, as the CCU's own libXmlRpc client does,
// gets every call answered, not only the first.
func TestServerServesEveryRequestOnOneConnection(t *testing.T) {
	t.Parallel()
	var events atomic.Int64
	mux := hmrpc.NewMux()
	mux.Handle("event", func(context.Context, []value.Value) (value.Value, error) {
		events.Add(1)
		return nil, nil
	})
	_, addr := startServer(t, mux)

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	for i, param := range []string{"STATE", "LEVEL", "PRESS_SHORT"} {
		if err := WriteRequest(conn, "event", []value.Value{
			value.String("CUxD"), value.String("CUX2801001:1"),
			value.String(param), value.String("1"),
		}); err != nil {
			t.Fatalf("request %d: write: %v", i, err)
		}
		if _, err := ReadResponse(conn); err != nil {
			t.Fatalf("request %d on the same connection got no response: %v", i, err)
		}
	}
	if got := events.Load(); got != 3 {
		t.Fatalf("delivered %d events over one connection, want 3", got)
	}
}

func TestServerRefusesARequestAboveItsLimit(t *testing.T) {
	t.Parallel()
	_, addr := startServer(t, echoMux(), WithRequestLimit(64))
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := WriteRequest(conn, "echo", []value.Value{value.String(string(make([]byte, 128)))}); err != nil {
		t.Fatal(err)
	}
	expectClosed(t, conn)
}

func TestServerIOTimeoutClosesAnIdleConnection(t *testing.T) {
	t.Parallel()
	s, addr := startServer(t, echoMux(), WithServerIOTimeout(50*time.Millisecond))
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	expectClosed(t, conn)
	if !waitFor(t, 2*time.Second, func() bool { return s.ActiveConnections() == 0 }) {
		t.Fatalf("handler still active: %d", s.ActiveConnections())
	}
}

func TestServerOptionsIgnoreZeroValues(t *testing.T) {
	t.Parallel()
	s := NewServer(echoMux(), WithServerIOTimeout(0), WithRequestLimit(-1), WithMaxConnections(0), WithLogger(nil))
	if s.ioTimeout != DefaultServerIOTimeout || s.limit != MaxMessageSize || s.slots != nil || s.logger == nil {
		t.Fatalf("zero options replaced defaults: io=%v limit=%d slots=%v", s.ioTimeout, s.limit, s.slots)
	}
	_ = s.Close()
}

func TestNewServerPanicsOnANilHandler(t *testing.T) {
	t.Parallel()
	defer func() {
		if recover() == nil {
			t.Fatal("NewServer(nil) did not panic")
		}
	}()
	_ = NewServer(nil)
}

// --- multicall ---

func subCall(method string, params ...value.Value) value.Struct {
	return value.Struct{Members: []value.Member{
		{Name: "methodName", Value: value.String(method)},
		{Name: "params", Value: value.Array(params)},
	}}
}

// recordedEvents is an "event" handler that keeps its arguments as strings.
type recordedEvents struct {
	mu     sync.Mutex
	events [][]string
}

func (r *recordedEvents) handle(_ context.Context, params []value.Value) (value.Value, error) {
	if len(params) != 4 {
		return nil, errors.New("event: want 4 params")
	}
	row := make([]string, 4)
	for i, p := range params {
		row[i], _ = value.AsString(p)
	}
	if row[0] != "CUxD" {
		return nil, errors.New("unknown interface " + row[0])
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, row)
	return nil, nil
}

func (r *recordedEvents) snapshot() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]string(nil), r.events...)
}

// CUxD delivers even a single event wrapped in system.multicall. The server
// hands the envelope to the handler unchanged; hmrpc.Mux unwraps it, and the
// inner event arrives with its arguments intact.
func TestServerDeliversACUxDMulticallEnvelopeThroughTheMux(t *testing.T) {
	t.Parallel()
	rec := &recordedEvents{}
	mux, c := startMux(t)
	mux.Handle("event", rec.handle)

	envelope := value.Array{subCall("event",
		value.String("CUxD"), value.String("CENTRAL"), value.String("PONG"), value.String("CUxD#tok1"))}
	res, err := c.Call(context.Background(), "system.multicall", envelope)
	if err != nil {
		t.Fatalf("multicall envelope must dispatch, got: %v", err)
	}
	if arr, err := value.AsArray(res); err != nil || len(arr) != 1 {
		t.Fatalf("result %v, want one entry", value.Format(res))
	}
	got := rec.snapshot()
	want := []string{"CUxD", "CENTRAL", "PONG", "CUxD#tok1"}
	if len(got) != 1 {
		t.Fatalf("want exactly 1 delivered event, got %v", got)
	}
	for i, w := range want {
		if got[0][i] != w {
			t.Errorf("event arg %d = %q, want %q", i, got[0][i], w)
		}
	}
}

// One failing sub-call must not discard the batch: CUxD coalesces bursts,
// so the real events next to it would be lost.
func TestServerMulticallIsolatesAFailingSubCall(t *testing.T) {
	t.Parallel()
	rec := &recordedEvents{}
	mux, c := startMux(t)
	mux.Handle("event", rec.handle)

	event := func(iface, addr string) hmrpc.MulticallCall {
		return hmrpc.MulticallCall{Method: "event", Params: []value.Value{
			value.String(iface), value.String(addr), value.String("STATE"), value.String("1"),
		}}
	}
	results, err := hmrpc.Multicall(context.Background(), c, []hmrpc.MulticallCall{
		event("CUxD", "CUX2801001:1"),
		event("other", "CUX2801001:1"),
		event("CUxD", "CUX2801001:2"),
	})
	if err != nil {
		t.Fatalf("a batch with one failing member must not fail as a whole: %v", err)
	}
	if len(results) != 3 || results[0].Err != nil || results[1].Err == nil || results[2].Err != nil {
		t.Fatalf("results = %+v, want ok, fault, ok", results)
	}
	got := rec.snapshot()
	if len(got) != 2 || got[0][1] != "CUX2801001:1" || got[1][1] != "CUX2801001:2" {
		t.Fatalf("delivered %v, want both routable sub-calls in order", got)
	}
}

// --- accept loop ---

// scriptedConn is a net.Conn whose Read fails at once, so the handler takes
// its read-error exit and closes it. The close is the signal that the accept
// loop delivered this connection to a handler.
type scriptedConn struct {
	closed    chan struct{}
	closeOnce sync.Once
}

func (c *scriptedConn) Read([]byte) (int, error)         { return 0, io.EOF }
func (c *scriptedConn) Write(b []byte) (int, error)      { return len(b), nil }
func (c *scriptedConn) LocalAddr() net.Addr              { return fixedAddr{} }
func (c *scriptedConn) RemoteAddr() net.Addr             { return fixedAddr{} }
func (c *scriptedConn) SetDeadline(time.Time) error      { return nil }
func (c *scriptedConn) SetReadDeadline(time.Time) error  { return nil }
func (c *scriptedConn) SetWriteDeadline(time.Time) error { return nil }

func (c *scriptedConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return nil
}

type scriptedStep struct {
	conn net.Conn
	err  error
}

// scriptedListener replays a fixed sequence of Accept outcomes and then
// blocks until closed, the way a real listener waits for the next peer.
type scriptedListener struct {
	mu        sync.Mutex
	steps     []scriptedStep
	closed    chan struct{}
	closeOnce sync.Once
}

func newScriptedListener(steps ...scriptedStep) *scriptedListener {
	return &scriptedListener{steps: steps, closed: make(chan struct{})}
}

func (l *scriptedListener) Accept() (net.Conn, error) {
	l.mu.Lock()
	if len(l.steps) > 0 {
		step := l.steps[0]
		l.steps = l.steps[1:]
		l.mu.Unlock()
		return step.conn, step.err
	}
	l.mu.Unlock()
	<-l.closed
	return nil, net.ErrClosed
}

func (l *scriptedListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return nil
}

func (l *scriptedListener) Addr() net.Addr { return fixedAddr{} }

func (l *scriptedListener) isClosed() bool {
	select {
	case <-l.closed:
		return true
	default:
		return false
	}
}

type timeoutErr struct{}

func (timeoutErr) Error() string   { return "i/o timeout" }
func (timeoutErr) Timeout() bool   { return true }
func (timeoutErr) Temporary() bool { return true }

// The accept loop rides out the failures a busy host produces; the
// connection queued behind them still reaches a handler. Returning on the
// first of them would leave the callback port dead for the process's life.
func TestServeRetriesRecoverableAcceptErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "peer reset between SYN and accept", err: syscall.ECONNABORTED},
		{name: "process descriptor exhaustion", err: syscall.EMFILE},
		{name: "system descriptor exhaustion", err: syscall.ENFILE},
		{name: "interrupted syscall", err: syscall.EINTR},
		{name: "listener deadline", err: timeoutErr{}},
		{name: "wrapped by the net package", err: &net.OpError{Op: "accept", Err: syscall.ECONNABORTED}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			conn := &scriptedConn{closed: make(chan struct{})}
			ln := newScriptedListener(scriptedStep{err: tc.err}, scriptedStep{err: tc.err}, scriptedStep{conn: conn})
			srv := NewServer(echoMux(), WithLogger(slog.New(slog.DiscardHandler)))
			done := make(chan error, 1)
			go func() { done <- srv.Serve(ln) }()

			select {
			case <-conn.closed:
			case err := <-done:
				t.Fatalf("Serve returned %v before the queued connection was handled", err)
			case <-time.After(5 * time.Second):
				t.Fatal("the connection queued behind the recoverable accept failures never reached a handler")
			}
			if err := srv.Shutdown(context.Background()); err != nil {
				t.Fatalf("Shutdown: %v", err)
			}
			if err := <-done; !errors.Is(err, ErrServerClosed) {
				t.Fatalf("Serve after Shutdown = %v, want ErrServerClosed", err)
			}
		})
	}
}

// Shutdown during the backoff wait ends Serve without waiting it out.
func TestServeStopsDuringAcceptBackoff(t *testing.T) {
	t.Parallel()
	steps := make([]scriptedStep, 0, 20)
	for range 20 {
		steps = append(steps, scriptedStep{err: syscall.EMFILE})
	}
	ln := newScriptedListener(steps...)
	srv := NewServer(echoMux())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	time.Sleep(50 * time.Millisecond)
	_ = srv.Close()
	select {
	case err := <-done:
		if !errors.Is(err, ErrServerClosed) {
			t.Fatalf("Serve = %v, want ErrServerClosed", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not stop during the accept backoff")
	}
}

// A failure that is not recoverable ends the loop, and the listener is
// closed on the way out so the port is not held by nobody accepting.
func TestServeFatalAcceptErrorUnbindsTheListener(t *testing.T) {
	t.Parallel()
	fatal := errors.New("listener is gone")
	ln := newScriptedListener(scriptedStep{err: fatal})
	srv := NewServer(echoMux())
	t.Cleanup(func() { _ = srv.Close() })

	done := make(chan error, 1)
	go func() { done <- srv.Serve(ln) }()
	select {
	case err := <-done:
		if !errors.Is(err, fatal) {
			t.Fatalf("Serve = %v, want it to wrap %v", err, fatal)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Serve did not return on a fatal accept error")
	}
	if !ln.isClosed() {
		t.Fatal("listener still bound after Serve gave up")
	}
}

// The backoff envelope is net/http's, so a host under descriptor pressure
// sees the same behaviour from every listener.
func TestNextAcceptRetryDelayGrowsToTheCap(t *testing.T) {
	t.Parallel()
	got := nextAcceptRetryDelay(0)
	if got != 5*time.Millisecond {
		t.Fatalf("first delay = %v, want 5ms", got)
	}
	for range 20 {
		next := nextAcceptRetryDelay(got)
		if next <= got && got != time.Second {
			t.Fatalf("delay did not grow: %v -> %v", got, next)
		}
		if next > time.Second {
			t.Fatalf("delay %v exceeds the 1s cap", next)
		}
		got = next
	}
	if got != time.Second {
		t.Fatalf("delay settled at %v, want the 1s cap", got)
	}
}

// --- active connections, peer filter, connection cap ---

func TestServerCountsActiveConnections(t *testing.T) {
	t.Parallel()
	s, addr := startServer(t, echoMux())
	if n := s.ActiveConnections(); n != 0 {
		t.Fatalf("initial ActiveConnections=%d, want 0", n)
	}
	conns := make([]net.Conn, 0, 3)
	for range 3 {
		c, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		conns = append(conns, c)
	}
	if !waitFor(t, 2*time.Second, func() bool { return s.ActiveConnections() == 3 }) {
		t.Fatalf("expected 3 active connections, got %d", s.ActiveConnections())
	}
	for _, c := range conns {
		_ = c.Close()
	}
	if !waitFor(t, 3*time.Second, func() bool { return s.ActiveConnections() == 0 }) {
		t.Fatalf("after close ActiveConnections=%d, want 0", s.ActiveConnections())
	}
}

// A refused peer is closed in the accept loop, before a handler exists.
func TestServerClosesARefusedPeerBeforeAHandlerStarts(t *testing.T) {
	t.Parallel()
	var asked atomic.Int64
	s, addr := startServer(t, echoMux(), WithPeerFilter(func(net.Addr) bool {
		asked.Add(1)
		return false
	}))
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	expectClosed(t, conn)
	if asked.Load() != 1 {
		t.Fatalf("peer filter consulted %d times, want 1", asked.Load())
	}
	if n := s.ActiveConnections(); n != 0 {
		t.Fatalf("ActiveConnections = %d, want 0: a refused peer must never reach a handler", n)
	}
}

func TestServerHandsAnAdmittedPeerToAHandler(t *testing.T) {
	t.Parallel()
	var sawRemote atomic.Value
	s, addr := startServer(t, echoMux(), WithPeerFilter(func(a net.Addr) bool {
		sawRemote.Store(a.String())
		return true
	}))
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.Close() }()
	if !waitFor(t, 2*time.Second, func() bool { return s.ActiveConnections() == 1 }) {
		t.Fatalf("ActiveConnections = %d, want 1", s.ActiveConnections())
	}
	if sawRemote.Load() != conn.LocalAddr().String() {
		t.Fatalf("filter saw %v, want the peer address %v", sawRemote.Load(), conn.LocalAddr())
	}
}

// With the cap reached, a further peer is not served until a slot frees.
func TestServerMaxConnectionsHoldsBackTheNextPeer(t *testing.T) {
	t.Parallel()
	s, addr := startServer(t, echoMux(), WithMaxConnections(1))
	first, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	if !waitFor(t, 2*time.Second, func() bool { return s.ActiveConnections() == 1 }) {
		t.Fatal("first connection not served")
	}
	second, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = second.Close() }()
	time.Sleep(50 * time.Millisecond)
	if n := s.ActiveConnections(); n != 1 {
		t.Fatalf("ActiveConnections = %d with a cap of 1", n)
	}
	_ = first.Close()

	// The second peer is served once the first slot is free.
	_ = second.SetDeadline(time.Now().Add(5 * time.Second))
	if err := WriteRequest(second, "echo", []value.Value{value.Int(7)}); err != nil {
		t.Fatal(err)
	}
	resp, err := ReadResponse(second)
	if err != nil {
		t.Fatalf("second peer never served: %v", err)
	}
	if n, _ := value.AsInt(resp.Value); n != 7 {
		t.Fatalf("echo = %v", resp.Value)
	}
}

// --- shutdown ---

// Every accepted connection is either tracked strictly before shutdown sets
// its flag, or refused. Dialling while Close runs is the interleaving a CCU
// pushing events into a stopping process produces; -race reports a
// WaitGroup misuse if the ordering breaks.
func TestTrackConnOrdersAgainstShutdown(t *testing.T) {
	t.Parallel()
	for range 20 {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addr := ln.Addr().String()
		srv := NewServer(echoMux())
		served := make(chan error, 1)
		go func() { served <- srv.Serve(ln) }()

		var dialers sync.WaitGroup
		start := make(chan struct{})
		for range 8 {
			dialers.Go(func() {
				<-start
				conn, err := net.Dial("tcp", addr)
				if err != nil {
					return // refused: the listener is already down
				}
				_ = conn.Close()
			})
		}
		closed := make(chan struct{})
		go func() {
			defer close(closed)
			<-start
			_ = srv.Close()
		}()
		close(start)
		dialers.Wait()
		<-closed
		if err := <-served; !errors.Is(err, ErrServerClosed) {
			t.Fatalf("Serve = %v, want ErrServerClosed", err)
		}
	}
}

func TestTrackConnRefusesAfterShutdown(t *testing.T) {
	t.Parallel()
	srv := NewServer(echoMux())
	c := &serverConn{Conn: &scriptedConn{closed: make(chan struct{})}}
	if !srv.trackConn(c) {
		t.Fatal("trackConn refused a connection on a running server")
	}
	srv.untrackConn(c)
	if err := srv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if srv.trackConn(&serverConn{Conn: c.Conn}) {
		t.Error("trackConn accepted a connection after shutdown began")
	}
}

func TestServeAfterShutdownReturnsErrServerClosedAndClosesTheListener(t *testing.T) {
	t.Parallel()
	srv := NewServer(echoMux())
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	ln := newScriptedListener()
	if err := srv.Serve(ln); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("Serve = %v, want ErrServerClosed", err)
	}
	if !ln.isClosed() {
		t.Fatal("Serve after shutdown left the listener open")
	}
}

func TestServerCloseIsIdempotent(t *testing.T) {
	t.Parallel()
	srv := NewServer(echoMux())
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// slowHandler blocks every call until released and reports when one began.
type slowHandler struct {
	started chan struct{}
	release chan struct{}
	ctxErr  atomic.Value
}

func newSlowHandler() *slowHandler {
	return &slowHandler{started: make(chan struct{}, 8), release: make(chan struct{})}
}

func (h *slowHandler) ServeRPC(ctx context.Context, _ string, _ []value.Value) (value.Value, error) {
	h.started <- struct{}{}
	select {
	case <-h.release:
	case <-ctx.Done():
		h.ctxErr.Store(ctx.Err())
		return nil, ctx.Err()
	}
	return value.String("done"), nil
}

// A graceful shutdown lets the request in flight be answered, and returns
// only after it was.
func TestShutdownWaitsForTheRequestInFlight(t *testing.T) {
	t.Parallel()
	h := newSlowHandler()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(h)
	served := make(chan error, 1)
	go func() { served <- srv.Serve(ln) }()

	c, err := NewClient(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	callDone := make(chan error, 1)
	var result value.Value
	go func() {
		var err error
		result, err = c.Call(context.Background(), "slow")
		callDone <- err
	}()
	<-h.started

	shutDone := make(chan error, 1)
	go func() { shutDone <- srv.Shutdown(context.Background()) }()
	if err := <-served; !errors.Is(err, ErrServerClosed) {
		t.Fatalf("Serve = %v, want ErrServerClosed", err)
	}
	select {
	case err := <-shutDone:
		t.Fatalf("Shutdown returned %v while a request was in flight", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(h.release)
	if err := <-callDone; err != nil {
		t.Fatalf("in-flight call failed during graceful shutdown: %v", err)
	}
	if s, _ := value.AsString(result); s != "done" {
		t.Fatalf("result = %v", result)
	}
	if err := <-shutDone; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// A kept-open connection waiting for its next request does not hold a
// graceful shutdown up until its I/O timeout.
func TestShutdownClosesIdleKeptOpenConnections(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(echoMux(), WithServerIOTimeout(time.Hour))
	go func() { _ = srv.Serve(ln) }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if err := WriteRequest(conn, "echo", []value.Value{value.Int(1)}); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadResponse(conn); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown = %v, want the idle connection closed and nil", err)
	}
	expectClosed(t, conn)
}

// When the shutdown context ends first, the handlers' context is cancelled
// and Shutdown reports the context's error.
func TestShutdownTurnsForcefulWhenItsContextEnds(t *testing.T) {
	t.Parallel()
	h := newSlowHandler()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(h)
	go func() { _ = srv.Serve(ln) }()

	c, err := NewClient(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	callDone := make(chan error, 1)
	go func() {
		_, err := c.Call(context.Background(), "slow")
		callDone <- err
	}()
	<-h.started

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := srv.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v, want DeadlineExceeded", err)
	}
	if err := <-callDone; err == nil {
		t.Fatal("the call in flight succeeded after a forced shutdown")
	}
	if !waitFor(t, 2*time.Second, func() bool { return h.ctxErr.Load() != nil }) {
		t.Fatal("handler context was not cancelled")
	}
}

func TestCloseCancelsHandlersAndWaitsForThem(t *testing.T) {
	t.Parallel()
	h := newSlowHandler()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewServer(h)
	go func() { _ = srv.Serve(ln) }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	var frame bytes.Buffer
	if err := WriteRequest(&frame, "slow", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(frame.Bytes()); err != nil {
		t.Fatal(err)
	}
	<-h.started
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	if h.ctxErr.Load() == nil {
		t.Fatal("Close returned before the handler saw its context cancelled")
	}
	if n := srv.ActiveConnections(); n != 0 {
		t.Fatalf("ActiveConnections = %d after Close", n)
	}
}

func TestServerDropsTheConnectionWhenTheHandlerAsksTo(t *testing.T) {
	t.Parallel()
	mux := echoMux()
	mux.Handle("init", func(context.Context, []value.Value) (value.Value, error) {
		return nil, fmt.Errorf("simulated crash: %w", hmrpc.ErrDropConnection)
	})
	_, addr := startServer(t, mux)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := WriteRequest(conn, "init", []value.Value{value.String("x")}); err != nil {
		t.Fatal(err)
	}
	expectClosed(t, conn)
}

// TestServerAnswersAfterAHandlerSlowerThanTheIOTimeout: the I/O timeout
// bounds reads and writes, not the handler, so an answer that comes later is
// still delivered.
func TestServerAnswersAfterAHandlerSlowerThanTheIOTimeout(t *testing.T) {
	t.Parallel()
	const ioTimeout = 250 * time.Millisecond
	mux := hmrpc.NewMux()
	mux.Handle("slow", func(context.Context, []value.Value) (value.Value, error) {
		time.Sleep(2 * ioTimeout)
		return value.Int(7), nil
	})
	_, addr := startServer(t, mux, WithServerIOTimeout(ioTimeout))
	c, err := NewClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if v, err := c.Call(ctx, "slow"); err != nil || v != value.Int(7) {
		t.Errorf("Call = %v, %v; want the answer", v, err)
	}
}
