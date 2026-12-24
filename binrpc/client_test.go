// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package binrpc

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// startServer serves h on a loopback listener until the test ends and
// returns the server and its address.
func startServer(t *testing.T, h hmrpc.Handler, opts ...ServerOption) (srv *Server, addr string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(h, opts...)
	served := make(chan error, 1)
	go func() { served <- s.Serve(ln) }()
	t.Cleanup(func() {
		_ = s.Close()
		if err := <-served; !errors.Is(err, ErrServerClosed) {
			t.Errorf("Serve = %v, want ErrServerClosed", err)
		}
	})
	return s, ln.Addr().String()
}

// startMux serves a fresh hmrpc.Mux and returns it with a client for it.
func startMux(t *testing.T, opts ...ServerOption) (*hmrpc.Mux, *Client) {
	t.Helper()
	mux := hmrpc.NewMux()
	_, addr := startServer(t, mux, opts...)
	c, err := NewClient(addr, WithInterface("CUxD"))
	if err != nil {
		t.Fatal(err)
	}
	return mux, c
}

// rawPeer accepts one connection and runs fn on it.
func rawPeer(t *testing.T, fn func(conn net.Conn)) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer func() { _ = conn.Close() }()
		fn(conn)
	}()
	return ln.Addr().String()
}

// drainRequest reads one request frame without decoding it.
func drainRequest(conn net.Conn) {
	head := make([]byte, headerSize)
	if _, err := io.ReadFull(conn, head); err != nil {
		return
	}
	_, _ = io.CopyN(io.Discard, conn, int64(binary.BigEndian.Uint32(head[4:])))
}

func TestClientCallReturnsTheHandlerResult(t *testing.T) {
	t.Parallel()
	mux, c := startMux(t)
	var sawArg atomic.Value
	mux.Handle("getValue", func(_ context.Context, params []value.Value) (value.Value, error) {
		addr, _ := value.AsString(params[0])
		sawArg.Store(addr)
		return value.Int(42), nil
	})

	v, err := c.Call(context.Background(), "getValue", value.String("ABC:1"))
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	if n, _ := value.AsInt(v); n != 42 {
		t.Fatalf("result=%v", v)
	}
	if sawArg.Load() != "ABC:1" {
		t.Fatalf("server saw arg=%v", sawArg.Load())
	}
}

func TestClientReturnsAFaultWithItsCallContext(t *testing.T) {
	t.Parallel()
	mux, c := startMux(t)
	mux.Handle("bad", func(context.Context, []value.Value) (value.Value, error) {
		return nil, &hmrpc.Fault{Code: -5, Message: "nope"}
	})

	_, err := c.Call(context.Background(), "bad")
	fault, ok := errors.AsType[*hmrpc.Fault](err)
	if !ok || fault.Code != -5 || fault.Message != "nope" {
		t.Fatalf("got %v, want fault -5", err)
	}
	if !errors.Is(err, hmrpc.ErrClientException) {
		t.Error("fault should classify as ErrClientException")
	}
	ctx, ok := hmrpc.ErrorContext(err)
	if !ok || ctx.Protocol != hmrpc.BINRPC || ctx.Method != "bad" || ctx.Interface != "CUxD" {
		t.Fatalf("context=%+v", ctx)
	}
}

func TestServerAnswersAGenericHandlerErrorWithFaultGeneral(t *testing.T) {
	t.Parallel()
	mux, c := startMux(t)
	mux.Handle("boom", func(context.Context, []value.Value) (value.Value, error) {
		return nil, errors.New("oops")
	})
	_, err := c.Call(context.Background(), "boom")
	fault, ok := errors.AsType[*hmrpc.Fault](err)
	if !ok || fault.Code != hmrpc.FaultGeneral || fault.Message != "oops" {
		t.Fatalf("got %v, want fault -1 oops", err)
	}
}

func TestServerPassesAWrappedFaultThroughUnchanged(t *testing.T) {
	t.Parallel()
	mux, c := startMux(t)
	mux.Handle("wrapped", func(context.Context, []value.Value) (value.Value, error) {
		return nil, errors.Join(errors.New("context"), &hmrpc.Fault{Code: -7, Message: "already a fault"})
	})
	_, err := c.Call(context.Background(), "wrapped")
	fault, ok := errors.AsType[*hmrpc.Fault](err)
	if !ok || fault.Code != -7 || fault.Message != "already a fault" {
		t.Fatalf("got %v, want fault -7", err)
	}
}

func TestClientReportsUnknownMethodAsFaultMethodNotFound(t *testing.T) {
	t.Parallel()
	_, c := startMux(t)
	_, err := c.Call(context.Background(), "nope")
	fault, ok := errors.AsType[*hmrpc.Fault](err)
	if !ok || fault.Code != hmrpc.FaultMethodNotFound {
		t.Fatalf("got %v, want fault -32601", err)
	}
}

func TestServerSendsANilResultAsEmptyString(t *testing.T) {
	t.Parallel()
	mux, c := startMux(t)
	mux.HandleFallback(hmrpc.HandlerFunc(func(context.Context, string, []value.Value) (value.Value, error) {
		return nil, nil
	}))
	v, err := c.Call(context.Background(), "void")
	if err != nil {
		t.Fatal(err)
	}
	if s, err := value.AsString(v); err != nil || s != "" {
		t.Fatalf("got %v (%v), want empty string", v, err)
	}
}

func TestClientServesConcurrentCalls(t *testing.T) {
	t.Parallel()
	mux, c := startMux(t)
	mux.Handle("echo", func(_ context.Context, params []value.Value) (value.Value, error) {
		return params[0], nil
	})

	const n = 20
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Go(func() {
			v, err := c.Call(context.Background(), "echo", value.Int(int32(i))) //nolint:gosec // i < 20
			if err != nil {
				errs <- err
				return
			}
			if got, _ := value.AsInt(v); got != i {
				errs <- errors.New("mismatch")
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent call error: %v", err)
	}
}

func TestNewClientRejectsAnEmptyAddress(t *testing.T) {
	t.Parallel()
	if _, err := NewClient(""); err == nil {
		t.Fatal("expected error")
	}
}

// A peer that reads the whole request frame and closes without answering
// leaves the call executed and its reply lost.
func TestClientReportsAReplyLostAfterTheFrameWasSent(t *testing.T) {
	t.Parallel()
	addr := rawPeer(t, drainRequest)
	c, err := NewClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = c.Call(ctx, "setValue", value.String("CUX2801001:1"), value.String("STATE"), value.Bool(true))
	if !errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("Call = %v, want ErrReplyLost", err)
	}
}

func TestClientKeepsARefusedDialANoConnection(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	c, err := NewClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Call(context.Background(), "setValue", value.String("CUX2801001:1"))
	if !errors.Is(err, hmrpc.ErrNoConnection) || errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("Call = %v, want ErrNoConnection without ErrReplyLost", err)
	}
	if _, ok := hmrpc.ErrorContext(err); !ok {
		t.Error("transport error carries no call context")
	}
}

// A request frame that could not be written in full never reached the
// remote, so the failure is not a lost reply.
func TestClientReportsAFailedWriteAsNoConnection(t *testing.T) {
	t.Parallel()
	c, err := NewClient("peer:1", WithDialer(func(context.Context, string, string) (net.Conn, error) {
		return &failingConn{writeErr: errors.New("broken pipe")}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Call(context.Background(), "ping")
	if !errors.Is(err, hmrpc.ErrNoConnection) || errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("Call = %v, want ErrNoConnection without ErrReplyLost", err)
	}
}

func TestClientReportsAFailedSetDeadlineAsNoConnection(t *testing.T) {
	t.Parallel()
	c, err := NewClient("peer:1", WithDialer(func(context.Context, string, string) (net.Conn, error) {
		return &failingConn{deadlineErr: errors.New("no deadlines")}, nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Call(context.Background(), "ping")
	if !errors.Is(err, hmrpc.ErrNoConnection) || errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("Call = %v, want ErrNoConnection without ErrReplyLost", err)
	}
}

// A reply that is not BIN-RPC is a client exception: the remote answered.
func TestClientReportsAGarbledReplyAsMalformedNotLost(t *testing.T) {
	t.Parallel()
	addr := rawPeer(t, func(conn net.Conn) {
		drainRequest(conn)
		_, _ = conn.Write([]byte("HTTP/1.1 400 Bad Request\r\n\r\n"))
	})
	c, err := NewClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Call(context.Background(), "ping")
	if !errors.Is(err, hmrpc.ErrMalformed) || errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("Call = %v, want ErrMalformed without ErrReplyLost", err)
	}
}

func TestClientRefusesAResponseAboveItsLimit(t *testing.T) {
	t.Parallel()
	mux, _ := startMux(t)
	mux.Handle("big", func(context.Context, []value.Value) (value.Value, error) {
		return value.String(string(make([]byte, 1024))), nil
	})
	// startMux's client has the default limit; build one with a small one.
	_, addr := startServer(t, mux)
	c, err := NewClient(addr, WithResponseLimit(100))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Call(context.Background(), "big")
	if !errors.Is(err, hmrpc.ErrMalformed) {
		t.Fatalf("Call = %v, want ErrMalformed for a response over the limit", err)
	}
}

func TestClientGivesUpWhenTheContextEnds(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	addr := rawPeer(t, func(conn net.Conn) {
		drainRequest(conn)
		<-release
	})
	t.Cleanup(func() { close(release) })

	c, err := NewClient(addr, WithIOTimeout(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = c.Call(ctx, "stuck")
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("Call = %v, want DeadlineExceeded and ErrReplyLost", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("Call did not return promptly after the context ended")
	}
}

func TestClientCancelledWhileWaitingForTheReplyIsReplyLost(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	written := make(chan struct{})
	addr := rawPeer(t, func(conn net.Conn) {
		drainRequest(conn)
		close(written)
		<-release
	})
	t.Cleanup(func() { close(release) })

	c, err := NewClient(addr, WithIOTimeout(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-written
		cancel()
	}()
	_, err = c.Call(ctx, "stuck")
	if !errors.Is(err, context.Canceled) || !errors.Is(err, hmrpc.ErrReplyLost) {
		t.Fatalf("Call = %v, want Canceled and ErrReplyLost", err)
	}
}

func TestClientIOTimeoutBoundsACallWithoutDeadline(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	addr := rawPeer(t, func(conn net.Conn) {
		drainRequest(conn)
		<-release
	})
	t.Cleanup(func() { close(release) })

	c, err := NewClient(addr, WithIOTimeout(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Call(context.Background(), "stuck")
	if !errors.Is(err, hmrpc.ErrReplyLost) || !errors.Is(err, context.DeadlineExceeded) && !isTimeout(err) {
		t.Fatalf("Call = %v, want a timed-out lost reply", err)
	}
}

func isTimeout(err error) bool {
	ne, ok := errors.AsType[net.Error](err)
	return ok && ne.Timeout()
}

func TestClientUsesTheConfiguredDialerAndDialTimeout(t *testing.T) {
	t.Parallel()
	var gotNetwork, gotAddr string
	var hadDeadline bool
	c, err := NewClient("ccu.invalid:8701",
		WithDialTimeout(time.Second),
		WithDialer(func(ctx context.Context, network, addr string) (net.Conn, error) {
			gotNetwork, gotAddr = network, addr
			_, hadDeadline = ctx.Deadline()
			return nil, errors.New("dial refused by test")
		}))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Call(context.Background(), "ping")
	if !errors.Is(err, hmrpc.ErrNoConnection) {
		t.Fatalf("Call = %v, want ErrNoConnection", err)
	}
	if gotNetwork != "tcp" || gotAddr != "ccu.invalid:8701" || !hadDeadline {
		t.Fatalf("dialer saw network=%q addr=%q deadline=%v", gotNetwork, gotAddr, hadDeadline)
	}
}

func TestClientOptionsIgnoreZeroValues(t *testing.T) {
	t.Parallel()
	c, err := NewClient("h:1", WithDialer(nil), WithDialTimeout(0), WithIOTimeout(-1),
		WithObserver(nil), WithResponseLimit(0))
	if err != nil {
		t.Fatal(err)
	}
	if c.dial == nil || c.dialTimeout != DefaultDialTimeout || c.ioTimeout != DefaultIOTimeout ||
		c.observer == nil || c.limit != MaxMessageSize {
		t.Fatalf("zero options replaced defaults: %+v", c)
	}
}

// recordingObserver counts Start and End and keeps the last result.
type recordingObserver struct {
	mu     sync.Mutex
	starts []hmrpc.Context
	ends   int
	spans  []hmrpc.Span
	last   hmrpc.Result
}

func (o *recordingObserver) Start(_ context.Context, call hmrpc.Context) hmrpc.Span {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.starts = append(o.starts, call)
	return len(o.starts)
}

func (o *recordingObserver) End(span hmrpc.Span, r hmrpc.Result) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ends++
	o.spans = append(o.spans, span)
	o.last = r
}

func TestClientReportsEveryCallToTheObserverOnce(t *testing.T) {
	t.Parallel()
	mux := hmrpc.NewMux()
	mux.Handle("ok", func(context.Context, []value.Value) (value.Value, error) { return value.Bool(true), nil })
	mux.Handle("fail", func(context.Context, []value.Value) (value.Value, error) {
		return nil, &hmrpc.Fault{Code: -2, Message: "x"}
	})
	_, addr := startServer(t, mux)
	obs := &recordingObserver{}
	c, err := NewClient(addr, WithObserver(obs), WithInterface("CUxD"))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := c.Call(context.Background(), "ok"); err != nil {
		t.Fatal(err)
	}
	if obs.ends != 1 || obs.last.Err != nil || obs.spans[0] != 1 {
		t.Fatalf("after success: ends=%d err=%v spans=%v", obs.ends, obs.last.Err, obs.spans)
	}
	_, callErr := c.Call(context.Background(), "fail")
	if obs.ends != 2 || obs.last.Err == nil || !errors.Is(obs.last.Err, hmrpc.ErrClientException) {
		t.Fatalf("after fault: ends=%d err=%v", obs.ends, obs.last.Err)
	}
	if obs.last.Err.Error() != callErr.Error() {
		t.Errorf("observer saw %v, caller got %v", obs.last.Err, callErr)
	}
	want := hmrpc.Context{Protocol: hmrpc.BINRPC, Method: "fail", Host: addr, Interface: "CUxD"}
	if len(obs.starts) != 2 || obs.starts[1] != want {
		t.Fatalf("starts=%+v, want second %+v", obs.starts, want)
	}
}

// An unencodable request fails before the wire and before the observer:
// Start is defined to run after the request is validated.
func TestClientDoesNotObserveARequestItCannotEncode(t *testing.T) {
	t.Parallel()
	obs := &recordingObserver{}
	c, err := NewClient("127.0.0.1:1", WithObserver(obs))
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Call(context.Background(), "setValue", value.DateTime{})
	if !errors.Is(err, hmrpc.ErrUnsupported) {
		t.Fatalf("Call = %v, want ErrUnsupported", err)
	}
	if _, ok := hmrpc.ErrorContext(err); !ok {
		t.Error("encode error carries no call context")
	}
	if len(obs.starts) != 0 || obs.ends != 0 {
		t.Fatalf("observer saw starts=%d ends=%d, want none", len(obs.starts), obs.ends)
	}
}

// failingConn is a net.Conn whose Write or SetDeadline fails.
type failingConn struct {
	writeErr    error
	deadlineErr error
}

func (c *failingConn) Read([]byte) (int, error) { return 0, io.EOF }
func (c *failingConn) Write(p []byte) (int, error) {
	if c.writeErr != nil {
		return 0, c.writeErr
	}
	return len(p), nil
}
func (c *failingConn) Close() error                     { return nil }
func (c *failingConn) LocalAddr() net.Addr              { return fixedAddr{} }
func (c *failingConn) RemoteAddr() net.Addr             { return fixedAddr{} }
func (c *failingConn) SetDeadline(time.Time) error      { return c.deadlineErr }
func (c *failingConn) SetReadDeadline(time.Time) error  { return nil }
func (c *failingConn) SetWriteDeadline(time.Time) error { return nil }

type fixedAddr struct{}

func (fixedAddr) Network() string { return "tcp" }
func (fixedAddr) String() string  { return "127.0.0.1:2001" }
