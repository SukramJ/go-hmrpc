// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// panicky records the events it gets and panics on the address "bad".
type panicky struct {
	callback.Unimplemented
	mu  sync.Mutex
	got []string
}

func (p *panicky) Event(_ context.Context, _, address, _ string, _ value.Value) error {
	p.mu.Lock()
	p.got = append(p.got, address)
	p.mu.Unlock()
	if address == "bad" {
		panic("handler bug")
	}
	return nil
}

func batchOf(id string, addresses ...string) []hmrpc.MulticallCall {
	out := make([]hmrpc.MulticallCall, 0, len(addresses))
	for _, a := range addresses {
		out = append(out, hmrpc.MulticallCall{Method: "event", Params: []value.Value{
			value.String(id), value.String(a), value.String("STATE"), value.Bool(true),
		}})
	}
	return out
}

// A handler that panics on one event of a batch loses that event, not those
// after it, and the sender gets its answer: without one rfd sends the whole
// batch again.
func TestPanicInABatchCostsOneEvent(t *testing.T) {
	for _, kind := range []string{"xmlrpc", "binrpc"} {
		t.Run(kind, func(t *testing.T) {
			r, err := New(Config{XMLRPC: &Listen{Host: "127.0.0.1"}, BINRPC: &Listen{Host: "127.0.0.1"}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = r.Close() })
			h := &panicky{}
			if err := r.Register("a", h); err != nil {
				t.Fatal(err)
			}
			if err := r.RegisterBINRPC("a", h); err != nil {
				t.Fatal(err)
			}
			if err := r.Start(t.Context()); err != nil {
				t.Fatal(err)
			}
			var c hmrpc.Caller
			if kind == "xmlrpc" {
				u, _ := r.XMLRPCURL("127.0.0.1", "a")
				c, err = xmlrpc.NewClient(u)
			} else {
				c, err = binrpc.NewClient(r.BINRPCAddr().String())
			}
			if err != nil {
				t.Fatal(err)
			}
			res, err := hmrpc.Multicall(t.Context(), c, batchOf("a", "one", "bad", "three"))
			if err != nil {
				t.Errorf("the batch went unanswered: %v", err)
			} else if res[0].Err != nil || res[1].Err == nil || res[2].Err != nil {
				t.Errorf("answers = %+v", res)
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			if want := []string{"one", "bad", "three"}; !slices.Equal(h.got, want) {
				t.Errorf("events = %v, want %v", h.got, want)
			}
		})
	}
}

// shortListener fails its first Accept for want of buffers.
type shortListener struct {
	net.Listener
	once sync.Once
}

func (l *shortListener) Accept() (net.Conn, error) {
	var err error
	l.once.Do(func() {
		err = &net.OpError{Op: "accept", Net: "tcp", Err: os.NewSyscallError("accept4", syscall.ENOBUFS)}
	})
	if err != nil {
		return nil, err
	}
	return l.Listener.Accept()
}

// A passing shortage of the machine does not end a listener.
func TestListenerOutlivesAShortage(t *testing.T) {
	r, err := New(Config{XMLRPC: &Listen{Host: "127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	r.xmlrpcBase.ln = &shortListener{Listener: r.xmlrpcBase.ln}
	h := &panicky{}
	if err := r.Register("a", h); err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	u, _ := r.XMLRPCURL("127.0.0.1", "a")
	c, err := xmlrpc.NewClient(u)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := hmrpc.Multicall(ctx, c, batchOf("a", "one")); err != nil {
		t.Errorf("no callback after the shortage: %v", err)
	}
}

// A socket that is gone is bound again at the same address; meanwhile Stats
// says that no callback gets through.
func TestListenerIsBoundAgain(t *testing.T) {
	r, err := New(Config{XMLRPC: &Listen{Host: "127.0.0.1"}, BINRPC: &Listen{Host: "127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	again := make(chan struct{})
	for _, l := range []*revivingListener{r.xmlrpcBase, r.binrpcBase} {
		bind := l.bind
		l.bind = func(ctx context.Context) (net.Listener, error) { <-again; return bind(ctx) }
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if s := r.Stats(); s.XMLRPCError != nil || s.BINRPCError != nil {
		t.Fatalf("healthy: %+v", s)
	}
	_, _ = r.xmlrpcBase.ln.Close(), r.binrpcBase.ln.Close()
	waitFor(t, "the failure in Stats", func() bool { s := r.Stats(); return s.XMLRPCError != nil && s.BINRPCError != nil })
	close(again)
	waitFor(t, "listening again", func() bool { s := r.Stats(); return s.XMLRPCError == nil && s.BINRPCError == nil })
	for _, a := range []string{r.XMLRPCAddr().String(), r.BINRPCAddr().String()} {
		c, err := net.Dial("tcp", a)
		if err != nil {
			t.Errorf("dial %s: %v", a, err)
			continue
		}
		_ = c.Close()
	}
}

func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// Close while the address cannot be bound does not wait for it.
func TestCloseWhileBindingAgain(t *testing.T) {
	r, err := New(Config{XMLRPC: &Listen{Host: "127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	r.xmlrpcBase.bind = func(context.Context) (net.Listener, error) { return nil, syscall.EADDRINUSE }
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	_ = r.xmlrpcBase.ln.Close()
	waitFor(t, "the failure", func() bool { return errors.Is(r.Stats().XMLRPCError, syscall.EADDRINUSE) })
	done := make(chan struct{})
	go func() { _ = r.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close waits for the address")
	}
}

// A filter that panics refuses its peer and leaves the process running.
func TestPanickingAllowlistRefusesThePeer(t *testing.T) {
	var calls atomic.Int64
	var log bytes.Buffer
	r, err := New(Config{
		XMLRPC: &Listen{Host: "127.0.0.1"}, BINRPC: &Listen{Host: "127.0.0.1"},
		PeerAllowlist: func() []netip.Prefix { calls.Add(1); panic("filter bug") },
		OnPeerRefused: func(RefusedPeer) { panic("observer bug") },
		Logger:        slog.New(slog.NewTextHandler(&log, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, a := range []string{r.XMLRPCAddr().String(), r.BINRPCAddr().String()} {
		for range 2 {
			c, err := net.Dial("tcp", a)
			if err != nil {
				t.Fatal(err)
			}
			_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
			if _, err := c.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
				t.Errorf("the peer was admitted: %v", err)
			}
			_ = c.Close()
		}
	}
	_ = r.Close()
	if calls.Load() != 4 {
		t.Errorf("%d peers judged, want 4", calls.Load())
	}
	if n := strings.Count(log.String(), "consumer code panicked"); n != 2 {
		t.Errorf("%d records, want one for the filter and one for the observer:\n%s", n, log.String())
	}
}

// slowHandler takes its time over each event, whatever its context says.
type slowHandler struct {
	callback.Unimplemented
	d       time.Duration
	started chan struct{}
}

func (h *slowHandler) Event(context.Context, string, string, string, value.Value) error {
	h.started <- struct{}{}
	time.Sleep(h.d)
	return nil
}

// A handler on one listener that uses up the time of Close takes none from a
// callback on the other.
func TestListenersCloseSideBySide(t *testing.T) {
	r, err := New(Config{XMLRPC: &Listen{Host: "127.0.0.1"}, BINRPC: &Listen{Host: "127.0.0.1"}, ShutdownTimeout: 400 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	hang := &slowHandler{d: 800 * time.Millisecond, started: make(chan struct{}, 1)}
	brief := &slowHandler{d: 200 * time.Millisecond, started: make(chan struct{}, 1)}
	if err := errors.Join(r.Register("a", hang), r.RegisterBINRPC("a", brief), r.Start(t.Context())); err != nil {
		t.Fatal(err)
	}
	u, _ := r.XMLRPCURL("127.0.0.1", "a")
	xc, _ := xmlrpc.NewClient(u)
	bc, _ := binrpc.NewClient(r.BINRPCAddr().String())
	go func() { _, _ = hmrpc.Multicall(context.Background(), xc, batchOf("a", "x")) }()
	<-hang.started
	answered := make(chan error, 1)
	go func() {
		_, err := hmrpc.Multicall(context.Background(), bc, batchOf("a", "x"))
		answered <- err
	}()
	<-brief.started
	err = r.Close()
	if err == nil || !strings.Contains(err.Error(), "xmlrpc") || strings.Contains(err.Error(), "binrpc") {
		t.Errorf("Close = %v, want the xmlrpc listener only", err)
	}
	if err := <-answered; err != nil {
		t.Errorf("the callback on the other listener was cut off: %v", err)
	}
}

// An old registration that nobody serves does not fill the log.
func TestUnroutedCallbacksAreLoggedOnce(t *testing.T) {
	var log bytes.Buffer
	r, err := New(Config{
		XMLRPC: &Listen{Host: "127.0.0.1"}, BINRPC: &Listen{Host: "127.0.0.1"},
		Logger: slog.New(slog.NewTextHandler(&log, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	u, _ := r.XMLRPCURL("127.0.0.1", "gone")
	xc, _ := xmlrpc.NewClient(u)
	bc, _ := binrpc.NewClient(r.BINRPCAddr().String())
	event := batchOf("gone", "x")[0]
	for range 20 {
		_, _ = xc.Call(t.Context(), event.Method, event.Params...)
		_, _ = bc.Call(t.Context(), event.Method, event.Params...)
		_, _ = hmrpc.Multicall(t.Context(), bc, batchOf("gone", "x"))
	}
	_ = r.Close()
	if n := strings.Count(log.String(), "level=WARN"); n != 3 {
		t.Errorf("%d warnings for 60 callbacks, want one of each kind:\n%s", n, log.String())
	}
	if s := r.Stats(); s.XMLRPCUnroutable != 20 || s.BINRPCUnroutable != 40 {
		t.Errorf("counted %+v", s)
	}
}

// The reason why no port of a range could be bound is part of the error.
func TestPortRangeNamesTheReason(t *testing.T) {
	_, err := New(Config{XMLRPC: &Listen{Host: "192.0.2.1", PortRange: &PortRange{Lo: 40000, Hi: 40002}}})
	// The number behind it differs between the systems, so any will do.
	if _, ok := errors.AsType[syscall.Errno](err); !errors.Is(err, ErrNoPortInRange) || !ok {
		t.Errorf("err = %v", err)
	}
}

// finishes counts the callbacks an observer saw begin and end.
type finishes struct{ started, finished atomic.Int64 }

func (f *finishes) CallbackStarted(string, string) { f.started.Add(1) }
func (f *finishes) CallbackFinished(string, string, time.Duration, error) {
	f.finished.Add(1)
	panic("observer bug")
}

// The observer hears the end of a callback whose handler panicked, and its
// own panic costs nothing.
func TestObserverHearsTheEndOfAPanic(t *testing.T) {
	r, err := New(Config{XMLRPC: &Listen{Host: "127.0.0.1"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	obs := &finishes{}
	if err := errors.Join(r.Register("a", &panicky{}, WithObserver(obs)), r.Start(t.Context())); err != nil {
		t.Fatal(err)
	}
	u, _ := r.XMLRPCURL("127.0.0.1", "a")
	c, _ := xmlrpc.NewClient(u)
	bad := batchOf("a", "bad")[0]
	var f *hmrpc.Fault
	if _, err := c.Call(t.Context(), bad.Method, bad.Params...); !errors.As(err, &f) {
		t.Errorf("answer = %v, want a fault", err)
	}
	if obs.started.Load() != 1 || obs.finished.Load() != 1 {
		t.Errorf("started %d, finished %d", obs.started.Load(), obs.finished.Load())
	}
}
