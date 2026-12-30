// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package binrpc

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// syncBuffer is a log sink the server's goroutines may write to.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// TestServerAnswersAPanickingHandlerWithAFault: a panic in a handler costs
// the one call. The peer gets a fault that does not carry the panic's text,
// and the same connection serves the next call.
func TestServerAnswersAPanickingHandlerWithAFault(t *testing.T) {
	t.Parallel()
	mux := echoMux()
	mux.Handle("boom", func(context.Context, []value.Value) (value.Value, error) {
		panic("internal detail")
	})
	log := &syncBuffer{}
	_, addr := startServer(t, mux, WithLogger(slog.New(slog.NewTextHandler(log, nil))))
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	if err := WriteRequest(conn, "boom", nil); err != nil {
		t.Fatal(err)
	}
	resp, err := ReadResponse(conn)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Fault == nil || resp.Fault.Code != hmrpc.FaultGeneral || strings.Contains(resp.Fault.Message, "detail") {
		t.Errorf("answer = %+v, want a general fault without the panic's text", resp)
	}
	if err := WriteRequest(conn, "echo", []value.Value{value.Int(7)}); err != nil {
		t.Fatal(err)
	}
	if resp, err = ReadResponse(conn); err != nil || resp.Value != value.Int(7) {
		t.Errorf("next call on the connection: %+v, %v", resp, err)
	}
	if s := log.String(); !strings.Contains(s, "internal detail") || !strings.Contains(s, "server_recover_test.go") {
		t.Errorf("the log names neither the panic nor where it happened: %s", s)
	}
}

// panicConn panics on the first read, standing for a panic outside the
// handler.
type panicConn struct{ net.Conn }

func (panicConn) Read([]byte) (int, error) { panic("read") }

type panicFirstListener struct {
	net.Listener
	once sync.Once
}

func (l *panicFirstListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.once.Do(func() { c = panicConn{c} })
	return c, nil
}

// TestServerSurvivesAPanicOutsideTheHandler: the connection is closed, its
// slot is freed, and the next connection is served.
func TestServerSurvivesAPanicOutsideTheHandler(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := NewServer(echoMux(), WithMaxConnections(1))
	served := make(chan error, 1)
	go func() { served <- s.Serve(&panicFirstListener{Listener: ln}) }()
	t.Cleanup(func() {
		_ = s.Close()
		if err := <-served; !errors.Is(err, ErrServerClosed) {
			t.Errorf("Serve = %v, want ErrServerClosed", err)
		}
	})
	first, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = first.Close() }()
	expectClosed(t, first)

	c, err := NewClient(ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if v, err := c.Call(ctx, "echo", value.Int(7)); err != nil || v != value.Int(7) {
		t.Errorf("next connection: %v, %v", v, err)
	}
}
