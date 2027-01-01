// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"syscall"
	"time"
)

// The waits of a [revivingListener] before it accepts, or binds, again.
const (
	acceptRetryFirst = 5 * time.Millisecond
	acceptRetryCap   = time.Second
	rebindRetryFirst = 100 * time.Millisecond
	rebindRetryCap   = 30 * time.Second
)

// revivingListener accepts until it is closed. Both servers end for good on
// an accept error they take for permanent, and every callback sent to the
// port is then lost until the process starts again, while the connections
// keep registering at it. This listener hands them no such error: a passing
// shortage is waited out, and a socket that is gone is bound again at the
// same address.
type revivingListener struct {
	kind   ListenerKind
	logger *slog.Logger
	// bind binds the address of the first listener again.
	bind func(context.Context) (net.Listener, error)
	done chan struct{}

	mu     sync.Mutex
	ln     net.Listener
	closed bool
	// err is why the listener does not accept now; nil while it does.
	err error
}

func newRevivingListener(ln net.Listener, kind ListenerKind, host string, logger *slog.Logger) *revivingListener {
	again := &Listen{Host: host, Port: int(addrPort(ln).Port())}
	return &revivingListener{
		kind: kind, logger: logger, ln: ln, done: make(chan struct{}),
		bind: func(ctx context.Context) (net.Listener, error) { return bind(ctx, again) },
	}
}

// Accept implements [net.Listener]. It fails only once the listener was
// closed.
func (l *revivingListener) Accept() (net.Conn, error) {
	var delay time.Duration
	for {
		l.mu.Lock()
		ln, closed := l.ln, l.closed
		l.mu.Unlock()
		if closed {
			return nil, net.ErrClosed
		}
		c, err := ln.Accept()
		if err == nil {
			l.accepting()
			return c, nil
		}
		if !l.failing(err) {
			return nil, net.ErrClosed
		}
		if passing(err) {
			delay = min(max(acceptRetryFirst, 2*delay), acceptRetryCap)
			if !l.wait(delay) {
				return nil, net.ErrClosed
			}
			continue
		}
		_ = ln.Close()
		if !l.rebind() {
			return nil, net.ErrClosed
		}
	}
}

// rebind binds the address again, however long it takes; it returns false
// once the listener was closed.
func (l *revivingListener) rebind() bool {
	for delay := rebindRetryFirst; ; delay = min(2*delay, rebindRetryCap) {
		if !l.wait(delay) {
			return false
		}
		ln, err := l.bind(context.Background())
		if err != nil {
			if !l.failing(err) {
				return false
			}
			continue
		}
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			_ = ln.Close()
			return false
		}
		l.ln = ln
		l.mu.Unlock()
		l.accepting()
		return true
	}
}

// failing records why the listener does not accept, and logs the first
// failure in a row. It returns false once the listener was closed.
func (l *revivingListener) failing(err error) bool {
	l.mu.Lock()
	first := l.err == nil
	closed := l.closed
	if !closed {
		l.err = err
	}
	l.mu.Unlock()
	if first && !closed {
		l.logger.Error("receiver: listener does not accept callbacks, retrying",
			slog.String("listener", l.kind.String()), slog.Any("err", err))
	}
	return !closed
}

// accepting records that the listener accepts again.
func (l *revivingListener) accepting() {
	l.mu.Lock()
	was := l.err
	l.err = nil
	l.mu.Unlock()
	if was != nil {
		l.logger.Info("receiver: listener accepts callbacks again", slog.String("listener", l.kind.String()))
	}
}

// failure returns why the listener does not accept now, or nil.
func (l *revivingListener) failure() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
}

func (l *revivingListener) wait(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-l.done:
		return false
	}
}

// Close implements [net.Listener].
func (l *revivingListener) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return net.ErrClosed
	}
	l.closed = true
	close(l.done)
	return l.ln.Close()
}

// Addr implements [net.Listener].
func (l *revivingListener) Addr() net.Addr {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ln.Addr()
}

// passing reports whether an accept error leaves the socket healthy: a peer
// that was gone before the accept, a shortage of descriptors, buffers or
// memory, an interrupted call, a timeout.
func passing(err error) bool {
	if t, ok := errors.AsType[net.Error](err); ok && t.Timeout() {
		return true
	}
	for _, e := range []error{
		syscall.ECONNABORTED, syscall.ECONNRESET, syscall.EMFILE, syscall.ENFILE,
		syscall.ENOBUFS, syscall.ENOMEM, syscall.EINTR,
	} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}
