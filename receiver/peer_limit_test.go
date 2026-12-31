// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// addrListener reports the remote addresses of from, one per accepted
// connection in order, so that a test on loopback has several peers.
type addrListener struct {
	net.Listener
	mu   sync.Mutex
	from []string
}

type addrConn struct {
	net.Conn
	remote fakeAddr
}

func (c addrConn) RemoteAddr() net.Addr { return c.remote }

func (l *addrListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.from) == 0 {
		return c, nil
	}
	a := l.from[0]
	l.from = l.from[1:]
	return addrConn{Conn: c, remote: fakeAddr(a)}, nil
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) count(s string) int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return strings.Count(b.buf.String(), s)
}

// TestOnePeerCannotHoldEverySlot: a peer opens more connections than the
// listener has slots and keeps them. A second peer is served meanwhile, and
// the first is admitted again once it has closed one.
func TestOnePeerCannotHoldEverySlot(t *testing.T) {
	const (
		slots, share = 4, 2
		// One IPv4 address, also in the form a dual-stack listener reports.
		first, firstMapped, second = "192.0.2.1:1000", "[::ffff:192.0.2.1]:1001", "192.0.2.2:1000"
	)
	for _, kind := range []ListenerKind{ListenerXMLRPC, ListenerBINRPC} {
		t.Run(kind.String(), func(t *testing.T) {
			log := &lockedBuffer{}
			cfg := Config{
				MaxConnections: slots,
				Logger:         slog.New(slog.NewTextHandler(log, &slog.HandlerOptions{Level: slog.LevelWarn})),
			}
			if kind == ListenerXMLRPC {
				cfg.XMLRPC = &Listen{Host: "127.0.0.1", MaxConnectionsPerPeer: share}
			} else {
				cfg.BINRPC = &Listen{Host: "127.0.0.1", MaxConnectionsPerPeer: share}
			}
			r, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = r.Close() }()
			setRemotes(t, r, kind, first, firstMapped, first, firstMapped, first, second, first)
			call := caller(t, r, kind)
			if err := r.Start(context.Background()); err != nil {
				t.Fatal(err)
			}

			addr := r.XMLRPCAddr()
			if kind == ListenerBINRPC {
				addr = r.BINRPCAddr()
			}
			held := make([]net.Conn, 0, slots+1)
			defer func() {
				for _, c := range held {
					_ = c.Close()
				}
			}()
			for range slots + 1 {
				c, err := net.Dial("tcp", addr.String())
				if err != nil {
					t.Fatal(err)
				}
				held = append(held, c)
			}
			if err := call(); err != nil {
				t.Fatalf("second peer while the first holds its connections: %v", err)
			}
			for i, c := range held {
				_ = c.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
				_, err := c.Read(make([]byte, 1))
				var ne net.Error
				if open := errors.As(err, &ne) && ne.Timeout(); open != (i < share) {
					t.Errorf("connection %d of the first peer: open = %t", i+1, open)
				}
			}
			if n := log.count("holds its share"); n != 1 {
				t.Errorf("%d warnings for one peer, want 1", n)
			}
			_ = held[0].Close()
			waitReleased(t, r, kind)
			if err := call(); err != nil {
				t.Errorf("first peer after it closed a connection: %v", err)
			}
		})
	}
}

// TestTheCapPerPeerBelongsToOneListener: a cap on one listener leaves the
// other without one.
func TestTheCapPerPeerBelongsToOneListener(t *testing.T) {
	for _, capped := range []ListenerKind{ListenerXMLRPC, ListenerBINRPC} {
		t.Run(capped.String(), func(t *testing.T) {
			cfg := Config{XMLRPC: &Listen{Host: "127.0.0.1"}, BINRPC: &Listen{Host: "127.0.0.1"}}
			if capped == ListenerXMLRPC {
				cfg.XMLRPC.MaxConnectionsPerPeer = 1
			} else {
				cfg.BINRPC.MaxConnectionsPerPeer = 1
			}
			r, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = r.Close() }()
			for kind, ln := range map[ListenerKind]net.Listener{ListenerXMLRPC: r.xmlrpcLn, ListenerBINRPC: r.binrpcLn} {
				if _, has := ln.(*peerLimitListener); has != (kind == capped) {
					t.Errorf("the %s listener has a cap per peer: %t", kind, has)
				}
			}
		})
	}
}

// setRemotes makes the kind listener of r report the given remote addresses.
func setRemotes(t *testing.T, r *Receiver, kind ListenerKind, from ...string) {
	t.Helper()
	ln := r.binrpcLn
	if kind == ListenerXMLRPC {
		ln = r.xmlrpcLn.(*limitListener).Listener //nolint:forcetypeassert // a panic fails the test
	}
	pl, ok := ln.(*peerLimitListener)
	if !ok {
		t.Fatalf("the %s listener has no limit per peer: %T", kind, ln)
	}
	pl.Listener = &addrListener{Listener: pl.Listener, from: from}
}

// waitReleased waits until a peer that held its share holds less.
func waitReleased(t *testing.T, r *Receiver, kind ListenerKind) {
	t.Helper()
	ln := r.binrpcLn
	if kind == ListenerXMLRPC {
		ln = r.xmlrpcLn.(*limitListener).Listener //nolint:forcetypeassert // setRemotes checked it
	}
	pl := ln.(*peerLimitListener) //nolint:forcetypeassert // setRemotes checked it
	for range 1000 {
		pl.mu.Lock()
		p := pl.peers[netip.MustParseAddr("192.0.2.1")]
		released := p == nil || p.open < pl.limit
		pl.mu.Unlock()
		if released {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the closed connection is still counted")
}

// caller registers a route and returns a func that makes one call to it on a
// new connection.
func caller(t *testing.T, r *Receiver, kind ListenerKind) func() error {
	t.Helper()
	var c hmrpc.Caller
	if kind == ListenerXMLRPC {
		if err := r.Register("ccu1", callback.Unimplemented{}); err != nil {
			t.Fatal(err)
		}
		u, err := r.XMLRPCURL("127.0.0.1", "ccu1")
		if err != nil {
			t.Fatal(err)
		}
		tr := &http.Transport{DisableKeepAlives: true}
		if c, err = xmlrpc.NewClient(u, xmlrpc.WithHTTPClient(&http.Client{Transport: tr})); err != nil {
			t.Fatal(err)
		}
	} else {
		var err error
		if c, err = binrpc.NewClient(r.BINRPCAddr().String()); err != nil {
			t.Fatal(err)
		}
	}
	return func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := c.Call(ctx, "system.listMethods")
		return err
	}
}
