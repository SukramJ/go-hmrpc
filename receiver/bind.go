// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"time"
)

// ErrNoPortInRange is returned by [New] when no port of a [PortRange] could
// be bound.
var ErrNoPortInRange = errors.New("receiver: no available port in range")

// Listen says where one listener binds.
type Listen struct {
	// Host is the local address to bind; empty binds every interface.
	Host string
	// Port is the port to bind. Zero lets the operating system pick a free
	// port; the bound port is then read back through [Receiver.XMLRPCAddr]
	// or [Receiver.BINRPCAddr]. There is no implicit default port.
	Port int
	// PortRange, when set, binds the first free port of the range and wins
	// over Port. A configured default port must not shadow the range: an
	// operator who sets a range behind a narrow firewall would otherwise get
	// the default port with nothing saying the range was ignored.
	PortRange *PortRange
}

// PortRange is an inclusive range of ports, scanned from Lo upwards.
type PortRange struct {
	Lo, Hi int
}

func (l *Listen) validate() error {
	if l.PortRange != nil {
		pr := l.PortRange
		if pr.Lo < 1 || pr.Hi > 65535 || pr.Lo > pr.Hi {
			return fmt.Errorf("receiver: port range [%d, %d] is not within 1..65535 and ordered", pr.Lo, pr.Hi)
		}
		return nil
	}
	if l.Port < 0 || l.Port > 65535 {
		return fmt.Errorf("receiver: port %d is not within 0..65535", l.Port)
	}
	return nil
}

// bind opens the listener l describes.
func bind(ctx context.Context, l *Listen) (net.Listener, error) {
	var lc net.ListenConfig
	if l.PortRange == nil {
		return lc.Listen(ctx, "tcp", net.JoinHostPort(l.Host, strconv.Itoa(l.Port)))
	}
	for p := l.PortRange.Lo; p <= l.PortRange.Hi; p++ {
		ln, err := lc.Listen(ctx, "tcp", net.JoinHostPort(l.Host, strconv.Itoa(p)))
		if err == nil {
			return ln, nil
		}
	}
	return nil, fmt.Errorf("%w: [%d, %d] on %q", ErrNoPortInRange, l.PortRange.Lo, l.PortRange.Hi, l.Host)
}

// addrPort reads the bound address of a TCP listener.
func addrPort(ln net.Listener) netip.AddrPort {
	if a, ok := ln.Addr().(*net.TCPAddr); ok {
		return a.AddrPort()
	}
	return netip.AddrPort{}
}

// peerAllowed reports whether remote's IP falls within one of the prefixes
// allow currently reports. A nil func, or one reporting no prefixes,
// admits every peer. Both listeners apply it, so their source-IP semantics
// are the same.
func peerAllowed(allow func() []netip.Prefix, remote net.Addr) bool {
	if allow == nil {
		return true
	}
	prefixes := allow()
	if len(prefixes) == 0 {
		return true
	}
	host, _, err := net.SplitHostPort(remote.String())
	if err != nil {
		return false
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	addr = addr.Unmap()
	for _, p := range prefixes {
		if p.Contains(addr) {
			return true
		}
	}
	return false
}

// ListenerKind names one of the two callback listeners.
type ListenerKind uint8

// The listener kinds.
const (
	// ListenerXMLRPC is the XML-RPC over HTTP listener ([Config.XMLRPC]).
	ListenerXMLRPC ListenerKind = iota + 1
	// ListenerBINRPC is the BIN-RPC over TCP listener ([Config.BINRPC]).
	ListenerBINRPC
)

// String returns the kind's lower-case name, as the receiver's log lines
// spell the listener.
func (k ListenerKind) String() string {
	switch k {
	case ListenerXMLRPC:
		return "xmlrpc"
	case ListenerBINRPC:
		return "binrpc"
	default:
		return "unknown"
	}
}

// RefusedPeer describes a connection [Config.PeerAllowlist] refused, as
// reported to [Config.OnPeerRefused].
type RefusedPeer struct {
	// Remote is the peer's address and port, its address unmapped from
	// IPv4-in-IPv6 as the allow-list compares it. The zero value when the
	// remote address is not an IP address and port.
	Remote netip.AddrPort
	// Listener is the listener that accepted the connection.
	Listener ListenerKind
	// Time is when the connection was refused.
	Time time.Time
}

// refusedFunc returns what a listener of kind calls for a refused peer:
// observe, when set, with the peer described. The result is never nil.
func refusedFunc(observe func(RefusedPeer), kind ListenerKind) func(net.Addr) {
	if observe == nil {
		return func(net.Addr) {}
	}
	return func(remote net.Addr) {
		observe(RefusedPeer{Remote: remoteAddrPort(remote), Listener: kind, Time: time.Now()})
	}
}

// remoteAddrPort reads a peer's address and port, unmapped; the zero value
// when remote is not an IP address and port.
func remoteAddrPort(remote net.Addr) netip.AddrPort {
	if a, ok := remote.(*net.TCPAddr); ok {
		ap := a.AddrPort()
		return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
	}
	ap, err := netip.ParseAddrPort(remote.String())
	if err != nil {
		return netip.AddrPort{}
	}
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
}

// peerFilterListener closes connections from peers outside the allow-list
// inside Accept, before the HTTP server reads a byte. The XML-RPC listener
// needs it because http.Server consumes Accept itself; the BIN-RPC server
// has its own hook (binrpc.WithPeerFilter).
type peerFilterListener struct {
	net.Listener
	allow func() []netip.Prefix
	// refused is called for every connection closed for allow; never nil.
	refused func(net.Addr)
	logger  *slog.Logger
}

func (l *peerFilterListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if peerAllowed(l.allow, c.RemoteAddr()) {
			return c, nil
		}
		l.logger.Debug("receiver: xmlrpc peer not in allow-list, closing",
			slog.String("remote", c.RemoteAddr().String()))
		_ = c.Close()
		l.refused(c.RemoteAddr())
	}
}

// limitListener caps the connections accepted at once. Accept waits for a
// free slot and resumes as connections close; closing the listener ends the
// wait. The callback listeners are unauthenticated sockets, and without a
// cap a peer can force one goroutine and its buffers per connection it
// opens.
type limitListener struct {
	net.Listener
	slots     chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

func newLimitListener(ln net.Listener, n int) *limitListener {
	return &limitListener{Listener: ln, slots: make(chan struct{}, n), done: make(chan struct{})}
}

func (l *limitListener) Accept() (net.Conn, error) {
	select {
	case l.slots <- struct{}{}:
	case <-l.done:
		return nil, net.ErrClosed
	}
	c, err := l.Listener.Accept()
	if err != nil {
		<-l.slots
		return nil, err
	}
	return &limitConn{Conn: c, release: func() { <-l.slots }}, nil
}

func (l *limitListener) Close() error {
	err := l.Listener.Close()
	l.closeOnce.Do(func() { close(l.done) })
	return err
}

// limitConn frees its slot once, on the first Close.
type limitConn struct {
	net.Conn
	once    sync.Once
	release func()
}

func (c *limitConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(c.release)
	return err
}
