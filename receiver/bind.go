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
	// MaxConnectionsPerPeer caps the connections one source address holds at
	// once on this listener; zero or less means no cap of its own. With it
	// below [Config.MaxConnections] one host cannot take every slot and keep
	// the CCU out. A connection above it is closed at once, not left waiting.
	//
	// It is set per listener because the two are used differently. An
	// interface process keeps a connection to the XML-RPC listener open and
	// needs few. CUxD opens one to the BIN-RPC listener for every event, as
	// many at once as events are unanswered, and does not repeat an event
	// whose connection was closed: a cap there loses events when the handler
	// is slow. docs/receiver.md, "Listener hygiene", has the numbers. Every
	// CCU behind one NAT address shares that address's count.
	MaxConnectionsPerPeer int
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
	var first error
	for p := l.PortRange.Lo; p <= l.PortRange.Hi; p++ {
		ln, err := lc.Listen(ctx, "tcp", net.JoinHostPort(l.Host, strconv.Itoa(p)))
		if err == nil {
			return ln, nil
		}
		if first == nil {
			first = err
		}
	}
	// The reason may be another than ports in use: an address the machine
	// does not have, a missing right.
	return nil, fmt.Errorf("%w: [%d, %d] on %q: %w", ErrNoPortInRange, l.PortRange.Lo, l.PortRange.Hi, l.Host, first)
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
func (r *Receiver) refusedFunc(observe func(RefusedPeer), kind ListenerKind) func(net.Addr) {
	if observe == nil {
		return func(net.Addr) {}
	}
	return func(remote net.Addr) {
		r.guard("OnPeerRefused", func() {
			observe(RefusedPeer{Remote: remoteAddrPort(remote), Listener: kind, Time: time.Now()})
		})
	}
}

// guardedAllowlist returns allow, which refuses the peer when it panics.
func (r *Receiver) guardedAllowlist(allow func() []netip.Prefix) func() []netip.Prefix {
	return func() []netip.Prefix {
		// A prefix no peer lies in, since an empty list admits every one.
		out := []netip.Prefix{{}}
		r.guard("PeerAllowlist", func() { out = allow() })
		return out
	}
}

// full returns what a listener of kind calls when it has to wait because
// limit connections are open.
func (r *Receiver) full(kind ListenerKind, limit int) func() {
	return func() {
		r.repeats.Log(slog.LevelWarn, "full "+kind.String(), "receiver: connection limit reached, callbacks wait",
			slog.String("listener", kind.String()), slog.Int("limit", limit))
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
	full      func() // called when Accept has to wait for a slot
	closeOnce sync.Once
}

func newLimitListener(ln net.Listener, n int, full func()) *limitListener {
	return &limitListener{Listener: ln, slots: make(chan struct{}, n), done: make(chan struct{}), full: full}
}

func (l *limitListener) Accept() (net.Conn, error) {
	select {
	case l.slots <- struct{}{}:
	default:
		l.full()
		select {
		case l.slots <- struct{}{}:
		case <-l.done:
			return nil, net.ErrClosed
		}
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

// peerLimitListener caps the connections one source address holds at once. A
// connection above the cap is closed inside Accept rather than left waiting:
// the connection that waits is the one at the head of the queue, and every
// other peer would wait behind it.
type peerLimitListener struct {
	net.Listener
	limit  int
	kind   ListenerKind
	logger *slog.Logger

	mu    sync.Mutex
	peers map[netip.Addr]*peerConns
}

// peerConns counts the open connections of one address. The entry lives as
// long as the address holds a connection, so the map is no larger than the
// number of open connections.
type peerConns struct {
	open int
	// told is set once a refusal was logged at warn, so that a peer that
	// keeps dialling does not fill the log.
	told bool
}

func newPeerLimitListener(ln net.Listener, limit int, kind ListenerKind, logger *slog.Logger) *peerLimitListener {
	return &peerLimitListener{Listener: ln, limit: limit, kind: kind, logger: logger, peers: make(map[netip.Addr]*peerConns)}
}

func (l *peerLimitListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		// Unmapped, so that one IPv4 address is one peer on a dual-stack
		// listener too.
		addr := remoteAddrPort(c.RemoteAddr()).Addr()
		ok, first := l.acquire(addr)
		if ok {
			return &limitConn{Conn: c, release: func() { l.release(addr) }}, nil
		}
		log := l.logger.Debug
		if first {
			log = l.logger.Warn
		}
		log("receiver: peer holds its share of connections, closing a further one",
			slog.String("listener", l.kind.String()),
			slog.String("remote", c.RemoteAddr().String()),
			slog.Int("limit", l.limit))
		_ = c.Close()
	}
}

// acquire counts a connection of addr, or reports ok false when addr holds
// its share; first is then true for the first refusal since addr last held
// no connection.
func (l *peerLimitListener) acquire(addr netip.Addr) (ok, first bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	p := l.peers[addr]
	if p == nil {
		p = &peerConns{}
		l.peers[addr] = p
	}
	if p.open >= l.limit {
		first, p.told = !p.told, true
		return false, first
	}
	p.open++
	return true, false
}

func (l *peerLimitListener) release(addr netip.Addr) {
	l.mu.Lock()
	defer l.mu.Unlock()
	p := l.peers[addr]
	p.open--
	if p.open == 0 {
		delete(l.peers, addr)
	}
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
