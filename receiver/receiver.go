// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/internal/repeatlog"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// DefaultShutdownTimeout bounds the graceful part of [Receiver.Close].
const DefaultShutdownTimeout = 5 * time.Second

// The XML-RPC listener's HTTP timeouts. ReadHeaderTimeout alone bounds
// only the header phase; a slow body or an idle keep-alive would hold the
// socket otherwise. They are generous next to a LAN callback.
const (
	httpReadHeaderTimeout = 5 * time.Second
	httpReadTimeout       = 30 * time.Second
	httpWriteTimeout      = 30 * time.Second
	httpIdleTimeout       = 60 * time.Second
)

// Lifecycle errors.
var (
	// ErrStarted is returned by a second [Receiver.Start].
	ErrStarted = errors.New("receiver: already started")
	// ErrClosed is returned by [Receiver.Start] after [Receiver.Close].
	ErrClosed = errors.New("receiver: closed")
	// ErrNoHost is returned by the URL methods when neither the call nor
	// [Config.AdvertisedHost] names a host.
	ErrNoHost = errors.New("receiver: no advertised host")
)

// Config configures a [Receiver]. At least one listener is required.
type Config struct {
	// XMLRPC binds the XML-RPC over HTTP listener; nil leaves it out.
	XMLRPC *Listen
	// BINRPC binds the BIN-RPC over TCP listener; nil leaves it out.
	BINRPC *Listen
	// AdvertisedHost is the host put into callback URLs when the caller
	// names none: the address a CCU reaches this process at, which differs
	// from the bind host behind NAT or in a container.
	AdvertisedHost string
	// PeerAllowlist, when set, admits only connections whose source IP lies
	// in one of the prefixes it reports. It is called once per connection,
	// not sampled at construction: the set of CCUs allowed to call back
	// changes while the process runs (a CCU added, a DHCP lease moved), and
	// a boot-time snapshot would drop those peers until a restart. It runs
	// on the accept path and must not block. Nil, or a func reporting no
	// prefixes, admits every peer. One that panics refuses the peer.
	//
	// The callback protocols carry no authentication. On the BIN-RPC
	// listener, which has no path to keep secret, this list is the only
	// protection against callbacks from other hosts.
	PeerAllowlist func() []netip.Prefix
	// OnPeerRefused, when set, is called once for every connection
	// PeerAllowlist refuses, on either listener, with the peer, the
	// listener and the time of the refusal. It runs on the listener's
	// accepting goroutine and must not block: no connection is accepted on
	// that listener until it returns. The two listeners call it from their
	// own goroutines, so it must be safe for concurrent use. The refused
	// connection is closed without a byte read either way.
	//
	// The receiver does not rate-limit or deduplicate the calls: a peer
	// that retries, or a scan of the callback port, produces one call per
	// connection. Counting, deduplicating and deciding when a refusal is
	// worth a report are the consumer's, which sees every refusal this
	// way; a limit here would hide the count it judges by. A consumer that
	// does more than count hands the value to a goroutine of its own.
	OnPeerRefused func(RefusedPeer)
	// MaxConnections caps the connections each listener serves at once;
	// zero or less means no cap.
	MaxConnections int
	// RequestLimit bounds a request in bytes on both listeners; zero or
	// less keeps each protocol's default.
	RequestLimit int64
	// BINRPCIOTimeout bounds each read and write on a BIN-RPC connection
	// and its idle time between requests; zero or less keeps
	// binrpc.DefaultServerIOTimeout.
	BINRPCIOTimeout time.Duration
	// ShutdownTimeout bounds the graceful part of Close; zero or less keeps
	// [DefaultShutdownTimeout].
	ShutdownTimeout time.Duration
	// Fallback serves XML-RPC listener requests whose path is neither
	// /RPC2/... nor /, such as a health probe the caller exposes on the
	// callback port. Nil answers them 404.
	Fallback http.Handler
	// Logger receives listener diagnostics. Nil logs nothing.
	Logger *slog.Logger
}

// Receiver owns the callback listeners of one process. Its methods are
// safe for concurrent use.
//
// A listener that fails is retried, and bound again at the same address when
// its socket is gone, until Close; [Stats] tells when one does not accept.
//
// Goroutines: [Receiver.Start] starts one serving goroutine per configured
// listener, which serves each connection on a goroutine of its own, and a
// context watcher that calls Close when the Start context ends.
// [Receiver.Close] stops all of them; a handler that outlives
// [Config.ShutdownTimeout] and ignores its context is not waited for.
type Receiver struct {
	logger          *slog.Logger
	advertisedHost  string
	fallback        http.Handler
	shutdownTimeout time.Duration

	xmlrpcLn   net.Listener // nil when not configured
	xmlrpcAddr netip.AddrPort
	httpSrv    *http.Server
	binrpcLn   net.Listener // nil when not configured
	binrpcAddr netip.AddrPort
	binSrv     *binrpc.Server

	mu           sync.RWMutex
	xmlrpcRoutes map[string]*xmlrpcRoute
	binrpcRoutes map[string]*route
	started      bool
	closed       bool
	stopWatch    func() bool
	serveErrs    []error

	// repeats logs what can come with every callback.
	repeats      *repeatlog.Log
	slowCallback time.Duration
	// The reviving listeners under the two above; nil when not configured.
	xmlrpcBase, binrpcBase *revivingListener

	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error

	xmlrpcRequests   atomic.Int64
	xmlrpcUnroutable atomic.Int64
	binrpcCalls      atomic.Int64
	// batches numbers the requests served, for [hmrpc.Batch].
	batches          atomic.Uint64
	binrpcUnroutable atomic.Int64
	requestLimit     int64
}

// New validates cfg and binds the configured listeners, so their effective
// addresses are known before [Receiver.Start].
func New(cfg Config) (*Receiver, error) {
	if cfg.XMLRPC == nil && cfg.BINRPC == nil {
		return nil, errors.New("receiver: Config names no listener")
	}
	for _, l := range []*Listen{cfg.XMLRPC, cfg.BINRPC} {
		if l == nil {
			continue
		}
		if err := l.validate(); err != nil {
			return nil, err
		}
	}
	r := &Receiver{
		logger:          cfg.Logger,
		advertisedHost:  cfg.AdvertisedHost,
		fallback:        cfg.Fallback,
		shutdownTimeout: cfg.ShutdownTimeout,
		xmlrpcRoutes:    make(map[string]*xmlrpcRoute),
		binrpcRoutes:    make(map[string]*route),
		requestLimit:    cfg.RequestLimit,
		slowCallback:    slowCallback,
	}
	if r.logger == nil {
		r.logger = slog.New(slog.DiscardHandler)
	}
	if r.shutdownTimeout <= 0 {
		r.shutdownTimeout = DefaultShutdownTimeout
	}
	r.repeats = repeatlog.New(r.logger)
	allow := cfg.PeerAllowlist
	if allow != nil {
		allow = r.guardedAllowlist(allow)
	}
	ctx := context.Background()
	if cfg.XMLRPC != nil {
		ln, err := bind(ctx, cfg.XMLRPC)
		if err != nil {
			return nil, fmt.Errorf("receiver: xmlrpc listen: %w", err)
		}
		r.xmlrpcAddr = addrPort(ln)
		r.xmlrpcBase = newRevivingListener(ln, ListenerXMLRPC, cfg.XMLRPC.Host, r.logger)
		// Refuse peers first, then cap: the caps wrap the filter, so a
		// refused peer never holds a slot, and the cap of the listener wraps
		// that of a peer, so neither does a connection above a peer's share.
		var wrapped net.Listener = r.xmlrpcBase
		if allow != nil {
			wrapped = &peerFilterListener{
				Listener: wrapped,
				allow:    allow,
				refused:  r.refusedFunc(cfg.OnPeerRefused, ListenerXMLRPC),
				logger:   r.logger,
			}
		}
		if n := cfg.XMLRPC.MaxConnectionsPerPeer; n > 0 {
			wrapped = newPeerLimitListener(wrapped, n, ListenerXMLRPC, r.logger)
		}
		if cfg.MaxConnections > 0 {
			wrapped = newLimitListener(wrapped, cfg.MaxConnections, r.full(ListenerXMLRPC, cfg.MaxConnections))
		}
		r.xmlrpcLn = wrapped
		r.httpSrv = &http.Server{
			Handler:           xmlrpcRouter{r: r},
			ReadHeaderTimeout: httpReadHeaderTimeout,
			ReadTimeout:       httpReadTimeout,
			WriteTimeout:      httpWriteTimeout,
			IdleTimeout:       httpIdleTimeout,
			ErrorLog:          slog.NewLogLogger(r.logger.Handler(), slog.LevelDebug),
		}
	}
	if cfg.BINRPC != nil {
		ln, err := bind(ctx, cfg.BINRPC)
		if err != nil {
			if r.xmlrpcLn != nil {
				_ = r.xmlrpcLn.Close()
			}
			return nil, fmt.Errorf("receiver: binrpc listen: %w", err)
		}
		r.binrpcAddr = addrPort(ln)
		r.binrpcBase = newRevivingListener(ln, ListenerBINRPC, cfg.BINRPC.Host, r.logger)
		r.binrpcLn = r.binrpcBase
		if n := cfg.BINRPC.MaxConnectionsPerPeer; n > 0 {
			r.binrpcLn = newPeerLimitListener(r.binrpcLn, n, ListenerBINRPC, r.logger)
		}
		opts := []binrpc.ServerOption{
			binrpc.WithLogger(r.logger),
			binrpc.WithMaxConnections(cfg.MaxConnections),
			binrpc.WithRequestLimit(cfg.RequestLimit),
			binrpc.WithServerIOTimeout(cfg.BINRPCIOTimeout),
		}
		if cfg.MaxConnections > 0 {
			opts = append(opts, binrpc.WithFullHook(r.full(ListenerBINRPC, cfg.MaxConnections)))
		}
		if allow != nil {
			refused := r.refusedFunc(cfg.OnPeerRefused, ListenerBINRPC)
			opts = append(opts, binrpc.WithPeerFilter(func(a net.Addr) bool {
				if peerAllowed(allow, a) {
					return true
				}
				refused(a)
				return false
			}))
		}
		r.binSrv = binrpc.NewServer(newBINRPCRouter(r), opts...)
	}
	return r, nil
}

// XMLRPCAddr returns the address the XML-RPC listener is bound to, with the
// effective port; the zero value when it is not configured.
func (r *Receiver) XMLRPCAddr() netip.AddrPort { return r.xmlrpcAddr }

// BINRPCAddr returns the address the BIN-RPC listener is bound to, with the
// effective port; the zero value when it is not configured.
func (r *Receiver) BINRPCAddr() netip.AddrPort { return r.binrpcAddr }

// Start begins serving. The receiver stops when ctx ends or on
// [Receiver.Close], whichever comes first.
func (r *Receiver) Start(ctx context.Context) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}
	if r.started {
		return ErrStarted
	}
	r.started = true
	if r.httpSrv != nil {
		r.wg.Go(func() {
			if err := r.httpSrv.Serve(r.xmlrpcLn); !errors.Is(err, http.ErrServerClosed) {
				r.serveFailed("xmlrpc", err)
			}
		})
	}
	if r.binSrv != nil {
		r.wg.Go(func() {
			if err := r.binSrv.Serve(r.binrpcLn); !errors.Is(err, binrpc.ErrServerClosed) {
				r.serveFailed("binrpc", err)
			}
		})
	}
	// The shutdown runs because ctx ended, so it cannot inherit ctx: it
	// takes a fresh timeout of its own.
	r.stopWatch = context.AfterFunc(ctx, func() { _ = r.Close() }) //nolint:contextcheck // see above
	return nil
}

// serveFailed records a listener that stopped on its own: its socket is
// gone, and every callback sent to it is lost until a new Receiver binds.
// [revivingListener] leaves this to a listener closed from elsewhere.
func (r *Receiver) serveFailed(listener string, err error) {
	r.logger.Error("receiver: listener stopped", slog.String("listener", listener), slog.Any("err", err))
	r.mu.Lock()
	r.serveErrs = append(r.serveErrs, fmt.Errorf("receiver: %s: %w", listener, err))
	r.mu.Unlock()
}

// Close stops the listeners: it stops accepting on both, lets requests in
// flight finish within [Config.ShutdownTimeout], then closes the connections
// that are left and ends the context of their handlers. It does not wait for
// a handler that goes on regardless: when Close reports a forced shutdown, a
// handler may still be running. It reports
// a listener that had stopped on its own or a shutdown that ran out of
// time. Close is idempotent.
func (r *Receiver) Close() error {
	r.closeOnce.Do(func() { r.closeErr = r.shutdown() })
	return r.closeErr
}

func (r *Receiver) shutdown() error {
	r.mu.Lock()
	r.closed = true
	started, stop := r.started, r.stopWatch
	r.mu.Unlock()
	if stop != nil {
		stop()
	}
	if !started {
		for _, ln := range []net.Listener{r.xmlrpcLn, r.binrpcLn} {
			if ln != nil {
				_ = ln.Close()
			}
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), r.shutdownTimeout)
	defer cancel()
	// Side by side, so that a handler on one listener takes no time from
	// those on the other.
	var xmlErr, binErr error
	var wg sync.WaitGroup
	if r.httpSrv != nil {
		wg.Go(func() {
			if err := r.httpSrv.Shutdown(ctx); err != nil {
				_ = r.httpSrv.Close()
				xmlErr = fmt.Errorf("receiver: xmlrpc shutdown: %w", err)
			}
		})
	}
	if r.binSrv != nil {
		wg.Go(func() {
			if err := r.binSrv.Shutdown(ctx); err != nil {
				binErr = fmt.Errorf("receiver: binrpc shutdown: %w", err)
			}
		})
	}
	wg.Wait()
	r.wg.Wait()
	r.mu.RLock()
	defer r.mu.RUnlock()
	return errors.Join(append([]error{xmlErr, binErr}, r.serveErrs...)...)
}

// Register routes XML-RPC callbacks on /RPC2/<name> to h, or on another
// segment with [WithSecretSegment]. name must be a
// [ValidName] and not registered yet. Safe while serving; a request already
// dispatched to an earlier registration of name finishes there.
func (r *Receiver) Register(name string, h callback.Handler, opts ...RouteOption) error {
	if r.httpSrv == nil {
		return ErrListenerDisabled
	}
	if !ValidName(name) {
		return fmt.Errorf("%w: %q (letters, digits, - and _ only)", ErrInvalidName, name)
	}
	rt := &xmlrpcRoute{route: r.newRoute(name, h, opts)}
	if !ValidName(rt.segment()) {
		return fmt.Errorf("%w: secret segment of %q (letters, digits, - and _ only)", ErrInvalidName, name)
	}
	rt.srv = xmlrpc.NewServer(rt.route, xmlrpc.WithLogger(r.logger), xmlrpc.WithRequestLimit(r.requestLimit))
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.xmlrpcRoutes[name]; ok {
		return fmt.Errorf("%w: %q", ErrRouteExists, name)
	}
	for _, other := range r.xmlrpcRoutes {
		// A segment equal to another route's name is refused too: the two
		// would be mistaken for each other.
		if s := rt.segment(); s == other.segment() || s == other.key || name == other.segment() {
			return fmt.Errorf("%w: the path segment of %q is that of %q", ErrRouteExists, name, other.key)
		}
	}
	r.xmlrpcRoutes[name] = rt
	return nil
}

// Deregister removes the XML-RPC route name, if registered.
func (r *Receiver) Deregister(name string) {
	r.mu.Lock()
	delete(r.xmlrpcRoutes, name)
	r.mu.Unlock()
}

// RegisterBINRPC routes BIN-RPC callbacks whose interface id is
// interfaceID to h, the id passed to init along with [Receiver.BINRPCURL].
// One handler may be registered under several ids. Safe while serving.
func (r *Receiver) RegisterBINRPC(interfaceID string, h callback.Handler, opts ...RouteOption) error {
	if r.binSrv == nil {
		return ErrListenerDisabled
	}
	if interfaceID == "" {
		return fmt.Errorf("%w: empty interface id", ErrInvalidName)
	}
	rt := r.newRoute(interfaceID, h, opts)
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.binrpcRoutes[interfaceID]; ok {
		return fmt.Errorf("%w: %q", ErrRouteExists, interfaceID)
	}
	r.binrpcRoutes[interfaceID] = rt
	return nil
}

// DeregisterBINRPC removes the BIN-RPC route interfaceID, if registered.
func (r *Receiver) DeregisterBINRPC(interfaceID string) {
	r.mu.Lock()
	delete(r.binrpcRoutes, interfaceID)
	r.mu.Unlock()
}

// XMLRPCURL returns the callback URL to announce in init for the XML-RPC
// route name: http://<host>:<effective port>/RPC2/<name>. For a route with
// a secret segment ([WithSecretSegment]) name is that segment. An empty host
// takes [Config.AdvertisedHost]. The route need not be registered yet.
func (r *Receiver) XMLRPCURL(host, name string) (string, error) {
	if r.httpSrv == nil {
		return "", ErrListenerDisabled
	}
	if !ValidName(name) {
		return "", fmt.Errorf("%w: %q", ErrInvalidName, name)
	}
	hp, err := r.hostPort(host, r.xmlrpcAddr)
	if err != nil {
		return "", err
	}
	return "http://" + hp + rpcPathPrefix + name, nil
}

// BINRPCURL returns the callback URL to announce in init for BIN-RPC:
// xmlrpc_bin://<host>:<effective port>, the scheme the CCU's components use
// for a BIN-RPC callback endpoint. An empty host takes
// [Config.AdvertisedHost].
func (r *Receiver) BINRPCURL(host string) (string, error) {
	if r.binSrv == nil {
		return "", ErrListenerDisabled
	}
	hp, err := r.hostPort(host, r.binrpcAddr)
	if err != nil {
		return "", err
	}
	return "xmlrpc_bin://" + hp, nil
}

// hostPort joins host (or the advertised host) with the effective port of
// a, bracketing an IPv6 literal.
func (r *Receiver) hostPort(host string, a netip.AddrPort) (string, error) {
	if host == "" {
		host = r.advertisedHost
	}
	if host == "" {
		return "", ErrNoHost
	}
	return net.JoinHostPort(host, strconv.Itoa(int(a.Port()))), nil
}

// AdvertisedHost returns the host a CCU at peer (a host, or host:port) should call back:
// [Config.AdvertisedHost] when set, otherwise the local address the
// operating system routes toward peer, so a CCU on loopback is told
// loopback and one on the LAN the LAN address. It returns "" when neither
// is known; the caller then has no callback URL to announce. Finding the
// route sends no packet: a UDP socket is connected, not written to.
func (r *Receiver) AdvertisedHost(ctx context.Context, peer string) string {
	if r.advertisedHost != "" {
		return r.advertisedHost
	}
	if host, _, err := net.SplitHostPort(peer); err == nil {
		// A peer given as host:port (the interface address a consumer
		// already holds) names the same host; only the host is routed.
		peer = host
	}
	if peer == "" {
		return ""
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "udp", net.JoinHostPort(peer, "80"))
	if err != nil {
		return ""
	}
	defer func() { _ = conn.Close() }()
	a, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok {
		return ""
	}
	return a.AddrPort().Addr().Unmap().String()
}

// Stats is a snapshot of the receiver's routes and counters.
type Stats struct {
	// Started is true between Start and Close.
	Started bool
	// XMLRPCRoutes and BINRPCRoutes are the registered names and interface
	// ids, sorted. Both empty means no connection would lose its callbacks
	// if the receiver stopped.
	XMLRPCRoutes, BINRPCRoutes []string
	// XMLRPCRequests counts the XML-RPC listener's requests that did not go
	// to [Config.Fallback], XMLRPCUnroutable those no route took.
	XMLRPCRequests, XMLRPCUnroutable int64
	// BINRPCCalls counts BIN-RPC calls that need a route, each sub-call of
	// a system.multicall on its own; BINRPCUnroutable those no route took.
	BINRPCCalls, BINRPCUnroutable int64
	// BINRPCConnections is the number of BIN-RPC connections served now.
	BINRPCConnections int64
	// XMLRPCError and BINRPCError say why a listener accepts no callbacks
	// now, nil while it does. The receiver keeps trying, and binds again
	// when the socket is gone; until then the callbacks sent to it are lost.
	XMLRPCError, BINRPCError error
}

// Stats returns a snapshot of routes and counters.
func (r *Receiver) Stats() Stats {
	r.mu.RLock()
	s := Stats{
		Started:      r.started && !r.closed,
		XMLRPCRoutes: slices.Sorted(maps.Keys(r.xmlrpcRoutes)),
		BINRPCRoutes: slices.Sorted(maps.Keys(r.binrpcRoutes)),
	}
	r.mu.RUnlock()
	s.XMLRPCRequests = r.xmlrpcRequests.Load()
	s.XMLRPCUnroutable = r.xmlrpcUnroutable.Load()
	s.BINRPCCalls = r.binrpcCalls.Load()
	s.BINRPCUnroutable = r.binrpcUnroutable.Load()
	if r.binSrv != nil {
		s.BINRPCConnections = r.binSrv.ActiveConnections()
		s.BINRPCError = r.binrpcBase.failure()
	}
	if r.httpSrv != nil {
		s.XMLRPCError = r.xmlrpcBase.failure()
	}
	return s
}

// nextBatch returns the batch id of the next request.
func (r *Receiver) nextBatch() uint64 { return r.batches.Add(1) }
