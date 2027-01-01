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
	"runtime/debug"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/clip"
	"sukramj.dev/go-hmrpc/internal/repeatlog"
	"sukramj.dev/go-hmrpc/value"
)

// DefaultServerIOTimeout bounds each read and write on a connection the
// [Server] accepted, and the time a kept-open connection may sit idle
// between two requests. The time a handler takes is not bounded.
const DefaultServerIOTimeout = 15 * time.Second

// ErrServerClosed is returned by [Server.Serve] once [Server.Shutdown] or
// [Server.Close] was called.
var ErrServerClosed = errors.New("binrpc: server closed")

// acceptRetryDelayInitial and acceptRetryDelayCap bound the exponential
// backoff between retries of a recoverable Accept failure: the same
// 5 ms to 1 s envelope net/http's Server.Serve uses.
const (
	acceptRetryDelayInitial = 5 * time.Millisecond
	acceptRetryDelayCap     = time.Second
)

// shutdownPollInterval is how often [Server.Shutdown] looks for
// connections that went idle since its last pass.
const shutdownPollInterval = 10 * time.Millisecond

// ServerOption configures a [Server].
type ServerOption func(*Server)

// WithServerIOTimeout bounds each read and write on an accepted connection;
// zero or less keeps [DefaultServerIOTimeout].
func WithServerIOTimeout(d time.Duration) ServerOption {
	return func(s *Server) {
		if d > 0 {
			s.ioTimeout = d
		}
	}
}

// WithRequestLimit bounds the payload of a request the server accepts, in
// bytes; zero or less keeps [MaxMessageSize].
func WithRequestLimit(n int64) ServerOption {
	return func(s *Server) {
		if n > 0 {
			s.limit = n
		}
	}
}

// WithPeerFilter admits only connections whose remote address allow
// accepts. It is consulted once per connection, in the accept loop, so a
// refused peer is closed before any byte is read and costs no handler
// goroutine. It runs on the accept goroutine and must not block. Without a
// filter every peer is admitted.
func WithPeerFilter(allow func(net.Addr) bool) ServerOption {
	return func(s *Server) { s.peerFilter = allow }
}

// WithMaxConnections caps the connections served at once. Accept waits
// while the cap is reached and resumes as connections close; the I/O
// timeout drains stalled peers. A BIN-RPC callback listener is an
// unauthenticated socket, and without a cap a peer can force one goroutine
// and its read buffer per connection it opens. Zero or less means no cap.
func WithMaxConnections(n int) ServerOption {
	return func(s *Server) {
		if n > 0 {
			s.slots = make(chan struct{}, n)
		} else {
			s.slots = nil
		}
	}
}

// WithFullHook calls f each time Accept has to wait because the cap of
// [WithMaxConnections] is reached. f runs on the accept goroutine and must
// not block.
func WithFullHook(f func()) ServerOption {
	return func(s *Server) { s.full = f }
}

// WithLogger sets the logger for accept retries, refused peers, faults and
// connection errors. Without one the server logs nothing.
func WithLogger(l *slog.Logger) ServerOption {
	return func(s *Server) {
		if l != nil {
			s.logger = l
		}
	}
}

// Server serves BIN-RPC calls to one [hmrpc.Handler]. A handler error is
// answered with [hmrpc.FaultFrom]; a panic in the handler is logged and
// answered with [hmrpc.FaultGeneral]. system.multicall and the introspection
// methods are the handler's to serve; [hmrpc.Mux] serves them.
//
// A connection carries any number of requests in sequence: the server
// answers each and reads the next until the peer closes or the I/O timeout
// lapses. The CCU's own BIN-RPC client keeps its socket open across calls
// (OpenCCU-Base src/libXmlRpc/src/XmlRpcClient.cpp:81 sets keep-open by
// default; :552 parks the connection IDLE after a response), and a server
// that closes after the first request turns every later call on that
// socket into a failed write and a reconnect, or into a lost event. A peer
// that dials per call, as CUxD does, is served the same way.
type Server struct {
	handler    hmrpc.Handler
	logger     *slog.Logger
	ioTimeout  time.Duration
	limit      int64
	peerFilter func(net.Addr) bool
	slots      chan struct{} // nil: no connection cap
	full       func()        // see WithFullHook; nil calls nothing
	// repeats logs what can come with every call.
	repeats *repeatlog.Log

	// baseCtx is the context every handler call receives. It is cancelled
	// when shutdown turns forceful: Close, or Shutdown's context expiring.
	baseCtx    context.Context
	cancelBase context.CancelFunc

	// mu orders the shutdown flag against wg.Add and the registration of
	// listeners and connections. Reading the flag and adding to the
	// WaitGroup have to be one step: with a plain check-then-Add, shutdown
	// can land in between, and the Add then runs concurrently with the
	// Wait shutdown has already entered.
	mu        sync.Mutex
	closing   bool
	done      chan struct{} // closed when shutdown begins
	listeners map[*listenerEntry]struct{}
	conns     map[*serverConn]struct{}

	wg     sync.WaitGroup // one per connection handler
	active atomic.Int64
}

type listenerEntry struct{ net.Listener }

// serverConn is an accepted connection and whether its handler is waiting
// for the next request, which is what makes it safe for a graceful
// shutdown to close.
type serverConn struct {
	net.Conn
	idle atomic.Bool
}

// NewServer returns a server that dispatches every call to h.
func NewServer(h hmrpc.Handler, opts ...ServerOption) *Server {
	if h == nil {
		panic("binrpc: NewServer with a nil Handler")
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		handler:    h,
		logger:     slog.New(slog.DiscardHandler),
		ioTimeout:  DefaultServerIOTimeout,
		limit:      MaxMessageSize,
		baseCtx:    ctx,
		cancelBase: cancel,
		done:       make(chan struct{}),
		listeners:  make(map[*listenerEntry]struct{}),
		conns:      make(map[*serverConn]struct{}),
	}
	for _, o := range opts {
		o(s)
	}
	s.repeats = repeatlog.New(s.logger)
	return s
}

// ActiveConnections returns the number of connections being served now.
func (s *Server) ActiveConnections() int64 { return s.active.Load() }

// Serve accepts connections on ln and serves each on its own goroutine.
// It returns [ErrServerClosed] after [Server.Shutdown] or [Server.Close],
// and closes ln in every case.
//
// An Accept failure that leaves the socket healthy (a peer that reset
// before the accept, a transient descriptor or buffer shortage, an
// interrupted call, a timeout) is retried with backoff: returning on it
// would leave the port bound with nobody accepting, and every callback
// pushed to it lost. Any other Accept failure closes ln and is returned;
// connections already accepted keep being served until Shutdown or Close.
func (s *Server) Serve(ln net.Listener) error {
	entry := &listenerEntry{Listener: ln}
	if !s.trackListener(entry) {
		_ = ln.Close()
		return ErrServerClosed
	}
	defer s.untrackListener(entry)

	var retryDelay time.Duration
	for {
		if !s.acquireSlot() {
			return ErrServerClosed
		}
		conn, err := ln.Accept()
		if err != nil {
			s.releaseSlot()
			if s.isClosing() {
				return ErrServerClosed
			}
			if !isRecoverableAcceptError(err) {
				_ = ln.Close()
				return fmt.Errorf("binrpc: accept: %w", err)
			}
			retryDelay = nextAcceptRetryDelay(retryDelay)
			s.logger.Warn("binrpc server: accept failed, retrying",
				slog.String("err", err.Error()),
				slog.Duration("retry_in", retryDelay))
			timer := time.NewTimer(retryDelay)
			select {
			case <-timer.C:
			case <-s.done:
				timer.Stop()
				return ErrServerClosed
			}
			continue
		}
		retryDelay = 0
		if s.peerFilter != nil && !s.peerFilter(conn.RemoteAddr()) {
			s.logger.Debug("binrpc server: peer refused, closing",
				slog.String("remote", conn.RemoteAddr().String()))
			_ = conn.Close()
			s.releaseSlot()
			continue
		}
		sc := &serverConn{Conn: conn}
		if !s.trackConn(sc) {
			// Shutdown began between Accept and here.
			_ = conn.Close()
			s.releaseSlot()
			continue
		}
		go s.handleConn(sc)
	}
}

// Shutdown stops the server gracefully: it closes every listener, closes
// connections idle between two requests, and waits for the requests in
// flight to be answered. When ctx ends first, it cancels the handlers'
// context, closes every connection and returns the context's error
// without waiting further.
func (s *Server) Shutdown(ctx context.Context) error {
	s.beginShutdown()

	drained := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(drained)
	}()

	ticker := time.NewTicker(shutdownPollInterval)
	defer ticker.Stop()
	for {
		s.closeConns(true)
		select {
		case <-drained:
			s.cancelBase()
			return nil
		case <-ctx.Done():
			s.cancelBase()
			s.closeConns(false)
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// Close stops the server at once: it closes every listener and connection,
// cancels the handlers' context and waits for the handlers to return.
func (s *Server) Close() error {
	s.beginShutdown()
	s.cancelBase()
	s.closeConns(false)
	s.wg.Wait()
	return nil
}

func (s *Server) beginShutdown() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return
	}
	s.closing = true
	close(s.done)
	for l := range s.listeners {
		_ = l.Close()
	}
}

func (s *Server) isClosing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closing
}

// closeConns closes the tracked connections: only the idle ones when
// idleOnly is set, every one otherwise.
func (s *Server) closeConns(idleOnly bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.conns {
		if !idleOnly || c.idle.Load() {
			_ = c.Close()
		}
	}
}

func (s *Server) trackListener(l *listenerEntry) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.listeners[l] = struct{}{}
	return true
}

func (s *Server) untrackListener(l *listenerEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.listeners, l)
}

// trackConn registers one connection handler, reporting false when
// shutdown has begun and the connection must be dropped instead. Every
// registration that returns true completed before shutdown set its flag,
// so it also completed before any Wait that follows.
func (s *Server) trackConn(c *serverConn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return false
	}
	s.conns[c] = struct{}{}
	s.wg.Add(1)
	s.active.Add(1)
	return true
}

func (s *Server) untrackConn(c *serverConn) {
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
	s.active.Add(-1)
	s.releaseSlot()
	s.wg.Done()
}

// acquireSlot waits for a free connection slot, reporting false when
// shutdown begins first.
func (s *Server) acquireSlot() bool {
	if s.slots == nil {
		return true
	}
	select {
	case s.slots <- struct{}{}:
		return true
	default:
	}
	if s.full != nil {
		s.full()
	}
	select {
	case s.slots <- struct{}{}:
		return true
	case <-s.done:
		return false
	}
}

func (s *Server) releaseSlot() {
	if s.slots != nil {
		<-s.slots
	}
}

// handleConn serves every request the connection carries until the peer
// closes, a deadline lapses, a response cannot be written, or shutdown
// begins.
func (s *Server) handleConn(c *serverConn) {
	defer s.untrackConn(c)
	defer func() { _ = c.Close() }()
	// A panic on this goroutine would end the process, and with it every
	// other connection. net/http does the same for the XML-RPC listener.
	defer func() {
		if v := recover(); v != nil {
			s.logPanic("binrpc server: connection panicked", c, v)
		}
	}()

	for {
		// Mark idle before looking at the shutdown flag: a graceful
		// shutdown either sees the connection idle and closes it, or this
		// check sees the flag.
		c.idle.Store(true)
		if s.isClosing() {
			return
		}
		_ = c.SetDeadline(time.Now().Add(s.ioTimeout))
		req, err := readRequest(c, s.limit)
		c.idle.Store(false)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				s.logger.Debug("binrpc server: read request failed",
					slog.String("remote", c.RemoteAddr().String()),
					slog.String("err", err.Error()))
			}
			return
		}
		if !s.serveRequest(c, req) {
			return
		}
	}
}

// serveRequest dispatches one request and writes its answer. It returns
// false when no answer could be written, which ends the connection.
func (s *Server) serveRequest(c net.Conn, req *Request) bool {
	result, err := s.dispatch(c, req)
	if errors.Is(err, hmrpc.ErrDropConnection) {
		s.logger.Debug("binrpc server: dropping connection",
			slog.String("method", clip.Name(req.Method)),
			slog.String("remote", c.RemoteAddr().String()))
		return false
	}

	var buf bytes.Buffer
	if err != nil {
		fault := hmrpc.FaultFrom(err)
		// Warn, not Debug: a fault is a call the server received and
		// refused. A push channel that silently drops its payload looks
		// identical to a quiet one. One per hour for the same fault: a
		// registration nobody serves any more gets one for every event.
		s.repeats.Log(slog.LevelWarn, req.Method+" "+fault.Message, "binrpc server: method returned fault",
			slog.String("method", clip.Name(req.Method)),
			slog.String("remote", c.RemoteAddr().String()),
			slog.Int("code", int(fault.Code)),
			slog.String("message", clip.Message(fault.Message)))
		if err := WriteFault(&buf, fault); err != nil {
			s.logger.Error("binrpc server: encode fault failed",
				slog.String("method", clip.Name(req.Method)),
				slog.String("err", err.Error()))
			return false
		}
	} else if err := WriteResponse(&buf, result); err != nil {
		s.logger.Error("binrpc server: encode response failed",
			slog.String("method", clip.Name(req.Method)),
			slog.String("err", err.Error()))
		return false
	}

	// The deadline set before the read has run on while the handler worked.
	_ = c.SetWriteDeadline(time.Now().Add(s.ioTimeout))
	if _, err := c.Write(buf.Bytes()); err != nil {
		s.logger.Debug("binrpc server: write response failed",
			slog.String("remote", c.RemoteAddr().String()),
			slog.String("err", err.Error()))
		return false
	}
	return true
}

// dispatch calls the handler and turns a panic in it into a fault without
// the panic's text. A fault, not a closed connection: rfd and hs485d count a
// call without an answer toward removing the client, a fault answer not
// (docs/ccu.md, "Wire facts the connection rests on").
func (s *Server) dispatch(c net.Conn, req *Request) (result value.Value, err error) {
	defer func() {
		if v := recover(); v != nil {
			s.logPanic("binrpc server: handler panicked", c, v, slog.String("method", clip.Name(req.Method)))
			result, err = nil, &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: "internal error"}
		}
	}()
	return s.handler.ServeRPC(s.baseCtx, req.Method, req.Params)
}

// logPanic logs the recovered value v with the stack. It must be called from
// the deferred function that recovered v. v is any because recover returns
// any, attrs because [slog.Logger.Error] takes any.
func (s *Server) logPanic(msg string, c net.Conn, v any, attrs ...any) {
	attrs = append(attrs,
		slog.String("remote", c.RemoteAddr().String()),
		slog.String("panic", clip.Message(fmt.Sprint(v))),
		slog.String("stack", string(debug.Stack())))
	s.logger.Error(msg, attrs...)
}

// nextAcceptRetryDelay doubles the previous backoff within the
// [acceptRetryDelayInitial, acceptRetryDelayCap] envelope, starting the
// sequence when prev is zero.
func nextAcceptRetryDelay(prev time.Duration) time.Duration {
	if prev <= 0 {
		return acceptRetryDelayInitial
	}
	if next := prev * 2; next < acceptRetryDelayCap {
		return next
	}
	return acceptRetryDelayCap
}

// isRecoverableAcceptError reports whether an Accept failure leaves the
// listening socket healthy, so the accept loop backs off and retries
// instead of ending: a peer that reset between SYN and accept
// (ECONNABORTED, ECONNRESET), a transient descriptor or buffer shortage
// (EMFILE, ENFILE, ENOBUFS), an interrupted syscall (EINTR) and a listener
// deadline (Timeout) say nothing about the socket. net/http's Server.Serve
// retries on the timeouts, EINTR and the descriptor shortages too.
func isRecoverableAcceptError(err error) bool {
	if netErr, ok := errors.AsType[net.Error](err); ok && netErr.Timeout() {
		return true
	}
	return errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EMFILE) ||
		errors.Is(err, syscall.ENFILE) ||
		errors.Is(err, syscall.ENOBUFS) ||
		errors.Is(err, syscall.EINTR)
}
