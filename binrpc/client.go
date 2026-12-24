// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package binrpc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/sendtrack"
	"sukramj.dev/go-hmrpc/value"
)

// DefaultDialTimeout bounds the TCP handshake of a [Client] call.
const DefaultDialTimeout = 5 * time.Second

// DefaultIOTimeout bounds the request write and the response read of a
// [Client] call when the call's context has no deadline.
const DefaultIOTimeout = 15 * time.Second

// Dialer opens the connection for one call. [net.Dialer.DialContext] has
// this shape.
type Dialer func(ctx context.Context, network, addr string) (net.Conn, error)

// Option configures a [Client].
type Option func(*Client)

// WithDialer replaces the TCP dialer, for a proxy, a test double or a
// custom [net.Dialer]. The dial context still carries the dial timeout.
func WithDialer(d Dialer) Option {
	return func(c *Client) {
		if d != nil {
			c.dial = d
		}
	}
}

// WithDialTimeout bounds the dial; zero or less keeps [DefaultDialTimeout].
func WithDialTimeout(d time.Duration) Option {
	return func(c *Client) {
		if d > 0 {
			c.dialTimeout = d
		}
	}
}

// WithIOTimeout bounds write and read when the call's context has no
// deadline; zero or less keeps [DefaultIOTimeout].
func WithIOTimeout(d time.Duration) Option {
	return func(c *Client) {
		if d > 0 {
			c.ioTimeout = d
		}
	}
}

// WithObserver reports every call to o.
func WithObserver(o hmrpc.Observer) Option {
	return func(c *Client) {
		if o != nil {
			c.observer = o
		}
	}
}

// WithInterface names the interface process the client talks to ("CUxD");
// it appears in the [hmrpc.Context] of every error and observation.
func WithInterface(name string) Option {
	return func(c *Client) { c.iface = name }
}

// WithResponseLimit bounds the payload of a response the client accepts,
// in bytes; zero or less keeps [MaxMessageSize].
func WithResponseLimit(n int64) Option {
	return func(c *Client) {
		if n > 0 {
			c.limit = n
		}
	}
}

// Client is a BIN-RPC client. Every call opens a fresh TCP connection and
// closes it after the response: CUxD closes its end after one
// request/response cycle. Safe for concurrent use.
type Client struct {
	addr        string
	iface       string
	dial        Dialer
	dialTimeout time.Duration
	ioTimeout   time.Duration
	observer    hmrpc.Observer
	limit       int64
}

var _ hmrpc.Caller = (*Client)(nil)

// NewClient returns a client for the BIN-RPC endpoint addr ("host:port").
func NewClient(addr string, opts ...Option) (*Client, error) {
	if addr == "" {
		return nil, errors.New("binrpc: NewClient: empty address")
	}
	var d net.Dialer
	c := &Client{
		addr:        addr,
		dial:        d.DialContext,
		dialTimeout: DefaultDialTimeout,
		ioTimeout:   DefaultIOTimeout,
		observer:    hmrpc.NopObserver{},
		limit:       MaxMessageSize,
	}
	for _, o := range opts {
		o(c)
	}
	return c, nil
}

// Call sends method with params and returns the result.
//
// Every error is a [*hmrpc.ContextError] with protocol [hmrpc.BINRPC]. A
// fault answer is a [*hmrpc.Fault]; an answer that violates the protocol
// matches [hmrpc.ErrMalformed]; a transport failure matches
// [hmrpc.ErrNoConnection], and [hmrpc.ErrReplyLost] on top once the request
// frame was written in full, because the remote may then have executed
// the call. A request that cannot be encoded fails before anything is
// dialled and is not reported to the observer.
func (c *Client) Call(ctx context.Context, method string, params ...value.Value) (value.Value, error) {
	call := hmrpc.Context{Protocol: hmrpc.BINRPC, Method: method, Host: c.addr, Interface: c.iface}

	// Encode up front so a marshalling error never wastes a dial.
	var frame bytes.Buffer
	if err := WriteRequest(&frame, method, params); err != nil {
		return nil, hmrpc.WithContext(fmt.Errorf("encode request: %w", err), call)
	}

	span := c.observer.Start(ctx, call)
	start := time.Now()
	v, err := c.roundTrip(ctx, frame.Bytes())
	err = hmrpc.WithContext(err, call)
	c.observer.End(span, hmrpc.Result{Duration: time.Since(start), Err: err})
	if err != nil {
		return nil, err
	}
	return v, nil
}

func (c *Client) roundTrip(ctx context.Context, frame []byte) (value.Value, error) {
	var track sendtrack.Tracker

	dialCtx, cancel := context.WithTimeout(ctx, c.dialTimeout)
	conn, err := c.dial(dialCtx, "tcp", c.addr)
	cancel()
	if err != nil {
		return nil, track.Err(fmt.Errorf("dial: %w", err))
	}
	defer func() { _ = conn.Close() }()

	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(c.ioTimeout)
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, track.Err(fmt.Errorf("set deadline: %w", err))
	}
	// Closing the connection unblocks a pending write or read as soon as
	// the caller gives up, instead of waiting for the deadline.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	if _, err := conn.Write(frame); err != nil {
		return nil, track.Err(ioErr(ctx, fmt.Errorf("write request: %w", err)))
	}
	track.MarkWritten()

	resp, err := readResponse(conn, c.limit)
	if err != nil {
		// The remote answered, but not in BIN-RPC: a client exception,
		// not a lost reply.
		if errors.Is(err, hmrpc.ErrMalformed) {
			return nil, err
		}
		return nil, track.Err(ioErr(ctx, fmt.Errorf("read response: %w", err)))
	}
	if resp.Fault != nil {
		return nil, resp.Fault
	}
	return resp.Value, nil
}

// ioErr puts the context's error in front of an I/O error it caused, so a
// cancelled or timed-out call matches context.Canceled or
// context.DeadlineExceeded.
//
// The connection deadline is the context's deadline, and the two timers
// fire independently: the read can time out a moment before ctx reports
// it. A timeout at or past the context's deadline is that deadline.
func ioErr(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("%w: %w", ctxErr, err)
	}
	if ne, ok := errors.AsType[net.Error](err); ok && ne.Timeout() {
		if d, ok := ctx.Deadline(); ok && !time.Now().Before(d) {
			return fmt.Errorf("%w: %w", context.DeadlineExceeded, err)
		}
	}
	return err
}
