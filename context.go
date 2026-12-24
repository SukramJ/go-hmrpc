// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc

import (
	"errors"
	"fmt"
)

// Protocol names the wire protocol of a call.
type Protocol string

// The protocols of the module.
const (
	XMLRPC    Protocol = "xml-rpc"
	BINRPC    Protocol = "bin-rpc"
	JSONRPC   Protocol = "json-rpc"
	Occulited Protocol = "occulited"
	// ReGa is a script run through the CCU's /tclrega.exe endpoint.
	ReGa Protocol = "rega"
)

// Context describes one call: where it went and what it asked for. Every
// transport error carries it (see [ContextError]); an [Observer] is given it.
type Context struct {
	Protocol  Protocol
	Method    string // remote method name, or the HTTP path for occulited
	Host      string // host and port, as dialled
	Interface string // interface process ("HmIP-RF", "CUxD", …); optional
	// LongPoll marks a call that waits on the server by design until
	// something happens (a JSON-RPC ValueChange.poll). Its duration is the
	// wait, not latency: an observer that flags slow calls skips it.
	LongPoll bool
}

// String formats the context for a log line: "[xml-rpc] getValue @ host:2010
// (HmIP-RF)".
func (c Context) String() string {
	if c.Interface != "" {
		return fmt.Sprintf("[%s] %s @ %s (%s)", c.Protocol, c.Method, c.Host, c.Interface)
	}
	return fmt.Sprintf("[%s] %s @ %s", c.Protocol, c.Method, c.Host)
}

// Redacted is [Context.String] with the host passed through [Redact], for
// logs and answers an untrusted party may read.
func (c Context) Redacted() string {
	c.Host = Redact(c.Host)
	return c.String()
}

// ContextError wraps a transport error with the [Context] of the call that
// produced it. It unwraps to the error, so errors.Is and errors.As keep
// matching the sentinel or the typed error underneath.
type ContextError struct {
	Context Context
	Err     error
}

// Error formats the context in a stable, greppable way.
func (e *ContextError) Error() string {
	return fmt.Sprintf("%s %s @ %s: %v", e.Context.Protocol, e.Context.Method, e.Context.Host, e.Err)
}

// Unwrap returns the wrapped error.
func (e *ContextError) Unwrap() error { return e.Err }

// WithContext wraps err in a [*ContextError]. It returns nil for a nil err.
func WithContext(err error, ctx Context) error {
	if err == nil {
		return nil
	}
	return &ContextError{Context: ctx, Err: err}
}

// ErrorContext returns the [Context] the error chain of err carries.
func ErrorContext(err error) (Context, bool) {
	if ce, ok := errors.AsType[*ContextError](err); ok {
		return ce.Context, true
	}
	return Context{}, false
}
