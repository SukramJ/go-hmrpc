// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"runtime/debug"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/internal/clip"
	"sukramj.dev/go-hmrpc/value"
)

// Errors of route registration and dispatch.
var (
	// ErrNoRoute is the cause of the fault a BIN-RPC callback is answered
	// with when no route is registered for its interface id.
	ErrNoRoute = errors.New("receiver: no route registered")
	// ErrInvalidName is returned for an XML-RPC route name that cannot be a
	// path segment, and for an empty BIN-RPC interface id.
	ErrInvalidName = errors.New("receiver: invalid route name")
	// ErrRouteExists is returned when a name or interface id is already
	// registered; deregister it first.
	ErrRouteExists = errors.New("receiver: route already registered")
	// ErrListenerDisabled is returned for an operation on a listener the
	// [Config] did not configure.
	ErrListenerDisabled = errors.New("receiver: listener not configured")
)

// nameRE is the set of XML-RPC route names. The name is a path segment of
// the callback URL announced to the CCU; restricting it to characters that
// survive a URL verbatim (no percent-encoding, no separator, no dot) keeps
// the announced URL and the route matched here the same string, and keeps
// path traversal (/RPC2/.., /RPC2/%2e%2e) and encoded slashes
// (/RPC2/a%2fb) from reaching another route.
var nameRE = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)

// ValidName reports whether name can be registered as an XML-RPC route.
func ValidName(name string) bool { return nameRE.MatchString(name) }

// Observer sees every callback dispatched to one route. Started runs
// before the handler, so a connection can stamp the freshness of its
// interface before the callback is processed; Finished runs after it with
// the handler's error (nil on success).
//
// An XML-RPC route observes one call per request, a system.multicall
// included; a BIN-RPC route observes every routed call, each sub-call of a
// system.multicall on its own, since the sub-calls of one batch may belong
// to different routes. A callback no route takes is not observed. Both
// methods run on the request path and must not block.
type Observer interface {
	CallbackStarted(route, method string)
	CallbackFinished(route, method string, d time.Duration, err error)
}

// RouteOption configures one registration.
type RouteOption func(*route)

// WithObserver sets the [Observer] of a route.
func WithObserver(o Observer) RouteOption { return func(rt *route) { rt.obs = o } }

// WithSecretSegment makes an XML-RPC route answer on /RPC2/<segment>
// instead of /RPC2/<name>; pass segment in place of the name to
// [Receiver.XMLRPCURL]. The route keeps its name everywhere else: for
// [Receiver.Deregister], the [Observer] and [Stats]. It is not reachable
// under its name nor on the bare root, and the receiver logs no segment.
// segment must be a [ValidName]; empty changes nothing. A BIN-RPC route has
// no path and ignores it.
func WithSecretSegment(segment string) RouteOption {
	return func(rt *route) { rt.secret = segment }
}

// route is one registration: the handler's mux, observed.
type route struct {
	r      *Receiver
	key    string
	secret string // the path segment instead of key; "" for none
	mux    *hmrpc.Mux
	obs    Observer
}

// segment returns the path segment the route answers on.
func (rt *route) segment() string {
	if rt.secret != "" {
		return rt.secret
	}
	return rt.key
}

func (r *Receiver) newRoute(key string, h callback.Handler, opts []RouteOption) *route {
	rt := &route{r: r, key: key, mux: callback.NewMux(h)}
	rt.mux.OnPanic(func(method string, v any, stack []byte) {
		r.logger.Error("receiver: callback handler panicked",
			slog.String("route", key), slog.String("method", clip.Name(method)),
			slog.String("panic", clip.Message(fmt.Sprint(v))), slog.String("stack", string(stack)))
	})
	for _, o := range opts {
		o(rt)
	}
	return rt
}

// ServeRPC implements [hmrpc.Handler].
func (rt *route) ServeRPC(ctx context.Context, method string, params []value.Value) (value.Value, error) {
	if rt.obs != nil {
		rt.r.guard("Observer", func() { rt.obs.CallbackStarted(rt.key, method) })
	}
	start := time.Now()
	v, err := rt.mux.ServeRPC(ctx, method, params)
	d := time.Since(start)
	if d >= rt.r.slowCallback {
		rt.r.repeats.Log(slog.LevelWarn, "slow "+rt.key+" "+method, "receiver: callback handler took longer than an interface process waits",
			slog.String("route", rt.key), slog.String("method", clip.Name(method)), slog.Duration("took", d))
	}
	if rt.obs != nil {
		rt.r.guard("Observer", func() { rt.obs.CallbackFinished(rt.key, method, d, err) })
	}
	return v, err
}

// slowCallback is the time rfd and VirtualDevices wait for the answer to a
// callback (docs/ccu.md, "Wire facts"); HmIP-RF waits 30 s.
const slowCallback = 10 * time.Second

// guard runs code of the consumer and turns a panic into a log record. On
// the accepting goroutine it would otherwise end the process.
func (r *Receiver) guard(what string, f func()) {
	defer func() {
		if v := recover(); v != nil {
			r.repeats.Log(slog.LevelError, "panic "+what, "receiver: consumer code panicked",
				slog.String("in", what), slog.String("panic", clip.Message(fmt.Sprint(v))),
				slog.String("stack", string(debug.Stack())))
		}
	}()
	f()
}
