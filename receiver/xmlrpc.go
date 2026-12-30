// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver

import (
	"log/slog"
	"net/http"
	"strings"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/clip"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

const rpcPathPrefix = "/RPC2/"

// xmlrpcRoute is a registered XML-RPC route and the server decoding its
// requests.
type xmlrpcRoute struct {
	*route
	srv *xmlrpc.Server
}

// xmlrpcRouter is the HTTP handler of the XML-RPC listener.
type xmlrpcRouter struct{ r *Receiver }

// ServeHTTP routes /RPC2/<name> to the route registered under name. The
// bare root / is routed to the only route when exactly one is registered:
// a CCU can be told a callback URL without a path, and with one route there
// is no doubt where it belongs; otherwise it is answered 404, as is a name
// under /RPC2/ that is not registered. Any other path goes to
// [Config.Fallback], or is answered 404.
func (x xmlrpcRouter) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r := x.r
	p := req.URL.Path
	if !strings.HasPrefix(p, rpcPathPrefix) && p != "/" && p != "" && r.fallback != nil {
		r.fallback.ServeHTTP(w, req)
		return
	}
	r.xmlrpcRequests.Add(1)
	// One receipt per request, before its multicall is unrolled.
	req = req.WithContext(hmrpc.StampReceipt(req.Context(), r.nextBatch))
	rt := r.resolveXMLRPC(p)
	if rt == nil {
		r.xmlrpcUnroutable.Add(1)
		// Warn, not Debug: this is a callback a CCU delivered and nobody
		// took. A push channel that drops silently looks exactly like a
		// quiet one.
		r.logger.Warn("receiver: xmlrpc callback on an unrouted path, dropped",
			slog.String("path", clip.Name(p)),
			slog.String("remote", req.RemoteAddr))
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	rt.srv.ServeHTTP(w, req)
}

// resolveXMLRPC returns the route for path p, or nil.
func (r *Receiver) resolveXMLRPC(p string) *xmlrpcRoute {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if name, ok := routeFromPath(p); ok {
		return r.xmlrpcRoutes[name]
	}
	if (p == "/" || p == "") && len(r.xmlrpcRoutes) == 1 {
		for _, rt := range r.xmlrpcRoutes {
			return rt
		}
	}
	return nil
}

// routeFromPath extracts <name> from /RPC2/<name>. Exactly one segment
// that is a [ValidName] is accepted.
func routeFromPath(p string) (string, bool) {
	name, ok := strings.CutPrefix(p, rpcPathPrefix)
	if !ok || !ValidName(name) {
		return "", false
	}
	return name, true
}
