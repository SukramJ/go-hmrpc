// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package receiver holds the callback listeners one process shares between
// all of its CCU connections: XML-RPC over HTTP, routed by the request path
// /RPC2/<name>, and BIN-RPC over TCP, routed by the interface id every
// callback carries as its first argument.
//
// A [Receiver] binds its listeners in [New], so the effective ports are
// known before anything is announced to a CCU; [Receiver.Start] begins
// serving and [Receiver.Close] stops. Connections come and go while it
// serves: [Receiver.Register] and [Receiver.RegisterBINRPC] add a route for a
// [callback.Handler], the matching Deregister removes it, and
// [Receiver.XMLRPCURL] and [Receiver.BINRPCURL] return the URL to pass to
// init.
//
//	r, err := receiver.New(receiver.Config{
//		XMLRPC: &receiver.Listen{Port: 8120},
//		BINRPC: &receiver.Listen{Port: 8129},
//	})
//	if err != nil { … }
//	if err := r.Start(ctx); err != nil { … }
//	defer r.Close()
//	_ = r.Register("ccu1", handler)
//	url, _ := r.XMLRPCURL(r.AdvertisedHost(ctx, "192.0.2.10"), "ccu1")
//	// init(url, "ccu1-HmIP-RF") on the CCU
//
// The package answers the wire and routes; what a callback means, which
// PONG belongs to whom, and when to call init are the caller's.
package receiver
