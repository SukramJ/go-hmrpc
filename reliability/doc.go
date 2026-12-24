// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package reliability holds transport-free reliability primitives for calls
// to the CCU interface processes: a circuit breaker, a retrier, a
// priority-aware throttle and a coalescer for identical concurrent reads.
// [Wrap] composes them around any [hmrpc.Caller]:
//
//	c, _ := xmlrpc.NewClient("http://ccu:2010/")
//	rc := reliability.Wrap(c)
//	defer rc.Close()
//	p := proc.New(rc)
//
// The decisions rest on two protocol facts the module already publishes,
// not on a second classification of its own: the method catalogue
// ([hmrpc.LookupMethod]: whether a method only reads, and whether it may be
// sent again after a lost reply) and the fault catalogue
// ([hmrpc.FaultCode.Transient]). Every timing value is an operating choice
// of the consumer, collected in [Policy]; [DefaultPolicy] carries the values
// openccu-loom runs with. docs/reliability.md describes the behaviour.
package reliability
