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
// ([hmrpc.Fault.Transient]). Every timing value is an operating choice
// of the consumer, collected in [Policy]; [DefaultPolicy] carries the values
// openccu-loom runs with. docs/reliability.md describes the behaviour.
//
// # Order of writes
//
// A write that waits, for a throttle permit or for its next attempt, is not
// sent any more once a newer write to the same target was sent. It fails
// with [ErrSuperseded], at once and not at the end of its backoff. Newer
// means called later; sent means handed to the transport, whatever came of
// it.
//
//   - The target of setValue is one parameter: address, VALUES, name. That
//     of putParamset is every member it carries, under its address and
//     paramset key, and that of system.multicall the targets of its calls.
//     Writes to different parameters, paramsets or addresses never affect
//     each other.
//   - A putParamset or a batch shares its fate: when a newer write set one
//     of its members, the whole call fails. It is never sent in part, and
//     the caller learns from the error that the rest was not written.
//   - A few other methods have a target too, such as setInstallMode, or
//     addLink and removeLink for one pair of channels (docs/reliability.md
//     has the list). For every other method, and for a call whose naming
//     parameters are not strings, no target is known and the rule does not
//     apply.
//   - The layer does not know a parameter's type, so the rule also holds
//     for an action such as PRESS_SHORT: of two presses the older one, when
//     it had to wait, fails instead of following the newer one.
//
// [CallOptions.Supersede] is wider and is the caller's choice: it cancels
// every older call of the same throttle with the same
// [CallOptions.Address], whatever parameter it sets.
package reliability
