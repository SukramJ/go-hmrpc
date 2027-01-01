// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package ccu turns a configuration into a working, supervised connection
// to one CCU.
//
// A [Connection] waits for a booting CCU, runs the consumer's
// [Hooks.BeforeRegister], registers every interface process with init on
// the shared [receiver.Receiver], and from then on supervises each
// interface: a keep-alive ping whose PONG must come back, the freshness of
// callbacks, membership in the CCU's own interface list. A lost interface
// is recovered in stages (readiness, probe, cooldown, register, the
// consumer's [Hooks.AfterReconnect]) with backoff between attempts. Every
// step is reported to the consumer's [Watcher] as a typed [Event].
//
// Calls go through [Connection.Interface], whose caller runs through the
// reliability layer and fails at once with [ErrNotConnected] while the
// interface is not registered, instead of waiting on a dead transport.
//
// What the package never does: read the consumer's model, choose its boot
// order, or present state to a person. Those enter through [Hooks] and
// leave through [Watcher].
//
// Goroutines: [Connection.Start] starts one goroutine per interface (its
// registration, supervision and recovery), one for the connection-wide
// probes, and the boot goroutine that runs readiness and the hook first.
// [Connection.Close] stops them all, unregisters every interface with
// deinit; see there for consumer code that does not return.
//
// An openccu-lite connection registers nothing with an interface process:
// one goroutine reads the box's event stream, one per interface follows what
// the stream says about it, and Close has no deinit to send.
package ccu
