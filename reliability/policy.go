// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package reliability

import (
	"context"
	"time"
)

// Priority orders calls waiting in a [Throttle] and decides whether a call
// may probe through an open [Breaker].
//
// The zero value is [PriorityLow], so a call that sets no priority is an
// ordinary one. Test for the critical class by comparing with
// [PriorityCritical], never by testing against zero.
type Priority uint8

// The priorities, from least to most urgent.
const (
	// PriorityLow is the default for every call.
	PriorityLow Priority = iota
	// PriorityHigh is served before low calls waiting in the same throttle.
	PriorityHigh
	// PriorityCritical bypasses the burst window, the inter-command delay
	// and the queue-depth bound of a throttle, and may send a single probe
	// through an open breaker. Use it for commands that must be attempted
	// even when the link looks dead, such as stopping an alarm.
	PriorityCritical
)

// String returns "low", "high" or "critical".
func (p Priority) String() string {
	switch p {
	case PriorityLow:
		return "low"
	case PriorityHigh:
		return "high"
	case PriorityCritical:
		return "critical"
	default:
		return "unknown"
	}
}

// BreakerConfig configures a [Breaker]. A zero field takes the value of
// [DefaultPolicy].
type BreakerConfig struct {
	// FailureThreshold is the number of consecutive wire failures that
	// opens the breaker.
	FailureThreshold int
	// OpenTimeout is how long the breaker stays open before it lets a
	// probe through (half-open).
	OpenTimeout time.Duration
	// SuccessesToClose is the number of successful probes in half-open
	// that close the breaker again.
	SuccessesToClose int
}

// RetryConfig configures a [Retrier]. A zero field takes the value of
// [DefaultPolicy].
type RetryConfig struct {
	// MaxAttempts counts every attempt, the first one included. 1 turns
	// retrying off.
	MaxAttempts int
	// Initial is the first backoff delay.
	Initial time.Duration
	// Max bounds the exponential growth of the backoff delay.
	Max time.Duration
	// Multiplier is the growth factor of the backoff; values at or below 1
	// mean 2.
	Multiplier float64
	// Jitter is the fraction of the delay added or removed at random, so
	// parallel backoffs do not fire in lockstep. Zero takes the default; a
	// negative value turns jitter off.
	Jitter float64
	// DutyCycleDelay is the fixed wait after [hmrpc.FaultDutyCycle], used
	// instead of the backoff and without jitter.
	DutyCycleDelay time.Duration
	// TransmissionPendingDelay is the fixed wait after
	// [hmrpc.FaultTransmissionPending], used instead of the backoff and
	// without jitter.
	TransmissionPendingDelay time.Duration
	// RecoveryWait bounds how long the retrier waits for an open breaker to
	// let calls through again before its next attempt.
	RecoveryWait time.Duration
}

// ThrottleConfig configures a [Throttle]. Unlike the other configs, a zero
// field means "off", because each guard is optional; only MaxInFlight has a
// floor of 1.
type ThrottleConfig struct {
	// MaxInFlight caps the calls holding a permit at the same time.
	MaxInFlight int
	// BurstThreshold is the number of non-critical calls admitted within
	// BurstWindow. Both must be positive to enable the burst guard.
	BurstThreshold int
	// BurstWindow is the sliding window BurstThreshold is counted over.
	BurstWindow time.Duration
	// InterCommandDelay is the minimum gap between two non-critical calls.
	InterCommandDelay time.Duration
	// MaxQueueDepth is the number of waiting calls, critical ones counted,
	// at which a further non-critical call fails at once with
	// [ErrQueueFull]. Zero leaves the queue unbounded.
	MaxQueueDepth int
}

// ThrottlePolicy holds one throttle per class of call, so a write that
// backs off does not hold the permit cheap reads or liveness calls wait for.
type ThrottlePolicy struct {
	// Read paces methods the catalogue marks [hmrpc.EffectRead].
	Read ThrottleConfig
	// Write paces every other method: writes and methods of unknown effect.
	Write ThrottleConfig
	// Control paces the methods in [Policy.ControlMethods].
	Control ThrottleConfig
}

// Policy is the complete configuration of a [Caller].
type Policy struct {
	Breaker  BreakerConfig
	Retry    RetryConfig
	Throttle ThrottlePolicy
	// ControlMethods are the session and liveness methods. The breaker lets
	// them through in every state, so the connection can be re-established
	// and diagnosed while it is open, and they use the control throttle.
	ControlMethods []string
	// Coalesce enables sharing one result between identical concurrent
	// read calls.
	Coalesce bool
}

// Default operating values. They are the values openccu-loom runs with,
// carried over so a consumer migrating from it behaves as before. They are
// choices about how hard to press a CCU, not facts about the CCU.
const (
	// DefaultFailureThreshold: five consecutive wire failures open the
	// breaker.
	DefaultFailureThreshold = 5
	// DefaultOpenTimeout: an open breaker probes again after 30 s.
	DefaultOpenTimeout = 30 * time.Second
	// DefaultSuccessesToClose: two successful probes close the breaker.
	DefaultSuccessesToClose = 2

	// DefaultMaxAttempts: one call and two retries.
	DefaultMaxAttempts = 3
	// DefaultInitialBackoff: the first retry waits about 2 s.
	DefaultInitialBackoff = 2 * time.Second
	// DefaultMaxBackoff caps the exponential backoff at 30 s.
	DefaultMaxBackoff = 30 * time.Second
	// DefaultMultiplier doubles the backoff per retry.
	DefaultMultiplier = 2.0
	// DefaultJitter moves each backoff by up to ±20 %.
	DefaultJitter = 0.2
	// DefaultDutyCycleDelay is the wait after [hmrpc.FaultDutyCycle].
	// BidCos-RF raises that fault when a firmware update does not fit the
	// remaining airtime budget (OpenCCU-Base src/rfd/RFDevice.cpp:1492);
	// how long the budget takes to recover is not stated by any open
	// source, so the 40 s is a carried-over operating value.
	DefaultDutyCycleDelay = 40 * time.Second
	// DefaultTransmissionPendingDelay is the wait after
	// [hmrpc.FaultTransmissionPending]. The fault clears when the device
	// next makes contact, not after a fixed time; the 5 s is a
	// carried-over operating value.
	DefaultTransmissionPendingDelay = 5 * time.Second
	// DefaultRecoveryWait: a retry waits up to 120 s for an open breaker
	// to let calls through again.
	DefaultRecoveryWait = 120 * time.Second

	// DefaultQueueDepthFactor sizes each throttle's queue at four times its
	// in-flight capacity.
	DefaultQueueDepthFactor = 4
)

// DefaultControlMethods are the session and liveness methods of
// [DefaultPolicy]: the interface-process registration and keep-alive, the
// introspection calls used for diagnosis, and the JSON-RPC session calls.
func DefaultControlMethods() []string {
	return []string{
		"init",
		"ping",
		"getVersion",
		"system.listMethods",
		"system.methodHelp",
		"Session.login",
		"Session.logout",
		"Session.renew",
	}
}

// DefaultPolicy returns the operating values openccu-loom runs with.
//
// Reads and writes each get one call in flight with a queue of four; the
// control class gets eight in flight, so a burst of registrations during a
// reconnect does not stall device traffic. The burst guard and the
// inter-command delay are off, as openccu-loom ran them: pacing
// radio traffic is a change that needs measuring against a real CCU first.
// Coalescing of identical reads is on.
func DefaultPolicy() Policy {
	const readWrite, control = 1, 8
	return Policy{
		Breaker: BreakerConfig{
			FailureThreshold: DefaultFailureThreshold,
			OpenTimeout:      DefaultOpenTimeout,
			SuccessesToClose: DefaultSuccessesToClose,
		},
		Retry: RetryConfig{
			MaxAttempts:              DefaultMaxAttempts,
			Initial:                  DefaultInitialBackoff,
			Max:                      DefaultMaxBackoff,
			Multiplier:               DefaultMultiplier,
			Jitter:                   DefaultJitter,
			DutyCycleDelay:           DefaultDutyCycleDelay,
			TransmissionPendingDelay: DefaultTransmissionPendingDelay,
			RecoveryWait:             DefaultRecoveryWait,
		},
		Throttle: ThrottlePolicy{
			Read:    ThrottleConfig{MaxInFlight: readWrite, MaxQueueDepth: readWrite * DefaultQueueDepthFactor},
			Write:   ThrottleConfig{MaxInFlight: readWrite, MaxQueueDepth: readWrite * DefaultQueueDepthFactor},
			Control: ThrottleConfig{MaxInFlight: control, MaxQueueDepth: control * DefaultQueueDepthFactor},
		},
		ControlMethods: DefaultControlMethods(),
		Coalesce:       true,
	}
}

// CallOptions are the per-call settings a [Caller] reads from the call's
// context.
type CallOptions struct {
	// Priority orders the call in its throttle; see [Priority].
	Priority Priority
	// Address tags the call while it waits, so [Caller.Purge] and a call
	// with Supersede can cancel it. Typically the channel address the call
	// targets.
	Address string
	// Supersede cancels the older calls of the same throttle with the same
	// Address, whatever parameter they set, before this one queues: those
	// queued and those waiting for their next attempt fail with
	// [ErrSuperseded], one on the wire is not repeated. A newer call is
	// never cancelled, not even by a repeat of this one. Use it for a
	// command that makes older ones for the same address pointless.
	Supersede bool
}

type callOptionsKey struct{}

// WithCallOptions returns a context that carries o to a [Caller].
func WithCallOptions(ctx context.Context, o CallOptions) context.Context {
	return context.WithValue(ctx, callOptionsKey{}, o)
}

// CallOptionsFrom returns the options ctx carries, or the zero value.
func CallOptionsFrom(ctx context.Context) CallOptions {
	o, _ := ctx.Value(callOptionsKey{}).(CallOptions)
	return o
}
