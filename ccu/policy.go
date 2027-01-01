// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package ccu

import (
	"fmt"
	"time"

	"sukramj.dev/go-hmrpc/reliability"
)

// Policy holds every threshold of a [Connection]. A zero duration or count
// takes the value of [DefaultPolicy]; where a feature can be switched off,
// a negative value does so.
//
// The defaults are openccu-loom's operating values, carried over so a
// consumer migrating from it behaves as before. They are choices about how
// patiently to wait and how hard to press a CCU, not facts about the CCU.
type Policy struct {
	// Calls configures the reliability layer every interface's calls run
	// through. A zero value takes [reliability.DefaultPolicy] as a whole.
	Calls reliability.Policy
	// Readiness configures the wait for /ise/checkrega.cgi.
	Readiness ReadinessPolicy
	// Supervision configures how a dead interface is noticed.
	Supervision SupervisionPolicy
	// Recovery configures how a lost interface is brought back.
	Recovery RecoveryPolicy
	// DeinitTimeout bounds each deinit on [Connection.Close].
	DeinitTimeout time.Duration
	// CallTimeout bounds each call the connection makes on its own
	// behalf: init and the deinit before it, ping, the recovery's
	// system.listMethods and the interface list probe. The checkrega.cgi
	// probes have [ReadinessPolicy.ProbeTimeout].
	CallTimeout time.Duration
}

// ReadinessPolicy configures the readiness gate.
type ReadinessPolicy struct {
	// Interval is the gap between two probes.
	Interval time.Duration
	// ProbeTimeout bounds one probe.
	ProbeTimeout time.Duration
	// BootTimeout bounds the wait before the first registration. Zero
	// waits until the connection is closed: a CCU that boots slower than
	// any bound is still brought up whole, never with devices before their
	// names. A positive value gives up waiting after it and registers
	// anyway; recovery then takes over if the CCU is not serving.
	BootTimeout time.Duration
	// RecoveryTimeout bounds the readiness wait inside a recovery attempt,
	// so a CCU still booting fails the attempt and is retried after the
	// backoff instead of blocking the attempt.
	RecoveryTimeout time.Duration
	// RecoveryLimit is how long a recovery insists on the marker. Later
	// attempts still wait RecoveryTimeout for it, and then go on without:
	// the marker speaks for ReGaHss, and an interface process may serve
	// while ReGaHss stays away. [Hooks.AfterReconnect] can then run without
	// ReGaHss. Negative insists for ever.
	RecoveryLimit time.Duration
}

// SupervisionPolicy configures the liveness checks of a registered
// interface.
type SupervisionPolicy struct {
	// CheckInterval is the period of the keep-alive check: one ping per
	// interface, the freshness and PONG evaluation, and the CCU interface
	// list probe. Negative turns supervision off: no ping, no PONG or
	// freshness evaluation, no interface list probe. A registration the
	// process dropped then goes unnoticed until [Connection.Reconnect].
	CheckInterval time.Duration
	// CallbackFreshness is how long an interface may stay silent (no
	// callback, PONG included) before it counts as lost. It is the fallback
	// bound; missing PONGs notice a dropped registration sooner. It is
	// judged only while the PONG check is on: without the keep-alive PONG,
	// silence is what an idle interface sounds like. It must then be longer
	// than CheckInterval, or [New] fails with [ErrInvalidConfig]: the PONG of
	// the last ping would be too old at every check.
	CallbackFreshness time.Duration
	// MissedPongs is how many consecutive keep-alive pings may go without
	// their PONG, with no other callback since the first of them, before
	// the interface counts as lost. More than one, because rfd and hs485d
	// queue a PONG behind the client's event backlog and drop the oldest
	// entry of a full queue (OpenCCU-Base
	// src/libhsscomm/HSSXmlRpcEventDispatcher.cpp:39-70,
	// src/libelvutils/Actor.cpp:98-102). Negative turns the PONG check off,
	// and with it the CallbackFreshness check.
	MissedPongs int
	// DisableInterfaceListProbe turns off the check, every CheckInterval,
	// that the CCU still lists each registered interface (JSON-RPC
	// Interface.listInterfaces). A missing interface counts as lost; a
	// failing probe is only logged, since the WebUI side can be down while
	// the interface processes serve. The probe needs a JSON-RPC session
	// and runs only with [Config.Credentials].
	DisableInterfaceListProbe bool
	// ReGaLivenessInterval is the period of the checkrega.cgi probe that
	// reports [ReGaLivenessChanged]. Negative turns it off.
	ReGaLivenessInterval time.Duration
}

// RecoveryPolicy configures staged recovery.
type RecoveryPolicy struct {
	// MaxAttempts is the number of consecutive failed attempts after which
	// an interface is [StateFailed]. Negative never gives up.
	MaxAttempts int
	// InitialBackoff is the wait after the first failed attempt; it
	// doubles per attempt up to MaxBackoff.
	InitialBackoff time.Duration
	// MaxBackoff caps the backoff.
	MaxBackoff time.Duration
	// Jitter is the fraction of the backoff added or removed at random.
	// Negative turns jitter off.
	Jitter float64
	// Cooldown is the wait between a successful probe and the
	// registration. It is an operating choice: that a process answering
	// system.listMethods may still be starting up is not witnessed.
	// Negative skips it.
	Cooldown time.Duration
	// HeartbeatInterval is how often a [StateFailed] interface gets one
	// more attempt.
	HeartbeatInterval time.Duration
}

// Default operating values; see [Policy].
const (
	DefaultReadinessInterval        = 3 * time.Second
	DefaultReadinessProbeTimeout    = 5 * time.Second
	DefaultReadinessRecoveryTimeout = 30 * time.Second
	DefaultReadinessRecoveryLimit   = 5 * time.Minute

	DefaultCheckInterval        = 30 * time.Second
	DefaultCallbackFreshness    = 180 * time.Second
	DefaultMissedPongs          = 3
	DefaultReGaLivenessInterval = 30 * time.Second

	DefaultMaxRecoveryAttempts = 8
	DefaultRecoveryBackoff     = 2 * time.Second
	DefaultRecoveryMaxBackoff  = 120 * time.Second
	DefaultRecoveryJitter      = 0.2
	DefaultRecoveryCooldown    = 3 * time.Second
	DefaultRecoveryHeartbeat   = 60 * time.Second

	DefaultDeinitTimeout = 3 * time.Second
	DefaultCallTimeout   = 10 * time.Second
)

// DefaultPolicy returns the default operating values.
func DefaultPolicy() Policy {
	return Policy{
		Calls: reliability.DefaultPolicy(),
		Readiness: ReadinessPolicy{
			Interval:        DefaultReadinessInterval,
			ProbeTimeout:    DefaultReadinessProbeTimeout,
			RecoveryTimeout: DefaultReadinessRecoveryTimeout,
			RecoveryLimit:   DefaultReadinessRecoveryLimit,
		},
		Supervision: SupervisionPolicy{
			CheckInterval:        DefaultCheckInterval,
			CallbackFreshness:    DefaultCallbackFreshness,
			MissedPongs:          DefaultMissedPongs,
			ReGaLivenessInterval: DefaultReGaLivenessInterval,
		},
		Recovery: RecoveryPolicy{
			MaxAttempts:       DefaultMaxRecoveryAttempts,
			InitialBackoff:    DefaultRecoveryBackoff,
			MaxBackoff:        DefaultRecoveryMaxBackoff,
			Jitter:            DefaultRecoveryJitter,
			Cooldown:          DefaultRecoveryCooldown,
			HeartbeatInterval: DefaultRecoveryHeartbeat,
		},
		DeinitTimeout: DefaultDeinitTimeout,
		CallTimeout:   DefaultCallTimeout,
	}
}

// validate refuses a negative value where the field has no "off" meaning.
// Such a value would reach a timer or ticker: a ticker panics on it, a
// timer fires at once and turns a wait into a busy loop.
func (p Policy) validate() error {
	for _, f := range []struct {
		name string
		v    time.Duration
	}{
		{"Readiness.Interval", p.Readiness.Interval},
		{"Readiness.ProbeTimeout", p.Readiness.ProbeTimeout},
		{"Readiness.BootTimeout", p.Readiness.BootTimeout},
		{"Readiness.RecoveryTimeout", p.Readiness.RecoveryTimeout},
		{"Supervision.CallbackFreshness", p.Supervision.CallbackFreshness},
		{"Recovery.InitialBackoff", p.Recovery.InitialBackoff},
		{"Recovery.MaxBackoff", p.Recovery.MaxBackoff},
		{"Recovery.HeartbeatInterval", p.Recovery.HeartbeatInterval},
		{"DeinitTimeout", p.DeinitTimeout},
		{"CallTimeout", p.CallTimeout},
	} {
		if f.v < 0 {
			return fmt.Errorf("%w: Policy.%s is negative (%s)", ErrInvalidConfig, f.name, f.v)
		}
	}
	return nil
}

// validateSupervision refuses a check interval at which a healthy interface
// counts as silent. It looks at the values in force, so p has its defaults.
func (p Policy) validateSupervision() error {
	s := p.Supervision
	if s.CheckInterval > 0 && s.MissedPongs > 0 && s.CheckInterval >= s.CallbackFreshness {
		return fmt.Errorf("%w: Policy.Supervision.CheckInterval (%s) is not shorter than CallbackFreshness (%s)",
			ErrInvalidConfig, s.CheckInterval, s.CallbackFreshness)
	}
	return nil
}

// withDefaults fills every zero field of p from [DefaultPolicy].
func (p Policy) withDefaults() Policy {
	d := DefaultPolicy()
	if isZeroCalls(p.Calls) {
		p.Calls = d.Calls
	}
	dur := func(v *time.Duration, def time.Duration) {
		if *v == 0 {
			*v = def
		}
	}
	num := func(v *int, def int) {
		if *v == 0 {
			*v = def
		}
	}
	dur(&p.Readiness.Interval, d.Readiness.Interval)
	dur(&p.Readiness.ProbeTimeout, d.Readiness.ProbeTimeout)
	dur(&p.Readiness.RecoveryTimeout, d.Readiness.RecoveryTimeout)
	dur(&p.Readiness.RecoveryLimit, d.Readiness.RecoveryLimit)
	dur(&p.Supervision.CheckInterval, d.Supervision.CheckInterval)
	dur(&p.Supervision.CallbackFreshness, d.Supervision.CallbackFreshness)
	num(&p.Supervision.MissedPongs, d.Supervision.MissedPongs)
	dur(&p.Supervision.ReGaLivenessInterval, d.Supervision.ReGaLivenessInterval)
	num(&p.Recovery.MaxAttempts, d.Recovery.MaxAttempts)
	dur(&p.Recovery.InitialBackoff, d.Recovery.InitialBackoff)
	dur(&p.Recovery.MaxBackoff, d.Recovery.MaxBackoff)
	if p.Recovery.Jitter == 0 {
		p.Recovery.Jitter = d.Recovery.Jitter
	}
	dur(&p.Recovery.Cooldown, d.Recovery.Cooldown)
	dur(&p.Recovery.HeartbeatInterval, d.Recovery.HeartbeatInterval)
	dur(&p.DeinitTimeout, d.DeinitTimeout)
	dur(&p.CallTimeout, d.CallTimeout)
	return p
}

// isZeroCalls reports whether the consumer left the reliability policy
// unset. Policy carries a slice, so it is not comparable with ==.
func isZeroCalls(p reliability.Policy) bool {
	return p.Breaker == (reliability.BreakerConfig{}) &&
		p.Retry == (reliability.RetryConfig{}) &&
		p.Throttle == (reliability.ThrottlePolicy{}) &&
		len(p.ControlMethods) == 0 && !p.Coalesce
}
