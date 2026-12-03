// SPDX-License-Identifier: MIT
// Copyright (C) 2026 SukramJ.

package ccu

import (
	"time"

	"sukramj.dev/go-hmrpc/reliability"
)

// State is the connection state of one interface.
type State uint8

// The interface states. The zero value is [StateIdle].
const (
	// StateIdle: the connection has not been started.
	StateIdle State = iota
	// StateWaitingForCCU: the readiness gate waits for the CCU.
	StateWaitingForCCU
	// StateRegistering: the first registration is in progress.
	StateRegistering
	// StateConnected: registered; callbacks are expected and calls pass.
	StateConnected
	// StateReconnecting: the interface was lost or its registration
	// failed; recovery runs.
	StateReconnecting
	// StateFailed: recovery gave up after its maximum number of attempts;
	// one more attempt follows every heartbeat interval.
	StateFailed
	// StateStopped: the connection was closed.
	StateStopped
)

// String returns the state's lower-case name.
func (s State) String() string {
	switch s {
	case StateIdle:
		return "idle"
	case StateWaitingForCCU:
		return "waiting_for_ccu"
	case StateRegistering:
		return "registering"
	case StateConnected:
		return "connected"
	case StateReconnecting:
		return "reconnecting"
	case StateFailed:
		return "failed"
	case StateStopped:
		return "stopped"
	default:
		return "unknown"
	}
}

// ReadinessPhase is a step of the readiness gate.
type ReadinessPhase uint8

// The readiness phases.
const (
	// ReadinessWaiting: the first probe found the CCU not ready.
	ReadinessWaiting ReadinessPhase = iota + 1
	// ReadinessReady: checkrega.cgi answered OK.
	ReadinessReady
	// ReadinessTimedOut: the boot timeout elapsed without OK; the
	// connection registers anyway.
	ReadinessTimedOut
)

// String returns the phase's lower-case name.
func (p ReadinessPhase) String() string {
	switch p {
	case ReadinessWaiting:
		return "waiting"
	case ReadinessReady:
		return "ready"
	case ReadinessTimedOut:
		return "timed_out"
	default:
		return "unknown"
	}
}

// Stage is a step of a recovery attempt, in the order they run.
type Stage uint8

// The recovery stages.
const (
	// StageReadiness waits for checkrega.cgi, bounded by
	// [ReadinessPolicy.RecoveryTimeout].
	StageReadiness Stage = iota + 1
	// StageProbe asks the interface process for system.listMethods, a
	// call that changes nothing and needs no device.
	StageProbe
	// StageCooldown waits [RecoveryPolicy.Cooldown].
	StageCooldown
	// StageRegister runs deinit, then init with the current callback URL.
	StageRegister
	// StageAfterReconnect runs [Hooks.AfterReconnect].
	StageAfterReconnect
)

// String returns the stage's lower-case name.
func (s Stage) String() string {
	switch s {
	case StageReadiness:
		return "readiness"
	case StageProbe:
		return "probe"
	case StageCooldown:
		return "cooldown"
	case StageRegister:
		return "register"
	case StageAfterReconnect:
		return "after_reconnect"
	default:
		return "unknown"
	}
}

// Event is a typed notification of a [Connection]. The concrete types are
// the ones in this file; a type switch with a default case stays valid
// when types are added.
type Event interface {
	// Connection returns the [Config.Name] of the connection.
	Connection() string
}

// Watcher receives a connection's events. Notify is called with every
// event in the order the connection produced them, never concurrently for
// one connection, and must not block: a slow watcher holds up the
// connection's supervision. It must not call [Connection.Close], nor make
// a call through the connection: the call can report an event of its own
// (a breaker state, a coalesced read), which would wait for the Notify in
// progress.
type Watcher interface {
	Notify(Event)
}

// WatcherFunc adapts a function to [Watcher].
type WatcherFunc func(Event)

// Notify implements [Watcher].
func (f WatcherFunc) Notify(e Event) { f(e) }

// Base carries the fields every event has.
type Base struct {
	// Name is the [Config.Name] of the connection.
	Name string
	// Time is when the event happened.
	Time time.Time
}

// Connection implements [Event].
func (b Base) Connection() string { return b.Name }

// StateChanged reports a state transition of one interface.
type StateChanged struct {
	Base
	Interface string
	From, To  State
	// Reason says why, for a transition away from [StateConnected] or into
	// [StateFailed]; empty otherwise.
	Reason string
}

// ReadinessChanged reports a phase of the readiness gate before the first
// registration.
type ReadinessChanged struct {
	Base
	Phase ReadinessPhase
	// Reason is why the CCU was not ready, for [ReadinessWaiting].
	Reason string
}

// ConnectionLost reports that a registered interface stopped working.
// Recovery starts right after it.
type ConnectionLost struct {
	Base
	Interface string
	Reason    string
}

// PongMissed reports a keep-alive ping whose PONG did not arrive by the
// next check. Missed counts the consecutive misses.
type PongMissed struct {
	Base
	Interface string
	Missed    int
}

// RecoveryStarted reports the start of recovery for a lost interface.
type RecoveryStarted struct {
	Base
	Interface string
	Reason    string
}

// RecoveryStageChanged reports the stage an attempt has entered.
type RecoveryStageChanged struct {
	Base
	Interface string
	Attempt   int
	Stage     Stage
}

// RecoveryAttempted reports a failed attempt. NextDelay is the wait before
// the next one; zero when the interface goes to [StateFailed] instead.
type RecoveryAttempted struct {
	Base
	Interface string
	Attempt   int
	Stage     Stage
	Err       error
	NextDelay time.Duration
}

// RecoveryCompleted reports an interface registered again.
type RecoveryCompleted struct {
	Base
	Interface string
	Attempts  int
	Duration  time.Duration
}

// RecoveryFailed reports that recovery gave up: the interface is
// [StateFailed] until a heartbeat attempt succeeds.
type RecoveryFailed struct {
	Base
	Interface string
	Attempts  int
	Err       error
}

// CircuitChanged reports a state change of an interface's circuit breaker.
type CircuitChanged struct {
	Base
	Interface string
	From, To  reliability.State
}

// CallCoalesced reports a read call that joined an identical one in
// flight. Key identifies the call; Waiters counts the calls sharing it.
type CallCoalesced struct {
	Base
	Interface string
	Key       string
	Waiters   int
}

// ReGaLivenessChanged reports a change of the periodic checkrega.cgi
// verdict. The first verdict is always reported.
type ReGaLivenessChanged struct {
	Base
	Alive  bool
	Reason string
}

// HookFailed reports a hook that returned an error. A failing
// BeforeRegister does not stop the registration; a failing AfterReconnect
// fails the recovery attempt.
type HookFailed struct {
	Base
	Hook      string
	Interface string
	Err       error
}
