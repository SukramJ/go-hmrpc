// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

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
	// StateStopped: the connection was closed, the context of
	// [Connection.Start] ended, or [Connection.RemoveInterface] took the
	// interface off it.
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

// Cause is the kind of event that took an interface out of
// [StateConnected], kept it from getting there, or moved it to
// [StateFailed]. A consumer maps it to its own failure vocabulary; the
// error behind it, where there is one, travels next to it.
type Cause uint8

// The causes. The zero value is [CauseNone].
const (
	// CauseNone: the transition has no cause worth reporting (a move into
	// [StateWaitingForCCU], [StateRegistering], [StateConnected] or
	// [StateStopped]).
	CauseNone Cause = iota
	// CauseRegistrationFailed: the first registration failed. The error
	// is the one init returned, or [ErrNoCallbackHost]; on an openccu-lite
	// connection, that of the first inventory exchange.
	CauseRegistrationFailed
	// CausePingFailed: the keep-alive ping returned an error, which is
	// carried along.
	CausePingFailed
	// CausePongMissed: [SupervisionPolicy.MissedPongs] keep-alive pings in
	// a row went without their PONG, and nothing else came in since the
	// first of them was owed.
	CausePongMissed
	// CauseCallbackSilence: no callback arrived for longer than
	// [SupervisionPolicy.CallbackFreshness].
	CauseCallbackSilence
	// CauseNotListed: the CCU's interface list no longer names an
	// interface it named before.
	CauseNotListed
	// CauseReconnectRequested: [Connection.Reconnect] was called.
	CauseReconnectRequested
	// CauseRecoveryExhausted: recovery reached
	// [RecoveryPolicy.MaxAttempts]; the error is the last attempt's.
	CauseRecoveryExhausted
	// CauseStreamClosed: the event stream of an openccu-lite box closed;
	// the error is the stream's, when it ended with one.
	CauseStreamClosed
	// CauseInterfaceDown: an openccu-lite box reports the interface down
	// or removed, or no longer reports it.
	CauseInterfaceDown
	// CauseProcessRestarted: rfd or hs485d asked for the client's methods
	// outside a registration, as it does for the clients it saved when it
	// starts. It was away for less than a check, and what changed meanwhile
	// has to be read back.
	CauseProcessRestarted
)

// String returns the cause's lower-case name.
func (c Cause) String() string {
	switch c {
	case CauseNone:
		return "none"
	case CauseRegistrationFailed:
		return "registration_failed"
	case CausePingFailed:
		return "ping_failed"
	case CausePongMissed:
		return "pong_missed"
	case CauseCallbackSilence:
		return "callback_silence"
	case CauseNotListed:
		return "not_listed"
	case CauseReconnectRequested:
		return "reconnect_requested"
	case CauseRecoveryExhausted:
		return "recovery_exhausted"
	case CauseStreamClosed:
		return "stream_closed"
	case CauseInterfaceDown:
		return "interface_down"
	case CauseProcessRestarted:
		return "process_restarted"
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
// connection's supervision. It must not call [Connection.Close],
// [Connection.AddInterface] or [Connection.RemoveInterface], nor make a
// call through the connection: each can report an event of its own (a
// breaker state, a coalesced read, a state change), which would wait for
// the Notify in progress.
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
	// Reason says why, for a transition into [StateReconnecting] or
	// [StateFailed]; empty otherwise.
	Reason string
	// Cause is the kind of Reason; [CauseNone] when Reason is empty.
	Cause Cause
	// Err is the error behind Cause, when there is one: the failed init,
	// the failed ping, the last recovery attempt's error, the stream's
	// error. Match it with [errors.Is] against the sentinels of
	// [hmrpc] and this package.
	Err error
}

// ReadinessChanged reports a phase of the readiness gate before the first
// registration.
type ReadinessChanged struct {
	Base
	Phase ReadinessPhase
	// Reason is why the CCU was not ready, for [ReadinessWaiting] and
	// [ReadinessTimedOut].
	Reason string
}

// ConnectionLost reports that a registered interface stopped working.
// Recovery starts right after it.
type ConnectionLost struct {
	Base
	Interface string
	Reason    string
	// Cause and Err are as in [StateChanged].
	Cause Cause
	Err   error
}

// StreamFailed reports why the event stream of an openccu-lite box ended or
// could not be opened. It comes once per kind of error since the stream last
// worked, not per attempt: a box that is switched off and then refuses the
// token is two reports. The stream is tried again either way.
type StreamFailed struct {
	Base
	// Err matches [hmrpc.ErrAuthFailure] for a refused token and
	// [hmrpc.ErrPermissionDenied] for one without the scope; a certificate
	// the client does not accept is in the chain as the TLS error.
	Err error
	// RetryIn is the wait before the next attempt.
	RetryIn time.Duration
}

// PongMissed reports a keep-alive ping whose PONG did not arrive by the
// next check. Missed counts the consecutive misses.
type PongMissed struct {
	Base
	Interface string
	Missed    int
}

// PongReceived reports the PONG that answers this connection's keep-alive
// ping. RTT is the time since the latest ping. Missed is the number of
// pings in a row that had gone without their PONG before this one; when
// it is above zero, the PONG may answer an earlier ping (an interface
// process queues a PONG behind its event backlog, see
// [SupervisionPolicy.MissedPongs]), and RTT is then only a lower bound.
// Another client's PONG, and a PONG for which no ping is owed, are
// reported as [PongUnasked] instead.
type PongReceived struct {
	Base
	Interface string
	RTT       time.Duration
	Missed    int
}

// UnaskedKind says why a PONG counts as unasked.
type UnaskedKind uint8

// The kinds of unasked PONG.
const (
	// UnaskedForeignID: the PONG carries an interface id this connection
	// did not announce, the answer to another client's ping. The process
	// sends every client's PONG to every registered client, so any other
	// client of the same process produces it (docs/callback.md, "Wire
	// facts"); it is not by itself a second registration under this
	// connection's id.
	UnaskedForeignID UnaskedKind = iota + 1
	// UnaskedNotOwed: the PONG carries this connection's own interface id,
	// but every keep-alive ping this connection sent for it has had its
	// PONG already. Another client pinging under the same id produces it.
	UnaskedNotOwed
)

// String returns the kind's lower-case name.
func (k UnaskedKind) String() string {
	switch k {
	case UnaskedForeignID:
		return "foreign_id"
	case UnaskedNotOwed:
		return "not_owed"
	default:
		return "unknown"
	}
}

// PongUnasked reports a PONG this connection did not ask for. It is
// reported on the goroutine that delivers the callback, once per PONG, and
// the PONG still does not reach [Config.Handler]; it neither answers a ping
// nor counts as a missed one, but stamps the freshness of the interface it
// was addressed to like every callback.
//
// [UnaskedNotOwed] counts pings, not time: each keep-alive ping owes one
// PONG, and each own PONG pays one off, so the PONGs of pings that went
// unanswered for a while (rfd and hs485d queue them behind the client's
// event backlog, see [SupervisionPolicy.MissedPongs]) are not reported
// when they arrive late. A ping whose PONG never comes (the ping call
// failed, the process dropped the PONG, or dropped it with the
// registration) stays owed, and each such ping silences one later unasked
// PONG, so the report errs towards silence. Pings are counted whether or
// not the PONG check is on. Only the keep-alive
// pings count: a ping the consumer sends itself through
// [Connection.Interface] or [Connection.Caller] under
// [Connection.InterfaceID] is, to the connection, another client pinging
// under its id, and its PONG is reported as [UnaskedNotOwed].
//
// The count lives in the [Connection]: a new one under the same stable
// interface id starts with nothing owed, so PONGs of an earlier run's pings
// that the process still has queued count as another client's and are
// reported as [UnaskedNotOwed]. This is possible, not witnessed for
// HMIPServer. A PONG counts as own whenever its value is one of this
// connection's interface ids, whatever registration it was delivered
// under; a process that delivered one PONG to two of this connection's
// registrations would have the second copy reported as [UnaskedNotOwed].
// No fixture shows such a delivery (in every own PONG of the golden corpus
// the callback's interface id equals the value), so [UnaskedNotOwed] alone
// is no proof of a second registration under the same id.
//
// An openccu-lite connection sends no ping and drops the PONGs on its
// event stream; it reports none.
type PongUnasked struct {
	Base
	// Interface is the [Interface.Name] of the interface whose
	// registration the PONG was delivered to, found by the interface id the
	// callback names; empty when that id is not one this connection
	// announced (a registration left by an earlier run).
	Interface string
	// ID is the interface id the PONG carries: the id of the client whose
	// ping it answers.
	ID   string
	Kind UnaskedKind
}

// RecoveryStarted reports the start of recovery for a lost interface, or
// for one whose first registration failed.
type RecoveryStarted struct {
	Base
	Interface string
	Reason    string
	// Cause and Err are as in [StateChanged].
	Cause Cause
	Err   error
}

// RecoveryStageChanged reports the stage an attempt has entered.
type RecoveryStageChanged struct {
	Base
	Interface string
	Attempt   int
	Stage     Stage
}

// RecoveryAttempted reports a failed attempt. NextDelay is the backoff
// before the next one; zero once [RecoveryPolicy.MaxAttempts] is reached,
// when the next attempt follows after [RecoveryPolicy.HeartbeatInterval].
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
// flight. Key identifies the call; Waiters counts the calls that
// have joined it so far, without the one that started it.
type CallCoalesced struct {
	Base
	Interface string
	Key       string
	Waiters   int
}

// RetryExhausted reports a call through [Connection.Interface] or
// [Connection.Caller] that failed on the last attempt its retry policy
// allows ([reliability.RetryConfig.MaxAttempts]). Err is the error the
// caller receives. It is reported before the call returns, on the
// calling goroutine, or for a coalesced read on the goroutine that makes the
// shared call.
type RetryExhausted struct {
	Base
	Interface string
	Method    string
	Attempts  int
	Err       error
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
// is retried ([Hooks]).
type HookFailed struct {
	Base
	Hook      string
	Interface string
	Err       error
}

// InterfaceAppeared reports that an openccu-lite box reports an interface
// the connection does not carry: the box added it (an interface message
// "added"), the first hello after the event stream reconnected lists it
// and the hello before did not, or the box still reports it when
// [Connection.RemoveInterface] took it off (or the next hello lists it,
// when the stream was away then). Interface is the name as the box spells
// it. A message the box replays after the hello is not reported again
// when the hello already accounted for it; [InterfaceDisappeared] alike. The event says nothing about the interface beyond its
// name; GET /api/rpc/v1/interfaces ([occulited.Client.Interfaces]) says
// whether it runs and whether an add-on provides it, and
// [Connection.AddInterface] attaches it.
type InterfaceAppeared struct {
	Base
	Interface string
}

// InterfaceDisappeared reports that an openccu-lite box no longer reports
// an interface the connection carries: the box removed it (an interface
// message "removed"), or the first hello after the event stream
// reconnected leaves out an interface the hello before listed. The
// interface is lost with [CauseInterfaceDown] and stays on the connection,
// to come back if the box adds it again, until
// [Connection.RemoveInterface].
type InterfaceDisappeared struct {
	Base
	Interface string
}
