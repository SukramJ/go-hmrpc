// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package ccu

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"slices"
	"sync"
	"time"

	"sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/proc"
	"sukramj.dev/go-hmrpc/reliability"
	"sukramj.dev/go-hmrpc/value"
)

// iface is the registration, supervision and recovery of one interface
// process. While the connection runs, one goroutine changes its state (run, or
// runLite on an openccu-lite connection); Start and AddInterface change it
// before, Close and RemoveInterface after that goroutine.
type iface struct {
	c    *Connection
	name string
	id   string
	url  string
	// bin is set for a BIN-RPC process: it is called over BIN-RPC and
	// announced a BIN-RPC callback URL.
	bin  bool
	raw  hmrpc.Caller
	rel  *reliability.Caller
	proc *proc.Client
	// kick carries a reason to drop a connected registration, or to skip
	// the current wait of a recovery. Buffered by one; a second signal
	// while one is pending is dropped, since one is enough.
	kick chan loss
	// stop ends the interface's own goroutine and done closes when it has
	// returned; set under the connection's mu when the goroutine starts,
	// nil before. Only an openccu-lite interface has them, since only one
	// can be removed from a running connection.
	stop context.CancelFunc
	done chan struct{}

	mu            sync.Mutex
	state         State
	callable      bool
	everConnected bool
	registeredURL string
	// pendingURL is the URL of an init in flight: the CCU may have
	// accepted it although the call was cut short, so Close deinits it too.
	pendingURL string
	// staleURLs are former URLs whose deinit went unanswered: the process
	// may still hold them, so the next registration and Close try again.
	staleURLs []string
	// listed is set once the CCU's interface list has named the
	// interface, and cleared when the interface is lost for missing in it;
	// only an interface that was listed can go missing.
	listed       bool
	lastCallback time.Time
	// lite is the event stream's latest verdict on the interface, and
	// lostAt when it was lost; openccu-lite only.
	lite        liteState
	liteBounced bool
	lostAt      time.Time
	// types caches the VALUES parameter types per address; only the
	// stream goroutine of an openccu-lite connection touches it.
	types map[string]map[string]string
	// typesHung is when the process last left a type lookup unanswered;
	// touched like types.
	typesHung time.Time
	// stopReadBack ends the context of the latest read-back; openccu-lite
	// only.
	stopReadBack context.CancelFunc
	awaitingPong bool
	// pingsOwed counts the keep-alive pings sent whose PONG has not
	// arrived, whether or not the PONG check is on; an own PONG when it is
	// zero is reported as [PongUnasked]. It is not reset on registration:
	// a process can deliver the PONGs of earlier pings late and in bulk
	// (VirtualDevices delivered 122 queued PONGs once a hanging receiver
	// answered again, docs/ccu.md, "Wire facts"), and a registration in
	// between does not say which of them are still coming.
	pingsOwed   int
	lastPingAt  time.Time
	missed      int
	firstMissAt time.Time
}

// loss is why an interface left, or never reached, [StateConnected]. The
// zero value means none.
type loss struct {
	cause  Cause
	reason string
	err    error
}

// lossOf builds a loss whose reason is prefix followed by err.
func lossOf(cause Cause, prefix string, err error) loss {
	return loss{cause: cause, reason: prefix + err.Error(), err: err}
}

// State returns the interface's state.
func (ic *iface) State() State {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	return ic.state
}

// setState moves to s and reports the transition; a move to the current
// state reports nothing.
func (ic *iface) setState(s State, why loss) {
	ic.mu.Lock()
	from := ic.state
	if from != StateStopped {
		// Nothing follows a stop, although a hook that outlived Close may
		// still return.
		ic.state = s
	}
	ic.mu.Unlock()
	if from == s || from == StateStopped {
		return
	}
	ic.c.log.Info("interface state", slog.String("interface", ic.name),
		slog.String("from", from.String()), slog.String("to", s.String()), slog.String("reason", why.reason))
	ic.c.emit(StateChanged{Base: ic.c.base(), Interface: ic.name, From: from, To: s, Reason: why.reason, Cause: why.cause, Err: why.err})
}

// signal asks the run goroutine to drop the registration or to skip a
// wait.
func (ic *iface) signal(why loss) {
	select {
	case ic.kick <- why:
	default:
	}
}

// isCallable reports whether calls may pass: the interface is registered.
func (ic *iface) isCallable() bool {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	return ic.callable
}

// refuseCalls stops calls from passing and ends those that wait: sent after
// the interface's return, a command would act on a device long after it was
// given.
func (ic *iface) refuseCalls(why string) {
	ic.mu.Lock()
	was := ic.callable
	ic.callable = false
	ic.mu.Unlock()
	if was {
		ic.rel.Abort(fmt.Errorf("%w: %s: %s", ErrNotConnected, ic.name, why))
	}
}

// ended is run when the interface's goroutine returns: nothing would notice
// the registration dying any more. Close and RemoveInterface report the
// stop themselves, once the interface is unregistered.
func (ic *iface) ended() {
	ic.refuseCalls("the connection stopped")
	if ic.c.set.Load().byID[ic.id] == ic && !ic.c.stopping() {
		ic.setState(StateStopped, loss{reason: "the context of Start ended"})
	}
}

// restarted drops a connected registration because its process asked for
// the client's methods outside an init of this connection.
//
// rfd and hs485d ask for them in one function only, which runs for an init
// and, when the process starts, for each client it saved (OpenCCU-Base
// src/libhsscomm/HSSManager.cpp:248-257, :430-452). Whether another process
// asks at other times is not witnessed, so none is judged by it.
func (ic *iface) restarted() {
	if ic.name != hmrpc.ProcBidCosRF.String() && ic.name != hmrpc.ProcBidCosWired.String() {
		return
	}
	ic.mu.Lock()
	own := ic.state != StateConnected || ic.pendingURL != ""
	ic.mu.Unlock()
	if !own {
		ic.signal(loss{cause: CauseProcessRestarted, reason: "the process was restarted"})
	}
}

// run registers the interface once the connection has booted, then
// supervises it until ctx ends.
func (ic *iface) run(ctx context.Context) {
	defer ic.ended()
	select {
	case <-ctx.Done():
		return
	case <-ic.c.booted:
	}
	ic.setState(StateRegistering, loss{})
	if err := ic.register(ctx); err != nil {
		if ctx.Err() != nil {
			return
		}
		if !ic.recover(ctx, lossOf(CauseRegistrationFailed, "registration failed: ", err)) {
			return
		}
	} else {
		ic.connected()
	}
	// A signal raised before the first registration is about no
	// registration at all.
	select {
	case <-ic.kick:
	default:
	}
	// A negative CheckInterval turns supervision off: no tick, and only a
	// signal (Reconnect, the interface list probe is off with it) drops
	// the registration.
	every := ic.c.pol.Supervision.CheckInterval
	var tick <-chan time.Time
	var t *time.Ticker
	if every > 0 {
		t = time.NewTicker(every)
		defer t.Stop()
		tick = t.C
	}
	for {
		var why loss
		select {
		case <-ctx.Done():
			return
		case why = <-ic.kick:
		case <-tick:
			why = ic.check(ctx)
		}
		if why.cause == CauseNone {
			continue
		}
		if ctx.Err() != nil {
			return
		}
		ic.refuseCalls(why.reason)
		ic.c.log.Warn("interface lost", slog.String("interface", ic.name), slog.String("reason", why.reason))
		ic.c.emit(ConnectionLost{Base: ic.c.base(), Interface: ic.name, Reason: why.reason, Cause: why.cause, Err: why.err})
		if !ic.recover(ctx, why) {
			return
		}
		if t != nil {
			t.Reset(every)
		}
	}
}

// connected marks the interface connected after a registration.
func (ic *iface) connected() {
	ic.mu.Lock()
	ic.everConnected = true
	ic.mu.Unlock()
	ic.setState(StateConnected, loss{})
}

// check evaluates liveness and sends the next keep-alive ping. It returns
// why the interface counts as lost, or the zero loss.
func (ic *iface) check(ctx context.Context) loss {
	sup := ic.c.pol.Supervision
	pong := sup.MissedPongs > 0
	now := time.Now()
	ic.mu.Lock()
	missedNow := 0
	if pong && ic.awaitingPong {
		ic.missed++
		if ic.missed == 1 {
			ic.firstMissAt = ic.lastPingAt
		}
		missedNow = ic.missed
	}
	// rfd and hs485d send a PONG as an ordinary event through the client's
	// queue, which drops its oldest entry when full (docs/ccu.md, "Wire
	// facts"), so a PONG can be late or lost while events still arrive;
	// for the other processes a PONG is not assumed more reliable. Missing
	// PONGs therefore decide only when nothing else came in since the
	// first of them was owed.
	dead := pong && ic.missed >= sup.MissedPongs && !ic.lastCallback.After(ic.firstMissAt)
	silent := now.Sub(ic.lastCallback)
	ic.mu.Unlock()

	if missedNow > 0 {
		ic.c.emit(PongMissed{Base: ic.c.base(), Interface: ic.name, Missed: missedNow})
	}
	switch {
	case dead:
		return loss{cause: CausePongMissed, reason: fmt.Sprintf("no PONG for %d keep-alive pings and no callback since the first", missedNow)}
	case pong && silent > sup.CallbackFreshness:
		return loss{cause: CauseCallbackSilence, reason: fmt.Sprintf("no callback for %s", silent.Round(time.Second))}
	}

	ic.mu.Lock()
	ic.awaitingPong = pong
	ic.pingsOwed++
	ic.lastPingAt = now
	ic.mu.Unlock()
	pctx, cancel := context.WithTimeout(ctx, ic.c.pol.CallTimeout)
	defer cancel()
	// The PONG may arrive before ping returns; the state above is set
	// first for that reason.
	if err := proc.New(ic.raw).Ping(pctx, ic.id); err != nil {
		if ctx.Err() != nil {
			return loss{}
		}
		return lossOf(CausePingFailed, "ping failed: ", err)
	}
	return loss{}
}

// pong records this interface's own PONG. It reports it as
// [PongReceived] when the PONG check awaits one, and as [PongUnasked]
// when no ping sent is still owed its PONG.
func (ic *iface) pong() {
	now := time.Now()
	ic.mu.Lock()
	awaited, missed, rtt := ic.awaitingPong, ic.missed, now.Sub(ic.lastPingAt)
	unasked := ic.pingsOwed == 0
	if !unasked {
		ic.pingsOwed--
	}
	ic.awaitingPong = false
	ic.missed = 0
	ic.mu.Unlock()
	switch {
	case awaited:
		ic.c.emit(PongReceived{Base: ic.c.base(), Interface: ic.name, RTT: rtt, Missed: missed})
	case unasked:
		ic.c.emit(PongUnasked{Base: ic.c.base(), Interface: ic.name, ID: ic.id, Kind: UnaskedNotOwed})
	}
}

// callbackSince reports whether a callback for this interface's id
// arrived after t.
func (ic *iface) callbackSince(t time.Time) bool {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	return ic.lastCallback.After(t)
}

// stamp records a callback addressed to this interface's registration.
func (ic *iface) stamp() {
	ic.mu.Lock()
	ic.lastCallback = time.Now()
	ic.mu.Unlock()
}

// callbackURL returns the URL to announce in init.
func (ic *iface) callbackURL(ctx context.Context) (string, error) {
	host := ic.c.cfg.CallbackHost
	if host == "" {
		peer := ic.c.cfg.Host
		if ic.bin {
			peer = binrpcAddr(ic.url)
		} else if u, err := url.Parse(ic.url); err == nil && u.Host != "" {
			peer = u.Host
		}
		host = ic.c.cfg.Receiver.AdvertisedHost(ctx, peer)
	}
	if host == "" {
		return "", ErrNoCallbackHost
	}
	if ic.bin {
		// A BIN-RPC process calls back only over BIN-RPC (docs/callback.md,
		// "Wire facts"); the receiver routes by the interface id.
		return ic.c.cfg.Receiver.BINRPCURL(host)
	}
	segment := ic.c.cfg.Name
	if s := ic.c.cfg.CallbackPathSecret; s != "" {
		segment = s
	}
	return ic.c.cfg.Receiver.XMLRPCURL(host, segment)
}

// maxStaleURLs bounds [iface.staleURLs]; the newest stay.
const maxStaleURLs = 3

// register unregisters any earlier registration of this process and
// registers again with the current callback URL.
func (ic *iface) register(ctx context.Context) error {
	cb, err := ic.callbackURL(ctx)
	if err != nil {
		return err
	}
	p := proc.New(ic.raw)
	ic.mu.Lock()
	urls := uniq(append(slices.Clone(ic.staleURLs), ic.registeredURL, ic.pendingURL, cb)...)
	ic.mu.Unlock()
	// An earlier run of this process may still be registered, under this
	// URL or, when the advertised host moved, the previous one. rfd and
	// hs485d keep one registration per callback URL and deliver every
	// event to each (OpenCCU-Base src/libhsscomm/HSSManager.cpp:104-117):
	// a stale registration under the previous URL doubles every event, and
	// one under this URL keeps its old interface id (:271-275). They
	// accept a deinit of a URL they do not hold (:345-355); a deinit error
	// is ignored here, whatever the process.
	var stale []string
	for _, u := range urls {
		dctx, cancel := context.WithTimeout(ctx, ic.c.pol.CallTimeout)
		err := p.Deinit(dctx, u)
		cancel()
		if err == nil {
			continue
		}
		if ctx.Err() == nil {
			ic.c.log.Debug("deinit before init failed", slog.String("interface", ic.name), slog.Any("err", err))
		}
		if u != cb && !errors.Is(err, hmrpc.ErrClientException) {
			stale = append(stale, u)
		}
	}
	// An address that keeps changing must not add a wait for each of its
	// former values to every attempt.
	stale = stale[max(0, len(stale)-maxStaleURLs):]
	ic.mu.Lock()
	ic.staleURLs = stale
	ic.registeredURL = ""
	ic.pendingURL = cb
	ic.mu.Unlock()
	ictx, cancel := context.WithTimeout(ctx, ic.c.pol.CallTimeout)
	defer cancel()
	sent := time.Now()
	if err := p.Init(ictx, cb, ic.id); err != nil {
		// A reply lost after the request went out leaves open whether the
		// process took the registration. A callback under this id since
		// the request was sent settles it: rfd and hs485d stamp every
		// callback with the id init announced and ask the client for
		// listDevices under it before init returns (OpenCCU-Base
		// src/libhsscomm/HSSManager.cpp:271-282,
		// src/libhsscomm/HSSXmlRpcEventDispatcher.cpp:27-28, :52); hs485d
		// skips that call when its init gets a true third argument
		// (src/hs485d/XmlRpcMethods.cpp:504-505), which this connection
		// does not send. For the other processes the golden callbacks show
		// the id echoed, not the ordering. This id was announced by nothing
		// else (an earlier registration under it was removed by the deinit
		// above). Without this rule, the interface would cycle through
		// recovery, and could end Failed, while its events flow.
		if !errors.Is(err, hmrpc.ErrReplyLost) || !ic.callbackSince(sent) {
			return fmt.Errorf("init: %w", err)
		}
		ic.c.log.Info("init reply lost, but the process calls back: registered",
			slog.String("interface", ic.name), slog.Any("err", err))
	}
	now := time.Now()
	ic.mu.Lock()
	ic.registeredURL = cb
	ic.pendingURL = ""
	ic.callable = true
	ic.lastCallback = now
	ic.awaitingPong = false
	ic.missed = 0
	ic.mu.Unlock()
	ic.rel.Breaker().Reset()
	return nil
}

// unregister sends deinit for the current registration; used by Close.
func (ic *iface) unregister() error {
	ic.mu.Lock()
	reg := ic.registeredURL
	urls := uniq(append(ic.staleURLs, reg, ic.pendingURL)...)
	ic.registeredURL, ic.pendingURL, ic.staleURLs = "", "", nil
	ic.callable = false
	ic.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), ic.c.pol.DeinitTimeout)
	defer cancel()
	// Side by side, so that one that hangs takes no time from the others.
	var wg sync.WaitGroup
	errs := make([]error, len(urls))
	for i, u := range urls {
		wg.Go(func() {
			if err := proc.New(ic.raw).Deinit(ctx, u); err != nil {
				errs[i] = fmt.Errorf("ccu: deinit %s: %w", ic.name, err)
			}
		})
	}
	wg.Wait()
	// A registration whose init was cut short may never have reached the
	// CCU; its deinit failing then says nothing.
	if reg == "" {
		return nil
	}
	return errors.Join(errs...)
}

// recover runs recovery attempts until one succeeds (true) or ctx ends
// (false).
func (ic *iface) recover(ctx context.Context, why loss) bool {
	pol := ic.c.pol.Recovery
	start := time.Now()
	ic.setState(StateReconnecting, why)
	ic.c.emit(RecoveryStarted{Base: ic.c.base(), Interface: ic.name, Reason: why.reason, Cause: why.cause, Err: why.err})
	for attempt := 1; ; attempt++ {
		stage, err := ic.attempt(ctx, attempt, start)
		if err == nil {
			// A signal raised while the attempt ran is about the
			// registration just replaced.
			select {
			case <-ic.kick:
			default:
			}
			ic.connected()
			ic.c.emit(RecoveryCompleted{Base: ic.c.base(), Interface: ic.name, Attempts: attempt, Duration: time.Since(start)})
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		ic.refuseCalls(err.Error())
		ic.c.log.Info("recovery attempt failed", slog.String("interface", ic.name),
			slog.Int("attempt", attempt), slog.String("stage", stage.String()), slog.Any("err", err))

		var wait time.Duration
		if pol.MaxAttempts > 0 && attempt >= pol.MaxAttempts {
			ic.c.emit(RecoveryAttempted{Base: ic.c.base(), Interface: ic.name, Attempt: attempt, Stage: stage, Err: err})
			if attempt == pol.MaxAttempts {
				ic.setState(StateFailed, lossOf(CauseRecoveryExhausted, "", err))
				ic.c.emit(RecoveryFailed{Base: ic.c.base(), Interface: ic.name, Attempts: attempt, Err: err})
			}
			wait = pol.HeartbeatInterval
		} else {
			wait = backoff(pol, attempt)
			ic.c.emit(RecoveryAttempted{Base: ic.c.base(), Interface: ic.name, Attempt: attempt, Stage: stage, Err: err, NextDelay: wait})
		}
		if !ic.sleep(ctx, wait) {
			return false
		}
	}
}

// attempt runs the stages of attempt n of the recovery that began at since
// and returns the stage that failed.
func (ic *iface) attempt(ctx context.Context, n int, since time.Time) (Stage, error) {
	enter := func(s Stage) {
		ic.c.emit(RecoveryStageChanged{Base: ic.c.base(), Interface: ic.name, Attempt: n, Stage: s})
	}
	pol := ic.c.pol

	if ic.c.cfg.hasWebUI() {
		enter(StageReadiness)
		if ok, reason := ic.c.waitReady(ctx, pol.Readiness.RecoveryTimeout, nil); !ok {
			limit := pol.Readiness.RecoveryLimit
			if ctx.Err() != nil || limit < 0 || time.Since(since) < limit {
				return StageReadiness, errors.New(reason)
			}
			ic.c.log.Info("ccu still not ready, recovering without it", slog.String("interface", ic.name), slog.String("reason", reason))
		}
	}

	enter(StageProbe)
	pctx, cancel := context.WithTimeout(ctx, pol.CallTimeout)
	_, err := ic.raw.Call(pctx, "system.listMethods")
	cancel()
	if err != nil {
		return StageProbe, fmt.Errorf("system.listMethods: %w", err)
	}

	if pol.Recovery.Cooldown > 0 {
		enter(StageCooldown)
		if !ic.sleep(ctx, pol.Recovery.Cooldown) && ctx.Err() != nil {
			return StageCooldown, ctx.Err()
		}
	}

	enter(StageRegister)
	if err := ic.register(ctx); err != nil {
		return StageRegister, err
	}

	ic.mu.Lock()
	again := ic.everConnected
	ic.mu.Unlock()
	if h := ic.c.cfg.Hooks.AfterReconnect; h != nil && again {
		enter(StageAfterReconnect)
		if err := ic.c.guard("AfterReconnect", func() error { return h(ctx, ic.name) }); err != nil {
			if ctx.Err() == nil {
				ic.c.emit(HookFailed{Base: ic.c.base(), Hook: "AfterReconnect", Interface: ic.name, Err: err})
			}
			return StageAfterReconnect, fmt.Errorf("after-reconnect hook: %w", err)
		}
	}
	return 0, nil
}

// sleep waits d, cut short by a signal; it returns false when ctx ended.
func (ic *iface) sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-ic.kick:
		return true
	case <-t.C:
		return true
	}
}

// backoff returns the wait after failed attempt n: InitialBackoff doubled
// per attempt, capped at MaxBackoff, moved by up to ±Jitter.
func backoff(p RecoveryPolicy, n int) time.Duration {
	d := p.InitialBackoff
	for i := 1; i < n && d < p.MaxBackoff; i++ {
		d *= 2
	}
	d = min(d, p.MaxBackoff)
	if p.Jitter > 0 {
		f := 1 + p.Jitter*(2*rand.Float64()-1) //nolint:gosec // jitter, not security
		d = time.Duration(float64(d) * f)
	}
	return d
}

// uniq returns urls without the empty ones and the repeats.
func uniq(urls ...string) []string {
	var out []string
	for _, u := range urls {
		if u != "" && !slices.Contains(out, u) {
			out = append(out, u)
		}
	}
	return out
}

// gate is the caller behind [Connection.Interface]: it refuses a call at
// once while the interface is not registered.
type gate struct{ ic *iface }

// Call implements [hmrpc.Caller].
func (g gate) Call(ctx context.Context, method string, params ...value.Value) (value.Value, error) {
	if !g.ic.isCallable() {
		return nil, fmt.Errorf("%w: %s is %s", ErrNotConnected, g.ic.name, g.ic.State())
	}
	return g.ic.rel.Call(ctx, method, params...)
}
