// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/value"
)

// transitions returns the state transitions iface went through, in order.
func transitions(w *watch, iface string) [][2]State {
	var out [][2]State
	for _, e := range eventsOf[StateChanged](w) {
		if e.Interface == iface {
			out = append(out, [2]State{e.From, e.To})
		}
	}
	return out
}

// recoveryStartedFor returns the RecoveryStarted events of iface.
func recoveryStartedFor(w *watch, iface string) []RecoveryStarted {
	var out []RecoveryStarted
	for _, e := range eventsOf[RecoveryStarted](w) {
		if e.Interface == iface {
			out = append(out, e)
		}
	}
	return out
}

// TestLiteInterfaceTheBoxReportsDownHasAFailedFirstRegistration pins the
// first outcome of an interface the box does not run: once the box
// answers for it, a never connected interface the box reports down, or
// does not list, registers and fails, as a refused init on a CCU does,
// instead of waiting without an outcome. A closed stream is no answer: the
// interface keeps waiting. Once the box reports it up, its recovery
// completes.
func TestLiteInterfaceTheBoxReportsDownHasAFailedFirstRegistration(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	c := startConn(t, liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF", "BidCos-RF", "Logic"))

	// The stream closes before any hello: nothing is known about the box.
	eventually(t, "first stream", func() bool { return b.conns.Load() >= 1 })
	b.drop <- struct{}{}
	eventually(t, "reconnected stream", func() bool { return b.conns.Load() >= 2 })
	for _, name := range []string{"HmIP-RF", "BidCos-RF", "Logic"} {
		if s, _ := c.State(name); s != StateWaitingForCCU {
			t.Fatalf("%s after a closed stream = %s, want waiting", name, s)
		}
	}

	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "BidCos-RF": "down"})
	eventually(t, "HmIP-RF connected", stateIs(c, "HmIP-RF", StateConnected))
	eventually(t, "BidCos-RF in recovery", stateIs(c, "BidCos-RF", StateReconnecting))
	eventually(t, "Logic in recovery", stateIs(c, "Logic", StateReconnecting))

	want := [][2]State{{StateIdle, StateWaitingForCCU}, {StateWaitingForCCU, StateRegistering}, {StateRegistering, StateReconnecting}}
	for _, name := range []string{"BidCos-RF", "Logic"} {
		got := transitions(w, name)
		if len(got) != len(want) || got[1] != want[1] || got[2] != want[2] {
			t.Errorf("%s transitions = %v, want …%v", name, got, want[1:])
		}
		rs := recoveryStartedFor(w, name)
		if len(rs) != 1 || rs[0].Cause != CauseInterfaceDown {
			t.Errorf("%s RecoveryStarted = %+v, want one with CauseInterfaceDown", name, rs)
		}
	}
	if rs := recoveryStartedFor(w, "HmIP-RF"); len(rs) != 0 {
		t.Errorf("HmIP-RF connected and started a recovery: %+v", rs)
	}
	if n := len(eventsOf[ConnectionLost](w)); n != 0 {
		t.Errorf("%d ConnectionLost for interfaces never connected", n)
	}

	b.send("interface", `{"interface":"BidCos-RF","state":"up"}`)
	eventually(t, "BidCos-RF connected", stateIs(c, "BidCos-RF", StateConnected))
	eventually(t, "BidCos-RF recovery completed", func() bool {
		for _, e := range eventsOf[RecoveryCompleted](w) {
			if e.Interface == "BidCos-RF" {
				return true
			}
		}
		return false
	})
}

// failingListDevices fails the handler's ListDevices the first time.
type failingListDevices struct {
	callback.Unimplemented
	calls atomic.Int64
}

var errListDevices = errors.New("listDevices failed")

func (h *failingListDevices) ListDevices(context.Context, string) ([]value.Value, error) {
	if h.calls.Add(1) == 1 {
		return nil, errListDevices
	}
	return nil, nil
}

// TestLiteFirstInventoryExchangeFailureEntersRecovery pins the other
// failed first registration: the box reports the interface up, but its
// first inventory exchange fails. The interface enters recovery at once,
// as a failed init on a CCU does, and connects on the retry.
func TestLiteFirstInventoryExchangeFailureEntersRecovery(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	h := &failingListDevices{}
	c := startConn(t, liteConfig(t, b, h, w, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "HmIP-RF connected", stateIs(c, "HmIP-RF", StateConnected))

	got := transitions(w, "HmIP-RF")
	want := [][2]State{
		{StateIdle, StateWaitingForCCU},
		{StateWaitingForCCU, StateRegistering},
		{StateRegistering, StateReconnecting},
		{StateReconnecting, StateConnected},
	}
	if len(got) != len(want) {
		t.Fatalf("transitions = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("transitions = %v, want %v", got, want)
		}
	}
	rs := recoveryStartedFor(w, "HmIP-RF")
	if len(rs) != 1 || rs[0].Cause != CauseRegistrationFailed || !errors.Is(rs[0].Err, errListDevices) {
		t.Errorf("RecoveryStarted = %+v, want one with CauseRegistrationFailed and the handler's error", rs)
	}
}
