// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"slices"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// TestUnaskedPongsAreReportedByKind drives the dispatch directly: a PONG
// for another id is foreign, an own PONG with no ping owed is not owed, and
// the PONGs of pings that went unanswered for a while are owed, however
// late they come.
func TestUnaskedPongsAreReportedByKind(t *testing.T) {
	w := &watch{}
	ic := &iface{name: "HmIP-RF", id: "c-HmIP-RF"}
	c := &Connection{cfg: Config{Name: "c", Handler: callback.Unimplemented{}, Watcher: w}}
	c.set.Store(&ifaceSet{byName: map[string]*iface{"hmip-rf": ic}, byID: map[string]*iface{ic.id: ic}, list: []*iface{ic}})
	ic.c = c
	d := dispatch{c: c}
	ctx := context.Background()
	pong := func(id string, v value.Value) {
		t.Helper()
		if err := d.Event(ctx, id, "CENTRAL:0", "PONG", v); err != nil {
			t.Fatal(err)
		}
	}

	pong(ic.id, value.String("other-HmIP-RF"))
	pong("legacy-id", value.String("other-HmIP-RF"))
	pong(ic.id, value.String(ic.id))
	// A PONG whose value is not a string names no client: not reported.
	pong(ic.id, value.Int(1))
	want := []PongUnasked{
		{Interface: "HmIP-RF", ID: "other-HmIP-RF", Kind: UnaskedForeignID},
		{Interface: "", ID: "other-HmIP-RF", Kind: UnaskedForeignID},
		{Interface: "HmIP-RF", ID: ic.id, Kind: UnaskedNotOwed},
	}
	assertUnasked(t, w, want)

	// Three pings, the first two missed: their three PONGs are owed, and
	// only the fourth is unasked.
	ic.pingsOwed, ic.awaitingPong, ic.missed = 3, true, 2
	for range 3 {
		pong(ic.id, value.String(ic.id))
	}
	assertUnasked(t, w, want)
	if got := eventsOf[PongReceived](w); len(got) != 1 || got[0].Missed != 2 {
		t.Fatalf("PongReceived = %+v, want one with Missed 2", got)
	}
	pong(ic.id, value.String(ic.id))
	assertUnasked(t, w, slices.Concat(want, []PongUnasked{{Interface: "HmIP-RF", ID: ic.id, Kind: UnaskedNotOwed}}))
	for _, e := range eventsOf[PongUnasked](w) {
		if e.Connection() != "c" || e.Time.IsZero() {
			t.Fatalf("event base = %+v", e.Base)
		}
	}
}

func assertUnasked(t *testing.T, w *watch, want []PongUnasked) {
	t.Helper()
	got := eventsOf[PongUnasked](w)
	if len(got) != len(want) {
		t.Fatalf("PongUnasked = %+v, want %+v", got, want)
	}
	for i := range got {
		if got[i].Interface != want[i].Interface || got[i].ID != want[i].ID || got[i].Kind != want[i].Kind {
			t.Fatalf("PongUnasked[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestUnaskedKindString(t *testing.T) {
	for k, want := range map[UnaskedKind]string{UnaskedForeignID: "foreign_id", UnaskedNotOwed: "not_owed", 0: "unknown"} {
		if got := k.String(); got != want {
			t.Errorf("%d: %q, want %q", k, got, want)
		}
	}
}

// TestOwnPongsAreNotUnasked runs a healthy interface with and without the
// PONG check: every own PONG answers a ping of this connection, so none is
// reported unasked. Without the PONG check no PONG is awaited, which is
// why pings are counted apart from it.
func TestOwnPongsAreNotUnasked(t *testing.T) {
	for _, missed := range []int{3, -1} {
		f := newFakeCCU(t, "HmIP-RF")
		w := &watch{}
		cfg := testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w)
		cfg.Policy.Supervision.MissedPongs = missed
		c := startConn(t, cfg)
		eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
		eventually(t, "ten pings", func() bool { return f.proc("HmIP-RF").count("ping ") >= 10 })
		if got := eventsOf[PongUnasked](w); len(got) != 0 {
			t.Fatalf("MissedPongs %d: own PONGs reported unasked: %+v", missed, got)
		}
	}
}

// TestSecondPingerUnderTheSameIDIsReported pings the process under this
// connection's own id from a second client, as a second registration under
// the same id does: the surplus PONG is reported as not owed.
func TestSecondPingerUnderTheSameIDIsReported(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	c := startConn(t, testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w))
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	eventually(t, "a ping", func() bool { return f.proc("HmIP-RF").count("ping ") >= 2 })
	const id = "test-HmIP-RF"
	other, err := xmlrpc.NewClient(f.proc("HmIP-RF").srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := other.Call(ctx, "ping", value.String(id)); err != nil {
		t.Fatal(err)
	}
	eventually(t, "unasked PONG", func() bool { return len(eventsOf[PongUnasked](w)) > 0 })
	e := eventsOf[PongUnasked](w)[0]
	if e.Interface != "HmIP-RF" || e.ID != id || e.Kind != UnaskedNotOwed || e.Connection() != "test" {
		t.Fatalf("PongUnasked = %+v", e)
	}
}

// TestForeignPongIsReported has the process answer with another client's
// id: the connection reports it as foreign, on the interface it reached.
func TestForeignPongIsReported(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	c := startConn(t, testConfig(t, f, newReceiver(t), callback.Unimplemented{}, w))
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	f.proc("HmIP-RF").foreignPong.Store(true)
	eventually(t, "foreign PONG", func() bool { return len(eventsOf[PongUnasked](w)) > 0 })
	e := eventsOf[PongUnasked](w)[0]
	if e.Interface != "HmIP-RF" || e.ID != "someone-else-HmIP-RF" || e.Kind != UnaskedForeignID {
		t.Fatalf("PongUnasked = %+v", e)
	}
}
