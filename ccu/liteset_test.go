// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"errors"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/callback"
)

// liteGoroutines counts the goroutines that run an interface's lite loop.
func liteGoroutines() int {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	return strings.Count(string(buf), "ccu.(*iface).runLite(")
}

// appeared and disappeared return the names the watcher was told about.
func appeared(w *watch) []string {
	evs := eventsOf[InterfaceAppeared](w)
	out := make([]string, 0, len(evs))
	for _, e := range evs {
		out = append(out, e.Interface)
	}
	return out
}

func disappeared(w *watch) []string {
	evs := eventsOf[InterfaceDisappeared](w)
	out := make([]string, 0, len(evs))
	for _, e := range evs {
		out = append(out, e.Interface)
	}
	return out
}

func TestLiteStreamIsNotFilteredByInterface(t *testing.T) {
	b := newFakeBox(t)
	startConn(t, liteConfig(t, b, callback.Unimplemented{}, nil, "HmIP-RF"))
	var q string
	select {
	case q = <-b.queries:
	case <-time.After(5 * time.Second):
		t.Fatal("event stream not opened")
	}
	v, err := url.ParseQuery(q)
	if err != nil {
		t.Fatal(err)
	}
	// The box filters interface messages by interface= too, so a filter
	// would hide an interface added on the box.
	if got := v["interface"]; len(got) != 0 {
		t.Fatalf("stream opened with interface filter %q", got)
	}
	if len(v["type"]) == 0 {
		t.Fatalf("stream opened without its type filter: %q", q)
	}
}

func TestLiteAddonAddedAndRemovedOnTheBoxIsFollowedAtRuntime(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	rec := &typedRecorder{}
	c := startConn(t, liteConfig(t, b, rec, w, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "HmIP-RF connected", stateIs(c, "HmIP-RF", StateConnected))
	before := liteGoroutines()

	// An event of an interface the connection does not carry is dropped.
	b.send("event", `{"interface":"Logic","address":"SV:1","key":"VALUE","value":"early"}`)
	b.send("interface", `{"interface":"Logic","state":"added"}`)
	eventually(t, "InterfaceAppeared", func() bool { return len(appeared(w)) == 1 })
	if got := appeared(w); got[0] != "Logic" {
		t.Fatalf("appeared = %q", got)
	}
	if _, err := c.Interface("Logic"); !errors.Is(err, ErrUnknownInterface) {
		t.Fatalf("Interface before AddInterface = %v", err)
	}

	if err := c.AddInterface(Interface{Name: "Logic"}); err != nil {
		t.Fatal(err)
	}
	// The box's latest word on Logic is "added": taken into its list, not
	// yet registered. Logic waits for the "up".
	time.Sleep(50 * time.Millisecond)
	if s, _ := c.State("Logic"); s != StateWaitingForCCU {
		t.Fatalf("Logic after an added only = %s", s)
	}
	b.send("interface", `{"interface":"Logic","state":"up"}`)
	eventually(t, "Logic connected", stateIs(c, "Logic", StateConnected))
	if n := liteGoroutines(); n != before+1 {
		t.Fatalf("lite goroutines after AddInterface = %d, want %d", n, before+1)
	}
	p, err := c.Interface("Logic")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.GetValue(t.Context(), "SV:1", "VALUE"); err != nil {
		t.Fatalf("call through the added interface: %v", err)
	}
	if id, _ := c.InterfaceID("Logic"); id != "lite-Logic" {
		t.Fatalf("interface id = %q", id)
	}
	b.send("event", `{"interface":"Logic","address":"SV:1","key":"VALUE","value":"on"}`)
	eventually(t, "Logic event", func() bool { e, _, _ := rec.snapshot(); return len(e) == 1 })
	if e, _, _ := rec.snapshot(); e[0] != "lite-Logic SV:1 VALUE value.String(on)" {
		t.Fatalf("events = %q", e)
	}

	b.send("interface", `{"interface":"Logic","state":"removed"}`)
	eventually(t, "InterfaceDisappeared", func() bool { return len(disappeared(w)) == 1 })
	if got := disappeared(w); got[0] != "Logic" {
		t.Fatalf("disappeared = %q", got)
	}
	eventually(t, "Logic lost", stateIs(c, "Logic", StateReconnecting))
	assertLossCause(t, w, "Logic", CauseInterfaceDown)

	if err := c.RemoveInterface("logic"); err != nil {
		t.Fatal(err)
	}
	if n := liteGoroutines(); n != before {
		t.Fatalf("lite goroutines after RemoveInterface = %d, want %d", n, before)
	}
	if _, err := c.Interface("Logic"); !errors.Is(err, ErrUnknownInterface) {
		t.Fatalf("Interface after RemoveInterface = %v", err)
	}
	if _, err := p.GetValue(t.Context(), "SV:1", "VALUE"); !errors.Is(err, ErrNotConnected) {
		t.Fatalf("call through a removed interface's client = %v", err)
	}
	if st := w.states("Logic"); st[len(st)-1] != StateStopped {
		t.Fatalf("Logic states = %v, want the last stopped", st)
	}
	if _, ok := c.States()["Logic"]; ok {
		t.Fatal("States lists a removed interface")
	}
	if got := appeared(w); len(got) != 1 {
		t.Fatalf("appeared after removing an interface the box removed = %q", got)
	}

	// The removed interface's events no longer reach the handler; the
	// remaining interface is untouched.
	b.send("event", `{"interface":"Logic","address":"SV:1","key":"VALUE","value":"late"}`)
	b.send("event", `{"interface":"HmIP-RF","address":"0001:1","key":"STATE","value":true}`)
	eventually(t, "HmIP-RF event", func() bool { e, _, _ := rec.snapshot(); return len(e) == 2 })
	if e, _, _ := rec.snapshot(); !strings.HasPrefix(e[1], "lite-HmIP-RF ") {
		t.Fatalf("events = %q", e)
	}
	if s, _ := c.State("HmIP-RF"); s != StateConnected {
		t.Fatalf("HmIP-RF state = %s", s)
	}
}

func TestLiteAddInterfaceIsJudgedByTheLatestHello(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	c := startConn(t, liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "Logic": "up", "BidCos-RF": "down"})
	eventually(t, "HmIP-RF connected", stateIs(c, "HmIP-RF", StateConnected))
	if got := appeared(w); len(got) != 0 {
		t.Fatalf("first hello reported %q as appeared", got)
	}
	for _, n := range []string{"Logic", "BidCos-RF", "CUxD"} {
		if err := c.AddInterface(Interface{Name: n}); err != nil {
			t.Fatalf("AddInterface(%s): %v", n, err)
		}
	}
	eventually(t, "Logic connected", stateIs(c, "Logic", StateConnected))
	// Down on the box, and not reported at all: both have a failed first
	// registration and recover once the box reports them up.
	for _, n := range []string{"BidCos-RF", "CUxD"} {
		eventually(t, n+" in recovery", stateIs(c, n, StateReconnecting))
	}
	b.send("interface", `{"interface":"BidCos-RF","state":"up"}`)
	eventually(t, "BidCos-RF connected", stateIs(c, "BidCos-RF", StateConnected))
}

func TestLiteInterfaceAddedBeforeStartFollowsTheFirstHello(t *testing.T) {
	b := newFakeBox(t)
	c, err := New(liteConfig(t, b, callback.Unimplemented{}, nil, "HmIP-RF"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.AddInterface(Interface{Name: "Logic"}); err != nil {
		t.Fatal(err)
	}
	if s, _ := c.State("Logic"); s != StateIdle {
		t.Fatalf("state before Start = %s", s)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if s, _ := c.State("Logic"); s != StateWaitingForCCU {
		t.Fatalf("state after Start = %s", s)
	}
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "Logic": "up"})
	eventually(t, "Logic connected", stateIs(c, "Logic", StateConnected))
}

func TestLiteHelloAfterAReconnectReportsWhatChangedMeanwhile(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	c := startConn(t, liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))

	b.drop <- struct{}{}
	eventually(t, "second stream", func() bool { return b.conns.Load() >= 2 })
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "Logic": "up"})
	eventually(t, "InterfaceAppeared", func() bool { return len(appeared(w)) == 1 })
	if got := appeared(w); got[0] != "Logic" {
		t.Fatalf("appeared = %q", got)
	}
	// The connection itself is not changed by the event.
	if _, err := c.Interface("Logic"); !errors.Is(err, ErrUnknownInterface) {
		t.Fatalf("Interface(Logic) = %v", err)
	}
	if err := c.AddInterface(Interface{Name: "Logic"}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "Logic connected", stateIs(c, "Logic", StateConnected))

	b.drop <- struct{}{}
	eventually(t, "third stream", func() bool { return b.conns.Load() >= 3 })
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up"})
	eventually(t, "InterfaceDisappeared", func() bool { return len(disappeared(w)) == 1 })
	if got := disappeared(w); got[0] != "Logic" {
		t.Fatalf("disappeared = %q", got)
	}
	eventually(t, "HmIP-RF connected", stateIs(c, "HmIP-RF", StateConnected))
	if s, _ := c.State("Logic"); s == StateConnected {
		t.Fatal("Logic connected although the box no longer reports it")
	}
	if got := appeared(w); len(got) != 1 {
		t.Fatalf("appeared = %q, want only the first", got)
	}
}

func TestLiteRemoveInterfaceTheBoxStillReportsIsReportedAppeared(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	c := startConn(t, liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF", "Logic"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "Logic": "up"})
	eventually(t, "Logic connected", stateIs(c, "Logic", StateConnected))
	// Built with the connection, Logic is removed like an added one.
	if err := c.RemoveInterface("Logic"); err != nil {
		t.Fatal(err)
	}
	if got := appeared(w); !slices.Equal(got, []string{"Logic"}) {
		t.Fatalf("appeared = %q", got)
	}
	if err := c.RemoveInterface("Logic"); !errors.Is(err, ErrUnknownInterface) {
		t.Fatalf("second RemoveInterface = %v", err)
	}
}

func TestAddAndRemoveInterfaceRefusals(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	ccuConn := startConn(t, testConfig(t, f, newReceiver(t), callback.Unimplemented{}, nil))
	if err := ccuConn.AddInterface(Interface{Name: "Logic"}); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("AddInterface on a CCU = %v", err)
	}
	if err := ccuConn.RemoveInterface("HmIP-RF"); !errors.Is(err, ErrUnsupported) {
		t.Fatalf("RemoveInterface on a CCU = %v", err)
	}

	b := newFakeBox(t)
	cfg := liteConfig(t, b, callback.Unimplemented{}, nil, "HmIP-RF")
	cfg.InterfaceID = func(_, _, iface string) string {
		if iface == "Clash" {
			return "id-HmIP-RF"
		}
		return "id-" + iface
	}
	c := startConn(t, cfg)
	for _, tc := range []struct {
		itf  Interface
		want error
	}{
		{Interface{Name: "hmip-rf"}, ErrInterfaceExists},
		{Interface{}, ErrInvalidConfig},
		{Interface{Name: "Logic", URL: "http://box/"}, ErrInvalidConfig},
		{Interface{Name: "Clash"}, ErrInvalidConfig},
	} {
		if err := c.AddInterface(tc.itf); !errors.Is(err, tc.want) {
			t.Fatalf("AddInterface(%+v) = %v, want %v", tc.itf, err, tc.want)
		}
	}
	if err := c.RemoveInterface("Logic"); !errors.Is(err, ErrUnknownInterface) {
		t.Fatalf("RemoveInterface of an unknown name = %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if err := c.AddInterface(Interface{Name: "Logic"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("AddInterface after Close = %v", err)
	}
	if err := c.RemoveInterface("HmIP-RF"); !errors.Is(err, ErrClosed) {
		t.Fatalf("RemoveInterface after Close = %v", err)
	}
}

func TestLiteAddAndRemoveRaceTheStreamAndClose(t *testing.T) {
	b := newFakeBox(t)
	rec := &typedRecorder{}
	c := startConn(t, liteConfig(t, b, rec, &watch{}, "HmIP-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "Logic": "up"})
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 20 {
			b.send("event", `{"interface":"Logic","address":"SV:1","key":"VALUE","value":"x"}`)
			b.send("interface", `{"interface":"Logic","state":"restarted"}`)
			_ = c.States()
			_, _ = c.Interface("Logic")
		}
	}()
	for range 20 {
		if err := c.AddInterface(Interface{Name: "Logic"}); err != nil {
			t.Fatal(err)
		}
		if err := c.RemoveInterface("Logic"); err != nil {
			t.Fatal(err)
		}
	}
	<-done
	if err := c.AddInterface(Interface{Name: "Logic"}); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if s, _ := c.State("Logic"); s != StateStopped {
		t.Fatalf("Logic after Close = %s", s)
	}
	if n := liteGoroutines(); n != 0 {
		t.Fatalf("%d lite goroutines left after Close", n)
	}
}

func TestLiteReplayAfterAReconnectDoesNotReportTwice(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	c := startConn(t, liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF", "BidCos-RF"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "BidCos-RF": "up"})
	eventually(t, "connected", stateIs(c, "BidCos-RF", StateConnected))

	b.drop <- struct{}{}
	eventually(t, "second stream", func() bool { return b.conns.Load() >= 2 })
	// The hello carries the box as it is now; the replay follows it.
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "Logic": "down"})
	b.send("interface", `{"interface":"BidCos-RF","state":"removed"}`)
	b.send("interface", `{"interface":"Logic","state":"added"}`)
	b.send("interface", `{"interface":"Logic","state":"up"}`)
	b.send("interface", `{"interface":"HmIP-RF","state":"up"}`)
	eventually(t, "HmIP-RF connected", stateIs(c, "HmIP-RF", StateConnected))
	time.Sleep(50 * time.Millisecond)
	if got := appeared(w); !slices.Equal(got, []string{"Logic"}) {
		t.Fatalf("appeared = %q, want Logic once", got)
	}
	if got := disappeared(w); !slices.Equal(got, []string{"BidCos-RF"}) {
		t.Fatalf("disappeared = %q, want BidCos-RF once", got)
	}
}

func TestLiteRemoveInterfaceWhileTheStreamIsAwayIsReportedByTheNextHello(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	c := startConn(t, liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF", "Logic"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "Logic": "up"})
	eventually(t, "Logic connected", stateIs(c, "Logic", StateConnected))

	b.drop <- struct{}{}
	eventually(t, "Logic lost", stateIs(c, "Logic", StateReconnecting))
	if err := c.RemoveInterface("Logic"); err != nil {
		t.Fatal(err)
	}
	if got := appeared(w); len(got) != 0 {
		t.Fatalf("appeared while the stream is away = %q", got)
	}
	eventually(t, "second stream", func() bool { return b.conns.Load() >= 2 })
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "Logic": "up"})
	eventually(t, "InterfaceAppeared", func() bool { return len(appeared(w)) == 1 })
	if got := appeared(w); got[0] != "Logic" {
		t.Fatalf("appeared = %q", got)
	}
}

func TestLiteCarriedInterfaceWaitsForUpAfterAdded(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	c := startConn(t, liteConfig(t, b, callback.Unimplemented{}, w, "HmIP-RF", "Logic"))
	b.frames <- b.hello(map[string]string{"HmIP-RF": "up", "Logic": "up"})
	eventually(t, "Logic connected", stateIs(c, "Logic", StateConnected))

	// The box drops Logic from its list and takes it in again: removed,
	// added (held down), up once registered.
	b.send("interface", `{"interface":"Logic","state":"removed"}`)
	eventually(t, "Logic lost", stateIs(c, "Logic", StateReconnecting))
	b.send("interface", `{"interface":"Logic","state":"added"}`)
	time.Sleep(50 * time.Millisecond)
	if s, _ := c.State("Logic"); s != StateReconnecting {
		t.Fatalf("Logic after added = %s, want it waiting for up", s)
	}
	b.send("interface", `{"interface":"Logic","state":"up"}`)
	eventually(t, "Logic connected again", stateIs(c, "Logic", StateConnected))
	if got := eventsOf[RecoveryCompleted](w); len(got) != 1 {
		t.Fatalf("RecoveryCompleted = %+v", got)
	}
}
