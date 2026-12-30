// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"

	"sukramj.dev/go-hmrpc/value"
)

// panicky panics in the first call of each handler method it overrides.
type panicky struct {
	recorder
	event, inventory, update, firmware atomic.Bool
}

func (p *panicky) Event(ctx context.Context, id, address, parameter string, v value.Value) error {
	if !p.event.Swap(true) {
		panic("event")
	}
	return p.recorder.Event(ctx, id, address, parameter, v)
}

func (p *panicky) ListDevices(context.Context, string) ([]value.Value, error) {
	if !p.inventory.Swap(true) {
		panic("list")
	}
	return nil, nil
}

func (p *panicky) UpdateDevice(ctx context.Context, id, address string, _ int) error {
	if !p.update.Swap(true) {
		panic("update")
	}
	return p.recorder.Event(ctx, id, address, "updateDevice", value.Nil{})
}

func (p *panicky) FirmwareUpdateStateChanged(ctx context.Context, id, address, _ string) error {
	if !p.firmware.Swap(true) {
		panic("firmware")
	}
	return p.recorder.Event(ctx, id, address, "firmware", value.Nil{})
}

// TestLiteHandlerPanicEndsOnlyThatCall: a panic in the handler ends the
// message it was called for, as it does under the XML-RPC listener on a CCU.
func TestLiteHandlerPanicEndsOnlyThatCall(t *testing.T) {
	b := newFakeBox(t)
	w := &watch{}
	h := &panicky{}
	c := startConn(t, liteConfig(t, b, h, w, "BidCos-RF"))
	b.frames <- b.hello(map[string]string{"BidCos-RF": "up"})
	eventually(t, "connected after a panicking ListDevices", stateIs(c, "BidCos-RF", StateConnected))
	for range 2 {
		b.send("event", `{"interface":"BidCos-RF","address":"A:1","key":"STATE","value":true}`)
		b.send("firmware", `{"interface":"BidCos-RF","address":"A","update_state":"UP_TO_DATE"}`)
	}
	b.send("updateDevice", `{"interface":"BidCos-RF","addresses":["B","C"],"hint":1}`)
	eventually(t, "the later calls", func() bool { return len(h.list()) == 3 })
	got := strings.Join(h.list(), "\n")
	for _, want := range []string{"A:1 STATE", "A firmware", "C updateDevice"} {
		if !strings.Contains(got, want) {
			t.Errorf("handler calls lack %q:\n%s", want, got)
		}
	}
}

// TestHookPanicIsAFailedHook: a panicking hook is reported like one that
// returned an error, and the attempt it belongs to is repeated.
func TestHookPanicIsAFailedHook(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	cfg := testConfig(t, f, newReceiver(t), &recorder{}, w)
	var after atomic.Int64
	cfg.Hooks = Hooks{
		BeforeRegister: func(context.Context) error { panic("before") },
		AfterReconnect: func(context.Context, string) error {
			if after.Add(1) == 1 {
				panic("after")
			}
			return nil
		},
	}
	c := startConn(t, cfg)
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	if err := c.Reconnect("HmIP-RF"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "recovered", func() bool { return len(eventsOf[RecoveryCompleted](w)) == 1 })
	failed := eventsOf[HookFailed](w)
	if len(failed) != 2 || !strings.Contains(failed[0].Err.Error(), "before") || !strings.Contains(failed[1].Err.Error(), "after") {
		t.Fatalf("failed hooks = %+v, want both", failed)
	}
}

// TestWatcherPanicLosesOneEvent: the events after it are still delivered.
func TestWatcherPanicLosesOneEvent(t *testing.T) {
	f := newFakeCCU(t, "HmIP-RF")
	w := &watch{}
	var n atomic.Int64
	c := startConn(t, testConfig(t, f, newReceiver(t), &recorder{}, WatcherFunc(func(e Event) {
		if n.Add(1) == 1 {
			panic("watcher")
		}
		w.Notify(e)
	})))
	eventually(t, "connected", stateIs(c, "HmIP-RF", StateConnected))
	eventually(t, "the state event", func() bool {
		s := w.states("HmIP-RF")
		return len(s) > 0 && s[len(s)-1] == StateConnected
	})
}
