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
)

// allMethods records which callback methods reached it.
type allMethods struct {
	callback.Unimplemented
	got []string
}

func (a *allMethods) Event(context.Context, string, string, string, value.Value) error {
	a.got = append(a.got, "event")
	return nil
}

func (a *allMethods) NewDevices(context.Context, string, []value.Value) error {
	a.got = append(a.got, "newDevices")
	return nil
}

func (a *allMethods) DeleteDevices(context.Context, string, []string) error {
	a.got = append(a.got, "deleteDevices")
	return nil
}

func (a *allMethods) UpdateDevice(context.Context, string, string, int) error {
	a.got = append(a.got, "updateDevice")
	return nil
}

func (a *allMethods) ReplaceDevice(context.Context, string, string, string) error {
	a.got = append(a.got, "replaceDevice")
	return nil
}

func (a *allMethods) ReaddedDevice(context.Context, string, []string) error {
	a.got = append(a.got, "readdedDevice")
	return nil
}

func (a *allMethods) FirmwareUpdateStatusChanged(context.Context, string, string, int) error {
	a.got = append(a.got, "firmwareUpdateStatusChanged")
	return nil
}

func (a *allMethods) ListDevices(context.Context, string) ([]value.Value, error) {
	a.got = append(a.got, "listDevices")
	return nil, nil
}

func (a *allMethods) Error(context.Context, string, int, string) {
	a.got = append(a.got, "error")
}

func TestDispatchForwardsEveryCallbackAndStampsLiveness(t *testing.T) {
	h := &allMethods{}
	ic := &iface{name: "HmIP-RF", id: "c-HmIP-RF"}
	c := &Connection{cfg: Config{Handler: h}}
	c.set.Store(&ifaceSet{byName: map[string]*iface{"hmip-rf": ic}, byID: map[string]*iface{ic.id: ic}, list: []*iface{ic}})
	ic.c = c
	d := dispatch{c: c}
	ctx := context.Background()

	steps := []func(id string){
		func(id string) { _ = d.Event(ctx, id, "A:1", "STATE", value.Bool(true)) },
		func(id string) { _ = d.NewDevices(ctx, id, nil) },
		func(id string) { _ = d.DeleteDevices(ctx, id, nil) },
		func(id string) { _ = d.UpdateDevice(ctx, id, "A", 0) },
		func(id string) { _ = d.ReplaceDevice(ctx, id, "A", "B") },
		func(id string) { _ = d.ReaddedDevice(ctx, id, nil) },
		func(id string) { _ = d.FirmwareUpdateStatusChanged(ctx, id, "A", 1) },
		func(id string) { _, _ = d.ListDevices(ctx, id) },
		func(id string) { d.Error(ctx, id, -1, "x") },
	}
	for i, step := range steps {
		ic.lastCallback = time.Time{}
		step(ic.id)
		if ic.lastCallback.IsZero() {
			t.Errorf("callback %d did not stamp liveness", i)
		}
	}
	want := []string{
		"event", "newDevices", "deleteDevices", "updateDevice", "replaceDevice",
		"readdedDevice", "firmwareUpdateStatusChanged", "listDevices", "error",
	}
	if !slices.Equal(h.got, want) {
		t.Fatalf("forwarded = %v, want %v", h.got, want)
	}

	// A callback under an id this connection did not announce is still
	// handed on and stamps nothing.
	ic.lastCallback = time.Time{}
	_ = d.Event(ctx, "legacy-id", "A:1", "STATE", value.Bool(true))
	if !ic.lastCallback.IsZero() || len(h.got) != len(want)+1 {
		t.Fatalf("foreign id: stamped=%v forwarded=%d", !ic.lastCallback.IsZero(), len(h.got))
	}

	// A PONG is never handed on, on HmIP-RF's address as well, and only
	// its own id clears the missed count.
	ic.missed, ic.awaitingPong = 2, true
	_ = d.Event(ctx, ic.id, "CENTRAL:0", "PONG", value.String("other"))
	if ic.missed != 2 {
		t.Fatal("a foreign PONG cleared the missed count")
	}
	_ = d.Event(ctx, ic.id, "CENTRAL:0", "PONG", value.String(ic.id))
	if ic.missed != 0 || ic.awaitingPong {
		t.Fatal("own PONG did not clear the missed count")
	}
	_ = d.Event(ctx, ic.id, "CENTRAL", "PONG", value.Int(1))
	if len(h.got) != len(want)+1 {
		t.Fatalf("a PONG reached the handler: %v", h.got)
	}
	// PONG as a parameter of a device channel is a device value.
	_ = d.Event(ctx, ic.id, "A:1", "PONG", value.Bool(true))
	if len(h.got) != len(want)+2 {
		t.Fatal("a device parameter named PONG was swallowed")
	}
}
