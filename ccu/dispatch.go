// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"strings"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/value"
)

// pongParameter is the parameter of the keep-alive answer. An interface
// process answers ping with an event whose address is CENTRAL (CENTRAL:0
// on HmIP-RF), parameter PONG and value the pinging client's interface id,
// and sends it to every registered client (docs/callback.md, "Wire facts").
const pongParameter = "PONG"

// dispatch is the connection's callback handler: it stamps the liveness of
// the addressed interface, takes PONGs out, and hands everything else to
// [Config.Handler].
type dispatch struct{ c *Connection }

var (
	_ callback.Handler      = dispatch{}
	_ callback.MethodLister = dispatch{}
)

// stamp records a callback for the interface registered under id. A
// callback under an id this connection did not announce (a registration
// left by an earlier version of the consumer) stamps nothing and is still
// handed on.
func (d dispatch) stamp(id string) {
	if ic, ok := d.c.set.Load().byID[id]; ok {
		ic.stamp()
	}
}

// isPong reports whether an event is a keep-alive answer.
func isPong(address, parameter string) bool {
	return parameter == pongParameter && (address == "CENTRAL" || strings.HasPrefix(address, "CENTRAL:"))
}

// Event implements [callback.Handler].
func (d dispatch) Event(ctx context.Context, id, address, parameter string, v value.Value) error {
	d.stamp(id)
	if isPong(address, parameter) {
		// Every client's PONG reaches every client; only the one carrying
		// this connection's own id answers its ping. Any other is reported,
		// with the interface whose registration it was delivered to.
		if s, ok := v.(value.String); ok {
			set := d.c.set.Load()
			if ic, ok := set.byID[string(s)]; ok {
				ic.pong()
				return nil
			}
			var name string
			if ic, ok := set.byID[id]; ok {
				name = ic.name
			}
			d.c.emit(PongUnasked{Base: d.c.base(), Interface: name, ID: string(s), Kind: UnaskedForeignID})
		}
		return nil
	}
	return d.c.cfg.Handler.Event(ctx, id, address, parameter, v)
}

// NewDevices implements [callback.Handler].
func (d dispatch) NewDevices(ctx context.Context, id string, descriptions []value.Value) error {
	d.stamp(id)
	return d.c.cfg.Handler.NewDevices(ctx, id, descriptions)
}

// DeleteDevices implements [callback.Handler].
func (d dispatch) DeleteDevices(ctx context.Context, id string, addresses []string) error {
	d.stamp(id)
	return d.c.cfg.Handler.DeleteDevices(ctx, id, addresses)
}

// UpdateDevice implements [callback.Handler].
func (d dispatch) UpdateDevice(ctx context.Context, id, address string, hint int) error {
	d.stamp(id)
	return d.c.cfg.Handler.UpdateDevice(ctx, id, address, hint)
}

// ReplaceDevice implements [callback.Handler].
func (d dispatch) ReplaceDevice(ctx context.Context, id, oldAddress, newAddress string) error {
	d.stamp(id)
	return d.c.cfg.Handler.ReplaceDevice(ctx, id, oldAddress, newAddress)
}

// ReaddedDevice implements [callback.Handler].
func (d dispatch) ReaddedDevice(ctx context.Context, id string, addresses []string) error {
	d.stamp(id)
	return d.c.cfg.Handler.ReaddedDevice(ctx, id, addresses)
}

// FirmwareUpdateStatusChanged implements [callback.Handler].
func (d dispatch) FirmwareUpdateStatusChanged(ctx context.Context, id, address string, status int) error {
	d.stamp(id)
	return d.c.cfg.Handler.FirmwareUpdateStatusChanged(ctx, id, address, status)
}

// ListDevices implements [callback.Handler].
func (d dispatch) ListDevices(ctx context.Context, id string) ([]value.Value, error) {
	d.stamp(id)
	return d.c.cfg.Handler.ListDevices(ctx, id)
}

// MethodsListed implements [callback.MethodLister].
func (d dispatch) MethodsListed(_ context.Context, id string) {
	if ic, ok := d.c.set.Load().byID[id]; ok {
		ic.restarted()
	}
}

// Error implements [callback.Handler].
func (d dispatch) Error(ctx context.Context, id string, code int, message string) {
	d.stamp(id)
	d.c.cfg.Handler.Error(ctx, id, code, message)
}
