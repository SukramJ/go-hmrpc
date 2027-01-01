// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package callback is the method set a CCU interface process calls on a
// client that registered with init: value events, device announcements and
// the device-list request. [NewMux] turns a typed [Handler] into an
// [hmrpc.Mux], which the XML-RPC server (package xmlrpc) or the BIN-RPC
// server (package binrpc) serves:
//
//	mux := callback.NewMux(h)
//	http.Handle("/RPC2", xmlrpc.NewServer(mux))
//
// The first argument of every callback is the interface id the client
// passed to init, which lets one endpoint serve several registrations; the
// routing between them is the embedding application's.
package callback

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// Handler receives the callbacks. A returned error is answered as a fault,
// except from Error, whose result is never sent back.
//
// rfd and hs485d count only transport failures against a callback client, not
// faults (OpenCCU-Base src/libhsscomm/HSSXmlRpcEventDispatcher.cpp:73-93). What
// the HmIP-RF and VirtualDevices processes do with a fault is not witnessed, so
// a Handler should fail only on a call it cannot accept.
//
// The process waits for the answer, and sends nothing else to this client
// meanwhile: rfd and VirtualDevices for 10 s, HmIP-RF for 30 s (docs/ccu.md,
// "Wire facts"). A handler that takes longer gets the same events again while
// it still works on them, and later ones are lost. A handler that stores or
// forwards an event therefore hands it on and returns.
type Handler interface {
	// Event reports one changed value of a channel parameter.
	Event(ctx context.Context, interfaceID, address, parameter string, v value.Value) error
	// NewDevices announces device and channel descriptions, one struct each.
	NewDevices(ctx context.Context, interfaceID string, descriptions []value.Value) error
	// DeleteDevices reports removed devices by address.
	DeleteDevices(ctx context.Context, interfaceID string, addresses []string) error
	// UpdateDevice reports a changed device; hint tells what changed.
	UpdateDevice(ctx context.Context, interfaceID, address string, hint int) error
	// ReplaceDevice reports that newAddress took the place of oldAddress.
	ReplaceDevice(ctx context.Context, interfaceID, oldAddress, newAddress string) error
	// ReaddedDevice reports devices that were taught in again.
	ReaddedDevice(ctx context.Context, interfaceID string, addresses []string) error
	// FirmwareUpdateStatusChanged reports a new firmware-update state of a
	// device; status is the integer sent, whose meaning no source states.
	FirmwareUpdateStatusChanged(ctx context.Context, interfaceID, address string, status int) error
	// ListDevices answers the interface process's request for the devices
	// the client already knows. Each entry is a struct carrying ADDRESS and
	// the integer VERSION; rfd and hs485d announce with newDevices every
	// device whose address is missing or whose version differs (OpenCCU-Base
	// src/libhsscomm/HSSManager.cpp:282-308). HmIP-RF and VirtualDevices
	// announce their whole inventory whatever the answer holds (the probe
	// rounds of the golden corpus).
	ListDevices(ctx context.Context, interfaceID string) ([]value.Value, error)
	// Error reports an error of the interface process; code is 0 when the
	// argument sent holds no integer.
	Error(ctx context.Context, interfaceID string, code int, message string)
}

// MethodLister is implemented by a [Handler] that wants to know when an
// interface process asks for the client's methods. rfd and hs485d do so for
// every init, and for each client they saved when they start (OpenCCU-Base
// src/libhsscomm/HSSManager.cpp:248-257, :430-452).
type MethodLister interface {
	// MethodsListed reports a system.listMethods call; interfaceID is its
	// first argument, empty when there is none.
	MethodsListed(ctx context.Context, interfaceID string)
}

// NewMux returns a mux serving h. Besides the [Handler] methods it answers
// setReadyConfig, which only needs an acknowledgement, and the system
// methods of [hmrpc.NewMux].
func NewMux(h Handler) *hmrpc.Mux {
	m := hmrpc.NewMux()
	if l, ok := h.(MethodLister); ok {
		m.Handle("system.listMethods", func(ctx context.Context, p []value.Value) (value.Value, error) {
			var id string
			if len(p) > 0 {
				id = lenientString(p[0])
			}
			l.MethodsListed(ctx, id)
			names := m.Methods()
			out := make(value.Array, len(names))
			for i, n := range names {
				out[i] = value.String(n)
			}
			return out, nil
		})
	}
	m.Handle("event", func(ctx context.Context, p []value.Value) (value.Value, error) {
		if err := arity("event", p, 4); err != nil {
			return nil, err
		}
		iface, addr, param, err := strings3(p[0], p[1], p[2])
		if err != nil {
			return nil, fmt.Errorf("event: %w", err)
		}
		return value.Nil{}, h.Event(ctx, iface, addr, param, p[3])
	})
	m.Handle("newDevices", func(ctx context.Context, p []value.Value) (value.Value, error) {
		if err := arity("newDevices", p, 2); err != nil {
			return nil, err
		}
		iface, err := value.AsString(p[0])
		if err != nil {
			return nil, fmt.Errorf("newDevices: %w", err)
		}
		descs, err := value.AsArray(p[1])
		if err != nil {
			return nil, fmt.Errorf("newDevices: %w", err)
		}
		return value.Nil{}, h.NewDevices(ctx, iface, descs)
	})
	m.Handle("deleteDevices", func(ctx context.Context, p []value.Value) (value.Value, error) {
		return addressList(ctx, "deleteDevices", p, h.DeleteDevices)
	})
	m.Handle("readdedDevice", func(ctx context.Context, p []value.Value) (value.Value, error) {
		return addressList(ctx, "readdedDevice", p, h.ReaddedDevice)
	})
	m.Handle("updateDevice", func(ctx context.Context, p []value.Value) (value.Value, error) {
		if err := arity("updateDevice", p, 3); err != nil {
			return nil, err
		}
		iface, addr := lenientString(p[0]), lenientString(p[1])
		hint, err := value.AsInt(p[2])
		if err != nil {
			return nil, fmt.Errorf("updateDevice: %w", err)
		}
		return value.Nil{}, h.UpdateDevice(ctx, iface, addr, hint)
	})
	// replaceDevice must stay registered and listed: in the exchange after
	// init, rfd and hs485d ask the client for system.listMethods and send a
	// recorded replacement as replaceDevice only when this name is listed,
	// otherwise as deleteDevices plus newDevices (OpenCCU-Base
	// src/libhsscomm/HSSManager.cpp:256-266, :325). rfd and hs485d send a
	// replacement made while the client is registered as replaceDevice
	// without that check (src/rfd/RFManager.cpp:788-794, :1400;
	// src/hs485d/HS485Manager.cpp:107, :160-165).
	m.Handle("replaceDevice", func(ctx context.Context, p []value.Value) (value.Value, error) {
		if err := arity("replaceDevice", p, 3); err != nil {
			return nil, err
		}
		return value.Nil{}, h.ReplaceDevice(ctx, lenientString(p[0]), lenientString(p[1]), lenientString(p[2]))
	})
	// firmwareUpdateStatusChanged is served so that a process sending it
	// gets no unknown-method fault; no capture holds the call.
	m.Handle("firmwareUpdateStatusChanged", func(ctx context.Context, p []value.Value) (value.Value, error) {
		if err := arity("firmwareUpdateStatusChanged", p, 3); err != nil {
			return nil, err
		}
		status, err := value.AsInt(p[2])
		if err != nil {
			return nil, fmt.Errorf("firmwareUpdateStatusChanged: %w", err)
		}
		return value.Nil{}, h.FirmwareUpdateStatusChanged(ctx, lenientString(p[0]), lenientString(p[1]), status)
	})
	// VirtualDevices calls setReadyConfig(interface_id, address) once per
	// device after newDevices, at every registration, and the golden corpus
	// holds the answer true it accepted.
	m.Handle("setReadyConfig", func(_ context.Context, p []value.Value) (value.Value, error) {
		if err := arity("setReadyConfig", p, 2); err != nil {
			return nil, err
		}
		return value.Bool(true), nil
	})
	// error never returns a fault; no capture holds the call.
	m.Handle("error", func(ctx context.Context, p []value.Value) (value.Value, error) {
		if err := arity("error", p, 3); err != nil {
			return nil, err
		}
		h.Error(ctx, lenientString(p[0]), errorCode(p[1]), lenientString(p[2]))
		return value.Nil{}, nil
	})
	m.Handle("listDevices", func(ctx context.Context, p []value.Value) (value.Value, error) {
		if err := arity("listDevices", p, 1); err != nil {
			return nil, err
		}
		list, err := h.ListDevices(ctx, lenientString(p[0]))
		if err != nil {
			return nil, err
		}
		if list == nil {
			list = []value.Value{}
		}
		return value.Array(list), nil
	})
	return m
}

func arity(method string, p []value.Value, n int) error {
	if len(p) != n {
		return &hmrpc.Fault{Code: hmrpc.FaultGeneral, Message: fmt.Sprintf("%s: want %d parameters, got %d", method, n, len(p))}
	}
	return nil
}

func strings3(a, b, c value.Value) (x, y, z string, err error) {
	if x, err = value.AsString(a); err != nil {
		return "", "", "", err
	}
	if y, err = value.AsString(b); err != nil {
		return "", "", "", err
	}
	if z, err = value.AsString(c); err != nil {
		return "", "", "", err
	}
	return x, y, z, nil
}

// lenientString reads a string argument where a wrong kind is not worth a
// fault: the call is still delivered, with the argument empty.
func lenientString(v value.Value) string {
	s, _ := value.AsString(v)
	return s
}

func addressList(ctx context.Context, method string, p []value.Value, fn func(context.Context, string, []string) error) (value.Value, error) {
	if err := arity(method, p, 2); err != nil {
		return nil, err
	}
	addrs, err := value.AsStrings(p[1])
	if err != nil {
		return nil, fmt.Errorf("%s: %w", method, err)
	}
	return value.Nil{}, fn(ctx, lenientString(p[0]), addrs)
}

// errorCode reads the code argument of error, an integer or an integer as a
// string; no capture shows which of the two a process sends. Anything else
// is 0.
func errorCode(v value.Value) int {
	if i, err := value.AsInt(v); err == nil {
		return i
	}
	if s, err := value.AsString(v); err == nil {
		if i, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
			return i
		}
	}
	return 0
}

// Unimplemented is a [Handler] that accepts every callback and knows no
// devices. Embed it to implement only the callbacks of interest.
type Unimplemented struct{}

var _ Handler = Unimplemented{}

// Event implements [Handler].
func (Unimplemented) Event(context.Context, string, string, string, value.Value) error { return nil }

// NewDevices implements [Handler].
func (Unimplemented) NewDevices(context.Context, string, []value.Value) error { return nil }

// DeleteDevices implements [Handler].
func (Unimplemented) DeleteDevices(context.Context, string, []string) error { return nil }

// UpdateDevice implements [Handler].
func (Unimplemented) UpdateDevice(context.Context, string, string, int) error { return nil }

// ReplaceDevice implements [Handler].
func (Unimplemented) ReplaceDevice(context.Context, string, string, string) error { return nil }

// ReaddedDevice implements [Handler].
func (Unimplemented) ReaddedDevice(context.Context, string, []string) error { return nil }

// FirmwareUpdateStatusChanged implements [Handler].
func (Unimplemented) FirmwareUpdateStatusChanged(context.Context, string, string, int) error {
	return nil
}

// ListDevices implements [Handler]; it knows no devices.
func (Unimplemented) ListDevices(context.Context, string) ([]value.Value, error) { return nil, nil }

// Error implements [Handler].
func (Unimplemented) Error(context.Context, string, int, string) {}
