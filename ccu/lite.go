// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/occulited"
	"sukramj.dev/go-hmrpc/proc"
	"sukramj.dev/go-hmrpc/reliability"
	"sukramj.dev/go-hmrpc/value"
)

// Lite configures a connection to an openccu-lite box ([SystemLite]).
type Lite struct {
	// Client is the box's client, with its base URL, token and TLS pin.
	// Required.
	Client *occulited.Client
	// Events tunes the event stream: heartbeat timeout, reconnect backoff,
	// buffer and the resume position to start from. Its filters are the
	// connection's own and are overwritten.
	Events occulited.EventsOptions
	// TypeValue rebuilds the wire type of a value the stream delivers as
	// JSON. Nil takes the parameter's TYPE from its VALUES paramset
	// description, read through the box's proxy once per channel and
	// cached; see [Lite] in docs/ccu.md.
	TypeValue func(ctx context.Context, iface, address, parameter string, raw json.RawMessage) (value.Value, error)
}

// FirmwareStateHandler is implemented by a [Config.Handler] that wants the
// firmware messages of an openccu-lite box. The box reports the firmware
// update state of a device as the string its interface process keeps in
// the device description's FIRMWARE_UPDATE_STATE. It is handed on as it
// is, not as the number of a [callback.Handler]'s
// FirmwareUpdateStatusChanged: nothing maps one onto the other. A handler
// without this method does not receive firmware messages.
type FirmwareStateHandler interface {
	FirmwareUpdateStateChanged(ctx context.Context, interfaceID, address, state string) error
}

// liteStreamTypes are the stream messages a lite connection consumes. The
// values occulited read itself (the state message, source "sweep") are left
// out: no interface process reported them, so they are not callbacks.
// hello and resync arrive whatever the filter says.
var liteStreamTypes = []string{
	string(occulited.KindEvent), string(occulited.KindInterface),
	string(occulited.KindNewDevices), string(occulited.KindDeleteDevices),
	string(occulited.KindUpdateDevice), string(occulited.KindReplaceDevice),
	string(occulited.KindReaddedDevice), string(occulited.KindFirmware),
}

// liteState is what the stream says about one interface; the interface's
// lite goroutine turns it into states and events.
type liteState struct {
	up   bool
	sync bool
	// pending marks a down verdict the box will follow with up on its
	// own: an interface it has just added (see [boxVerdict]). It is not
	// the outcome of a first registration.
	pending bool
	// why is the loss a down verdict stands for; for an up verdict it
	// carries only the reason that woke the lite goroutine.
	why loss
}

// runLite reads the box's event stream until ctx ends and dispatches it.
// It is the only goroutine that calls the handler and touches the value
// type caches.
func (c *Connection) runLite(ctx context.Context) {
	opts := c.cfg.Lite.Events
	// No interface filter: the box applies it to interface messages too
	// (occulited internal/literpc/stream.go:63-68 at 818ea22), so a
	// filtered stream would never say that an interface the connection
	// does not carry was added, and an interface added to the connection
	// would need a new stream. Messages of an interface the connection
	// does not carry are dropped here.
	opts.Interfaces = nil
	opts.Types = liteStreamTypes
	opts.Addresses, opts.Keys, opts.Devices = nil, nil, false
	stream := c.cfg.Lite.Client.Events(ctx, opts)
	helloSeen := false
	var failures map[string]bool // the kinds reported since the last hello
	for m := range stream.Messages() {
		if ctx.Err() != nil {
			continue // drain until the reader closes the channel
		}
		switch m.Kind {
		case occulited.KindHello:
			c.liteHello(ctx, m.Hello, helloSeen)
			helloSeen, failures = true, nil
		case occulited.KindClosed:
			why := loss{cause: CauseStreamClosed, reason: "event stream closed", err: m.Err}
			if m.Err != nil {
				why.reason += ": " + m.Err.Error()
			}
			c.liteMu.Lock()
			c.liteBox.known = false
			for _, ic := range c.ifaces() {
				ic.liteSet(liteState{why: why})
			}
			c.liteMu.Unlock()
			if kind := streamFailure(m.Err); m.Err != nil && !failures[kind] {
				if failures == nil {
					failures = map[string]bool{}
				}
				failures[kind] = true
				c.log.Warn("the box's event stream failed, retrying", slog.Any("err", m.Err), slog.Duration("retry_in", m.RetryIn))
				c.emit(StreamFailed{Base: c.base(), Err: m.Err, RetryIn: m.RetryIn})
			}
		case occulited.KindInterface:
			c.liteInterface(m.Interface)
		case occulited.KindResync:
			if m.Resync != nil {
				c.liteResync(m.Resync.Reason)
			}
		case occulited.KindEvent:
			c.liteEvent(ctx, m.Event)
		case occulited.KindNewDevices, occulited.KindDeleteDevices, occulited.KindUpdateDevice,
			occulited.KindReplaceDevice, occulited.KindReaddedDevice:
			c.liteDevices(ctx, m.Kind, m.Devices)
		case occulited.KindFirmware:
			c.liteFirmware(ctx, m.Firmware)
		case occulited.KindOpen, occulited.KindComment:
		default:
			c.log.Debug("lite stream message ignored", slog.String("type", m.Type))
		}
	}
}

// streamFailure names the kind of a stream error, so that a repeated one is
// reported once.
func streamFailure(err error) string {
	var cert *tls.CertificateVerificationError
	switch {
	case errors.As(err, &cert), errors.Is(err, occulited.ErrFingerprintMismatch):
		return "certificate"
	case errors.Is(err, hmrpc.ErrAuthFailure):
		return "authentication"
	case errors.Is(err, hmrpc.ErrPermissionDenied):
		return "permission"
	case errors.Is(err, hmrpc.ErrNoConnection), errors.Is(err, hmrpc.ErrInternalBackendException):
		return "unavailable"
	default:
		return "other"
	}
}

// liteHello applies a hello: the first one runs BeforeRegister before any
// interface counts as connected; every later one follows a reconnect of
// the stream, and what the stream missed meanwhile is read back through
// AfterReconnect.
func (c *Connection) liteHello(ctx context.Context, h *occulited.Hello, reconnect bool) {
	if h == nil {
		return
	}
	if !reconnect {
		if hook := c.cfg.Hooks.BeforeRegister; hook != nil {
			if err := c.guard("BeforeRegister", func() error { return hook(ctx) }); err != nil && ctx.Err() == nil {
				c.log.Warn("before-register hook failed", slog.Any("err", err))
				c.emit(HookFailed{Base: c.base(), Hook: "BeforeRegister", Err: err})
			}
		}
	}
	c.liteMu.Lock()
	prev := c.liteBox.ifaces
	set := c.set.Load()
	c.liteBox = liteBox{known: true, ifaces: map[string]boxIface{}}
	for _, hi := range h.Interfaces {
		key := strings.ToLower(hi.Name)
		c.liteBox.keep(key, boxIface{name: hi.Name, state: hi.State}, set.byName[key] != nil)
	}
	box, full := c.liteBox.ifaces, c.liteBox.full
	for _, ic := range set.list {
		b, listed := box[strings.ToLower(ic.name)]
		v := boxVerdict(b.state, listed)
		if reconnect {
			ic.clearTypes()
			v.sync = v.up
			if v.up {
				v.why.reason = "event stream reconnected"
			}
		}
		ic.liteSet(v)
	}
	// What changed while the stream was away: an interface the box lists
	// now and did not list in the previous hello, and one it no longer
	// lists. The first hello is the list the consumer built the
	// connection from.
	var events []Event
	if prev != nil {
		for _, k := range slices.Sorted(maps.Keys(box)) {
			if _, was := prev[k]; !was && set.byName[k] == nil {
				events = append(events, InterfaceAppeared{Base: c.base(), Interface: box[k].name})
			}
		}
		for _, k := range slices.Sorted(maps.Keys(prev)) {
			if _, is := box[k]; !is && set.byName[k] != nil {
				events = append(events, InterfaceDisappeared{Base: c.base(), Interface: set.byName[k].name})
			}
		}
	}
	c.liteMu.Unlock()
	if full {
		c.warnLiteFull()
	}
	for _, e := range events {
		c.emit(e)
	}
}

// liteInterface follows an interface process's state change on the box,
// and reports an interface the box added that the connection does not
// carry, or removed while the connection carries it. "added" introduces a
// name; "up", "down" and "restarted" are kept only for one the box has
// introduced or the connection carries.
func (c *Connection) liteInterface(ch *occulited.InterfaceChange) {
	if ch == nil {
		return
	}
	key := strings.ToLower(ch.Interface)
	c.liteMu.Lock()
	// A stream that reconnects gets the hello with the box's current list
	// first and then the messages it missed (occulited
	// internal/literpc/stream.go:388-415 at 818ea22): an "added" for a
	// name the hello listed, or a "removed" for one it left out, was
	// reported by the hello already.
	_, had := c.liteBox.ifaces[key]
	ic, ok := c.find(ch.Interface)
	kept, wasFull := false, c.liteBox.full
	switch ch.State {
	case "removed":
		delete(c.liteBox.ifaces, key)
	case "added", "up", "down", "restarted":
		if had || ok || ch.State == "added" {
			kept = c.liteBox.keep(key, boxIface{name: ch.Interface, state: ch.State}, ok)
		}
	}
	full := c.liteBox.full && !wasFull
	var e Event
	switch {
	case !ok && !had && kept && ch.State == "added":
		e = InterfaceAppeared{Base: c.base(), Interface: ch.Interface}
	case ok && had && ch.State == "removed":
		e = InterfaceDisappeared{Base: c.base(), Interface: ic.name}
	}
	if ok {
		c.liteFollow(ic, ch)
	}
	c.liteMu.Unlock()
	if full {
		c.warnLiteFull()
	}
	if e != nil {
		c.emit(e)
	}
}

// warnLiteFull says, once per hello, that the box reports more interfaces
// than the connection keeps.
func (c *Connection) warnLiteFull() {
	c.log.Warn("the box reports more interfaces than are kept; further ones are ignored", slog.Int("limit", maxLiteInterfaces))
}

// liteFollow applies an interface message to an interface the connection
// carries.
func (c *Connection) liteFollow(ic *iface, ch *occulited.InterfaceChange) {
	switch ch.State {
	case "down", "removed":
		ic.liteSet(liteState{why: loss{cause: CauseInterfaceDown, reason: "interface " + ch.State + " on the box"}})
	case "up":
		ic.liteSet(liteState{up: true, why: loss{reason: "interface up on the box"}})
	case "added":
		// The box takes the interface into its list down and publishes "up"
		// once it has registered with the process (occulited
		// internal/rpcsub/rpcsub.go:458,477,711-717 at 818ea22); "added"
		// follows a "removed" or comes first, so the interface is not up
		// yet and is already judged so.
	case "restarted":
		// The process lost its volatile state; what it reported before is
		// read back.
		ic.clearTypes()
		ic.liteSet(liteState{up: true, sync: true, why: loss{reason: "interface restarted on the box"}})
	default:
		c.log.Debug("lite interface state ignored", slog.String("interface", ic.name), slog.String("state", ch.State))
	}
}

// liteResync reads back what the stream missed on every interface that is
// up (occulited.Resync: boot, gap or overflow).
func (c *Connection) liteResync(reason string) {
	for _, ic := range c.ifaces() {
		ic.clearTypes()
		ic.mu.Lock()
		up := ic.lite.up
		ic.mu.Unlock()
		if up {
			ic.liteSet(liteState{up: true, sync: true, why: loss{reason: "event stream resync: " + reason}})
		}
	}
}

// liteEvent hands a value event on with its wire type rebuilt. PONG events
// are dropped: the box passes on every client's keep-alive answer (its
// own clients ping too), and a lite connection does not ping.
func (c *Connection) liteEvent(ctx context.Context, e *occulited.Event) {
	if e == nil {
		return
	}
	ic, ok := c.find(e.Interface)
	if !ok || isPong(e.Address, e.Key) {
		return
	}
	v, err := c.liteValue(ctx, ic, e.Address, e.Key, e.Value)
	if err != nil {
		c.log.Warn("lite event dropped", slog.String("interface", ic.name), slog.String("address", e.Address),
			slog.String("parameter", e.Key), slog.Any("err", err))
		return
	}
	// The box's receive time and multicall, so the events of one multicall
	// share them however late they are read from the stream.
	ctx = hmrpc.WithReceipt(ctx, e.TS, e.Batch)
	if err := c.guard("Handler", func() error { return c.cfg.Handler.Event(ctx, ic.id, e.Address, e.Key, v) }); err != nil {
		c.log.Debug("handler refused event", slog.String("interface", ic.name), slog.Any("err", err))
	}
}

// liteDevices hands the device lifecycle messages on. The stream names
// addresses only; a new device's descriptions are read through the proxy,
// device first and then its channels, the shape newDevices has on a CCU.
func (c *Connection) liteDevices(ctx context.Context, kind occulited.Kind, d *occulited.DeviceChange) {
	if d == nil || d.IsSnapshot() {
		return
	}
	ic, ok := c.find(d.Interface)
	if !ok {
		return
	}
	for _, a := range d.Addresses {
		ic.forgetTypes(a)
	}
	h := c.cfg.Handler
	var err error
	switch kind {
	case occulited.KindNewDevices:
		descs, readErr := c.liteDescribe(ctx, ic, d.Addresses)
		if readErr != nil {
			if ctx.Err() != nil {
				return
			}
			// The message does not come again. The exchange announces what
			// the handler does not know, and is repeated until it works.
			c.log.Warn("lite newDevices: descriptions not read, reading the inventory", slog.String("interface", ic.name),
				slog.Int("addresses", len(d.Addresses)), slog.Any("err", readErr))
			ic.readInventory("announced devices not read")
			return
		}
		if len(descs) > 0 {
			err = c.guard("Handler", func() error { return h.NewDevices(ctx, ic.id, descs) })
		}
	case occulited.KindDeleteDevices:
		err = c.guard("Handler", func() error { return h.DeleteDevices(ctx, ic.id, d.Addresses) })
	case occulited.KindUpdateDevice:
		if d.Hint == nil {
			// A box that does not pass the hint on gives no hint to hand
			// on; inventing one would tell the handler what changed.
			c.log.Warn("lite updateDevice without a hint dropped", slog.String("interface", ic.name), slog.Any("addresses", d.Addresses))
			return
		}
		for _, a := range d.Addresses {
			if e := c.guard("Handler", func() error { return h.UpdateDevice(ctx, ic.id, a, *d.Hint) }); e != nil {
				err = e
			}
		}
	case occulited.KindReplaceDevice:
		oldA, newA := d.Old, d.New
		if oldA == "" && newA == "" && len(d.Addresses) == 2 {
			oldA, newA = d.Addresses[0], d.Addresses[1]
		}
		if oldA == "" || newA == "" {
			return
		}
		ic.forgetTypes(oldA)
		ic.forgetTypes(newA)
		err = c.guard("Handler", func() error { return h.ReplaceDevice(ctx, ic.id, oldA, newA) })
	case occulited.KindReaddedDevice:
		err = c.guard("Handler", func() error { return h.ReaddedDevice(ctx, ic.id, d.Addresses) })
	default:
		// runLite routes only the device lifecycle kinds here.
	}
	if err != nil {
		c.log.Debug("handler refused device message", slog.String("interface", ic.name), slog.String("kind", string(kind)), slog.Any("err", err))
	}
}

// maxSingleDescriptions is how many announced addresses are read one by
// one. More are picked out of one listDevices: a process that restarts
// announces everything it has, and the events of all interfaces wait until
// the descriptions are there.
const maxSingleDescriptions = 4

// liteDescribe reads the descriptions of the announced addresses and of
// the channels each lists in CHILDREN, each address once. An address the
// process does not know is left out; any other failure is returned, since a
// device handed on without some of its channels looks complete.
func (c *Connection) liteDescribe(ctx context.Context, ic *iface, addresses []string) ([]value.Value, error) {
	// The stream waits for these reads, so they go before the consumer's.
	ctx = reliability.WithCallOptions(ctx, reliability.CallOptions{Priority: reliability.PriorityHigh})
	read := func(addr string) (value.Value, error) {
		cctx, cancel := context.WithTimeout(ctx, c.pol.CallTimeout)
		defer cancel()
		v, err := ic.rel.Call(cctx, "getDeviceDescription", value.String(addr))
		if f, ok := errors.AsType[*hmrpc.Fault](err); ok && !f.Transient() {
			c.log.Warn("lite newDevices: description refused", slog.String("interface", ic.name),
				slog.String("address", addr), slog.Any("err", err))
			return nil, nil
		}
		return v, err
	}
	if len(addresses) > maxSingleDescriptions {
		all, err := ic.listDevices(ctx)
		if err != nil {
			return nil, err
		}
		byAddr := make(map[string]value.Value, len(all))
		for _, d := range all {
			if s, ok := d.(value.Struct); ok {
				a, _ := s.Get("ADDRESS")
				addr, _ := a.(value.String)
				byAddr[string(addr)] = d
			}
		}
		read = func(addr string) (value.Value, error) { return byAddr[addr], nil }
	}
	seen := map[string]bool{}
	var out []value.Value
	var failed error
	var walk func(addr string, children bool)
	walk = func(addr string, children bool) {
		if seen[addr] || failed != nil {
			return
		}
		seen[addr] = true
		v, err := read(addr)
		if err != nil {
			failed = fmt.Errorf("getDeviceDescription %s: %w", addr, err)
			return
		}
		if v == nil {
			return
		}
		out = append(out, v)
		if !children {
			return
		}
		s, ok := v.(value.Struct)
		if !ok {
			return
		}
		if kids, ok := s.Get("CHILDREN"); ok {
			if arr, ok := kids.(value.Array); ok {
				for _, k := range arr {
					if ks, ok := k.(value.String); ok && ks != "" {
						walk(string(ks), false)
					}
				}
			}
		}
	}
	for _, a := range addresses {
		walk(a, true)
	}
	return out, failed
}

// listDevices reads the descriptions of everything the process has.
func (ic *iface) listDevices(ctx context.Context) (value.Array, error) {
	cctx, cancel := context.WithTimeout(ctx, ic.c.pol.CallTimeout)
	defer cancel()
	all, err := ic.rel.Call(cctx, "listDevices")
	if err != nil {
		return nil, fmt.Errorf("listDevices: %w", err)
	}
	arr, ok := all.(value.Array)
	if !ok {
		return nil, fmt.Errorf("listDevices: answer is %s, not an array", all.Kind())
	}
	return arr, nil
}

// liteFirmware hands a firmware message to a [FirmwareStateHandler].
func (c *Connection) liteFirmware(ctx context.Context, f *occulited.FirmwareChange) {
	fh, ok := c.cfg.Handler.(FirmwareStateHandler)
	if f == nil || !ok {
		return
	}
	ic, ok := c.find(f.Interface)
	if !ok {
		return
	}
	if err := c.guard("Handler", func() error { return fh.FirmwareUpdateStateChanged(ctx, ic.id, f.Address, f.UpdateState) }); err != nil {
		c.log.Debug("handler refused firmware message", slog.String("interface", ic.name), slog.Any("err", err))
	}
}

// liteValue rebuilds the wire type of a stream value.
func (c *Connection) liteValue(ctx context.Context, ic *iface, address, parameter string, raw json.RawMessage) (value.Value, error) {
	if f := c.cfg.Lite.TypeValue; f != nil {
		var v value.Value
		err := c.guard("TypeValue", func() (err error) {
			v, err = f(ctx, ic.name, address, parameter, raw)
			return err
		})
		return v, err
	}
	return jsonValue(raw, ic.paramType(ctx, address, parameter))
}

// maxTypedAddresses bounds the addresses whose value types an interface
// caches. It is an operating choice: a captured box has 66 addresses on one
// interface (hmrpctest/golden/occulited/lite/BidCos-RF_listDevices.response),
// and a system beyond the bound loses nothing but repeated reads.
const maxTypedAddresses = 8192

// The limits of reading a value type while the event stream waits.
const (
	typeTimeout = 2 * time.Second
	typePause   = 30 * time.Second
)

// keepTypes caches the types of an address; a full cache starts anew.
func (ic *iface) keepTypes(address string, types map[string]string) {
	if _, ok := ic.types[address]; !ok && len(ic.types) >= maxTypedAddresses {
		clear(ic.types)
	}
	ic.types[address] = types
}

// paramType returns the TYPE of parameter in the VALUES paramset of
// address, or "" when it is not known. A description is read once per
// address; an address the process refuses with a fault is remembered as
// undescribed, a transport failure is tried again with the next event. A
// process that does not answer within typeTimeout is not asked again for
// typePause, since the events of every interface wait for the answer.
func (ic *iface) paramType(ctx context.Context, address, parameter string) string {
	if types, ok := ic.types[address]; ok {
		return types[parameter]
	}
	if time.Since(ic.typesHung) < typePause && !ic.typesHung.IsZero() {
		return ""
	}
	ctx = reliability.WithCallOptions(ctx, reliability.CallOptions{Priority: reliability.PriorityHigh})
	cctx, cancel := context.WithTimeout(ctx, min(typeTimeout, ic.c.pol.CallTimeout))
	defer cancel()
	desc, err := proc.New(ic.rel).GetParamsetDescription(cctx, address, "VALUES")
	if err != nil {
		var f *hmrpc.Fault
		if errors.As(err, &f) {
			ic.keepTypes(address, map[string]string{})
		}
		if cctx.Err() != nil && ctx.Err() == nil {
			ic.typesHung = time.Now()
			ic.c.log.Warn("lite value types not answered in time; values keep the type of their JSON meanwhile",
				slog.String("interface", ic.name), slog.Duration("pause", typePause))
		}
		ic.c.log.Debug("lite value type unknown", slog.String("interface", ic.name),
			slog.String("address", address), slog.Any("err", err))
		return ""
	}
	types := make(map[string]string, len(desc.Parameters))
	for i := range desc.Parameters {
		types[desc.Parameters[i].ID] = desc.Parameters[i].Type
	}
	ic.keepTypes(address, types)
	return types[parameter]
}

// forgetTypes drops the cached types of a device and its channels, or of
// one channel.
func (ic *iface) forgetTypes(address string) {
	for a := range ic.types {
		if a == address || strings.HasPrefix(a, address+":") {
			delete(ic.types, a)
		}
	}
}

// clearTypes drops every cached type of the interface.
func (ic *iface) clearTypes() {
	clear(ic.types)
	ic.typesHung = time.Time{}
}

// jsonValue converts a stream value to the wire kind its parameter TYPE
// has on the interface processes: BOOL and ACTION a boolean, INTEGER an
// int, ENUM the option's integer index, FLOAT a double, STRING a string
// (OpenCCU-Base src/libhsscomm/HSSLogicalTypeBoolean.cpp:52,
// HSSLogicalTypeAction.cpp:47-60, HSSLogicalTypeInteger.cpp:85-93,
// HSSLogicalTypeOption.cpp:74, HSSLogicalTypeFloat.cpp:88,
// HSSLogicalTypeString.cpp:52). A value whose JSON does not fit its TYPE,
// or whose TYPE is unknown, takes the kind its JSON has: a number without
// fraction or exponent an int when it fits one, other numbers a double.
func jsonValue(raw json.RawMessage, typ string) (value.Value, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var x any // wire-decoded JSON before type dispatch
	if err := dec.Decode(&x); err != nil {
		return nil, fmt.Errorf("ccu: stream value %s: %w", raw, err)
	}
	switch v := x.(type) {
	case bool:
		return value.Bool(v), nil
	case string:
		return value.String(v), nil
	case json.Number:
		switch typ {
		case "FLOAT":
			if f, err := v.Float64(); err == nil {
				return value.Double(f), nil
			}
		case "INTEGER", "ENUM":
			if f, err := v.Float64(); err == nil && f == math.Trunc(f) && f >= math.MinInt32 && f <= math.MaxInt32 {
				return value.Int(int32(f)), nil
			}
		case "BOOL", "ACTION":
			if f, err := v.Float64(); err == nil {
				return value.Bool(f != 0), nil
			}
		}
		if i, err := v.Int64(); err == nil && i >= math.MinInt32 && i <= math.MaxInt32 {
			return value.Int(int32(i)), nil
		}
		f, err := v.Float64()
		if err != nil {
			return nil, fmt.Errorf("ccu: stream value %s: %w", raw, err)
		}
		return value.Double(f), nil
	case nil:
		return nil, fmt.Errorf("ccu: stream value is null")
	default:
		return nil, fmt.Errorf("ccu: stream value %s is not a scalar", raw)
	}
}

// liteSet records what the stream says about the interface and wakes its
// lite goroutine. A verdict of down is remembered until the goroutine has
// acted on it, so a down followed by an up while the goroutine is busy is
// still a loss.
func (ic *iface) liteSet(s liteState) {
	ic.mu.Lock()
	s.sync = s.sync || (s.up && ic.lite.sync)
	if s.up && ic.liteBounced {
		// The loss not yet acted on keeps its cause: the up verdict ends
		// it, it does not explain it.
		s.why = ic.lite.why
	}
	ic.lite = s
	if !s.up {
		ic.liteBounced = true
	}
	stop := ic.stopReadBack
	ic.mu.Unlock()
	if !s.up {
		// The goroutine may be in a read-back. Its calls can only run into
		// their timeouts now, and until it ends the loss goes unreported.
		ic.refuseCalls(s.why.reason)
		if stop != nil {
			stop()
		}
	}
	ic.signal(s.why)
}

// readInventory asks for the inventory exchange of an interface that is up;
// one that is not has it when it comes back.
func (ic *iface) readInventory(reason string) {
	ic.mu.Lock()
	up := ic.lite.up
	if up {
		ic.lite.sync = true
	}
	ic.mu.Unlock()
	if up {
		ic.signal(loss{reason: reason})
	}
}

// liteBounce treats a connected interface as lost and brought back:
// [Connection.Reconnect] on an openccu-lite connection.
func (ic *iface) liteBounce(why loss) {
	ic.mu.Lock()
	ic.liteBounced = true
	ic.lite.why = why
	ic.mu.Unlock()
	ic.signal(why)
}

// runLite turns the stream's verdicts on the interface into states,
// events, the device inventory and the AfterReconnect hook, until ctx
// ends.
func (ic *iface) runLite(ctx context.Context) {
	defer ic.ended()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ic.kick:
		}
		if !ic.liteSettle(ctx) {
			return
		}
	}
}

// liteLost reports the loss of a connected interface.
func (ic *iface) liteLost(why loss) {
	ic.c.log.Warn("interface lost", slog.String("interface", ic.name), slog.String("reason", why.reason))
	ic.c.emit(ConnectionLost{Base: ic.c.base(), Interface: ic.name, Reason: why.reason, Cause: why.cause, Err: why.err})
	ic.mu.Lock()
	ic.lostAt = time.Now()
	ic.mu.Unlock()
	ic.setState(StateReconnecting, why)
	ic.c.emit(RecoveryStarted{Base: ic.c.base(), Interface: ic.name, Reason: why.reason, Cause: why.cause, Err: why.err})
}

// liteSettle brings the interface in line with the stream's latest
// verdict. It returns false when ctx ended.
//
// Becoming connected, and every read-back the stream asks for, runs the
// device inventory exchange an interface process runs after init, then
// AfterReconnect for an interface that had been connected before.
//
// An interface that has never been connected has its first registration
// once the box answers for it, as one on a CCU has once the readiness
// gate passed: [StateRegistering], then [StateConnected], or
// [StateReconnecting] with [RecoveryStarted] when the box reports it down
// or does not list it, or when its first inventory exchange fails. A
// closed stream is no answer from the box, and an interface the box has
// just added is not run yet, not refused: in both cases the interface
// keeps waiting.
func (ic *iface) liteSettle(ctx context.Context) bool {
	pol := ic.c.pol.Recovery
	attempt := 0
	for {
		ic.mu.Lock()
		s := ic.lite
		bounced := ic.liteBounced
		ic.liteBounced = false
		ic.lite.sync = false
		ever := ic.everConnected
		st := ic.state
		ic.mu.Unlock()

		if st == StateConnected && (!s.up || bounced) {
			ic.refuseCalls(s.why.reason)
			ic.liteLost(s.why)
			st = StateReconnecting
		}
		if !s.up {
			ic.refuseCalls(s.why.reason)
			if st == StateWaitingForCCU && s.why.cause == CauseInterfaceDown && !s.pending {
				ic.setState(StateRegistering, loss{})
				ic.liteFirstFailed(s.why)
			}
			return true
		}
		if st == StateConnected && !s.sync {
			return true
		}
		if st == StateWaitingForCCU {
			ic.setState(StateRegistering, loss{})
			st = StateRegistering
		}
		rctx, cancel := context.WithCancel(ctx)
		ic.mu.Lock()
		if !ic.lite.up {
			// Lost since the verdict was read.
			ic.mu.Unlock()
			cancel()
			continue
		}
		back := !ic.callable
		ic.callable = true
		ic.stopReadBack = cancel
		ic.mu.Unlock()
		if back {
			// What failed before says nothing about the process that is back.
			ic.rel.Breaker().Reset()
		}

		attempt++
		stage, err := ic.liteReadBack(rctx, st, ever, attempt)
		lost := rctx.Err() != nil
		cancel()
		if ctx.Err() != nil {
			return false
		}
		if lost {
			if st == StateRegistering {
				ic.mu.Lock()
				why := ic.lite.why
				ic.mu.Unlock()
				ic.liteFirstFailed(why)
			}
			continue
		}
		if err == nil {
			ic.liteConnected(st, attempt)
			return true
		}
		if st == StateRegistering {
			ic.liteFirstFailed(lossOf(CauseRegistrationFailed, "inventory exchange failed: ", err))
			st = StateReconnecting
		}
		var wait time.Duration
		if st != StateConnected && pol.MaxAttempts > 0 && attempt >= pol.MaxAttempts {
			ic.c.emit(RecoveryAttempted{Base: ic.c.base(), Interface: ic.name, Attempt: attempt, Stage: stage, Err: err})
			if attempt == pol.MaxAttempts {
				ic.setState(StateFailed, lossOf(CauseRecoveryExhausted, "", err))
				ic.c.emit(RecoveryFailed{Base: ic.c.base(), Interface: ic.name, Attempts: attempt, Err: err})
			}
			wait = pol.HeartbeatInterval
		} else {
			// A read-back while connected never fails the interface: its
			// events flow, only what was missed is still missing.
			wait = backoff(pol, attempt)
			ic.c.emit(RecoveryAttempted{Base: ic.c.base(), Interface: ic.name, Attempt: attempt, Stage: stage, Err: err, NextDelay: wait})
		}
		// The read-back is due again.
		ic.mu.Lock()
		ic.lite.sync = true
		ic.mu.Unlock()
		if !ic.sleep(ctx, wait) {
			return false
		}
	}
}

// liteReadBack runs the inventory exchange and, for an interface that had
// been connected, AfterReconnect.
func (ic *iface) liteReadBack(ctx context.Context, st State, ever bool, attempt int) (Stage, error) {
	enter := func(stage Stage) {
		if st != StateConnected {
			ic.c.emit(RecoveryStageChanged{Base: ic.c.base(), Interface: ic.name, Attempt: attempt, Stage: stage})
		}
	}
	enter(StageRegister)
	if err := ic.liteInventory(ctx); err != nil {
		return StageRegister, err
	}
	hook := ic.c.cfg.Hooks.AfterReconnect
	if !ever || hook == nil {
		return 0, nil
	}
	enter(StageAfterReconnect)
	if err := ic.c.guard("AfterReconnect", func() error { return hook(ctx, ic.name) }); err != nil {
		if ctx.Err() == nil {
			ic.c.emit(HookFailed{Base: ic.c.base(), Hook: "AfterReconnect", Interface: ic.name, Err: err})
		}
		return StageAfterReconnect, fmt.Errorf("after-reconnect hook: %w", err)
	}
	return 0, nil
}

// liteInventory runs the exchange rfd and hs485d run after init:
// it asks the handler which devices it knows (ListDevices, entries with
// ADDRESS and VERSION) and announces with NewDevices every description
// whose address the handler does not know or whose VERSION differs
// (OpenCCU-Base src/libhsscomm/HSSManager.cpp:282-307). On a box nothing
// else announces the devices an interface already has.
func (ic *iface) liteInventory(ctx context.Context) error {
	var known []value.Value
	err := ic.c.guard("Handler", func() (err error) {
		known, err = ic.c.cfg.Handler.ListDevices(ctx, ic.id)
		return err
	})
	if err != nil {
		return fmt.Errorf("handler listDevices: %w", err)
	}
	versions := make(map[string]int32, len(known))
	for _, k := range known {
		s, ok := k.(value.Struct)
		if !ok {
			continue
		}
		a, _ := s.Get("ADDRESS")
		v, _ := s.Get("VERSION")
		addr, _ := a.(value.String)
		ver, _ := v.(value.Int)
		versions[string(addr)] = int32(ver)
	}
	arr, err := ic.listDevices(ctx)
	if err != nil {
		return err
	}
	var announce []value.Value
	for _, d := range arr {
		s, ok := d.(value.Struct)
		if !ok {
			continue
		}
		a, _ := s.Get("ADDRESS")
		v, _ := s.Get("VERSION")
		addr, _ := a.(value.String)
		ver, _ := v.(value.Int)
		if have, ok := versions[string(addr)]; !ok || have != int32(ver) {
			announce = append(announce, d)
		}
	}
	if len(announce) == 0 {
		return nil
	}
	if err := ic.c.guard("Handler", func() error { return ic.c.cfg.Handler.NewDevices(ctx, ic.id, announce) }); err != nil {
		return fmt.Errorf("handler newDevices: %w", err)
	}
	return nil
}

// liteFirstFailed reports a first registration that did not connect: the
// interface enters recovery, which ends when the box reports it up and
// its inventory exchange succeeds.
func (ic *iface) liteFirstFailed(why loss) {
	ic.c.log.Info("interface not connected", slog.String("interface", ic.name), slog.String("reason", why.reason))
	ic.mu.Lock()
	ic.lostAt = time.Now()
	ic.mu.Unlock()
	ic.setState(StateReconnecting, why)
	ic.c.emit(RecoveryStarted{Base: ic.c.base(), Interface: ic.name, Reason: why.reason, Cause: why.cause, Err: why.err})
}

// liteConnected marks the interface connected and reports a completed
// recovery when it had been lost.
func (ic *iface) liteConnected(from State, attempts int) {
	ic.mu.Lock()
	ic.everConnected = true
	lostAt := ic.lostAt
	ic.mu.Unlock()
	ic.setState(StateConnected, loss{})
	if (from == StateReconnecting || from == StateFailed) && !lostAt.IsZero() {
		ic.c.emit(RecoveryCompleted{Base: ic.c.base(), Interface: ic.name, Attempts: attempts, Duration: time.Since(lostAt)})
	}
}
