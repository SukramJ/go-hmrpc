// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package reliability

import (
	"context"
	"errors"
	"slices"
	"sync"

	"sukramj.dev/go-hmrpc/value"
)

// target names one thing a write sets. Two writes with a common target
// overwrite each other, so their order decides what is left; two writes
// without one do not affect each other. The fields are compared as they
// were passed to the call.
type target struct{ kind, a, b, c string }

// kindParameter is the target kind of one parameter of one paramset: the
// address, the paramset key and the parameter name.
const kindParameter = "parameter"

// valuesParamset is the paramset setValue writes to (OpenCCU-Base
// src/rfd/RFChannel.cpp:155-161).
const valuesParamset = "VALUES"

// targetMethods are the writes besides setValue, putParamset and
// system.multicall whose target is known: an absolute setting, or a pair
// of methods that undo each other. ids is how many leading parameters, all
// of them strings, name the target; the names are the catalogue's
// ([hmrpc.MethodInfo.Params]). A method that is not listed has no known
// target: it triggers an action, or nothing states what it sets.
// setInstallModeWithWhitelist opens the same pairing setInstallMode closes.
var targetMethods = map[string]struct {
	kind string
	ids  int
}{
	"setInstallMode":              {"install mode", 0},
	"setInstallModeWithWhitelist": {"install mode", 0},
	"setInterfaceClock":           {"interface clock", 0},
	"setRFLGWInfoLED":             {"info led", 0},
	"setBidcosInterface":          {"interface", 1},
	"setTeam":                     {"team", 1},
	"addLink":                     {"link", 2},
	"removeLink":                  {"link", 2},
	"setLinkInfo":                 {"link info", 2},
	"setMetadata":                 {"metadata", 2},
	"setVolatileMetadata":         {"volatile metadata", 1},
	"deleteVolatileMetadata":      {"volatile metadata", 1},
	"reportValueUsage":            {"value usage", 2},
}

// writeTargets returns what a write sets, or nil when that is not known.
func writeTargets(method string, params []value.Value) []target {
	switch method {
	case "setValue":
		if id, ok := leadingStrings(params, 2); ok {
			return []target{{kindParameter, id[0], valuesParamset, id[1]}}
		}
	case "putParamset":
		id, ok := leadingStrings(params, 2)
		if !ok || len(params) < 3 {
			return nil
		}
		// Only the members sent are written (OpenCCU-Base
		// src/rfd/XmlRpcMethods.cpp:199-200).
		set, _ := params[2].(value.Struct)
		out := make([]target, 0, len(set.Members))
		for _, m := range set.Members {
			out = append(out, target{kindParameter, id[0], id[1], m.Name})
		}
		return out
	case "system.multicall":
		return multicallTargets(params)
	default:
		if t, ok := targetMethods[method]; ok {
			if id, ok := leadingStrings(params, t.ids); ok {
				return []target{{t.kind, id[0], id[1], ""}}
			}
		}
	}
	return nil
}

// multicallTargets returns the targets of every call of a batch. A batch
// inside a batch is refused by the remote (docs/methods.md) and has none.
func multicallTargets(params []value.Value) []target {
	if len(params) == 0 {
		return nil
	}
	calls, _ := params[0].(value.Array)
	var out []target
	for _, c := range calls {
		entry, _ := c.(value.Struct)
		name, _ := entry.Get("methodName")
		args, _ := entry.Get("params")
		method, _ := name.(value.String)
		sub, _ := args.(value.Array)
		if method != "system.multicall" {
			out = append(out, writeTargets(string(method), sub)...)
		}
	}
	return out
}

// leadingStrings returns the first n (at most two) parameters; ok is false
// when one is missing or no string.
func leadingStrings(params []value.Value, n int) (id [2]string, ok bool) {
	if len(params) < n {
		return id, false
	}
	for i := range n {
		s, isString := params[i].(value.String)
		if !isString {
			return id, false
		}
		id[i] = string(s)
	}
	return id, true
}

// ticket is one call's place in the order of calls.
type ticket struct {
	seq      uint64
	address  string
	targets  []target
	throttle *Throttle
	// cancel ends the call's waits: in the throttle's queue, for its
	// pacing, and between two attempts. An attempt on the wire goes on.
	// Its cause is why, when the order ended them.
	cancel context.CancelCauseFunc

	// Guarded by the lock of the order.

	// ended is why the call is not sent any more, nil while it may be.
	ended  error
	onWire bool
}

// endedError is why the order ended a call, as the caller gets it. Being
// this type it is neither repeated nor counted against the breaker,
// whatever it wraps.
type endedError struct{ err error }

func (e *endedError) Error() string { return e.err.Error() }
func (e *endedError) Unwrap() error { return e.err }

// isEnded reports whether err says that the order ended the call.
func isEnded(err error) bool {
	_, ok := errors.AsType[*endedError](err)
	return ok
}

// errSuperseded is [ErrSuperseded] as the reason a call ended.
var errSuperseded = &endedError{ErrSuperseded}

// callOrder keeps the calls in progress in the order they were made, so a
// call that waited, for a permit or for its next attempt, is not sent once
// a newer one has taken its place.
type callOrder struct {
	mu   sync.Mutex
	seq  uint64
	live map[*ticket]struct{}
	// closed is set by close: every later call is ended when it enters.
	closed error
}

// enter gives a call its place and returns the context of its waits.
func (o *callOrder) enter(ctx context.Context, t *Throttle, address string, targets []target) (*ticket, context.Context) {
	waits, cancel := context.WithCancelCause(ctx)
	tk := &ticket{address: address, targets: targets, throttle: t, cancel: cancel}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.live == nil {
		o.live = map[*ticket]struct{}{}
	}
	o.seq++
	tk.seq = o.seq
	o.live[tk] = struct{}{}
	if o.closed != nil {
		tk.ended = o.closed
		cancel(o.closed)
	}
	return tk, waits
}

// leave removes a finished call.
func (o *callOrder) leave(tk *ticket) {
	o.mu.Lock()
	delete(o.live, tk)
	o.mu.Unlock()
	tk.cancel(nil)
}

// send puts tk on the wire and supersedes every older call with a common
// target. It returns why when tk itself was ended; it must then not be
// sent. The check and the mark are one step, so of two writes to one
// target the older one is never sent second.
func (o *callOrder) send(tk *ticket) error {
	o.mu.Lock()
	if tk.ended != nil {
		defer o.mu.Unlock()
		return tk.ended
	}
	tk.onWire = true
	old, _ := o.markLocked(errSuperseded, func(t *ticket) bool {
		return t.seq < tk.seq && slices.ContainsFunc(t.targets, func(x target) bool { return slices.Contains(tk.targets, x) })
	})
	o.mu.Unlock()
	release(old)
	return nil
}

// sent takes tk off the wire.
func (o *callOrder) sent(tk *ticket) {
	o.mu.Lock()
	tk.onWire = false
	o.mu.Unlock()
}

// supersede supersedes the calls older than tk with its address, among
// those of the same throttle.
func (o *callOrder) supersede(tk *ticket) {
	o.mu.Lock()
	old, _ := o.markLocked(errSuperseded, func(t *ticket) bool {
		return t.seq < tk.seq && t.address == tk.address && t.throttle == tk.throttle
	})
	o.mu.Unlock()
	release(old)
}

// purge supersedes every call for one of addrs and returns how many of
// them were waiting.
func (o *callOrder) purge(addrs []string) int {
	o.mu.Lock()
	old, waiting := o.markLocked(errSuperseded, func(t *ticket) bool {
		return t.address != "" && slices.Contains(addrs, t.address)
	})
	o.mu.Unlock()
	release(old)
	return waiting
}

// abort ends every call in progress with err and returns how many of them
// were waiting.
func (o *callOrder) abort(err error) int {
	o.mu.Lock()
	all, waiting := o.markLocked(&endedError{err}, func(*ticket) bool { return true })
	o.mu.Unlock()
	release(all)
	return waiting
}

// close ends every call in progress, and every later one, with err.
func (o *callOrder) close(err error) {
	o.mu.Lock()
	if o.closed == nil {
		o.closed = &endedError{err}
	}
	all, _ := o.markLocked(o.closed, func(*ticket) bool { return true })
	o.mu.Unlock()
	for _, t := range all {
		t.cancel(t.ended)
	}
}

// whyEnded returns why tk was ended, or nil.
func (o *callOrder) whyEnded(tk *ticket) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	return tk.ended
}

// markLocked ends the calls match selects with err and returns them, with
// the number of those not on the wire.
func (o *callOrder) markLocked(err error, match func(*ticket) bool) (marked []*ticket, waiting int) {
	for t := range o.live {
		if t.ended != nil || !match(t) {
			continue
		}
		t.ended = err
		marked = append(marked, t)
		if !t.onWire {
			waiting++
		}
	}
	return marked, waiting
}

// release ends the waits of ended calls. The queue goes first, so its
// counter sees them.
func release(old []*ticket) {
	for _, t := range old {
		t.throttle.purge(func(w *waiter) bool { return w.tk == t })
		t.cancel(t.ended)
	}
}
