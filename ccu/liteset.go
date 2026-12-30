// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"fmt"
	"strings"
)

// maxLiteInterfaces bounds the names of box interfaces a connection keeps
// besides those it carries. It is an operating choice, no limit of the box:
// an interface is a process with an endpoint of its own, a captured box
// lists three (hmrpctest/golden/occulited/lite/interfaces.response), and
// add-ons bring one each.
const maxLiteInterfaces = 256

// liteBox is what the event stream last said about the box's interfaces.
type liteBox struct {
	// known is set by a hello and cleared when the stream closes: only
	// then does ifaces describe the box as it is now.
	known bool
	// ifaces is keyed by the lower-case name; nil before the first hello.
	// It is kept across a closed stream, so the next hello can tell what
	// changed meanwhile.
	ifaces map[string]boxIface
	// full is set when a name found no place ([maxLiteInterfaces]).
	full bool
}

// keep stores the box's word on an interface; carried says whether the
// connection carries it. A new name the connection does not carry finds no
// place beyond maxLiteInterfaces; keep then returns false.
func (b *liteBox) keep(key string, i boxIface, carried bool) bool {
	if _, known := b.ifaces[key]; !known && !carried && len(b.ifaces) >= maxLiteInterfaces {
		b.full = true
		return false
	}
	if b.ifaces == nil {
		b.ifaces = map[string]boxIface{}
	}
	b.ifaces[key] = i
	return true
}

// boxIface is one interface as the box reports it: its name as the box
// spells it, and the state of its latest hello or interface message.
type boxIface struct {
	name  string
	state string
}

// boxVerdict is the verdict on an interface whose latest state on the box
// is state; listed is false when the box does not report it. The box
// counts a silent process as running (occulited.HelloInterface).
// "restarted" is published when the box has registered with the process
// again, "added" when it took the interface into its list, before it
// registered: it holds a new interface down and publishes "up" once
// registered (occulited internal/rpcsub/rpcsub.go:458,477,711-717 at
// 818ea22).
func boxVerdict(state string, listed bool) liteState {
	if !listed {
		return liteState{why: loss{cause: CauseInterfaceDown, reason: "interface not reported by the box"}}
	}
	why := loss{reason: "interface " + state + " on the box"}
	switch state {
	case "up", "silent", "restarted":
		return liteState{up: true, why: why}
	case "added":
		why.cause = CauseInterfaceDown
		return liteState{pending: true, why: why}
	default:
		why.cause = CauseInterfaceDown
		return liteState{why: why}
	}
}

// goLite starts the lite goroutine of ic under ctx. The caller holds c.mu,
// which orders the goroutine's start against Close's wait.
func (c *Connection) goLite(ctx context.Context, ic *iface) {
	ictx, stop := context.WithCancel(ctx)
	ic.stop, ic.done = stop, make(chan struct{})
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer close(ic.done)
		defer stop()
		ic.runLite(ictx)
	}()
}

// AddInterface adds the interface itf to a running or not yet started
// openccu-lite connection, as if [Config.Interfaces] had listed it: its
// URL must be empty, and its name and interface id must not be on the
// connection yet ([ErrInterfaceExists], [ErrInvalidConfig]). Once the
// connection runs, the interface starts in [StateWaitingForCCU] and
// follows what the box reports about it, as one built with the
// connection does; one the box reports up becomes connected after the
// inventory exchange, one it has only just added waits for its "up". It returns at once; progress is reported to the
// [Watcher]. Calls through [Connection.Interface] and the handler's
// messages for it start with the next stream message.
//
// Another system type is refused with [ErrUnsupported]: on a CCU or
// Homegear the interface would need its own registration and callback
// route. Not to be called from [Watcher.Notify], the handler or a hook:
// a concurrent RemoveInterface waits for the goroutine that runs them.
func (c *Connection) AddInterface(itf Interface) error {
	if c.cfg.SystemType != SystemLite {
		return fmt.Errorf("%w: AddInterface on %s", ErrUnsupported, c.cfg.SystemType)
	}
	idOf := c.cfg.InterfaceID
	if idOf == nil {
		idOf = DefaultInterfaceID
	}
	id := idOf(c.cfg.InstanceID, c.cfg.Name, itf.Name)
	if err := liteInterfaceErr(itf, id); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}

	c.setMu.Lock()
	defer c.setMu.Unlock()
	set := c.set.Load()
	if _, ok := set.byName[strings.ToLower(itf.Name)]; ok {
		return fmt.Errorf("%w: %q", ErrInterfaceExists, itf.Name)
	}
	if other, ok := set.byID[id]; ok {
		return fmt.Errorf("%w: interface id %q of %q is that of %q", ErrInvalidConfig, id, itf.Name, other.name)
	}
	ic, err := c.newIface(itf.Name, id, c.cfg.Lite.Client.XMLRPCURL(itf.Name))
	if err != nil {
		return err
	}

	// c.mu is held until the set carries the interface: Start, under the
	// same lock, either sees it and starts it or has started already and
	// leaves it to this call. Close sets closed under c.mu before it waits
	// for the goroutines, so the one started here is waited for.
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		ic.rel.Close()
		return ErrClosed
	}
	if c.started {
		ic.setState(StateWaitingForCCU, loss{})
	}
	c.liteMu.Lock()
	defer c.liteMu.Unlock()
	c.set.Store(set.with(ic))
	if c.started {
		c.goLite(c.runCtx, ic)
		if c.liteBox.known {
			b, listed := c.liteBox.ifaces[strings.ToLower(itf.Name)]
			ic.liteSet(boxVerdict(b.state, listed))
		}
	}
	return nil
}

// RemoveInterface takes the interface name off an openccu-lite
// connection. Its goroutine ends, its reliability layer is closed and it
// reports [StateStopped]; calls through a client [Connection.Interface]
// returned before fail with [ErrNotConnected], and a new lookup fails
// with [ErrUnknownInterface]. A stream message the connection was
// handing on when the interface was removed can still reach the handler.
// When the box still reports the interface, [InterfaceAppeared] follows,
// or with the next hello while the event stream is away: it may have been
// removed and added again on the box in the meantime.
//
// Another system type is refused with [ErrUnsupported]. Not to be called
// from [Watcher.Notify], the handler or a hook: the interface's goroutine,
// which runs the hooks and the inventory exchange, is waited for.
func (c *Connection) RemoveInterface(name string) error {
	if c.cfg.SystemType != SystemLite {
		return fmt.Errorf("%w: RemoveInterface on %s", ErrUnsupported, c.cfg.SystemType)
	}
	c.setMu.Lock()
	defer c.setMu.Unlock()
	ic, ok := c.find(name)
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownInterface, name)
	}
	// As in AddInterface, c.mu orders the change against Start: an
	// interface removed before Start is never started.
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return ErrClosed
	}
	stop, done := ic.stop, ic.done
	c.liteMu.Lock()
	c.set.Store(c.set.Load().without(ic))
	key := strings.ToLower(ic.name)
	b, onBox := c.liteBox.ifaces[key]
	if !c.liteBox.known {
		// The stream is away: the next hello judges the name as new, and
		// reports it if the box still lists it.
		delete(c.liteBox.ifaces, key)
		onBox = false
	}
	c.liteMu.Unlock()
	c.mu.Unlock()

	if stop != nil {
		stop()
		<-done
	}
	ic.mu.Lock()
	ic.callable = false
	ic.mu.Unlock()
	ic.rel.Close()
	ic.setState(StateStopped, loss{})
	if onBox {
		c.emit(InterfaceAppeared{Base: c.base(), Interface: b.name})
	}
	return nil
}
