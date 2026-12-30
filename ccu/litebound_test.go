// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/occulited"
)

// liteNames returns how many interfaces of the box the connection keeps.
func liteNames(c *Connection) int {
	c.liteMu.Lock()
	defer c.liteMu.Unlock()
	return len(c.liteBox.ifaces)
}

// TestLiteInterfaceNamesAreBounded feeds the connection far more names
// than a box has, one state at a time and all in one hello.
func TestLiteInterfaceNamesAreBounded(t *testing.T) {
	const many = 10000
	newConn := func(t *testing.T, w Watcher) *Connection {
		t.Helper()
		c, err := New(liteConfig(t, newFakeBox(t), callback.Unimplemented{}, w, "HmIP-RF"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		c.liteHello(context.Background(), &occulited.Hello{Interfaces: []occulited.HelloInterface{{Name: "BidCos-RF", State: "up"}}}, false)
		return c
	}
	for _, state := range []string{"up", "down", "restarted"} {
		t.Run(state, func(t *testing.T) {
			c := newConn(t, nil)
			for i := range many {
				c.liteInterface(&occulited.InterfaceChange{Interface: fmt.Sprintf("X%d", i), State: state})
			}
			if n := liteNames(c); n != 1 {
				t.Fatalf("%d names kept, want only the one the hello listed", n)
			}
			// A name the hello listed and one the connection carries are
			// followed as before.
			for _, name := range []string{"BidCos-RF", "HmIP-RF"} {
				c.liteInterface(&occulited.InterfaceChange{Interface: name, State: state})
			}
			if n := liteNames(c); n != 2 {
				t.Fatalf("%d names kept, want the listed and the carried one", n)
			}
		})
	}
	t.Run("added", func(t *testing.T) {
		w := &watch{}
		c := newConn(t, w)
		for i := range many {
			c.liteInterface(&occulited.InterfaceChange{Interface: fmt.Sprintf("X%d", i), State: "added"})
		}
		if n := liteNames(c); n != maxLiteInterfaces {
			t.Fatalf("%d names kept, want the bound %d", n, maxLiteInterfaces)
		}
		// One name came with the hello; each other kept one was reported.
		if n := len(appeared(w)); n != maxLiteInterfaces-1 {
			t.Fatalf("%d interfaces reported, want %d", n, maxLiteInterfaces-1)
		}
		// The interface the connection carries has its place all the same.
		c.liteInterface(&occulited.InterfaceChange{Interface: "HmIP-RF", State: "added"})
		if n := liteNames(c); n != maxLiteInterfaces+1 {
			t.Fatalf("%d names kept, want the carried one too", n)
		}
	})
	t.Run("hello", func(t *testing.T) {
		c := newConn(t, nil)
		h := &occulited.Hello{}
		for i := range many {
			h.Interfaces = append(h.Interfaces, occulited.HelloInterface{Name: fmt.Sprintf("X%d", i), State: "up"})
		}
		h.Interfaces = append(h.Interfaces, occulited.HelloInterface{Name: "HmIP-RF", State: "up"})
		c.liteHello(context.Background(), h, true)
		if n := liteNames(c); n > maxLiteInterfaces+1 {
			t.Fatalf("%d names kept, want at most the bound and the carried one", n)
		}
		ic, ok := c.find("HmIP-RF")
		if !ok {
			t.Fatal(errors.New("HmIP-RF is gone"))
		}
		ic.mu.Lock()
		defer ic.mu.Unlock()
		if !ic.lite.up {
			t.Fatal("the carried interface at the end of a long hello is not up")
		}
	})
}

// TestLiteTypeCacheIsBounded: a full cache starts anew and keeps serving.
func TestLiteTypeCacheIsBounded(t *testing.T) {
	ic := &iface{types: map[string]map[string]string{}}
	for i := range 3 * maxTypedAddresses {
		ic.keepTypes(fmt.Sprintf("A:%d", i), map[string]string{"LEVEL": "FLOAT"})
		if n := len(ic.types); n > maxTypedAddresses {
			t.Fatalf("%d addresses cached, want at most %d", n, maxTypedAddresses)
		}
	}
	last := fmt.Sprintf("A:%d", 3*maxTypedAddresses-1)
	if ic.types[last]["LEVEL"] != "FLOAT" {
		t.Fatal("the latest address is not cached")
	}
}
