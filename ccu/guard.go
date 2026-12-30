// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"fmt"
	"log/slog"
	"runtime/debug"
)

// guard runs consumer code (what names it) on a goroutine of the connection
// and turns a panic into an error. The consumer has no place to recover
// there, so one bad message would end the whole process. On a CCU the
// handler runs under net/http, which recovers it the same way.
func (c *Connection) guard(what string, f func() error) (err error) {
	defer func() {
		if p := recover(); p != nil {
			c.log.Error("consumer code panicked", slog.String("in", what), slog.Any("panic", p), slog.String("stack", string(debug.Stack())))
			err = fmt.Errorf("ccu: %s panicked: %v", what, p)
		}
	}()
	return f()
}
