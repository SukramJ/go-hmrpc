// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package proc is a typed client for the methods of the CCU interface
// processes (BidCos-RF, BidCos-Wired, HmIP-RF, VirtualDevices, CUxD) on top
// of an [hmrpc.Caller], so it works over XML-RPC (xmlrpc.Client) and BIN-RPC
// (binrpc.Client) alike:
//
//	c, _ := xmlrpc.NewClient("http://ccu:2001/")
//	p := proc.New(c)
//	devices, err := p.ListDevices(ctx)
//
// Each method sends the arguments in the order the open implementation reads
// them (rfd and hs485d in OpenCCU-Base, cited per method as path:line) and
// decodes the result into a typed struct; [hmrpc.LookupMethod] lists which
// CCU processes serve a method. Values whose wire type is a variant
// (getValue, setValue, the members of a paramset) stay [value.Value];
// paramsets stay [value.Struct], which keeps the wire order.
//
// Every typed struct keeps the decoded original in a Raw field, so a member
// this package does not name, or one a later firmware adds, is never lost.
// Decoding tolerates missing members (they stay zero) and the kind variants
// the golden corpus shows between processes (an integer where another
// process sends a boolean, an empty answer where another sends an empty
// array); docs/proc.md lists each with its witness. A result whose shape
// matches none of them is an error wrapping [hmrpc.ErrMalformed]. Errors of
// the Caller are returned unchanged.
//
// Flag and enumeration constants are given only where the open source
// defines them. A member whose meaning no open source states stays a plain
// integer or string.
package proc
