// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc

import "strings"

//go:generate go run ./internal/gen/xmlrpcmethods

// Process is a set of CCU interface processes, as bits.
type Process uint8

// The interface processes the catalogue knows.
const (
	// ProcBidCosRF is rfd, the BidCos-RF process.
	ProcBidCosRF Process = 1 << iota
	// ProcBidCosWired is hs485d, the BidCos-Wired process.
	ProcBidCosWired
	// ProcHmIPRF is the HmIP-RF process of the HMIPServer.
	ProcHmIPRF
	// ProcVirtualDevices is the VirtualDevices (heating groups) process of
	// the HMIPServer.
	ProcVirtualDevices
)

var processNames = []struct {
	p    Process
	name string
}{
	{ProcBidCosRF, "BidCos-RF"},
	{ProcBidCosWired, "BidCos-Wired"},
	{ProcHmIPRF, "HmIP-RF"},
	{ProcVirtualDevices, "VirtualDevices"},
}

// String lists the processes in p, separated by "|".
func (p Process) String() string {
	var out []string
	for _, n := range processNames {
		if p&n.p != 0 {
			out = append(out, n.name)
		}
	}
	return strings.Join(out, "|")
}

// Effect says whether a method changes state on the CCU or a device.
type Effect uint8

// The effects.
const (
	// EffectUnknown: no open source or witness states the effect.
	EffectUnknown Effect = iota
	// EffectRead changes nothing.
	EffectRead
	// EffectWrite changes state on the CCU or a device.
	EffectWrite
)

// String returns "unknown", "read" or "write".
func (e Effect) String() string {
	switch e {
	case EffectRead:
		return "read"
	case EffectWrite:
		return "write"
	default:
		return "unknown"
	}
}

// Param is one argument of a method as the open implementation reads it.
type Param struct {
	Name     string
	Type     string
	Optional bool
}

// MethodInfo is what the catalogue records about one XML-RPC / BIN-RPC
// method of the CCU interface processes.
//
// The facts come from two kinds of witness. Effect, ResendSafe and Params
// are read from the open implementation (rfd or hs485d in OpenCCU-Base,
// cited in Source); a method only the HMIPServer serves has EffectUnknown,
// ResendSafe false and no Params, since nothing open states them.
// Processes for rfd and hs485d come from their registrations; for HmIP-RF
// and VirtualDevices from answers captured in the golden corpus: that to
// system.listMethods and, for the system.multicall VirtualDevices does not
// list, that to a call of it.
type MethodInfo struct {
	Name string
	// Processes is the set of interface processes that serve the method.
	Processes Process
	Effect    Effect
	// ResendSafe reports that sending the call twice leaves the state of
	// sending it once, so a client may resend it after a lost reply. It is
	// a protocol fact; whether to resend is the caller's policy.
	ResendSafe bool
	// Homegear reports that Homegear documents the method.
	Homegear bool
	// Params are the arguments the open implementation reads, in order:
	// rfd's where rfd serves the method, which hs485d need not read alike
	// (docs/methods.md). Where the HMIPServer serves the method too, it is
	// not known to read the same ones.
	Params []Param
	// Source cites the open implementation, as path:line in OpenCCU-Base.
	Source string
}

// ServedBy reports whether every process in p serves the method.
func (m MethodInfo) ServedBy(p Process) bool { return p != 0 && m.Processes&p == p }

// Methods returns the catalogue, sorted by name. The slice is a copy.
func Methods() []MethodInfo {
	out := make([]MethodInfo, len(methodCatalog))
	for i, m := range methodCatalog {
		m.Params = append([]Param(nil), m.Params...)
		out[i] = m
	}
	return out
}

// LookupMethod returns the catalogue entry of name.
func LookupMethod(name string) (MethodInfo, bool) {
	for _, m := range methodCatalog {
		if m.Name == name {
			m.Params = append([]Param(nil), m.Params...)
			return m, true
		}
	}
	return MethodInfo{}, false
}
