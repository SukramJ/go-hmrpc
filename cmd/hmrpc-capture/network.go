// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package main

import (
	"net"
	"net/netip"
	"regexp"
	"strings"
)

// ipToken and macToken match the runs of characters an IP address, with or
// without a port, and a hardware address are written with; whether a run is an
// address is up to the parser.
var (
	ipToken  = regexp.MustCompile(`[0-9A-Za-z.:]{3,}`)
	macToken = regexp.MustCompile(`[0-9A-Za-z:-]{17,}`)
)

// collectNetwork records every IP and hardware address in body, wherever it
// stands: in a URL, in a text or alone. Loopback and unspecified addresses name
// nobody and stay. A version of four small numbers reads as an address too and is
// replaced.
func (r *run) collectNetwork(body []byte) {
	text, ok := decodedStrings(body)
	if !ok {
		text = body
	}
	for _, tok := range ipToken.FindAllString(string(text), -1) {
		addr, err := netip.ParseAddr(tok)
		if err != nil {
			// The end of a sentence, or a port behind an IPv4 address.
			tok = strings.TrimRight(tok, ".:")
			if host, _, found := strings.Cut(tok, ":"); found && strings.Count(tok, ":") == 1 {
				tok = host
			}
			if addr, err = netip.ParseAddr(tok); err != nil {
				continue
			}
		}
		if !addr.IsLoopback() && !addr.IsUnspecified() {
			r.anon.Add(tok)
		}
	}
	for _, tok := range macToken.FindAllString(string(text), -1) {
		tok = strings.Trim(tok, ":-")
		if _, err := net.ParseMAC(tok); err == nil {
			r.anon.Add(tok)
		}
	}
}
