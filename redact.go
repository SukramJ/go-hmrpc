// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc

// Redact replaces IPv4 addresses with "<ip>" and runs of at least 16
// hexadecimal characters (long tokens, serial-like ones) with "<token>". It does
// not find the session ID of a CCU, ten letters and digits
// (hmrpctest/golden/jsonrpc/api/Session.login.response), nor a password, a host
// name or an IPv6 address: a text that may hold one must not be built in the
// first place. It is a best-effort filter for log lines and error messages, not a
// guarantee that nothing identifying remains.
func Redact(msg string) string {
	out := make([]byte, 0, len(msg))
	i := 0
	for i < len(msg) {
		if isDigit(msg[i]) && (i == 0 || !isHex(msg[i-1])) {
			if end, ok := ipv4End(msg, i); ok {
				out = append(out, "<ip>"...)
				i = end
				continue
			}
		}
		if isHex(msg[i]) && (i == 0 || !isHex(msg[i-1])) {
			if end, ok := hexTokenEnd(msg, i); ok {
				out = append(out, "<token>"...)
				i = end
				continue
			}
		}
		out = append(out, msg[i])
		i++
	}
	return string(out)
}

func isDigit(c byte) bool { return c >= '0' && c <= '9' }

func isHex(c byte) bool {
	return isDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// ipv4End returns the end of a dotted-quad address starting at start: four
// groups of one to three digits, each at most 255.
func ipv4End(msg string, start int) (int, bool) {
	pos := start
	for octet := range 4 {
		if octet > 0 {
			if pos >= len(msg) || msg[pos] != '.' {
				return 0, false
			}
			pos++
		}
		num, digits := 0, 0
		for pos < len(msg) && isDigit(msg[pos]) && digits < 3 {
			num = num*10 + int(msg[pos]-'0')
			digits++
			pos++
		}
		if digits == 0 || num > 255 {
			return 0, false
		}
	}
	if pos < len(msg) && isDigit(msg[pos]) {
		return 0, false
	}
	return pos, true
}

// hexTokenEnd returns the end of a run of at least 16 hex characters.
func hexTokenEnd(msg string, start int) (int, bool) {
	pos := start
	for pos < len(msg) && isHex(msg[pos]) {
		pos++
	}
	if pos-start < 16 {
		return 0, false
	}
	return pos, true
}
