// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited

import (
	"fmt"
	"log/slog"
)

// A value that holds a credential masks it when it is printed or logged, so
// "%+v" in a consumer's debug line does not write it to a log. Only fmt and slog
// see the mask: the field itself and its JSON form are unchanged.

// maskedText stands for a credential that is set.
const maskedText = "<redacted>"

// mask hides s; an empty one stays empty, which tells "none" from "set".
func mask(s string) string {
	if s == "" {
		return ""
	}
	return maskedText
}

// printAs prints v with the verb and the flags of s. T is a masked copy of a
// type of this package, under a name without a Format method.
func printAs[T any](s fmt.State, verb rune, v T) {
	_, _ = fmt.Fprintf(s, fmt.FormatString(s, verb), v)
}

type plainConfig Config

func (c Config) masked() plainConfig {
	c.Token = mask(c.Token)
	return plainConfig(c)
}

// Format implements [fmt.Formatter]; it masks the token.
func (c Config) Format(s fmt.State, verb rune) { printAs(s, verb, c.masked()) }

// LogValue implements [slog.LogValuer]; it masks the token.
func (c Config) LogValue() slog.Value { return slog.AnyValue(c.masked()) }

type plainLoginResult LoginResult

func (r LoginResult) masked() plainLoginResult {
	r.SID = mask(r.SID)
	return plainLoginResult(r)
}

// Format implements [fmt.Formatter]; it masks the session id.
func (r LoginResult) Format(s fmt.State, verb rune) { printAs(s, verb, r.masked()) }

// LogValue implements [slog.LogValuer]; it masks the session id.
func (r LoginResult) LogValue() slog.Value { return slog.AnyValue(r.masked()) }

type plainPairing Pairing

func (p Pairing) masked() plainPairing {
	p.poll, p.clientNonce = mask(p.poll), nil
	return plainPairing(p)
}

// Format implements [fmt.Formatter]; it leaves out the pairing's secrets.
func (p Pairing) Format(s fmt.State, verb rune) { printAs(s, verb, p.masked()) }

// LogValue implements [slog.LogValuer]; it leaves out the pairing's secrets.
func (p Pairing) LogValue() slog.Value { return slog.AnyValue(p.masked()) }

type plainPairingResult PairingResult

func (r PairingResult) masked() plainPairingResult {
	r.Token = mask(r.Token)
	return plainPairingResult(r)
}

// Format implements [fmt.Formatter]; it masks the token.
func (r PairingResult) Format(s fmt.State, verb rune) { printAs(s, verb, r.masked()) }

// LogValue implements [slog.LogValuer]; it masks the token.
func (r PairingResult) LogValue() slog.Value { return slog.AnyValue(r.masked()) }

type plainRestoreApplyRequest RestoreApplyRequest

func (r RestoreApplyRequest) masked() plainRestoreApplyRequest {
	r.Key = mask(r.Key)
	return plainRestoreApplyRequest(r)
}

// Format implements [fmt.Formatter]; it masks the recovery key.
func (r RestoreApplyRequest) Format(s fmt.State, verb rune) { printAs(s, verb, r.masked()) }

// LogValue implements [slog.LogValuer]; it masks the recovery key.
func (r RestoreApplyRequest) LogValue() slog.Value { return slog.AnyValue(r.masked()) }
