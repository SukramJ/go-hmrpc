// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"errors"
	"strings"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
)

func TestSubstituteRefusesACharacterReGaCannotGet(t *testing.T) {
	t.Parallel()
	for _, v := range []string{"\u0122", "\u010a", "\u015c", "\u20ac", "a\xffb"} {
		for name, err := range map[string]error{
			"param": second(Substitute(`"##V##"`, map[string]string{"V": v}, nil)),
			"list":  second(Substitute(`"##V##"`, nil, map[string][]string{"V": {"ok", v}})),
		} {
			if !errors.Is(err, ErrScriptParam) || !errors.Is(err, hmrpc.ErrUnencodableString) {
				t.Errorf("%s %q: %v, want ErrScriptParam and ErrUnencodableString", name, v, err)
			}
		}
	}
	out, err := Substitute("!# \u2014 a comment\n\"##V##\"", map[string]string{"V": "K\u00fcche \u0080"}, nil)
	if err != nil || !strings.HasSuffix(out, "\"K\u00fcche \u0080\"") {
		t.Errorf("%q, %v", out, err)
	}
}

func second(_ string, err error) error { return err }
