// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package proc_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/proc"
	"sukramj.dev/go-hmrpc/value"
)

// A list that is refused costs no memory for the result it does not become: a
// decoded entry is some fifty times the eight bytes an integer takes in a
// BIN-RPC frame.
func TestRefusedListAllocatesNoResult(t *testing.T) {
	ints := make(value.Array, 1<<17)
	for i := range ints {
		ints[i] = value.Int(1)
	}
	set := value.Struct{Members: make([]value.Member, 1<<17)}
	for i := range set.Members {
		set.Members[i] = value.Member{Name: "P", Value: value.Int(1)}
	}
	ctx := context.Background()
	p := proc.New(&recorder{result: ints})
	for name, run := range map[string]func() error{
		"listDevices":            func() error { _, err := p.ListDevices(ctx); return err },
		"getLinks":               func() error { _, err := p.GetLinks(ctx, "", 0); return err },
		"listBidcosInterfaces":   func() error { _, err := p.ListBidcosInterfaces(ctx); return err },
		"getParamsetDescription": func() error { _, err := proc.DecodeParamsetDescription(set); return err },
	} {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		err := run()
		runtime.ReadMemStats(&after)
		if !errors.Is(err, hmrpc.ErrMalformed) {
			t.Errorf("%s: %v, want ErrMalformed", name, err)
		}
		if n := after.TotalAlloc - before.TotalAlloc; n > 1<<20 {
			t.Errorf("%s: %d KiB allocated for a refused answer", name, n>>10)
		}
	}
}

func TestParameterNameInAnErrorIsShortened(t *testing.T) {
	name := strings.Repeat("P", 1<<20)
	for what, v := range map[string]value.Value{"parameter": value.Int(1), "member": strct("TYPE", 1), "special": strct("SPECIAL", []any{1})} {
		_, err := proc.DecodeParamsetDescription(value.Struct{Members: []value.Member{{Name: name, Value: v}}})
		if !errors.Is(err, hmrpc.ErrMalformed) || len(err.Error()) > 1024 {
			t.Errorf("%s: error of %d bytes", what, len(err.Error()))
		}
	}
}
