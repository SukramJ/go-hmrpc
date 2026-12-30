// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpc

import (
	"strings"
	"testing"
)

func TestFaultTextIsShortened(t *testing.T) {
	f := &Fault{Code: FaultGeneral, Message: strings.Repeat("x", 1<<20)}
	if n := len(f.Error()); n > 1024 {
		t.Errorf("error text of %d bytes", n)
	}
	if got := (&Fault{Code: -2, Message: "Unknown instance"}).Error(); got != "fault -2: Unknown instance" {
		t.Errorf("text %q", got)
	}
}
