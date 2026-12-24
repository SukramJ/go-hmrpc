// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc_test

import (
	"bytes"
	"io/fs"
	"slices"
	"testing"

	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

func goldenMethodList(t *testing.T, path string) []string {
	t.Helper()
	raw, err := fs.ReadFile(hmrpctest.Golden(), path)
	if err != nil {
		t.Fatal(err)
	}
	mr, err := xmlrpc.DecodeResponse(bytes.NewReader(raw))
	if err != nil || mr.Fault != nil || len(mr.Params) != 1 {
		t.Fatalf("%s: %v %v", path, err, mr)
	}
	a, ok := mr.Params[0].(value.Array)
	if !ok {
		t.Fatalf("%s: %T", path, mr.Params[0])
	}
	out := make([]string, 0, len(a))
	for _, v := range a {
		s, _ := v.(value.String)
		out = append(out, string(s))
	}
	slices.Sort(out)
	return out
}

// The TLS ports (42001, 42010, 49292, 41999) are lighttpd forwarding to
// the same process as the plain port, so each answers system.listMethods
// with the same list.
func TestGoldenTLSPortsServeTheSameMethods(t *testing.T) {
	t.Parallel()
	for _, target := range []string{"BidCoS-RF", "HmIP-RF", "VirtualDevices", "ReGaHss"} {
		plain := goldenMethodList(t, "xmlrpc/"+target+"/system.listMethods.response")
		tls := goldenMethodList(t, "xmlrpc/"+target+"/system.listMethods_tls.response")
		if len(plain) == 0 || !slices.Equal(plain, tls) {
			t.Errorf("%s: plain %v, TLS %v", target, plain, tls)
		}
	}
}
