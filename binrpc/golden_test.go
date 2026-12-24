// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package binrpc_test

import (
	"bytes"
	"fmt"
	"testing"

	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/hmrpctest"
)

func goldenBin(t *testing.T) []hmrpctest.Exchange {
	t.Helper()
	all, err := hmrpctest.Exchanges()
	if err != nil {
		t.Fatal(err)
	}
	var out []hmrpctest.Exchange
	for i := range all {
		if all[i].Protocol == "binrpc" {
			out = append(out, all[i])
		}
	}
	if len(out) == 0 {
		t.Fatal("no BIN-RPC fixtures")
	}
	return out
}

// TestGoldenRequestsAreThisEncodersBytes decodes every request this
// package sent to CUxD and encodes it again: a changed byte means the
// encoder no longer writes what CUxD was seen to accept.
func TestGoldenRequestsAreThisEncodersBytes(t *testing.T) {
	for _, e := range goldenBin(t) {
		raw, err := e.Request()
		if err != nil {
			t.Fatal(err)
		}
		req, err := binrpc.ReadRequest(bytes.NewReader(raw))
		if err != nil || req.Method != e.Method {
			t.Fatalf("%s: %v, %v", e.Name, req, err)
		}
		var buf bytes.Buffer
		if err := binrpc.WriteRequest(&buf, req.Method, req.Params); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buf.Bytes(), raw) {
			t.Errorf("%s: re-encoded % x\nwant % x", e.Name, buf.Bytes(), raw)
		}
	}
}

// TestGoldenResponsesRoundTrip decodes every answer CUxD sent, checks it
// against the outcome the index records, and encodes it again: CUxD's
// bytes are the reference for this package's encoder.
func TestGoldenResponsesRoundTrip(t *testing.T) {
	for _, e := range goldenBin(t) {
		raw, err := e.Response()
		if err != nil {
			t.Fatal(err)
		}
		resp, err := binrpc.ReadResponse(bytes.NewReader(raw))
		if err != nil {
			t.Fatalf("%s: %v", e.Name, err)
		}
		var buf bytes.Buffer
		if resp.Fault != nil {
			if got := fmt.Sprintf("fault %d", resp.Fault.Code); got != e.Error {
				t.Errorf("%s: %s, index says %q", e.Name, got, e.Error)
			}
			err = binrpc.WriteFault(&buf, resp.Fault)
		} else {
			if e.Error != "" {
				t.Errorf("%s: answered, index says %q", e.Name, e.Error)
			}
			err = binrpc.WriteResponse(&buf, resp.Value)
		}
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buf.Bytes(), raw) {
			t.Errorf("%s: re-encoded % x\nwant % x", e.Name, buf.Bytes(), raw)
		}
	}
}
