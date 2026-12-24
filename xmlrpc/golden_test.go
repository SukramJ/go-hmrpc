// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package xmlrpc_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

func goldenXML(t *testing.T) []hmrpctest.Exchange {
	t.Helper()
	all, err := hmrpctest.Exchanges()
	if err != nil {
		t.Fatal(err)
	}
	var out []hmrpctest.Exchange
	for i := range all {
		if all[i].Protocol == "xmlrpc" {
			out = append(out, all[i])
		}
	}
	if len(out) == 0 {
		t.Fatal("no XML-RPC fixtures")
	}
	return out
}

// TestGoldenRequestsAreThisEncodersBytes decodes every captured request and
// encodes it again. The capture was sent by this package, and the server
// answered it, so a changed byte means the encoder no longer writes what a
// CCU was seen to accept.
func TestGoldenRequestsAreThisEncodersBytes(t *testing.T) {
	for _, e := range goldenXML(t) {
		t.Run(e.Target+"/"+e.Name, func(t *testing.T) {
			raw, err := e.Request()
			if err != nil {
				t.Fatal(err)
			}
			mc, err := xmlrpc.DecodeCall(bytes.NewReader(raw))
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			if mc.Method != e.Method {
				t.Fatalf("method %q, index says %q", mc.Method, e.Method)
			}
			var buf bytes.Buffer
			if err := xmlrpc.EncodeCall(&buf, mc); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(buf.Bytes(), raw) {
				t.Fatalf("re-encoded request differs:\n got %s\nwant %s", buf.Bytes(), raw)
			}
		})
	}
}

// TestGoldenResponsesReplayThroughTheClient serves every captured answer,
// header and body as the CCU sent them, to the client and checks that the
// client reaches the outcome recorded at capture time.
func TestGoldenResponsesReplayThroughTheClient(t *testing.T) {
	for _, e := range goldenXML(t) {
		t.Run(e.Target+"/"+e.Name, func(t *testing.T) {
			req, err := e.Request()
			if err != nil {
				t.Fatal(err)
			}
			resp, err := e.Response()
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if e.ContentType != "" {
					w.Header().Set("Content-Type", e.ContentType)
				} else {
					w.Header()["Content-Type"] = nil
				}
				w.WriteHeader(e.Status)
				_, _ = w.Write(resp)
			}))
			defer srv.Close()
			c, err := xmlrpc.NewClient(srv.URL, xmlrpc.WithResponseLimit(64<<20))
			if err != nil {
				t.Fatal(err)
			}
			mc, err := xmlrpc.DecodeCall(bytes.NewReader(req))
			if err != nil {
				t.Fatal(err)
			}
			v, err := c.Call(context.Background(), mc.Method, mc.Params...)
			if got := outcome(err); got != e.Error {
				t.Fatalf("outcome %q, captured %q (err %v)", got, e.Error, err)
			}
			if err == nil && v == nil {
				t.Fatal("nil value on success")
			}
		})
	}
}

// outcome classifies err the way cmd/hmrpc-capture records it.
func outcome(err error) string {
	if err == nil {
		return ""
	}
	if f, ok := errors.AsType[*hmrpc.Fault](err); ok {
		return fmt.Sprintf("fault %d", f.Code)
	}
	for _, s := range []error{hmrpc.ErrAuthFailure, hmrpc.ErrReplyLost, hmrpc.ErrNoConnection, hmrpc.ErrMalformed, hmrpc.ErrInternalBackendException, hmrpc.ErrClientException} {
		if errors.Is(err, s) {
			return s.Error()
		}
	}
	return "error"
}

// TestGoldenMulticallAnswersReadFlat pins the answer form of the HmIP-RF
// and VirtualDevices processes: bare results, which only MulticallFlat
// reads.
func TestGoldenMulticallAnswersReadFlat(t *testing.T) {
	n := 0
	for _, e := range goldenXML(t) {
		if e.Method != "system.multicall" || e.Error != "" {
			continue
		}
		n++
		t.Run(e.Target+"/"+e.Name, func(t *testing.T) {
			req, _ := e.Request()
			resp, err := e.Response()
			if err != nil {
				t.Fatal(err)
			}
			mc, err := xmlrpc.DecodeCall(bytes.NewReader(req))
			if err != nil {
				t.Fatal(err)
			}
			mr, err := xmlrpc.DecodeResponse(bytes.NewReader(resp))
			if err != nil || mr.Fault != nil || len(mr.Params) != 1 {
				t.Fatalf("decode: %v %+v", err, mr)
			}
			batch, _ := value.AsArray(mc.Params[0])
			calls := make([]hmrpc.MulticallCall, len(batch))
			res, err := hmrpc.MulticallFlat(context.Background(), replay{mr.Params[0]}, calls)
			if err != nil {
				t.Fatal(err)
			}
			for i, r := range res {
				if r.Value == nil && r.Err == nil {
					t.Fatalf("result %d empty", i)
				}
			}
			if _, err := hmrpc.Multicall(context.Background(), replay{mr.Params[0]}, calls); !errors.Is(err, hmrpc.ErrMalformed) {
				t.Fatalf("standard reader accepted a flat answer: %v", err)
			}
		})
	}
	if n == 0 {
		t.Fatal("no answered system.multicall fixture")
	}
}

type replay struct{ v value.Value }

func (r replay) Call(context.Context, string, ...value.Value) (value.Value, error) { return r.v, nil }
