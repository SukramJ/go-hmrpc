// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
)

// allocated reports how many bytes f allocates in total, freed ones
// included.
func allocated(f func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	f()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// TestCallDecodesTheResultWithoutCopyingTheBody holds a call to what it
// cannot avoid: reading the body, the decoded value and, for an ISO-8859-1
// body, its UTF-8 form. The result is one long string, so its decoded size is
// the body's and one more copy of the body anywhere shows. The budget leaves
// half a body for everything else.
func TestCallDecodesTheResultWithoutCopyingTheBody(t *testing.T) {
	const size = 4 << 20
	text := bytes.Repeat([]byte("x"), size)
	for _, tc := range []struct {
		name   string
		result []byte
		bodies uint64 // sizes of the body the call may allocate beyond reading it
	}{
		{"UTF-8", text, 1},
		{"ISO-8859-1", append(slices.Clone(text), 0xFC), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := slices.Concat([]byte(`{"version":"1.1","result":"`), tc.result, []byte(`","error":null}`))
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(body) }))
			defer srv.Close()
			c, err := NewClient(srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			read := allocated(func() { _, _ = io.ReadAll(bytes.NewReader(body)) })

			var got string
			total := allocated(func() { err = c.Call(context.Background(), "ReGa.runScript", nil, &got) })
			if err != nil || len(got) < size {
				t.Fatalf("Call: %v, %d bytes", err, len(got))
			}
			if budget := read + tc.bodies*size + size/2; total > budget {
				t.Errorf("a %d-byte answer allocated %d bytes, budget %d (reading it: %d)", len(body), total, budget, read)
			}
		})
	}
}

// TestLimitResponseBoundsOneCall: the option replaces the client's limit for
// the call it is passed to, in both directions, and for no other call.
func TestLimitResponseBoundsOneCall(t *testing.T) {
	body := []byte(`{"result":"0123456789"}`)
	size := int64(len(body))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(body) }))
	defer srv.Close()
	for _, tc := range []struct {
		name          string
		client, limit int64
		refused       bool
	}{
		{"below the answer", size, size - 1, true},
		{"exactly the answer", size - 1, size, false},
		{"zero keeps the client's limit", size - 1, 0, true},
		{"no limit in practice", size, math.MaxInt64, false},
		{"negative keeps the client's limit", size, -1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, err := NewClient(srv.URL, WithResponseLimit(tc.client))
			if err != nil {
				t.Fatal(err)
			}
			var out string
			err = c.Call(context.Background(), "Room.getAll", nil, &out, LimitResponse(tc.limit))
			if refused := errors.Is(err, hmrpc.ErrClientException); refused != tc.refused || !refused && err != nil {
				t.Errorf("Call = %v, want refused %v", err, tc.refused)
			}
			err = c.Call(context.Background(), "Room.getAll", nil, &out)
			if refused := err != nil; refused != (size > tc.client) {
				t.Errorf("the next call without the option = %v", err)
			}
		})
	}
}

// TestResultStaysUntouchedByAnErrorAnswer: whatever stands beside the error
// object, and in whichever order, the caller's value is not written.
func TestResultStaysUntouchedByAnErrorAnswer(t *testing.T) {
	for _, body := range []string{
		`{"result":"partial","error":{"code":401,"message":"no"}}`,
		`{"error":{"code":401,"message":"no"},"result":"partial"}`,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) }))
		c, err := NewClient(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		out := "before"
		err = c.Call(context.Background(), "Room.getAll", nil, &out)
		srv.Close()
		if apiErr, ok := errors.AsType[*Error](err); !ok || apiErr.Code != 401 || out != "before" {
			t.Errorf("%s: err %v, out %q", body, err, out)
		}
	}
}
