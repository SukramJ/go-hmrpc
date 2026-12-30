// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package batch_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/internal/batch"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// TestSizeIsTheEncodedSize compares Size with what the BIN-RPC encoder
// writes, less its 8-byte frame header, and with the longer XML-RPC form.
func TestSizeIsTheEncodedSize(t *testing.T) {
	t.Parallel()
	for _, v := range []value.Value{
		value.Nil{},
		value.Int(7), value.Bool(true), value.Double(0.5), value.String(""), value.String("Tür"),
		value.DateTime(time.Unix(1, 0)),
		value.Base64{1, 2, 3},
		value.Array{},
		value.Struct{},
		value.Array{value.Array{value.Bool(true)}, value.Int(1)},
		value.Struct{Members: []value.Member{{Name: "Gerät", Value: value.Array{value.Nil{}}}, {Name: "b", Value: value.String("x")}}},
	} {
		var bin, xml bytes.Buffer
		if err := binrpc.WriteResponse(&bin, v); err != nil {
			t.Fatal(err)
		}
		if err := xmlrpc.EncodeResponse(&xml, &xmlrpc.MethodResponse{Params: []value.Value{v}}); err != nil {
			t.Fatal(err)
		}
		got := batch.Size(v)
		if want := int64(bin.Len() - 8); got != want {
			t.Errorf("%s: %d, want %d", value.Format(v), got, want)
		}
		if got > int64(xml.Len()) {
			t.Errorf("%s: %d bytes, more than the %d of XML-RPC", value.Format(v), got, xml.Len())
		}
	}
}

// TestAddRefusesFromTheFirstByteOverTheLimit fills an account to its limit
// exactly: 8 bytes for the array, 13 for each result [true].
func TestAddRefusesFromTheFirstByteOverTheLimit(t *testing.T) {
	t.Parallel()
	entry := value.Array{value.Bool(true)}
	ctx, run, outer := batch.Start(context.Background(), 8+2*13)
	if !outer {
		t.Fatal("the first account is not the outer one")
	}
	for i := range 2 {
		if err := run.Add("event", entry); err != nil {
			t.Fatalf("result %d: %v", i, err)
		}
	}
	_, inner, outer := batch.Start(ctx, 1<<20)
	if outer || inner != run {
		t.Fatal("an inner batch has its own account")
	}
	for range 2 {
		if err := inner.Add("event", entry); err == nil {
			t.Error("accepted above the limit")
		}
	}
	if calls, failed, _ := run.Summary(); calls != 4 || failed != 0 {
		t.Errorf("%d calls, %d failed", calls, failed)
	}
}

func TestSummaryKeepsTheFirstFailure(t *testing.T) {
	t.Parallel()
	_, run, _ := batch.Start(context.Background(), 100)
	run.Fail(batch.Failure{Method: "a", Index: 3, Code: -1, Message: "one"})
	run.Fail(batch.Failure{Method: "b"})
	if _, failed, first := run.Summary(); failed != 2 || first != (batch.Failure{Method: "a", Index: 3, Code: -1, Message: "one"}) {
		t.Errorf("%d failed, first %+v", failed, first)
	}
}

// TestAddCountsAnInnerBatchOnce adds the results of an inner batch one by
// one and then the entry that holds them.
func TestAddCountsAnInnerBatchOnce(t *testing.T) {
	t.Parallel()
	result := value.Array{value.Bool(true)}
	entry := value.Array{value.Array{result, result}}
	whole := batch.Size(value.Array{entry})
	for _, tc := range []struct {
		limit int64
		ok    bool
	}{{whole, true}, {whole - 1, false}} {
		ctx, run, _ := batch.Start(context.Background(), tc.limit)
		_, inner, _ := batch.Start(ctx, tc.limit)
		for range 2 {
			if err := inner.Add("event", result); err != nil {
				t.Fatal(err)
			}
		}
		if err := run.Add(batch.Method, entry); (err == nil) != tc.ok {
			t.Errorf("limit %d for %d bytes: %v", tc.limit, whole, err)
		}
	}
}
