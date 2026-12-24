// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver_test

import (
	"context"
	"sync"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/receiver"
	"sukramj.dev/go-hmrpc/value"
)

// receiptRec records the receipt every event arrives with.
type receiptRec struct {
	callback.Unimplemented
	mu  sync.Mutex
	got []receiptSeen
}

type receiptSeen struct {
	at      time.Time
	batch   uint64
	atOK    bool
	batchOK bool
}

func (r *receiptRec) Event(ctx context.Context, _, _, _ string, _ value.Value) error {
	at, atOK := hmrpc.ReceivedAt(ctx)
	b, bOK := hmrpc.Batch(ctx)
	r.mu.Lock()
	r.got = append(r.got, receiptSeen{at, b, atOK, bOK})
	r.mu.Unlock()
	return nil
}

func (r *receiptRec) seen() []receiptSeen {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]receiptSeen(nil), r.got...)
}

func receiptBatch(id string) []hmrpc.MulticallCall {
	ev := func(addr string) hmrpc.MulticallCall {
		return hmrpc.MulticallCall{Method: "event", Params: []value.Value{
			value.String(id), value.String(addr), value.String("LEVEL"), value.Double(0.5),
		}}
	}
	return []hmrpc.MulticallCall{ev("A:1"), ev("A:2"), ev("A:3")}
}

// checkReceipts asserts that the first three events share one receipt, the
// next three share another, and the two batches differ.
func checkReceipts(t *testing.T, seen []receiptSeen, before time.Time) {
	t.Helper()
	if len(seen) != 6 {
		t.Fatalf("%d events, want 6", len(seen))
	}
	for i, s := range seen {
		if !s.atOK || !s.batchOK {
			t.Fatalf("event %d without a receipt: %+v", i, s)
		}
		if s.at.Before(before) || s.at.After(time.Now()) {
			t.Fatalf("event %d received at %v, outside the test", i, s.at)
		}
	}
	for _, g := range [][]receiptSeen{seen[:3], seen[3:]} {
		for i := 1; i < 3; i++ {
			if g[i].at != g[0].at || g[i].batch != g[0].batch {
				t.Fatalf("one multicall, different receipts: %+v vs %+v", g[0], g[i])
			}
		}
	}
	if seen[0].batch == seen[3].batch {
		t.Fatalf("two requests share batch %d", seen[0].batch)
	}
}

// The sub-calls of one XML-RPC system.multicall reach the handler with one
// receive time and one batch id; the next request has another id.
func TestReceiptXMLRPCMulticallSharesOneBatch(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local()})
	h := &receiptRec{}
	if err := r.Register("ccu", h); err != nil {
		t.Fatal(err)
	}
	c := xmlClient(t, r, "ccu")
	before := time.Now()
	for range 2 {
		if _, err := hmrpc.Multicall(context.Background(), c, receiptBatch("ccu-HmIP-RF")); err != nil {
			t.Fatal(err)
		}
	}
	checkReceipts(t, h.seen(), before)
}

// The same over BIN-RPC, where the receiver unrolls the multicall itself.
func TestReceiptBINRPCMulticallSharesOneBatch(t *testing.T) {
	r := start(t, receiver.Config{BINRPC: local()})
	h := &receiptRec{}
	if err := r.RegisterBINRPC("ccu-CUxD", h); err != nil {
		t.Fatal(err)
	}
	c := binClient(t, r)
	before := time.Now()
	for range 2 {
		if _, err := hmrpc.Multicall(context.Background(), c, receiptBatch("ccu-CUxD")); err != nil {
			t.Fatal(err)
		}
	}
	checkReceipts(t, h.seen(), before)
}

// Single calls carry a receipt of their own each.
func TestReceiptSingleCallsGetTheirOwnBatch(t *testing.T) {
	r := start(t, receiver.Config{XMLRPC: local(), BINRPC: local()})
	h := &receiptRec{}
	if err := r.Register("ccu", h); err != nil {
		t.Fatal(err)
	}
	if err := r.RegisterBINRPC("ccu-CUxD", h); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := event(ctx, xmlClient(t, r, "ccu"), "ccu-HmIP-RF", "A:1"); err != nil {
		t.Fatal(err)
	}
	if err := event(ctx, binClient(t, r), "ccu-CUxD", "A:2"); err != nil {
		t.Fatal(err)
	}
	seen := h.seen()
	if len(seen) != 2 || !seen[0].batchOK || !seen[1].batchOK || seen[0].batch == seen[1].batch {
		t.Fatalf("receipts %+v, want two distinct batches", seen)
	}
}
