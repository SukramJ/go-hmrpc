// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package receiver_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/receiver"
	"sukramj.dev/go-hmrpc/value"
)

// maxText is the length a log attribute or a fault message built from
// peer-sent names has to stay under.
const maxText = 256

// recordLog is a [slog.Handler] that keeps every record.
type recordLog struct {
	mu      sync.Mutex
	records []slog.Record
}

func (l *recordLog) Enabled(context.Context, slog.Level) bool { return true }
func (l *recordLog) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *recordLog) WithGroup(string) slog.Handler            { return l }

//nolint:gocritic // the signature is slog.Handler's
func (l *recordLog) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, r.Clone())
	return nil
}

// at returns the records of at least level.
func (l *recordLog) at(level slog.Level) []slog.Record {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []slog.Record
	for i := range l.records {
		if l.records[i].Level >= level {
			out = append(out, l.records[i])
		}
	}
	return out
}

// attrs returns the attributes of r as text.
func attrs(r slog.Record) map[string]string { //nolint:gocritic // a record is passed by value in slog too
	out := map[string]string{}
	r.Attrs(func(a slog.Attr) bool {
		out[a.Key] = a.Value.String()
		return true
	})
	return out
}

// checkBounded is checkAttrs, and fails when nothing was logged at warn.
func (l *recordLog) checkBounded(t *testing.T) {
	t.Helper()
	if len(l.at(slog.LevelWarn)) == 0 {
		t.Error("nothing was logged at warn")
	}
	l.checkAttrs(t)
}

// checkAttrs fails for every attribute that is long or no valid UTF-8.
func (l *recordLog) checkAttrs(t *testing.T) {
	t.Helper()
	records := l.at(slog.LevelDebug)
	for i := range records {
		for k, v := range attrs(records[i]) {
			if len(v) > maxText || !utf8.ValidString(v) {
				t.Errorf("%q: attribute %s has %d bytes (valid UTF-8: %v)", records[i].Message, k, len(v), utf8.ValidString(v))
			}
		}
	}
}

// TestLongPeerNamesAreShortenedInLogsAndFaults calls with a method name, an
// interface id and a path far longer than any real one: what is logged and
// what is answered must not grow with them.
func TestLongPeerNamesAreShortenedInLogsAndFaults(t *testing.T) {
	long := strings.Repeat("ä", 512<<10)
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		call func(t *testing.T, r *receiver.Receiver) error
	}{
		{"binrpc method", func(t *testing.T, r *receiver.Receiver) error {
			t.Helper()
			_, err := binClient(t, r).Call(ctx, long)
			return err
		}},
		{"binrpc method and first argument of another kind", func(t *testing.T, r *receiver.Receiver) error {
			t.Helper()
			_, err := binClient(t, r).Call(ctx, long, value.Int(1))
			return err
		}},
		{"binrpc method and interface id", func(t *testing.T, r *receiver.Receiver) error {
			t.Helper()
			_, err := binClient(t, r).Call(ctx, long, value.String(long))
			return err
		}},
		{"binrpc method unknown to a route", func(t *testing.T, r *receiver.Receiver) error {
			t.Helper()
			_, err := binClient(t, r).Call(ctx, long, value.String("known"))
			return err
		}},
		{"binrpc multicall entry", func(t *testing.T, r *receiver.Receiver) error {
			t.Helper()
			res, err := hmrpc.Multicall(ctx, binClient(t, r), []hmrpc.MulticallCall{
				{Method: long, Params: []value.Value{value.String(long)}},
			})
			if err != nil {
				return err
			}
			return res[0].Err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log := &recordLog{}
			r := start(t, receiver.Config{BINRPC: local(), Logger: slog.New(log)})
			if err := r.RegisterBINRPC("known", newRec()); err != nil {
				t.Fatal(err)
			}
			f, ok := errors.AsType[*hmrpc.Fault](tc.call(t, r))
			if !ok {
				t.Fatal("no fault")
			}
			if len(f.Message) > maxText {
				t.Errorf("fault message of %d bytes", len(f.Message))
			}
			log.checkBounded(t)
		})
	}

	t.Run("xmlrpc path", func(t *testing.T) {
		log := &recordLog{}
		r := start(t, receiver.Config{XMLRPC: local(), Logger: slog.New(log)})
		if code := post(t, r, "/RPC2/"+strings.Repeat("x", 512<<10)); code != 404 {
			t.Errorf("status %d", code)
		}
		if code := post(t, r, "/%ff%fe"); code != 404 {
			t.Errorf("status %d", code)
		}
		log.checkBounded(t)
	})
	t.Run("xmlrpc method", func(t *testing.T) {
		log := &recordLog{}
		r := start(t, receiver.Config{XMLRPC: local(), Logger: slog.New(log)})
		if err := r.Register("known", newRec()); err != nil {
			t.Fatal(err)
		}
		_, err := xmlClient(t, r, "known").Call(ctx, long)
		f, ok := errors.AsType[*hmrpc.Fault](err)
		if !ok || len(f.Message) > maxText {
			t.Fatalf("fault %v, message of %d bytes", ok, len(f.Message))
		}
		log.checkAttrs(t)
	})
}
