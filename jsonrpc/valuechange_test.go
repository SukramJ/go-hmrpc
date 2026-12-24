// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from OpenCCU-Base WebUI, Copyright eQ-3 AG and OpenCCU Contributors, Apache-2.0.

package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
)

func errResult(code int, msg string) response {
	return response{Error: &wireError{Code: code, Message: msg}}
}

func newValueChangeClient(t *testing.T, url string, opts ...Option) *Client {
	t.Helper()
	c, err := NewClient(url, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// The subscription sends only what the caller set: the CCU's defaults stay
// the CCU's, and the maximum wait it reports back follows the CCU's
// default and clamp.
func TestSubscribeValueChangesSendsOnlyTheSetOptions(t *testing.T) {
	var mu sync.Mutex
	var got []map[string]any
	srv := newTestServer(t, map[string]func(envelope) any{
		MethodValueChangeSubscribe: func(env envelope) any {
			mu.Lock()
			got = append(got, env.Params)
			mu.Unlock()
			return okResult(map[string]any{"client": "1834502147"})
		},
	})
	defer srv.Close()
	c := newValueChangeClient(t, srv.URL)

	cases := []struct {
		opts        ValueChangeOptions
		wantParams  map[string]any
		wantMaxWait time.Duration
	}{
		{ValueChangeOptions{}, map[string]any{}, 30 * time.Second},
		{
			ValueChangeOptions{IDs: []string{"sysvars", "7165"}, MaxWait: 25 * time.Second, MinWait: 250 * time.Millisecond},
			map[string]any{"ids": "sysvars,7165", "maxWait": float64(25000), "minWait": float64(250)},
			25 * time.Second,
		},
		{ValueChangeOptions{MaxWait: 90 * time.Second}, map[string]any{"maxWait": float64(90000)}, 60 * time.Second},
	}
	for i, tc := range cases {
		sub, err := c.SubscribeValueChanges(context.Background(), tc.opts)
		if err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		if sub.Client != "1834502147" || sub.MaxWait != tc.wantMaxWait {
			t.Errorf("case %d: subscription %+v, want client 1834502147 and max wait %s", i, sub, tc.wantMaxWait)
		}
		mu.Lock()
		params := got[len(got)-1]
		mu.Unlock()
		if len(params) != len(tc.wantParams) {
			t.Errorf("case %d: params %v, want %v", i, params, tc.wantParams)
			continue
		}
		for k, v := range tc.wantParams {
			if params[k] != v {
				t.Errorf("case %d: param %s = %v (%T), want %v", i, k, params[k], params[k], v)
			}
		}
	}
}

func TestSubscribeValueChangesMapsTheErrorCodes(t *testing.T) {
	code := CodeNoFreeClient
	srv := newTestServer(t, map[string]func(envelope) any{
		MethodValueChangeSubscribe: func(envelope) any { return errResult(code, "no free client") },
	})
	defer srv.Close()
	c := newValueChangeClient(t, srv.URL)

	_, err := c.SubscribeValueChanges(context.Background(), ValueChangeOptions{})
	if !errors.Is(err, ErrValueChangeNoFreeClient) {
		t.Fatalf("409: err %v, want ErrValueChangeNoFreeClient", err)
	}
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeNoFreeClient {
		t.Errorf("409: the JSON-RPC error is not kept: %v", err)
	}

	code = CodeMethodNotFound
	_, err = c.SubscribeValueChanges(context.Background(), ValueChangeOptions{})
	if errors.Is(err, ErrValueChangeNoFreeClient) || errors.Is(err, ErrValueChangeUnknownClient) {
		t.Errorf("401: err %v carries a ValueChange sentinel", err)
	}
	if !errors.As(err, &e) || e.Code != CodeMethodNotFound {
		t.Errorf("401: err %v, want the method-not-found error", err)
	}
}

func TestSubscribeValueChangesRefusesAnAnswerWithoutClient(t *testing.T) {
	for _, answer := range []any{map[string]any{"client": ""}, map[string]any{}, map[string]any{"client": "x1"}} {
		srv := newTestServer(t, map[string]func(envelope) any{
			MethodValueChangeSubscribe: func(envelope) any { return okResult(answer) },
		})
		c := newValueChangeClient(t, srv.URL)
		if sub, err := c.SubscribeValueChanges(context.Background(), ValueChangeOptions{}); err == nil {
			t.Errorf("answer %v: subscription %+v, want an error", answer, sub)
		}
		srv.Close()
	}
	srv := newTestServer(t, map[string]func(envelope) any{
		MethodValueChangeSubscribe: func(envelope) any { return okResult(map[string]any{"client": 42}) },
	})
	defer srv.Close()
	sub, err := newValueChangeClient(t, srv.URL).SubscribeValueChanges(context.Background(), ValueChangeOptions{})
	if err != nil || sub.Client != "42" {
		t.Errorf("numeric client: %+v, %v; want client 42", sub, err)
	}
}

// The poll answer follows the example in OpenCCU-Base
// src/webui/www/api, page ValueChange, lines 46-55 at 29a8db15.
func TestPollAndGetValuesDecodeTheAnswer(t *testing.T) {
	srv := newTestServer(t, map[string]func(envelope) any{
		MethodValueChangePoll: func(env envelope) any {
			if env.Params["client"] != "7" {
				t.Errorf("poll client %v", env.Params["client"])
			}
			return response{Result: json.RawMessage(`{"changes":[{"id":"2256","time":"2026-12-03 18:00:01","value":21.5},{"id":"2257","time":"2026-12-03 18:00:02","value":true},{"id":"2259","time":"2026-12-03 18:00:04","value":"text"}],"lost":3}`)}
		},
		MethodValueChangeGetValues: func(envelope) any {
			return response{Result: json.RawMessage(`{"changes":[{"id":"7957","value":false}],"lost":0}`)}
		},
	})
	defer srv.Close()
	c := newValueChangeClient(t, srv.URL)
	sub := ValueChangeSubscription{Client: "7", MaxWait: time.Second}

	got, err := c.PollValueChanges(context.Background(), sub)
	if err != nil {
		t.Fatal(err)
	}
	if got.Lost != 3 || len(got.Changes) != 3 {
		t.Fatalf("poll: %+v", got)
	}
	if ch := got.Changes[0]; ch.ID != "2256" || ch.Time != "2026-12-03 18:00:01" || string(ch.Value) != "21.5" {
		t.Errorf("first change %+v", ch)
	}
	if string(got.Changes[1].Value) != "true" || string(got.Changes[2].Value) != `"text"` {
		t.Errorf("values %s %s", got.Changes[1].Value, got.Changes[2].Value)
	}

	vals, err := c.ValueChangeValues(context.Background(), sub)
	if err != nil {
		t.Fatal(err)
	}
	if len(vals.Changes) != 1 || vals.Changes[0].Time != "" || string(vals.Changes[0].Value) != "false" {
		t.Errorf("getValues: %+v", vals)
	}
}

func TestValueChangeCallsMapUnknownClient(t *testing.T) {
	route := func(envelope) any { return errResult(CodeUnknownClient, "unknown client") }
	srv := newTestServer(t, map[string]func(envelope) any{
		MethodValueChangePoll:        route,
		MethodValueChangeGetValues:   route,
		MethodValueChangeUnsubscribe: route,
	})
	defer srv.Close()
	c := newValueChangeClient(t, srv.URL)
	sub := ValueChangeSubscription{Client: "7", MaxWait: time.Second}

	_, err := c.PollValueChanges(context.Background(), sub)
	if !errors.Is(err, ErrValueChangeUnknownClient) {
		t.Errorf("poll: %v", err)
	}
	_, err = c.ValueChangeValues(context.Background(), sub)
	if !errors.Is(err, ErrValueChangeUnknownClient) {
		t.Errorf("getValues: %v", err)
	}
	_, err = c.UnsubscribeValueChanges(context.Background(), sub)
	if !errors.Is(err, ErrValueChangeUnknownClient) {
		t.Errorf("unsubscribe: %v", err)
	}
}

func TestUnsubscribeValueChangesReportsTheAnswer(t *testing.T) {
	answer := true
	srv := newTestServer(t, map[string]func(envelope) any{
		MethodValueChangeUnsubscribe: func(envelope) any { return okResult(answer) },
	})
	defer srv.Close()
	c := newValueChangeClient(t, srv.URL)
	sub := ValueChangeSubscription{Client: "7", MaxWait: time.Second}
	if ok, err := c.UnsubscribeValueChanges(context.Background(), sub); err != nil || !ok {
		t.Errorf("live client: %v, %v", ok, err)
	}
	answer = false
	if ok, err := c.UnsubscribeValueChanges(context.Background(), sub); err != nil || ok {
		t.Errorf("expired client: %v, %v", ok, err)
	}
}

// A waiting poll takes no in-flight slot: with a bound of one, another call
// still goes through while the poll waits.
func TestPollTakesNoInFlightSlot(t *testing.T) {
	release := make(chan struct{})
	entered := make(chan struct{})
	srv := newTestServer(t, map[string]func(envelope) any{
		MethodValueChangePoll: func(envelope) any {
			close(entered)
			<-release
			return okResult(map[string]any{"changes": []any{}, "lost": 0})
		},
		"SysVar.getAll": func(envelope) any { return okResult([]any{}) },
	})
	defer srv.Close()
	defer close(release)
	c := newValueChangeClient(t, srv.URL, WithMaxConcurrent(1))

	done := make(chan error, 1)
	go func() {
		_, err := c.PollValueChanges(context.Background(), ValueChangeSubscription{Client: "7", MaxWait: 30 * time.Second})
		done <- err
	}()
	<-entered
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := c.Call(ctx, "SysVar.getAll", nil, nil); err != nil {
		t.Fatalf("a call beside a waiting poll: %v", err)
	}
}

// A poll whose answer does not come in its maximum wait plus the margin is
// abandoned, whatever ctx allows.
func TestPollHasADeadlineBeyondTheMaximumWait(t *testing.T) {
	old := valueChangePollGrace
	valueChangePollGrace = 100 * time.Millisecond
	t.Cleanup(func() { valueChangePollGrace = old })
	release := make(chan struct{})
	srv := newTestServer(t, map[string]func(envelope) any{
		MethodValueChangePoll: func(envelope) any {
			<-release
			return okResult(map[string]any{"changes": []any{}, "lost": 0})
		},
	})
	defer srv.Close()
	defer close(release)
	c := newValueChangeClient(t, srv.URL)

	start := time.Now()
	_, err := c.PollValueChanges(context.Background(), ValueChangeSubscription{Client: "7", MaxWait: 100 * time.Millisecond})
	if err == nil {
		t.Fatal("a poll that never answers returned no error")
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Errorf("the poll gave up after %s, want about 200ms", took)
	}
}

// A poll hands its changes over and drops them, so a lost reply is not sent
// again; getValues only reads and is.
func TestPollIsNotResentAfterALostReply(t *testing.T) {
	srv := newDroppingServer(t, MethodValueChangePoll, MethodValueChangeGetValues, MethodValueChangeSubscribe)
	c := newValueChangeClient(t, srv.URL)
	sub := ValueChangeSubscription{Client: "7", MaxWait: time.Second}

	if _, err := c.PollValueChanges(ctxTimeout(t), sub); !errors.Is(err, hmrpc.ErrReplyLost) {
		t.Errorf("poll: %v, want ErrReplyLost", err)
	}
	if n := srv.count(MethodValueChangePoll); n != 1 {
		t.Errorf("poll sent %d times, want 1", n)
	}
	if _, err := c.SubscribeValueChanges(ctxTimeout(t), ValueChangeOptions{}); !errors.Is(err, hmrpc.ErrReplyLost) {
		t.Errorf("subscribe: %v, want ErrReplyLost", err)
	}
	if n := srv.count(MethodValueChangeSubscribe); n != 1 {
		t.Errorf("subscribe sent %d times, want 1", n)
	}
	_, _ = c.ValueChangeValues(ctxTimeout(t), sub)
	if n := srv.count(MethodValueChangeGetValues); n != 2 {
		t.Errorf("getValues sent %d times, want 2", n)
	}
}

type recordingObserver struct {
	mu    sync.Mutex
	calls []hmrpc.Context
}

func (o *recordingObserver) Start(_ context.Context, call hmrpc.Context) hmrpc.Span {
	o.mu.Lock()
	o.calls = append(o.calls, call)
	o.mu.Unlock()
	return nil
}

func (o *recordingObserver) End(hmrpc.Span, hmrpc.Result) {}

func TestObserverSeesThePollAsLongPoll(t *testing.T) {
	srv := newTestServer(t, map[string]func(envelope) any{
		MethodValueChangePoll:      func(envelope) any { return okResult(map[string]any{"changes": []any{}, "lost": 0}) },
		MethodValueChangeGetValues: func(envelope) any { return okResult(map[string]any{"changes": []any{}, "lost": 0}) },
	})
	defer srv.Close()
	obs := &recordingObserver{}
	c := newValueChangeClient(t, srv.URL, WithObserver(obs))
	sub := ValueChangeSubscription{Client: "7", MaxWait: time.Second}
	if _, err := c.PollValueChanges(context.Background(), sub); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ValueChangeValues(context.Background(), sub); err != nil {
		t.Fatal(err)
	}
	obs.mu.Lock()
	defer obs.mu.Unlock()
	if len(obs.calls) != 2 || !obs.calls[0].LongPoll || obs.calls[1].LongPoll {
		t.Errorf("observed %+v, want the poll marked and getValues not", obs.calls)
	}
}

// TestPollOutlivesTheHTTPClientTimeout: a quiet poll answers only after the
// subscription's maximum wait, which may be longer than the timeout meant for
// ordinary calls.
func TestPollOutlivesTheHTTPClientTimeout(t *testing.T) {
	t.Parallel()
	const timeout = 50 * time.Millisecond
	srv := newTestServer(t, map[string]func(envelope) any{
		MethodValueChangePoll: func(envelope) any {
			time.Sleep(4 * timeout)
			return okResult(map[string]any{"changes": []any{}, "lost": 0})
		},
	})
	defer srv.Close()
	hc := &http.Client{Timeout: timeout}
	c, _ := NewClient(srv.URL, WithHTTPClient(hc))
	if _, err := c.PollValueChanges(context.Background(), ValueChangeSubscription{Client: "1", MaxWait: time.Second}); err != nil {
		t.Errorf("poll: %v", err)
	}
	if err := c.Call(context.Background(), MethodValueChangePoll, nil, nil, LongPoll()); err == nil {
		t.Error("a long poll without a deadline is not bounded by the client's timeout")
	}
	if hc.Timeout != timeout {
		t.Errorf("the caller's HTTP client was changed: %v", hc.Timeout)
	}
}

// TestValueChangeValuesAsksForTheSubscribedIDs: without ids the CCU answers
// for "sysvars", whatever the client was registered for.
func TestValueChangeValuesAsksForTheSubscribedIDs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		ids  []string
		want any
	}{{[]string{"950", "1234"}, "950,1234"}, {nil, nil}} {
		var got any
		srv := newTestServer(t, map[string]func(envelope) any{
			MethodValueChangeSubscribe: func(envelope) any { return okResult(map[string]any{"client": "7"}) },
			MethodValueChangeGetValues: func(env envelope) any {
				got = env.Params["ids"]
				return okResult(map[string]any{"changes": []any{}, "lost": 0})
			},
		})
		c, _ := NewClient(srv.URL)
		sub, err := c.SubscribeValueChanges(context.Background(), ValueChangeOptions{IDs: tc.ids})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.ValueChangeValues(context.Background(), sub); err != nil || got != tc.want {
			t.Errorf("ids %v: sent %v, %v", tc.ids, got, err)
		}
		srv.Close()
	}
}
