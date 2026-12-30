// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/occulited"
)

func openEvents(t *testing.T, c *occulited.Client, opts occulited.EventsOptions) *occulited.Stream {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	if opts.Backoff == (occulited.Backoff{}) {
		opts.Backoff = fastBackoff()
	}
	s := c.Events(ctx, opts)
	t.Cleanup(func() {
		cancel()
		<-s.Done()
	})
	return s
}

// nextMsg returns the next message that is not a comment or open.
func nextMsg(t *testing.T, s *occulited.Stream) occulited.Message {
	t.Helper()
	deadline := time.After(waitMsg)
	for {
		select {
		case m, ok := <-s.Messages():
			if !ok {
				t.Fatal("stream closed")
			}
			if m.Kind == occulited.KindComment || m.Kind == occulited.KindOpen {
				continue
			}
			return m
		case <-deadline:
			t.Fatal("no message in time")
		}
	}
}

// waitKind skips messages until one of kind arrives.
func waitKind(t *testing.T, s *occulited.Stream, kind occulited.Kind) occulited.Message {
	t.Helper()
	deadline := time.After(waitMsg)
	for {
		select {
		case m, ok := <-s.Messages():
			if !ok {
				t.Fatal("stream closed")
			}
			if m.Kind == kind {
				return m
			}
		case <-deadline:
			t.Fatalf("no %s message in time", kind)
		}
	}
}

// helloFrame is the box's first frame of a connection at boot-seq.
func helloFrame(boot, seq string) string {
	return "id: " + boot + "-" + seq + "\nevent: hello\ndata: {\"boot_id\":\"" + boot + "\",\"seq\":" + seq +
		",\"interfaces\":[{\"name\":\"BidCos-RF\",\"url\":\"xmlrpc://127.0.0.1:2001\",\"state\":\"up\",\"registered\":true}," +
		"{\"name\":\"HmIP-RF\",\"state\":\"silent\"},{\"name\":\"VirtualDevices\",\"state\":\"down\"}]," +
		"\"buffer\":{\"seconds\":600,\"events\":5000}}\n\n"
}

// eventFrame is a live datapoint event of the switch channel.
func eventFrame(id, value string) string {
	return "id: " + id + "\nevent: event\ndata: {\"interface\":\"BidCos-RF\",\"address\":\"" + switchChannel +
		"\",\"key\":\"STATE\",\"value\":" + value + ",\"ts\":\"2026-11-30T10:00:00Z\",\"batch\":7,\"confirmed\":true}\n\n"
}

func TestEventsHelloThenEvent(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	s := openEvents(t, newClient(t, b.URL(), testToken), occulited.EventsOptions{})
	conn := b.accept(t)
	if conn.req.URL.Path != "/api/rpc/v1/events" || conn.req.Header.Get("Accept") != "text/event-stream" ||
		conn.req.Header.Get("Authorization") != "Bearer "+testToken || conn.req.Header.Get("Last-Event-ID") != "" {
		t.Fatalf("stream request %s %v", conn.req.URL, conn.req.Header)
	}
	conn.send(t, ": connected\n\n"+helloFrame("0123456789abcdef", "41")+eventFrame("0123456789abcdef-42", "true")+": ping\n\n")

	if m := <-s.Messages(); m.Kind != occulited.KindOpen {
		t.Fatalf("first message %+v, want open", m)
	}
	if m := <-s.Messages(); m.Kind != occulited.KindComment || m.Comment != "connected" {
		t.Fatalf("second message %+v, want the connected comment", m)
	}
	hello := nextMsg(t, s)
	if hello.Kind != occulited.KindHello || hello.Hello.BootID != "0123456789abcdef" || hello.Hello.Seq != 41 ||
		hello.ID != "0123456789abcdef-41" {
		t.Fatalf("hello %s id %q", hello.Data, hello.ID)
	}
	if len(hello.Hello.Interfaces) != 3 || hello.Hello.Buffer.Events != 5000 || !hello.Hello.Interfaces[0].Registered {
		t.Errorf("hello data %+v", hello.Hello)
	}
	ev := nextMsg(t, s)
	if ev.Kind != occulited.KindEvent || ev.Type != "event" || ev.Event.Address != switchChannel || ev.Event.Key != "STATE" ||
		string(ev.Event.Value) != "true" || ev.Event.TS.IsZero() || ev.Event.Batch != 7 || !ev.Event.Confirmed {
		t.Fatalf("event %+v %+v", ev, ev.Event)
	}
	if s.Position() != ev.ID || ev.ID != "0123456789abcdef-42" {
		t.Errorf("position %q, event id %q", s.Position(), ev.ID)
	}
	if m := waitKind(t, s, occulited.KindComment); m.Comment != "ping" {
		t.Errorf("heartbeat comment %q", m.Comment)
	}
}

func TestEventsSendsFiltersAndDecodesEveryKind(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	s := openEvents(t, newClient(t, b.URL(), testToken), occulited.EventsOptions{
		Interfaces: []string{bidcosRF, hmipRF}, Types: []string{"event", "newDevices"},
		Addresses: []string{"VCU0000321"}, Keys: []string{"STATE"}, Devices: true, Buffer: 4,
	})
	conn := b.accept(t)
	query := conn.req.URL.RawQuery
	for _, want := range []string{"interface=BidCos-RF%2CHmIP-RF", "type=event%2CnewDevices", "address=VCU0000321", "key=STATE", "devices=1"} {
		if !strings.Contains(query, want) {
			t.Errorf("query %q lacks %q", query, want)
		}
	}
	conn.send(t, helloFrame("b", "1")+
		"event: newDevices\ndata: {\"interface\":\"BidCos-RF\",\"devices\":[{\"ADDRESS\":\"VCU0000321\"}]}\n\n"+
		"id: b-2\nevent: newDevices\ndata: {\"interface\":\"BidCos-RF\",\"addresses\":[\"VCU0000322\"]}\n\n"+
		"id: b-3\nevent: deleteDevices\ndata: {\"interface\":\"BidCos-RF\",\"addresses\":[\"VCU0000322\"]}\n\n"+
		"id: b-4\nevent: updateDevice\ndata: {\"interface\":\"HmIP-RF\",\"addresses\":[\"X\"],\"hint\":1}\n\n"+
		"id: b-5\nevent: replaceDevice\ndata: {\"interface\":\"HmIP-RF\",\"addresses\":[\"A\",\"B\"],\"old\":\"A\",\"new\":\"B\"}\n\n"+
		"id: b-6\nevent: readdedDevice\ndata: {\"interface\":\"HmIP-RF\",\"addresses\":[\"A\"]}\n\n"+
		"id: b-7\nevent: state\ndata: {\"interface\":\"HmIP-RF\",\"address\":\"A:1\",\"datapoint\":\"LEVEL\",\"value\":0.5,\"source\":\"sweep\"}\n\n"+
		"id: b-8\nevent: interface\ndata: {\"interface\":\"HmIP-RF\",\"state\":\"restarted\"}\n\n"+
		"id: b-9\nevent: firmware\ndata: {\"interface\":\"HmIP-RF\",\"address\":\"A\",\"update_state\":\"READY_FOR_UPDATE\"}\n\n"+
		"id: b-10\nevent: shiny\ndata: {\"x\":1}\n\n"+
		"id: b-11\ndata: {\"y\":2}\n\n")

	waitKind(t, s, occulited.KindHello)
	snap := nextMsg(t, s)
	if snap.Kind != occulited.KindNewDevices || !snap.Devices.IsSnapshot() || snap.ID != "" || snap.Devices.Interface != bidcosRF {
		t.Errorf("devices snapshot %+v %+v", snap, snap.Devices)
	}
	if m := nextMsg(t, s); m.Kind != occulited.KindNewDevices || m.Devices.IsSnapshot() || m.Devices.Addresses[0] != "VCU0000322" {
		t.Errorf("live newDevices %+v", m)
	}
	if m := nextMsg(t, s); m.Kind != occulited.KindDeleteDevices {
		t.Errorf("deleteDevices %+v", m)
	}
	if m := nextMsg(t, s); m.Kind != occulited.KindUpdateDevice || m.Devices.Hint == nil || *m.Devices.Hint != 1 {
		t.Errorf("updateDevice %+v", m)
	}
	if m := nextMsg(t, s); m.Kind != occulited.KindReplaceDevice || m.Devices.Old != "A" || m.Devices.New != "B" {
		t.Errorf("replaceDevice %+v", m)
	}
	if m := nextMsg(t, s); m.Kind != occulited.KindReaddedDevice {
		t.Errorf("readdedDevice %+v", m)
	}
	if m := nextMsg(t, s); m.Kind != occulited.KindState || m.State.Datapoint != "LEVEL" || string(m.State.Value) != "0.5" || m.State.Source != "sweep" {
		t.Errorf("state %+v", m)
	}
	if m := nextMsg(t, s); m.Kind != occulited.KindInterface || m.Interface.State != "restarted" {
		t.Errorf("interface %+v", m)
	}
	if m := nextMsg(t, s); m.Kind != occulited.KindFirmware || m.Firmware.UpdateState != "READY_FOR_UPDATE" {
		t.Errorf("firmware %+v", m)
	}
	if m := nextMsg(t, s); m.Kind != occulited.KindUnknown || m.Type != "shiny" || string(m.Data) != `{"x":1}` {
		t.Errorf("unknown type %+v", m)
	}
	if m := nextMsg(t, s); m.Kind != occulited.KindUnknown || m.Type != "message" || m.ID != "b-11" {
		t.Errorf("unnamed frame %+v", m)
	}
	if s.Position() != "b-11" {
		t.Errorf("position %q", s.Position())
	}
}

// TestEventsResumeAfterDrop reconnects with the held position, drops the
// replayed message it already delivered and delivers the rest.
func TestEventsResumeAfterDrop(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	s := openEvents(t, newClient(t, b.URL(), testToken), occulited.EventsOptions{})
	conn := b.accept(t)
	conn.send(t, helloFrame("boot", "1")+eventFrame("boot-2", "true"))
	first := waitKind(t, s, occulited.KindEvent)
	conn.close()
	closed := waitKind(t, s, occulited.KindClosed)
	if !errors.Is(closed.Err, occulited.ErrStreamEnded) || closed.RetryIn <= 0 {
		t.Errorf("closed with %v, retry in %v", closed.Err, closed.RetryIn)
	}

	conn = b.accept(t)
	if got := conn.req.Header.Get("Last-Event-ID"); got != first.ID {
		t.Fatalf("resumed from %q, want %q", got, first.ID)
	}
	conn.send(t, helloFrame("boot", "4")+eventFrame("boot-2", "true")+eventFrame("boot-3", "false")+eventFrame("boot-4", "true"))
	waitKind(t, s, occulited.KindHello)
	a, c := nextMsg(t, s), nextMsg(t, s)
	if a.ID != "boot-3" || string(a.Event.Value) != "false" || c.ID != "boot-4" {
		t.Errorf("replay %s %s", a.ID, c.ID)
	}
	if s.Position() != "boot-4" || s.Duplicates() != 1 {
		t.Errorf("position %q, %d duplicates", s.Position(), s.Duplicates())
	}
}

// TestEventsResyncMovesThePosition: a resync after a boot or a gap moves
// the position to the connection's hello; an overflow keeps it, because
// a resume may still replay what the queue dropped.
func TestEventsResyncMovesThePosition(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	s := openEvents(t, newClient(t, b.URL(), testToken), occulited.EventsOptions{LastEventID: "old-9"})
	conn := b.accept(t)
	if got := conn.req.Header.Get("Last-Event-ID"); got != "old-9" {
		t.Fatalf("resumed from %q", got)
	}
	conn.send(t, helloFrame("new", "3")+"event: resync\ndata: {\"reason\":\"boot\"}\n\n"+eventFrame("new-4", "true"))
	waitKind(t, s, occulited.KindHello)
	rs := nextMsg(t, s)
	if rs.Kind != occulited.KindResync || rs.Resync.Reason != occulited.ResyncBoot || rs.ID != "" {
		t.Fatalf("after hello %+v", rs)
	}
	waitKind(t, s, occulited.KindEvent)
	if s.Position() != "new-4" {
		t.Errorf("position %q", s.Position())
	}
	conn.close()
	waitKind(t, s, occulited.KindClosed)

	conn = b.accept(t)
	conn.send(t, helloFrame("new", "9")+"event: resync\ndata: {\"reason\":\"overflow\"}\n\n")
	if rs := waitKind(t, s, occulited.KindResync); rs.Resync.Reason != occulited.ResyncOverflow {
		t.Fatalf("resync %+v", rs.Resync)
	}
	if s.Position() != "new-4" {
		t.Errorf("position after an overflow %q, want it held", s.Position())
	}
	conn.close()
	waitKind(t, s, occulited.KindClosed)

	conn = b.accept(t)
	conn.send(t, helloFrame("new", "20")+"event: resync\ndata: {\"reason\":\"gap\"}\n\n")
	waitKind(t, s, occulited.KindResync)
	if s.Position() != "new-20" {
		t.Errorf("position after a gap %q, want the hello's", s.Position())
	}
}

// TestEventsRefusesProtocolViolations: every rule the resume logic relies
// on ends the connection with ErrProtocol when the box breaks it.
func TestEventsRefusesProtocolViolations(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	s := openEvents(t, newClient(t, b.URL(), testToken), occulited.EventsOptions{})
	for _, tc := range []struct{ name, script string }{
		{"event before hello", eventFrame("a-1", "true")},
		{"hello without id", "event: hello\ndata: {}\n\n"},
		{"hello id shape", "id: nope\nevent: hello\ndata: {}\n\n"},
		{"hello data", "id: a-1\nevent: hello\ndata: [\n\n"},
		{"second hello", helloFrame("a", "1") + helloFrame("a", "2")},
		{"resync with id", helloFrame("a", "1") + "id: a-2\nevent: resync\ndata: {\"reason\":\"gap\"}\n\n"},
		{"resync data", helloFrame("a", "1") + "event: resync\ndata: nope\n\n"},
		{"event id shape", helloFrame("a", "1") + eventFrame("a-x", "true")},
		{"event data", helloFrame("a", "1") + "id: a-2\nevent: event\ndata: {\n\n"},
		{"hello id with a control character", "id: a\x01-1\nevent: hello\ndata: {\"boot_id\":\"a\",\"seq\":1}\n\n"},
		{"overlong hello id", helloFrame(strings.Repeat("a", 200), "1")},
		{"endless frame", strings.Repeat("data: x\n", occulited.DefaultMaxLine/8)},
		{"endless line", "data: " + strings.Repeat("x", occulited.DefaultMaxLine+1)},
	} {
		conn := b.accept(t)
		conn.send(t, tc.script)
		if m := waitKind(t, s, occulited.KindClosed); !errors.Is(m.Err, occulited.ErrProtocol) {
			t.Errorf("%s: closed with %v, want ErrProtocol", tc.name, m.Err)
		}
	}
}

// TestEventsConnectsWithAnUnusableStartingID: a starting id that no box made is
// not sent as it is; the box still learns of a resume, so its answer is the
// resync and not a silent new start.
func TestEventsConnectsWithAnUnusableStartingID(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"a\x01-1", strings.Repeat("a", 70000) + "-1"} {
		b := newSSEBox(t)
		openEvents(t, newClient(t, b.URL(), testToken), occulited.EventsOptions{LastEventID: id})
		if got := b.accept(t).req.Header.Get("Last-Event-ID"); got != "-" {
			t.Errorf("Last-Event-ID %.40q, want \"-\"", got)
		}
	}
}

func TestEventsHeartbeatTimeout(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	s := openEvents(t, newClient(t, b.URL(), testToken), occulited.EventsOptions{HeartbeatTimeout: 100 * time.Millisecond})
	b.accept(t).send(t, helloFrame("a", "1"))
	if m := waitKind(t, s, occulited.KindClosed); !errors.Is(m.Err, occulited.ErrHeartbeatTimeout) {
		t.Errorf("closed with %v", m.Err)
	}
	// The reader comes back after the silence.
	b.accept(t)
}

func TestEventsClassifiesRefusedConnections(t *testing.T) {
	t.Parallel()
	bo := fastBackoff()
	for _, tc := range []struct {
		name   string
		status int
		hdr    map[string]string
		body   string
		check  func(occulited.Message) bool
	}{
		{"401", 401, nil, `{"error":"unauthenticated"}`, func(m occulited.Message) bool {
			return errors.Is(m.Err, hmrpc.ErrAuthFailure) && m.RetryIn == bo.Unauthorized
		}},
		{"403", 403, nil, `{"error":"forbidden","scope":"rpc:read"}`, func(m occulited.Message) bool {
			var sm *occulited.ScopeMissingError
			return errors.As(m.Err, &sm) && sm.Scope == "rpc:read" && m.RetryIn == bo.Unauthorized
		}},
		{"503", 503, map[string]string{"Retry-After": "5"}, `{"error":"starting"}`, func(m occulited.Message) bool {
			return errors.Is(m.Err, hmrpc.ErrNoConnection) && m.RetryIn == 5*time.Second
		}},
		{"429", 429, nil, `{"error":"too-many-streams"}`, func(m occulited.Message) bool {
			return errors.Is(m.Err, occulited.ErrTooManyStreams) && m.RetryIn == bo.TooManyStreams
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := newSSEBox(t)
			b.setRefuse(func(w http.ResponseWriter, _ *http.Request) bool {
				for k, v := range tc.hdr {
					w.Header().Set(k, v)
				}
				writeJSON(w, tc.status, tc.body)
				return true
			})
			s := openEvents(t, newClient(t, b.URL(), testToken), occulited.EventsOptions{Backoff: bo})
			if m := waitKind(t, s, occulited.KindClosed); !tc.check(m) {
				t.Errorf("closed with %v, retry in %v", m.Err, m.RetryIn)
			}
		})
	}
}

func TestEventsUnreachableBoxIsANoConnection(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	u := b.URL()
	b.srv.Close()
	s := openEvents(t, newClient(t, u, testToken), occulited.EventsOptions{})
	if m := waitKind(t, s, occulited.KindClosed); !errors.Is(m.Err, hmrpc.ErrNoConnection) {
		t.Errorf("closed with %v", m.Err)
	}
}

func TestEventsStopsWithTheContext(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	c := newClient(t, b.URL(), testToken)
	ctx, cancel := context.WithCancel(context.Background())
	s := c.Events(ctx, occulited.EventsOptions{Buffer: 1})
	b.accept(t).send(t, helloFrame("a", "1"))
	waitKind(t, s, occulited.KindHello)
	cancel()
	select {
	case <-s.Done():
	case <-time.After(waitMsg):
		t.Fatal("reader did not stop")
	}
	for range s.Messages() {
		// drain: the channel must be closed
	}
}

// TestEventsStopsWhileTheConsumerIsAway: a reader blocked on a full
// channel stops when its context ends, during delivery and during the
// reconnect wait.
func TestEventsStopsWhileTheConsumerIsAway(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	c := newClient(t, b.URL(), testToken)
	ctx, cancel := context.WithCancel(context.Background())
	s := c.Events(ctx, occulited.EventsOptions{Buffer: 1, Backoff: occulited.Backoff{Initial: time.Hour, Max: time.Hour}})
	conn := b.accept(t)
	conn.send(t, helloFrame("a", "1")+eventFrame("a-2", "true")+eventFrame("a-3", "true"))
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case <-s.Done():
	case <-time.After(waitMsg):
		t.Fatal("reader did not stop")
	}

	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()
	s2 := c.Events(ctx2, occulited.EventsOptions{Backoff: occulited.Backoff{Initial: time.Hour, Max: time.Hour, Jitter: 0.01}})
	b.accept(t).close()
	waitKind(t, s2, occulited.KindClosed)
	cancel2()
	select {
	case <-s2.Done():
	case <-time.After(waitMsg):
		t.Fatal("reader did not stop during the reconnect wait")
	}
}

func TestBackoffDelay(t *testing.T) {
	t.Parallel()
	b := occulited.Backoff{Initial: time.Second, Max: 8 * time.Second, Jitter: 0.2, Unauthorized: time.Minute, TooManyStreams: 30 * time.Second, Starting: 5 * time.Second}
	generic := errors.New("x")
	for failures, want := range map[int]time.Duration{0: time.Second, 1: time.Second, 2: 2 * time.Second, 3: 4 * time.Second, 10: 8 * time.Second} {
		d := b.Delay(generic, failures)
		if d < want*8/10 || d > want*12/10 {
			t.Errorf("failure %d: %v, want %v ±20 %%", failures, d, want)
		}
	}
	cases := map[*occulited.APIError]time.Duration{
		{Status: http.StatusUnauthorized}:                                                           time.Minute,
		{Status: http.StatusForbidden, Scope: "rpc:read"}:                                           time.Minute,
		{Status: http.StatusTooManyRequests, Code: "too-many-streams"}:                              30 * time.Second,
		{Status: http.StatusTooManyRequests, Code: "too-many-streams", RetryAfter: 7 * time.Second}: 7 * time.Second,
		{Status: http.StatusServiceUnavailable, Code: "starting"}:                                   5 * time.Second,
		{Status: http.StatusServiceUnavailable, Code: "starting", RetryAfter: 9 * time.Second}:      9 * time.Second,
	}
	for e, want := range cases {
		if got := b.Delay(e, 3); got != want {
			t.Errorf("%+v: %v, want %v", e, got, want)
		}
	}
	// The box's own request for patience has an upper bound: Max, or the
	// default Max where the policy's is shorter.
	for _, code := range []occulited.APIError{
		{Status: http.StatusServiceUnavailable, Code: "starting", RetryAfter: 24 * time.Hour},
		{Status: http.StatusTooManyRequests, Code: "too-many-streams", RetryAfter: 24 * time.Hour},
	} {
		if got := b.Delay(&code, 1); got != time.Minute {
			t.Errorf("Retry-After of a day with %+v: %v, want 1m", b, got)
		}
		if got := (occulited.Backoff{Max: time.Hour}).Delay(&code, 1); got != time.Hour {
			t.Errorf("Retry-After of a day with a Max of an hour: %v", got)
		}
	}
	if d := (occulited.Backoff{}).Delay(generic, 1); d < 800*time.Millisecond || d > 1200*time.Millisecond {
		t.Errorf("default first delay %v", d)
	}
	if d := (occulited.Backoff{Jitter: 2}).Delay(generic, 1); d < 800*time.Millisecond || d > 1200*time.Millisecond {
		t.Errorf("an out-of-range jitter is not replaced by the default: %v", d)
	}
	if d := (occulited.Backoff{Initial: time.Second, Jitter: 0}).Delay(generic, 2); d != 2*time.Second {
		t.Errorf("zero jitter %v, want exactly 2 s", d)
	}
	if got := occulited.DefaultBackoff(); got.Max != time.Minute || got.Starting != 5*time.Second {
		t.Errorf("default policy %+v", got)
	}
}

func TestStateAndInterfaces(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"GET /api/rpc/v1/state": answer(http.StatusOK, `{"entries":[{"interface":"BidCos-RF","address":"`+switchChannel+
			`","datapoint":"STATE","value":true,"ts":"2026-11-30T10:00:00Z","confirmed":true,"source":"event"}],`+
			`"total":1,"unconfirmed":0,"next":"","event_id":"boot-12"}`),
		"GET /api/rpc/v1/interfaces": answer(http.StatusOK, `[{"name":"BidCos-RF","protocol":"xmlrpc","url_path":"/api/rpc/v1/xmlrpc/BidCos-RF","running":true},`+
			`{"name":"HmIP-RF","protocol":"xmlrpc","url_path":"/api/rpc/v1/xmlrpc/HmIP-RF","running":false},`+
			`{"name":"Logic","protocol":"xmlrpc","url_path":"/api/rpc/v1/xmlrpc/Logic","running":true,"addon":"logic"}]`),
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	page, err := c.State(ctx, occulited.StateQuery{Interface: bidcosRF, Datapoint: "STATE", Limit: 10, After: "cur"})
	if err != nil || len(page.Entries) != 1 || page.EventID != "boot-12" || !page.Entries[0].Confirmed || string(page.Entries[0].Value) != "true" {
		t.Errorf("state page %+v %v", page, err)
	}
	if q := b.last(t).query; q != "after=cur&datapoint=STATE&interface=BidCos-RF&limit=10" {
		t.Errorf("state query %q", q)
	}
	ifs, err := c.Interfaces(ctx)
	if err != nil || len(ifs) != 3 || ifs[0].Name != bidcosRF || !ifs[0].Running || ifs[1].Running || ifs[0].URLPath != "/api/rpc/v1/xmlrpc/BidCos-RF" {
		t.Fatalf("interfaces %+v %v", ifs, err)
	}
	for _, in := range ifs[:2] {
		if in.Addon != "" || in.IsAddon() {
			t.Errorf("radio interface %s carries add-on marker %q", in.Name, in.Addon)
		}
	}
	if logic := ifs[2]; logic.Name != "Logic" || logic.Addon != "logic" || !logic.IsAddon() || !logic.Running {
		t.Errorf("add-on interface %+v", logic)
	}
}
