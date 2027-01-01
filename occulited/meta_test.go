// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"testing"
	"time"

	"sukramj.dev/go-hmrpc/occulited"
)

const (
	lampRef   = "BidCos-RF.VCU0000321"
	lampChRef = "BidCos-RF.VCU0000321:1"
	lampChURL = "BidCos-RF.VCU0000321%3A1"
)

const metaSnapshot = `{"format":1,"revision":12,"objects":{"` + lampChRef + `":{"name":"Floor lamp switch",` +
	`"enums":["room/eg/living"],"meta":{"app":{"icon":"floor-lamp"}}},"` + lampRef + `":{"name":"Floor lamp","orphaned":true}},` +
	`"enums":{"room":{"name":{"en":"Rooms"},"tree":[{"id":"eg","name":"Ground floor","children":[{"id":"living","name":"Living room","icon":"sofa"}]},{"id":"og","name":"Upstairs"}]}}}`

func TestMetaReads(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"GET /api/meta/v1/snapshot":             answer(http.StatusOK, metaSnapshot),
		"GET /api/meta/v1/objects/" + lampChURL: answer(http.StatusOK, `{"revision":12,"ref":"`+lampChRef+`","object":{"name":"Floor lamp switch"}}`),
		"GET /api/meta/v1/objects":              answer(http.StatusOK, `{"revision":12,"objects":{"`+lampChRef+`":{"name":"Floor lamp switch"}}}`),
		"GET /api/meta/v1/enums":                answer(http.StatusOK, `{"revision":12,"enums":{"function":{"name":{"en":"Functions"},"tree":[]}}}`),
		"GET /api/meta/v1/enums/room/tree":      answer(http.StatusOK, `{"revision":12,"enum":"room","name":{"en":"Rooms"},"tree":[{"id":"eg","name":"EG"},{"id":"og","name":"OG"}]}`),
		"GET /api/meta/v1/objects/BidCos-RF.NOPE": answer(http.StatusNotFound,
			`{"error":"unknown-object","message":"no such object"}`),
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	snap, err := c.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	lamp, ok := snap.Objects[lampChRef]
	if snap.Format != 1 || snap.Revision != 12 || !ok || lamp.Name != "Floor lamp switch" || len(snap.Enums["room"].Tree) != 2 ||
		!snap.Objects[lampRef].Orphaned || snap.Enums["room"].Tree[0].Children[0].Icon != "sofa" {
		t.Fatalf("snapshot %+v", snap)
	}
	if string(lamp.Meta["app"]) != `{"icon":"floor-lamp"}` {
		t.Errorf("meta %s", lamp.Meta["app"])
	}
	obj, err := c.Object(ctx, lampChRef)
	if err != nil || obj.Ref != lampChRef || obj.Object.Name != lamp.Name {
		t.Errorf("Object %+v %v", obj, err)
	}
	notOrphaned := false
	page, err := c.Objects(ctx, occulited.ObjectsQuery{Enum: "room/eg", Orphaned: &notOrphaned})
	if err != nil || len(page.Objects) != 1 {
		t.Errorf("Objects(room/eg) %d %v", len(page.Objects), err)
	}
	if q := b.last(t).query; q != "enum=room%2Feg&orphaned=false" {
		t.Errorf("objects query %q", q)
	}
	enums, err := c.Enums(ctx)
	if err != nil || enums.Enums["function"].Name["en"] != "Functions" {
		t.Errorf("Enums %+v %v", enums, err)
	}
	tree, err := c.EnumTree(ctx, "room")
	if err != nil || tree.Enum != "room" || len(tree.Tree) != 2 {
		t.Errorf("EnumTree %+v %v", tree, err)
	}
	_, err = c.Object(ctx, "BidCos-RF.NOPE")
	var apiErr *occulited.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != occulited.CodeUnknownObject || !errors.Is(err, occulited.ErrUnknownObject) {
		t.Errorf("unknown object: %v", err)
	}
}

// revisionAnswer answers a write the way the store does: 200 with the
// revision, or 304 with the revision only in the ETag.
func revisionAnswer(status, rev int) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if status == http.StatusNotModified {
			w.Header().Set("ETag", `W/"`+strconv.Itoa(rev)+`"`)
			w.WriteHeader(http.StatusNotModified)
			return
		}
		writeJSON(w, status, `{"revision":`+strconv.Itoa(rev)+`}`)
	}
}

func TestMetaObjectWrites(t *testing.T) {
	t.Parallel()
	objPath := "/api/meta/v1/objects/" + lampChURL
	b := newBox(t, map[string]http.HandlerFunc{
		"PATCH " + objPath:               revisionAnswer(http.StatusOK, 13),
		"PUT " + objPath:                 revisionAnswer(http.StatusNotModified, 13),
		"DELETE " + objPath:              revisionAnswer(http.StatusOK, 15),
		"POST /api/meta/v1/objects:bulk": revisionAnswer(http.StatusCreated, 14),
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	name := "Reading lamp"
	m, err := c.PatchObject(ctx, lampChRef, occulited.ObjectPatch{Name: &name}, occulited.WriteOptions{})
	if err != nil || !m.Changed || m.Revision != 13 {
		t.Fatalf("patch %+v %v", m, err)
	}
	if r := b.last(t); r.body != `{"name":"Reading lamp"}` || r.ifMatch != "" || r.contentType != "application/json" {
		t.Errorf("patch request %+v", r)
	}
	rev := 13
	again, err := c.PutObject(ctx, lampChRef, occulited.ObjectWrite{Name: name, Enums: []string{"room/og"}}, occulited.WriteOptions{IfMatch: &rev})
	if err != nil || again.Changed || again.Revision != 13 {
		t.Errorf("unchanged put %+v %v", again, err)
	}
	if r := b.last(t); r.ifMatch != "13" || r.body != `{"name":"Reading lamp","enums":["room/og"]}` {
		t.Errorf("put request %+v", r)
	}
	m, err = c.Bulk(ctx, occulited.BulkRequest{
		Set:    map[string]occulited.ObjectPatch{lampRef: {Meta: map[string]json.RawMessage{"app": json.RawMessage(`{"x":1}`)}}},
		Delete: []string{"HmIP-RF.VCU2128127:1"},
	}, occulited.WriteOptions{})
	if err != nil || !m.Changed || m.Revision != 14 {
		t.Errorf("bulk %+v %v", m, err)
	}
	if r := b.last(t); r.body != `{"set":{"`+lampRef+`":{"meta":{"app":{"x":1}}}},"delete":["HmIP-RF.VCU2128127:1"]}` {
		t.Errorf("bulk body %s", r.body)
	}
	if m, err = c.DeleteObject(ctx, lampChRef, occulited.WriteOptions{}); err != nil || !m.Changed || m.Revision != 15 {
		t.Errorf("delete %+v %v", m, err)
	}
	if r := b.last(t); r.body != "{}" || r.length != "2" {
		t.Errorf("delete request %+v", r)
	}
}

func TestMetaWriteRefusalsAndBrokenAnswers(t *testing.T) {
	t.Parallel()
	objPath := "/api/meta/v1/objects/" + lampChURL
	b := newBox(t, map[string]http.HandlerFunc{
		"PATCH " + objPath: answer(http.StatusConflict, `{"error":"revision-conflict","message":"the store is at 14"}`),
		"PUT " + objPath: func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotModified)
		},
		"DELETE " + objPath: answer(http.StatusOK, `{"ok":true}`),
		"POST /api/meta/v1/objects:bulk": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("ETag", `"twelve"`)
			w.WriteHeader(http.StatusNotModified)
		},
		"POST /api/meta/v1/enums": answer(http.StatusOK, `{"revision":`),
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	stale := 12
	name := "x"
	if _, err := c.PatchObject(ctx, lampChRef, occulited.ObjectPatch{Name: &name}, occulited.WriteOptions{IfMatch: &stale}); !errors.Is(err, occulited.ErrRevisionConflict) {
		t.Errorf("stale If-Match: %v", err)
	}
	if _, err := c.PutObject(ctx, lampChRef, occulited.ObjectWrite{Name: name}, occulited.WriteOptions{}); !errors.Is(err, occulited.ErrProtocol) {
		t.Errorf("304 without ETag: %v", err)
	}
	if _, err := c.Bulk(ctx, occulited.BulkRequest{}, occulited.WriteOptions{}); !errors.Is(err, occulited.ErrProtocol) {
		t.Errorf("304 with a non-revision ETag: %v", err)
	}
	if _, err := c.DeleteObject(ctx, lampChRef, occulited.WriteOptions{}); !errors.Is(err, occulited.ErrProtocol) {
		t.Errorf("answer without revision: %v", err)
	}
	if _, err := c.CreateEnum(ctx, "floor", nil, occulited.WriteOptions{}); !errors.Is(err, occulited.ErrProtocol) {
		t.Errorf("truncated answer: %v", err)
	}
	unencodable := occulited.ObjectWrite{Meta: map[string]json.RawMessage{"app": json.RawMessage(`{`)}}
	if _, err := c.PutObject(ctx, lampChRef, unencodable, occulited.WriteOptions{}); err == nil {
		t.Error("an unencodable body was sent")
	}
}

func TestMetaEnumAndNodeWrites(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"POST /api/meta/v1/enums":                            revisionAnswer(http.StatusCreated, 1),
		"PATCH /api/meta/v1/enums/floor":                     revisionAnswer(http.StatusOK, 2),
		"DELETE /api/meta/v1/enums/floor":                    revisionAnswer(http.StatusOK, 3),
		"POST /api/meta/v1/enums/room/nodes":                 revisionAnswer(http.StatusCreated, 4),
		"PATCH /api/meta/v1/enums/room/nodes/keller/work%20": revisionAnswer(http.StatusOK, 5),
		"DELETE /api/meta/v1/enums/room/nodes/eg":            answer(http.StatusConflict, `{"error":"has-members","message":"x","detail":{"members":["a"]}}`),
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	no := occulited.WriteOptions{}
	if m, err := c.CreateEnum(ctx, "floor", map[string]string{"en": "Floors"}, no); err != nil || m.Revision != 1 {
		t.Fatalf("CreateEnum: %+v %v", m, err)
	}
	if r := b.last(t); r.body != `{"id":"floor","name":{"en":"Floors"}}` {
		t.Errorf("create enum body %s", r.body)
	}
	if _, err := c.PatchEnum(ctx, "floor", map[string]string{"en": "Levels"}, no); err != nil || b.last(t).body != `{"name":{"en":"Levels"}}` {
		t.Errorf("PatchEnum: %v %s", err, b.last(t).body)
	}
	parent := "room/keller"
	pos := 0
	if _, err := c.CreateNode(ctx, "room", occulited.NodeCreate{Parent: &parent, ID: "work ", Name: "Workshop", Position: &pos}, no); err != nil {
		t.Fatalf("CreateNode: %v", err)
	}
	if r := b.last(t); r.body != `{"parent":"room/keller","id":"work ","name":"Workshop","position":0}` {
		t.Errorf("create node body %s", r.body)
	}
	if _, err := c.PatchNode(ctx, "room", "keller/work ", occulited.NodePatch{Move: true}, no); err != nil || b.last(t).body != `{"parent":null}` {
		t.Errorf("PatchNode move to root: %v %s", err, b.last(t).body)
	}
	_, err := c.DeleteNode(ctx, "room", "eg", false, no)
	var apiErr *occulited.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != "has-members" || string(apiErr.Detail) != `{"members":["a"]}` || b.last(t).query != "" {
		t.Errorf("delete with members: %v", err)
	}
	b.handle("DELETE /api/meta/v1/enums/room/nodes/eg", revisionAnswer(http.StatusOK, 6))
	if _, err := c.DeleteNode(ctx, "room", "eg", true, no); err != nil || b.last(t).query != "members=detach" {
		t.Errorf("delete detach: %v %q", err, b.last(t).query)
	}
	if _, err := c.DeleteEnum(ctx, "floor", false, no); err != nil {
		t.Errorf("DeleteEnum: %v", err)
	}
}

func TestNodePatchRendersParent(t *testing.T) {
	t.Parallel()
	name := "x"
	for _, tc := range []struct {
		p    occulited.NodePatch
		want string
	}{
		{occulited.NodePatch{Name: &name}, `{"name":"x"}`},
		{occulited.NodePatch{Move: true}, `{"parent":null}`},
		{occulited.NodePatch{Move: true, Parent: "room/eg"}, `{"parent":"room/eg"}`},
	} {
		b, err := json.Marshal(tc.p)
		if err != nil || string(b) != tc.want {
			t.Errorf("%+v → %s %v, want %s", tc.p, b, err, tc.want)
		}
	}
	if got := occulited.EscapeRef("BidCos-RF.JEQ0230153:1"); got != "BidCos-RF.JEQ0230153%3A1" {
		t.Errorf("EscapeRef %q", got)
	}
}

func waitMeta(t *testing.T, s *occulited.MetaStream, kind occulited.MetaKind) occulited.MetaMessage {
	t.Helper()
	deadline := time.After(waitMsg)
	for {
		select {
		case m, ok := <-s.Messages():
			if !ok {
				t.Fatal("meta stream closed")
			}
			if m.Kind == kind {
				return m
			}
		case <-deadline:
			t.Fatalf("no %s in time", kind)
		}
	}
}

func TestMetaStreamDeliversChangesAndResumes(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	c := newClient(t, b.URL(), testToken)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := c.MetaEvents(ctx, occulited.MetaStreamOptions{Backoff: fastBackoff()})
	if _, ok := s.Revision(); ok {
		t.Error("a revision before any event")
	}
	conn := b.accept(t)
	if conn.req.URL.Path != "/api/meta/v1/events/sse" || conn.req.URL.RawQuery != "" {
		t.Fatalf("stream request %s", conn.req.URL)
	}
	conn.send(t, ": connected\n\ndata: {\"revision\":20,\"kind\":\"object.updated\",\"ref\":\""+lampRef+"\",\"value\":{\"name\":\"A\"}}\n\n"+
		"data: {\"revision\":20,\"kind\":\"enum.updated\",\"enum\":\"room\"}\n\n")
	waitMeta(t, s, occulited.MetaOpen)
	if m := waitMeta(t, s, occulited.MetaComment); m.Comment != "connected" {
		t.Errorf("comment %q", m.Comment)
	}
	ev := waitMeta(t, s, occulited.MetaChange)
	if ev.Event.Kind != "object.updated" || ev.Event.Ref != lampRef || ev.Event.Revision != 20 || len(ev.Data) == 0 {
		t.Fatalf("change %+v", ev.Event)
	}
	waitMeta(t, s, occulited.MetaChange)
	if rev, ok := s.Revision(); !ok || rev != 20 {
		t.Errorf("revision %d %v", rev, ok)
	}
	conn.close()
	if m := waitMeta(t, s, occulited.MetaClosed); !errors.Is(m.Err, occulited.ErrStreamEnded) {
		t.Errorf("closed with %v", m.Err)
	}
	conn = b.accept(t)
	// The box does not say that revision 20 has no third event.
	if conn.req.URL.RawQuery != "since=19" {
		t.Fatalf("reconnect query %q", conn.req.URL.RawQuery)
	}
	conn.send(t, "data: {\"revision\":3,\"kind\":\"resync\"}\n\n")
	rs := waitMeta(t, s, occulited.MetaResync)
	if rev, ok := s.Revision(); rs.Event.Revision != 3 || !ok || rev != 3 {
		t.Errorf("resync %+v moved the revision to %d", rs.Event, rev)
	}
	conn.send(t, "data: {\"revision\":2,\"kind\":\"object.deleted\"}\n\n")
	waitMeta(t, s, occulited.MetaChange)
	if rev, _ := s.Revision(); rev != 3 {
		t.Errorf("an older revision moved the held one back to %d", rev)
	}
	conn.send(t, "data: nope\n\n")
	if m := waitMeta(t, s, occulited.MetaClosed); !errors.Is(m.Err, occulited.ErrProtocol) {
		t.Errorf("a broken frame closed with %v", m.Err)
	}
}

// A revision counts as whole once two heartbeats in a row followed it, and a
// resume then repeats nothing.
func TestMetaStreamResumesAfterAWholeRevision(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	s := newClient(t, b.URL(), testToken).MetaEvents(t.Context(), occulited.MetaStreamOptions{Backoff: fastBackoff()})
	const change = "data: {\"revision\":8,\"kind\":\"enum.updated\",\"enum\":\"room\"}\n\n"
	conn := b.accept(t)
	conn.send(t, change+": ping\n\n"+change+": ping\n\n")
	for range 2 {
		waitMeta(t, s, occulited.MetaChange)
		waitMeta(t, s, occulited.MetaComment)
	}
	conn.close()
	conn = b.accept(t)
	if q := conn.req.URL.RawQuery; q != "since=7" {
		t.Errorf("after one heartbeat %q, want the revision again", q)
	}
	conn.send(t, change+": ping\n\n: ping\n\n")
	waitMeta(t, s, occulited.MetaChange)
	waitMeta(t, s, occulited.MetaComment)
	waitMeta(t, s, occulited.MetaComment)
	conn.close()
	if q := b.accept(t).req.URL.RawQuery; q != "since=8" {
		t.Errorf("after two heartbeats %q", q)
	}
	if rev, _ := s.Revision(); rev != 8 {
		t.Errorf("revision %d", rev)
	}
}

func TestMetaStreamStartsAtSince(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	since := 7
	s := newClient(t, b.URL(), testToken).MetaEvents(t.Context(), occulited.MetaStreamOptions{Since: &since, Backoff: fastBackoff(), Buffer: 2})
	if rev, ok := s.Revision(); !ok || rev != 7 {
		t.Errorf("starting revision %d %v", rev, ok)
	}
	if q := b.accept(t).req.URL.RawQuery; q != "since=7" {
		t.Errorf("query %q", q)
	}
}

func TestMetaStreamHeartbeatTimeout(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	s := newClient(t, b.URL(), testToken).MetaEvents(t.Context(), occulited.MetaStreamOptions{HeartbeatTimeout: 150 * time.Millisecond, Backoff: fastBackoff()})
	b.accept(t)
	m := waitMeta(t, s, occulited.MetaClosed)
	if !errors.Is(m.Err, occulited.ErrHeartbeatTimeout) {
		t.Errorf("closed with %v", m.Err)
	}
}

func TestMetaStreamRefusedAndStopped(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	b.setRefuse(func(w http.ResponseWriter, _ *http.Request) bool {
		writeJSON(w, http.StatusForbidden, `{"error":"forbidden","scope":"meta:read"}`)
		return true
	})
	ctx, cancel := context.WithCancel(context.Background())
	s := newClient(t, b.URL(), testToken).MetaEvents(ctx, occulited.MetaStreamOptions{Backoff: fastBackoff()})
	m := waitMeta(t, s, occulited.MetaClosed)
	var sm *occulited.ScopeMissingError
	if !errors.As(m.Err, &sm) || sm.Scope != "meta:read" {
		t.Errorf("closed with %v", m.Err)
	}
	cancel()
	select {
	case <-s.Done():
	case <-time.After(waitMsg):
		t.Fatal("reader did not stop")
	}
}

// TestMetaStreamStopsWhileTheConsumerIsAway: a reader blocked on a full
// channel stops when its context ends, before and after the open.
func TestMetaStreamStopsWhileTheConsumerIsAway(t *testing.T) {
	t.Parallel()
	b := newSSEBox(t)
	c := newClient(t, b.URL(), testToken)
	for _, script := range []string{"", "data: {\"revision\":1,\"kind\":\"import\"}\n\ndata: {\"revision\":2,\"kind\":\"import\"}\n\n"} {
		ctx, cancel := context.WithCancel(context.Background())
		s := c.MetaEvents(ctx, occulited.MetaStreamOptions{Buffer: 1})
		conn := b.accept(t)
		if script != "" {
			conn.send(t, script)
		} else {
			// Fill the one slot with the open, so the next send blocks.
			conn.send(t, ": a\n\n: b\n\n")
		}
		time.Sleep(50 * time.Millisecond)
		cancel()
		select {
		case <-s.Done():
		case <-time.After(waitMsg):
			t.Fatal("reader did not stop")
		}
	}
}
