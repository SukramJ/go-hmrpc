// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"sukramj.dev/go-hmrpc/occulited"
)

func TestSystemReads(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"GET /api/system/v1/health": answer(http.StatusOK, `{"ok":true,"version":"1.0.0","release":"2026.11","base":"3.89","uptime_s":42,"meta":{"revision":12,"recovered":false}}`),
		"GET /api/system/v1/status": answer(http.StatusOK, `{"hostname":"box","timezone":"Europe/Berlin","occulited_version":"1.0.0","extra":{"a":1}}`),
		"GET /api/system/v1/time":   answer(http.StatusOK, `{"tz":"Europe/Berlin","zone":"CET","ntp_servers":["pool.ntp.org"],"has_ntp":true,"now":"2026-11-30T10:00:00+01:00"}`),
		"GET /api/system/v1/service-messages": answer(http.StatusOK, `{"count":1,"messages":[{"interface":"HmIP-RF","address":"VCU2128127",`+
			`"channel":"0","key":"LOW_BAT","value":true,"since":"2026-09-26T10:00:00Z","seen":"event","type":"warning"}]}`),
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	h, err := c.Health(ctx)
	if err != nil || !h.OK || h.Release != "2026.11" || h.UptimeS != 42 || h.Meta.Revision != 12 {
		t.Errorf("health %+v %v", h, err)
	}
	st, err := c.Status(ctx)
	if err != nil || st.Hostname != "box" || st.Timezone == "" || !bytes.Contains(st.Raw, []byte(`"extra"`)) {
		t.Errorf("status %+v %v", st, err)
	}
	tm, err := c.Time(ctx)
	if err != nil || tm.Zone != "CET" || !tm.HasNTP || len(tm.Raw) == 0 {
		t.Errorf("time %+v %v", tm, err)
	}
	sm, err := c.ServiceMessages(ctx)
	if err != nil || sm.Count != 1 || sm.Messages[0].Key != "LOW_BAT" || sm.Messages[0].Since.IsZero() {
		t.Errorf("service messages %+v %v", sm, err)
	}
}

// TestRawAnswersRefuseBrokenDocuments: an answer kept whole must still be
// the documented object, and a refusal reaches the caller unchanged.
func TestRawAnswersRefuseBrokenDocuments(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"GET /api/system/v1/status":               answer(http.StatusOK, `[1,2]`),
		"POST /api/system/v1/system-update/check": answer(http.StatusOK, `"text"`),
		"GET /api/system/v1/time":                 answer(http.StatusForbidden, `{"error":"forbidden","scope":"system:read"}`),
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	if _, err := c.Status(ctx); !errors.Is(err, occulited.ErrProtocol) {
		t.Errorf("status array: %v", err)
	}
	if _, err := c.CheckSystemUpdate(ctx); !errors.Is(err, occulited.ErrProtocol) {
		t.Errorf("check string: %v", err)
	}
	var sm *occulited.ScopeMissingError
	if _, err := c.Time(ctx); !errors.As(err, &sm) || sm.Operation != "GET /api/system/v1/time" {
		t.Errorf("time without scope: %v", err)
	}
	b.handle("POST /api/system/v1/system-update/check", answer(http.StatusConflict, `{"error":"busy"}`))
	if _, err := c.CheckSystemUpdate(ctx); err == nil {
		t.Error("a busy check succeeded")
	}
}

func TestSystemUpdateFlow(t *testing.T) {
	t.Parallel()
	b := newBox(t, map[string]http.HandlerFunc{
		"GET /api/system/v1/system-update":           answer(http.StatusOK, `{"running":{"version":"3.89","lite":"1.0.0"},"staged":null,"feed":null,"container":"none"}`),
		"POST /api/system/v1/system-update/install":  answer(http.StatusConflict, `{"error":"nothing-staged","message":"no update is staged"}`),
		"POST /api/system/v1/system-update/check":    answer(http.StatusOK, `{"running":{"lite":"1.0.0"},"feed":{"enabled":true,"downloading":false,"available":{"version":"1.1.0","newer":true}}}`),
		"POST /api/system/v1/system-update/download": answer(http.StatusOK, `{"file":"lite-1.1.0.tar","size":10,"kind":"lite","version":"1.1.0"}`),
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	u, err := c.SystemUpdate(ctx)
	if err != nil || u.Running.Lite != "1.0.0" || u.Staged != nil || u.Feed != nil || len(u.Raw) == 0 {
		t.Fatalf("update %+v %v", u, err)
	}
	_, err = c.InstallSystemUpdate(ctx)
	var apiErr *occulited.APIError
	if !errors.As(err, &apiErr) || apiErr.Status != http.StatusConflict {
		t.Errorf("install without staged: %v", err)
	}
	u, err = c.CheckSystemUpdate(ctx)
	if err != nil || u.Feed == nil || u.Feed.Available == nil || !u.Feed.Available.Newer || len(u.Raw) == 0 {
		t.Fatalf("check %+v %v", u, err)
	}
	if r := b.last(t); r.body != "{}" || r.length != "2" {
		t.Errorf("check request %+v", r)
	}
	staged, err := c.DownloadSystemUpdate(ctx)
	if err != nil || staged.Version != "1.1.0" {
		t.Errorf("download %+v %v", staged, err)
	}
	b.handle("POST /api/system/v1/system-update/install", answer(http.StatusOK, `{"message":"applies at the next reboot"}`))
	if ans, err := c.InstallSystemUpdate(ctx); err != nil || !ans.OK || ans.Message == "" {
		t.Errorf("install %+v %v", ans, err)
	}
	b.handle("POST /api/system/v1/system-update/install", answer(http.StatusOK, `{"ok":false}`))
	if ans, err := c.InstallSystemUpdate(ctx); err != nil || ans.OK {
		t.Errorf("install answered ok false: %+v %v", ans, err)
	}
	b.handle("POST /api/system/v1/system-update/download", answer(http.StatusConflict, `{"error":"busy","detail":{"phase":"download"}}`))
	if _, err := c.DownloadSystemUpdate(ctx); !errors.As(err, &apiErr) || apiErr.Code != occulited.CodeBusy {
		t.Errorf("busy download: %v", err)
	}
}

func TestSystemPowerSendsConfirm(t *testing.T) {
	t.Parallel()
	ok := answer(http.StatusOK, `{"ok":true,"message":"x"}`)
	b := newBox(t, map[string]http.HandlerFunc{
		"POST /api/system/v1/reboot": ok, "POST /api/system/v1/halt": ok, "POST /api/system/v1/reboot/recovery": ok,
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	for name, fn := range map[string]func(context.Context) (occulited.PowerAnswer, error){
		"/api/system/v1/reboot": c.Reboot, "/api/system/v1/halt": c.Halt, "/api/system/v1/reboot/recovery": c.RebootRecovery,
	} {
		if ans, err := fn(ctx); err != nil || !ans.OK {
			t.Errorf("%s: %+v %v", name, ans, err)
		}
		if r := b.last(t); r.path != name || r.body != `{"confirm":true}` {
			t.Errorf("%s: request %+v", name, r)
		}
	}
	b.handle("POST /api/system/v1/reboot", answer(http.StatusForbidden, `{"error":"forbidden","message":"the scope power is required","scope":"power"}`))
	_, err := c.Reboot(ctx)
	var sm *occulited.ScopeMissingError
	if !errors.As(err, &sm) || sm.Scope != "power" {
		t.Errorf("reboot without power: %v", err)
	}
}

// restoreBox checks an uploaded archive the way the box does: the upload
// is the multipart field "file", an empty one is corrupt.
func restoreBox(t *testing.T, archive []byte) *box {
	t.Helper()
	return newBox(t, map[string]http.HandlerFunc{
		"GET /api/system/v1/backup": func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Disposition", `attachment; filename="box-2026.sbk"`)
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(archive)
		},
		"POST /api/system/v1/backup/run": answer(http.StatusAccepted, `{"started":true,"instance":"run-1"}`),
		"POST /api/system/v1/restore/check": func(w http.ResponseWriter, r *http.Request) {
			mt, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || mt != "multipart/form-data" {
				writeJSON(w, http.StatusBadRequest, `{"error":"multipart"}`)
				return
			}
			part, err := multipart.NewReader(r.Body, params["boundary"]).NextPart()
			if err != nil || part.FormName() != "file" {
				writeJSON(w, http.StatusBadRequest, `{"error":"no-file"}`)
				return
			}
			got, _ := io.ReadAll(part)
			if len(got) == 0 {
				writeJSON(w, http.StatusUnprocessableEntity, `{"error":"corrupt","message":"empty archive"}`)
				return
			}
			if !bytes.Equal(got, archive) || part.FileName() != "box-2026.sbk" {
				writeJSON(w, http.StatusBadRequest, `{"error":"wrong-upload"}`)
				return
			}
			writeJSON(w, http.StatusOK, `{"file":"upload-1.sbk","check":{"ok":true,"backup_version":"1.0.0","running_version":"1.0.0"},`+
				`"encryption":{"encrypted":false,"created_here":true},"backup":{"kind":"openccu-lite","system":"openccu-lite","version":"1.0.0"}}`)
		},
		"POST /api/system/v1/restore/apply": answer(http.StatusOK, `{"ok":true,"output":"restored","rebooting":true}`),
	})
}

func TestBackupAndRestore(t *testing.T) {
	t.Parallel()
	archive := []byte("archive-bytes")
	b := restoreBox(t, archive)
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	bk, err := c.DownloadBackup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(bk.Body)
	_ = bk.Body.Close()
	if err != nil || !bytes.Equal(data, archive) || bk.FileName != "box-2026.sbk" || bk.Size != int64(len(data)) {
		t.Fatalf("backup %q %d %v", bk.FileName, bk.Size, err)
	}
	run, err := c.RunBackup(ctx, "usb")
	if err != nil || !run.Started || run.Instance != "run-1" || b.last(t).body != `{"target":"usb"}` {
		t.Errorf("run %+v %v", run, err)
	}
	check, err := c.CheckRestore(ctx, "/some/dir/"+bk.FileName, bytes.NewReader(data))
	if err != nil || !check.Check.OK || check.File != "upload-1.sbk" || !check.Encryption.CreatedHere ||
		check.Backup == nil || check.Backup.Kind != occulited.BackupKindLite {
		t.Fatalf("check %+v %v", check, err)
	}
	apply, err := c.ApplyRestore(ctx, occulited.RestoreApplyRequest{File: check.File, Confirm: true})
	if err != nil || !apply.OK || !apply.Rebooting {
		t.Errorf("apply %+v %v", apply, err)
	}
	if r := b.last(t); r.body != `{"file":"upload-1.sbk","confirm":true}` {
		t.Errorf("apply body %s", r.body)
	}
	_, err = c.CheckRestore(ctx, "empty.sbk", strings.NewReader(""))
	var apiErr *occulited.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != "corrupt" {
		t.Errorf("empty archive: %v", err)
	}
	if _, err := c.CheckRestore(ctx, "x.sbk", io.MultiReader(failingReader{})); err == nil || !strings.Contains(err.Error(), "restore upload") {
		t.Errorf("unreadable archive: %v", err)
	}
	b.handle("POST /api/system/v1/restore/apply", answer(http.StatusUnprocessableEntity, `{"error":"not_openccu_lite"}`))
	if _, err := c.ApplyRestore(ctx, occulited.RestoreApplyRequest{File: "x"}); !errors.As(err, &apiErr) || apiErr.Code != occulited.CodeNotOpenCCULite {
		t.Errorf("foreign archive: %v", err)
	}
	b.handle("GET /api/system/v1/backup", answer(http.StatusForbidden, `{"error":"forbidden","scope":"backup"}`))
	if _, err := c.DownloadBackup(ctx); err == nil {
		t.Error("a refused backup download succeeded")
	}
}

func TestGroupsCRUD(t *testing.T) {
	t.Parallel()
	const member = "0000000000AA01:1"
	memberJSON := `{"id":"` + member + `","serial":"` + member + `","type":"SENSOR_WINDOW"}`
	detail := `"id":7,"name":"Upstairs","type":"hmip.heating.group","device":"INT0000007","ref":"VirtualDevices.INT0000007",` +
		`"forbid_single_operation":true,"members":[` + memberJSON + `],"assignable":[],"leftover":[],"types":[{"id":"hmip.heating.group","label":"HmIP"}]`
	b := newBox(t, map[string]http.HandlerFunc{
		"POST /api/system/v1/groups":     answer(http.StatusCreated, `{`+detail+`,"devices_to_configure":[`+memberJSON+`]}`),
		"PUT /api/system/v1/groups/7":    answer(http.StatusOK, `{`+detail+`,"devices_to_configure":[]}`),
		"GET /api/system/v1/groups/7":    answer(http.StatusOK, `{`+detail+`}`),
		"DELETE /api/system/v1/groups/7": answer(http.StatusOK, `{"deleted":7,"former_members":[`+memberJSON+`]}`),
		"GET /api/system/v1/groups/8":    answer(http.StatusNotFound, `{"error":"unknown-group","message":"no group 8"}`),
	})
	c := newClient(t, b.URL(), testToken)
	ctx := context.Background()
	created, err := c.CreateGroup(ctx, occulited.GroupCreate{Name: "Upstairs", Type: "hmip.heating.group"})
	if err != nil || created.ID != 7 || created.Ref != "VirtualDevices."+created.Device ||
		len(created.Members) != 1 || created.Members[0].ID != member || len(created.DevicesToConfigure) != 1 {
		t.Fatalf("create %+v %v", created, err)
	}
	if r := b.last(t); r.body != `{"name":"Upstairs","type":"hmip.heating.group","members":[]}` {
		t.Errorf("create body %s, want an empty member list rather than null", r.body)
	}
	name := "Obergeschoss"
	forbid := true
	upd, err := c.UpdateGroup(ctx, 7, occulited.GroupUpdate{Name: &name, ForbidSingleOperation: &forbid})
	if err != nil || !upd.ForbidSingleOperation {
		t.Errorf("update %+v %v", upd, err)
	}
	if r := b.last(t); r.body != `{"name":"Obergeschoss","forbid_single_operation":true}` {
		t.Errorf("update body %s", r.body)
	}
	got, err := c.Group(ctx, 7)
	if err != nil || len(got.Members) != 1 || got.Members[0] != (occulited.GroupMember{ID: member, Serial: member, Type: "SENSOR_WINDOW"}) {
		t.Errorf("detail %+v %v", got, err)
	}
	del, err := c.DeleteGroup(ctx, 7)
	if err != nil || del.Deleted != 7 || len(del.FormerMembers) != 1 || del.FormerMembers[0].ID != member {
		t.Errorf("delete %+v %v", del, err)
	}
	_, err = c.Group(ctx, 8)
	if !errors.Is(err, occulited.ErrUnknownGroup) {
		t.Errorf("unknown group: %v", err)
	}
}

func TestDispositionFileNameIsReducedToABaseName(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Disposition", `attachment; filename="../../etc/box.sbk.age"`)
		_, _ = io.WriteString(w, "x")
	}))
	defer srv.Close()
	b, err := newClient(t, srv.URL, "t").DownloadBackup(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_ = b.Body.Close()
	if b.FileName != "box.sbk.age" || b.Size != -1 && b.Size != 1 {
		t.Errorf("file name %q size %d", b.FileName, b.Size)
	}
}

func TestBackupTargets(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/system/v1/backup/targets" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, `{"nightly":true,"targets":[{"id":"usb","name":"USB","kind":"usb","enabled":true,`+
			`"state":{"state":"running"},"last_backup":{"at":"2026-09-26T02:00:00Z","ok":false,"state":"failed","error":"full","encrypted":false}}]}`)
	}))
	defer srv.Close()
	bt, err := newClient(t, srv.URL, "t").BackupTargets(context.Background())
	if err != nil || len(bt.Targets) != 1 || bt.Targets[0].State.State != "running" || bt.Targets[0].LastBackup == nil ||
		bt.Targets[0].LastBackup.Error != "full" || !bytes.Contains(bt.Raw, []byte("nightly")) {
		t.Errorf("targets %+v %v", bt, err)
	}
}

// boxGroupsAnswer is the shape a real openccu-lite box answers GET /groups
// and GET /groups/types with (occulited 1.0.0-dev.30; names and addresses
// neutralised): group ids are JSON numbers, and a
// candidate member is an object naming a channel address.
const boxGroupsAnswer = `{"devices_to_configure":[],"groups":[
 {"id":4,"name":"Upstairs","type":"hmip.heating.group","type_label":"HmIP-Heizungssteuerung","device":"INT0000004","ref":"VirtualDevices.INT0000004"},
 {"id":5,"name":"Downstairs","type":"HomeMatic.heating","type_label":"Heating_Control","device":"INT0000005","ref":"VirtualDevices.INT0000005"}]}`

const boxGroupTypesAnswer = `{"types":[
 {"id":"HomeMatic.heating","label":"Heating_Control","assignable":[],"leftover":[]},
 {"id":"hmip.heating.group","label":"HmIP-Heizungssteuerung","assignable":[
  {"id":"0000000000AA01:1","serial":"0000000000AA01:1","type":"SENSOR_WINDOW"}],"leftover":[]}]}`

// TestGroupsDecodeTheBoxShape pins the groups answers to what a real box
// sends. A stand-in that answered string ids let a client decoding them as
// strings pass every test and fail against the first box.
func TestGroupsDecodeTheBoxShape(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/system/v1/groups":
			_, _ = io.WriteString(w, boxGroupsAnswer)
		case "/api/system/v1/groups/types":
			_, _ = io.WriteString(w, boxGroupTypesAnswer)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	c := newClient(t, srv.URL, "t")
	list, err := c.Groups(context.Background())
	if err != nil {
		t.Fatalf("Groups: %v", err)
	}
	if len(list.Groups) != 2 || list.Groups[0].ID != 4 || list.Groups[1].ID != 5 || list.Groups[0].Name != "Upstairs" {
		t.Errorf("groups %+v", list.Groups)
	}
	types, err := c.GroupTypes(context.Background())
	if err != nil || len(types.Types) != 2 || len(types.Types[1].Assignable) != 1 {
		t.Errorf("types %+v %v", types, err)
	}
}

// TestGroupDeleteDecodesTheBoxShape pins DELETE /groups/{id} to what a
// real box answers: "deleted" is the deleted group's
// id as a JSON number, not a flag, so a client decoding a boolean reported
// a failure for a group the box had deleted.
func TestGroupDeleteDecodesTheBoxShape(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/api/system/v1/groups/6" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"deleted":6,"former_members":[]}`)
	}))
	defer srv.Close()
	del, err := newClient(t, srv.URL, "t").DeleteGroup(context.Background(), 6)
	if err != nil {
		t.Fatalf("DeleteGroup: %v", err)
	}
	if del.Deleted != 6 {
		t.Errorf("deleted = %v, want the group id 6", del.Deleted)
	}
}
