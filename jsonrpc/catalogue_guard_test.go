// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from OpenCCU-Base WebUI, Copyright eQ-3 AG and OpenCCU Contributors, Apache-2.0.

package jsonrpc

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"
)

// wrapperCall invokes one typed wrapper of the client with placeholder
// arguments.
type wrapperCall struct {
	// method is the Go method name on *Client.
	method string
	// label tells table rows of the same Go method apart.
	label string
	call  func(ctx context.Context, c *Client) error
}

// wrapperTable lists every typed wrapper of methods.go and rega.go.
var wrapperTable = []wrapperCall{
	{"DeleteSystemVariable", "", func(ctx context.Context, c *Client) error { return c.DeleteSystemVariable(ctx, "v") }},
	{"RenameChannel", "", func(ctx context.Context, c *Client) error { return c.RenameChannel(ctx, "1", "n") }},
	{"RenameDevice", "", func(ctx context.Context, c *Client) error { return c.RenameDevice(ctx, "1", "n") }},
	{"SetLinkInfo", "", func(ctx context.Context, c *Client) error { return c.SetLinkInfo(ctx, "HmIP-RF", "a", "b", "n", "d") }},
	{"SetInstallModeHMIP", "", func(ctx context.Context, c *Client) error {
		return c.SetInstallModeHMIP(ctx, "HmIP-RF", true, 60, "")
	}},
	{"GetDeviceDetails", "", func(ctx context.Context, c *Client) error { _, err := c.GetDeviceDetails(ctx); return err }},
	{"SuppressServiceMessage", "", func(ctx context.Context, c *Client) error {
		return c.SuppressServiceMessage(ctx, "HmIP-RF", "A:1", "ERROR", true)
	}},
	{"InterfaceGetLinks", "", func(ctx context.Context, c *Client) error {
		_, err := c.InterfaceGetLinks(ctx, "HmIP-RF", "A:1", 0)
		return err
	}},
	{"ExecuteProgram", "", func(ctx context.Context, c *Client) error { return c.ExecuteProgram(ctx, "1") }},
	{"GetAllRoomsRaw", "", func(ctx context.Context, c *Client) error { _, err := c.GetAllRoomsRaw(ctx); return err }},
	{"GetAllFunctionsRaw", "", func(ctx context.Context, c *Client) error { _, err := c.GetAllFunctionsRaw(ctx); return err }},
	{"IsInterfacePresent", "", func(ctx context.Context, c *Client) error { _, err := c.IsInterfacePresent(ctx, "HmIP-RF"); return err }},
	{"SetSystemVariableBool", "", func(ctx context.Context, c *Client) error { return c.SetSystemVariableBool(ctx, "v", true) }},
	{"SetSystemVariableFloat", "", func(ctx context.Context, c *Client) error { return c.SetSystemVariableFloat(ctx, "v", 1.5) }},
	{"CreateSystemVariableBool", "", func(ctx context.Context, c *Client) error {
		_, err := c.CreateSystemVariableBool(ctx, "v", true)
		return err
	}},
	{"CreateSystemVariableFloat", "", func(ctx context.Context, c *Client) error {
		_, err := c.CreateSystemVariableFloat(ctx, "v", 0, 10)
		return err
	}},
	{"GetAllSystemVariables", "", func(ctx context.Context, c *Client) error { _, err := c.GetAllSystemVariables(ctx); return err }},
	{"GetAllPrograms", "", func(ctx context.Context, c *Client) error { _, err := c.GetAllPrograms(ctx); return err }},
	{"PutParamset", "", func(ctx context.Context, c *Client) error {
		return c.PutParamset(ctx, "HmIP-RF", "A:1", "MASTER", []map[string]any{{"k": "v"}})
	}},
	{"SetValue", "", func(ctx context.Context, c *Client) error {
		return c.SetValue(ctx, "HmIP-RF", "A:1", "STATE", "bool", true)
	}},
	{"SetSystemVariable", "bool", func(ctx context.Context, c *Client) error { return c.SetSystemVariable(ctx, "v", true) }},
	{"SetSystemVariable", "float", func(ctx context.Context, c *Client) error { return c.SetSystemVariable(ctx, "v", 2.5) }},
	{"GetInstallMode", "", func(ctx context.Context, c *Client) error { _, err := c.GetInstallMode(ctx, "HmIP-RF"); return err }},
	{"ListBidcosInterfaces", "", func(ctx context.Context, c *Client) error {
		_, err := c.ListBidcosInterfaces(ctx, "BidCos-RF")
		return err
	}},
	{"GetSystemVariable", "", func(ctx context.Context, c *Client) error { _, err := c.GetSystemVariable(ctx, "v"); return err }},
	{"GetHTTPSRedirectEnabled", "", func(ctx context.Context, c *Client) error { _, err := c.GetHTTPSRedirectEnabled(ctx); return err }},
	{"GetAuthEnabled", "", func(ctx context.Context, c *Client) error { _, err := c.GetAuthEnabled(ctx); return err }},
	{"ListInterfaces", "", func(ctx context.Context, c *Client) error { _, err := c.ListInterfaces(ctx); return err }},
	{"RunScript", "", func(ctx context.Context, c *Client) error { _, err := c.RunScript(ctx, "Write(1);"); return err }},
}

// uncataloguedWrapper is a typed wrapper of a method the catalogue does not
// list yet, with the ARGUMENTS the method table declares for it.
type uncataloguedWrapper struct {
	wrapperCall
	wire string
	args []string
}

// uncataloguedWrappers are the typed wrappers of methods newer than the
// revision the catalogue is generated from: ValueChange.* are in OpenCCU-Base
// src/webui/www/api/methods.conf:637-663 since 29a8db15 (read at c28a8f20)
// and released since 3.89.15. Once the catalogue is generated from such a
// revision, TestUncataloguedWrappersAreNotInTheCatalogue asks to move the
// rows into wrapperTable.
var uncataloguedWrappers = []uncataloguedWrapper{
	{wrapperCall{"SubscribeValueChanges", "", func(ctx context.Context, c *Client) error {
		_, err := c.SubscribeValueChanges(ctx, ValueChangeOptions{})
		return err
	}}, MethodValueChangeSubscribe, []string{"_session_id_"}},
	{wrapperCall{"PollValueChanges", "", func(ctx context.Context, c *Client) error {
		_, err := c.PollValueChanges(ctx, ValueChangeSubscription{Client: "1", MaxWait: time.Second})
		return err
	}}, MethodValueChangePoll, []string{"_session_id_", "client"}},
	{wrapperCall{"ValueChangeValues", "", func(ctx context.Context, c *Client) error {
		_, err := c.ValueChangeValues(ctx, ValueChangeSubscription{Client: "1", MaxWait: time.Second})
		return err
	}}, MethodValueChangeGetValues, []string{"_session_id_", "client"}},
	{wrapperCall{"UnsubscribeValueChanges", "", func(ctx context.Context, c *Client) error {
		_, err := c.UnsubscribeValueChanges(ctx, ValueChangeSubscription{Client: "1", MaxWait: time.Second})
		return err
	}}, MethodValueChangeUnsubscribe, []string{"_session_id_", "client"}},
}

// nonWrapperMethods are the exported methods of *Client that are not typed
// wrappers of one catalogue method.
var nonWrapperMethods = []string{
	"Call", "Login", "Logout", "Close", "Renew", "EnsureSession", "SessionID", "IsActivated",
	"CheckSupportedMethods", "IsMethodSupported", "RunScriptJSON", "DownloadBackup", "DownloadBackupTo",
}

type wireCall struct {
	method string
	keys   []string
}

// recordingCCU answers every call with a null result and records the method
// and parameter names of each request. Session.login answers with a session.
func recordingCCU(t *testing.T) (srv *httptest.Server, recorded func() []wireCall) {
	t.Helper()
	var (
		mu    sync.Mutex
		calls []wireCall
	)
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var env envelope
		if err := json.Unmarshal(body, &env); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		keys := make([]string, 0, len(env.Params))
		for k := range env.Params {
			keys = append(keys, k)
		}
		mu.Lock()
		calls = append(calls, wireCall{method: env.Method, keys: keys})
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if env.Method == "Session.login" {
			_, _ = w.Write([]byte(`{"result":"sid-1"}`))
			return
		}
		_, _ = w.Write([]byte(`{"result":null}`))
	}))
	t.Cleanup(srv.Close)
	return srv, func() []wireCall {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(calls)
	}
}

// Every typed wrapper must send each argument the method table declares for
// the wire method it calls, and the session when the client has credentials. A
// wrapper that forgets an argument is refused with code 402 on a real CCU,
// which no mock of the wrapper itself would show.
func TestTypedMethodsSendEveryDeclaredArgument(t *testing.T) {
	t.Parallel()
	for _, withCredentials := range []bool{false, true} {
		for _, w := range wrapperTable {
			name := w.method
			if w.label != "" {
				name += "/" + w.label
			}
			if withCredentials {
				name += "/session"
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				srv, recorded := recordingCCU(t)
				var opts []Option
				if withCredentials {
					opts = append(opts, WithCredentials("u", "p"))
				}
				c, err := NewClient(srv.URL, opts...)
				if err != nil {
					t.Fatal(err)
				}
				_ = w.call(t.Context(), c) // decode errors do not matter: only the request is measured

				var sent []wireCall
				for _, rc := range recorded() {
					if rc.method != "Session.login" {
						sent = append(sent, rc)
					}
				}
				if len(sent) != 1 {
					t.Fatalf("%d requests reached the CCU, want exactly 1: %+v", len(sent), sent)
				}
				got := sent[0]
				m, ok := Lookup(got.method)
				if !ok {
					t.Fatalf("wire method %q is not in the catalogue", got.method)
				}
				for _, arg := range m.Args {
					if !slices.Contains(got.keys, arg) {
						t.Errorf("%s sent %v, missing declared argument %q", got.method, got.keys, arg)
					}
				}
				// With credentials every call carries the session, whether or not
				// the method declares it: the dispatcher checks only that declared
				// arguments are present (OpenCCU-Base www/api/homematic.cgi:123-131)
				// and skips the level check for LEVEL NONE (:108), so the extra
				// argument is harmless. Without credentials nothing carries one.
				has := slices.Contains(got.keys, sessionParamKey)
				if has != withCredentials {
					t.Errorf("%s: %s sent = %v, want %v (credentials %v, Method.Session %v)",
						got.method, sessionParamKey, has, withCredentials, withCredentials, m.Session)
				}
			})
		}
	}
}

// A new typed wrapper without a row in wrapperTable would escape the guard
// above; the table must cover every exported method of *Client that is not
// listed as a non-wrapper.
func TestWrapperTableCoversEveryExportedClientMethod(t *testing.T) {
	t.Parallel()
	inTable := map[string]bool{}
	for _, w := range wrapperTable {
		inTable[w.method] = true
	}
	for _, w := range uncataloguedWrappers {
		inTable[w.method] = true
	}
	typ := reflect.TypeFor[*Client]()
	exported := map[string]bool{}
	for i := range typ.NumMethod() {
		name := typ.Method(i).Name
		exported[name] = true
		if !inTable[name] && !slices.Contains(nonWrapperMethods, name) {
			t.Errorf("(*Client).%s is neither in wrapperTable nor in nonWrapperMethods", name)
		}
	}
	for name := range inTable {
		if !exported[name] {
			t.Errorf("wrapperTable names %s, which is not an exported method of *Client", name)
		}
	}
	for _, name := range nonWrapperMethods {
		if !exported[name] {
			t.Errorf("nonWrapperMethods names %s, which is not an exported method of *Client", name)
		}
		if inTable[name] {
			t.Errorf("%s is listed both as a wrapper and as a non-wrapper", name)
		}
	}
}

// An uncatalogued wrapper sends the arguments its method table declares,
// the session included: these methods are LEVEL USER.
func TestUncataloguedWrappersSendTheirArguments(t *testing.T) {
	t.Parallel()
	for _, w := range uncataloguedWrappers {
		t.Run(w.method, func(t *testing.T) {
			t.Parallel()
			srv, recorded := recordingCCU(t)
			c, err := NewClient(srv.URL, WithCredentials("u", "p"))
			if err != nil {
				t.Fatal(err)
			}
			_ = w.call(t.Context(), c)
			var sent []wireCall
			for _, rc := range recorded() {
				if rc.method != "Session.login" {
					sent = append(sent, rc)
				}
			}
			if len(sent) != 1 || sent[0].method != w.wire {
				t.Fatalf("sent %+v, want one %s", sent, w.wire)
			}
			for _, arg := range w.args {
				if !slices.Contains(sent[0].keys, arg) {
					t.Errorf("%s sent %v, missing declared argument %q", w.wire, sent[0].keys, arg)
				}
			}
		})
	}
}

// When a newer revision brings these methods into the catalogue, their rows move
// to wrapperTable, where the catalogue's own arguments are checked.
func TestUncataloguedWrappersAreNotInTheCatalogue(t *testing.T) {
	t.Parallel()
	for _, w := range uncataloguedWrappers {
		if _, ok := Lookup(w.wire); ok {
			t.Errorf("%s is in the catalogue now: move %s into wrapperTable", w.wire, w.method)
		}
	}
}
