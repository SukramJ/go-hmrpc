// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package proc_test

import (
	"context"
	"errors"
	"reflect"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/proc"
	"sukramj.dev/go-hmrpc/value"
)

// recorder is a Caller that records the last call and answers with result
// or err.
type recorder struct {
	method string
	params []value.Value
	result value.Value
	err    error
}

func (r *recorder) Call(_ context.Context, method string, params ...value.Value) (value.Value, error) {
	r.method, r.params = method, params
	return r.result, r.err
}

func str(s string) value.Value { return value.String(s) }

func strct(kv ...any) value.Struct {
	var s value.Struct
	for i := 0; i < len(kv); i += 2 {
		v, err := value.Of(kv[i+1])
		if err != nil {
			panic(err)
		}
		s.Members = append(s.Members, value.Member{Name: kv[i].(string), Value: v})
	}
	return s
}

// call is one typed method: how to invoke it, the wire call it must send,
// a well-formed answer and what it decodes to, and an answer of the wrong
// shape (nil when every answer is accepted).
type call struct {
	name   string
	invoke func(context.Context, *proc.Client) (any, error) // any: each method's own result type
	method string
	params []value.Value
	answer value.Value
	want   any // any: compared with reflect.DeepEqual against invoke's result
	bad    value.Value
}

var ok = struct{}{}

func noResult(err error) (any, error) { return ok, err }

func calls() []call {
	dd := strct("ADDRESS", "ABC0000001", "TYPE", "HM-X", "VERSION", 3)
	ddWant := proc.DeviceDescription{Address: "ABC0000001", Type: "HM-X", Version: 3, Raw: dd}
	set := strct("STATE", true)
	return []call{
		{"Init", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.Init(ctx, "http://h:1/", "id"))
		}, "init", []value.Value{str("http://h:1/"), str("id")}, str(""), ok, nil},
		{
			"Deinit", func(ctx context.Context, p *proc.Client) (any, error) { return noResult(p.Deinit(ctx, "http://h:1/")) },
			"init",
			[]value.Value{str("http://h:1/")},
			str(""), ok, nil,
		},
		{
			"Ping", func(ctx context.Context, p *proc.Client) (any, error) { return noResult(p.Ping(ctx, "me")) },
			"ping",
			[]value.Value{str("me")},
			value.Bool(true), ok, value.Int(1),
		},
		{
			"ListDevices", func(ctx context.Context, p *proc.Client) (any, error) { return p.ListDevices(ctx) },
			"listDevices", nil,
			value.Array{dd},
			[]proc.DeviceDescription{ddWant},
			dd,
		},
		{
			"ListTeams", func(ctx context.Context, p *proc.Client) (any, error) { return p.ListTeams(ctx) },
			"listTeams", nil,
			value.Array{},
			[]proc.DeviceDescription{},
			str(""),
		},
		{
			"GetDeviceDescription", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetDeviceDescription(ctx, "A") },
			"getDeviceDescription",
			[]value.Value{str("A")},
			dd, ddWant,
			value.Array{},
		},
		{"DeleteDevice", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.DeleteDevice(ctx, "A", proc.DeleteReset|proc.DeleteDefer))
		}, "deleteDevice", []value.Value{str("A"), value.Int(5)}, str(""), ok, nil},
		{
			"AbortDeleteDevice", func(ctx context.Context, p *proc.Client) (any, error) { return noResult(p.AbortDeleteDevice(ctx, "A")) },
			"abortDeleteDevice",
			[]value.Value{str("A")},
			str(""), ok, nil,
		},
		{
			"AddDevice", func(ctx context.Context, p *proc.Client) (any, error) { return p.AddDevice(ctx, "SER") },
			"addDevice",
			[]value.Value{str("SER")},
			dd, ddWant, value.Bool(true),
		},
		{"AddDeviceWithMode", func(ctx context.Context, p *proc.Client) (any, error) {
			return p.AddDeviceWithMode(ctx, "SER", proc.InstallPushDefaultConfig)
		}, "addDevice", []value.Value{str("SER"), value.Int(2)}, dd, ddWant, value.Bool(true)},
		{
			"ListReplaceableDevices", func(ctx context.Context, p *proc.Client) (any, error) { return p.ListReplaceableDevices(ctx, "N") },
			"listReplaceableDevices",
			[]value.Value{str("N")},
			value.Array{dd},
			[]proc.DeviceDescription{ddWant},
			value.Array{str("x")},
		},
		{"ListReplaceableDevicesLevel", func(ctx context.Context, p *proc.Client) (any, error) {
			return p.ListReplaceableDevicesLevel(ctx, "N", proc.ReplaceTypeMatch)
		}, "listReplaceableDevices", []value.Value{str("N"), value.Int(1)}, value.Array{}, []proc.DeviceDescription{}, nil},
		{
			"ReplaceDevice", func(ctx context.Context, p *proc.Client) (any, error) { return p.ReplaceDevice(ctx, "O", "N") },
			"replaceDevice",
			[]value.Value{str("O"), str("N")},
			value.Bool(true), true, value.Int(1),
		},
		{
			"UpdateFirmware", func(ctx context.Context, p *proc.Client) (any, error) { return p.UpdateFirmware(ctx, "A") },
			"updateFirmware",
			[]value.Value{str("A")},
			value.Array{value.Bool(true)},
			true,
			value.Array{},
		},
		{"RefreshDeployedDeviceFirmwareList", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.RefreshDeployedDeviceFirmwareList(ctx))
		}, "refreshDeployedDeviceFirmwareList", nil, str(""), ok, nil},
		{
			"ClearConfigCache", func(ctx context.Context, p *proc.Client) (any, error) { return noResult(p.ClearConfigCache(ctx, "A")) },
			"clearConfigCache",
			[]value.Value{str("A")},
			str(""), ok, nil,
		},
		{"RestoreConfigToDevice", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.RestoreConfigToDevice(ctx, "A"))
		}, "restoreConfigToDevice", []value.Value{str("A")}, str(""), ok, nil},
		{"AddVirtualDeviceInstance", func(ctx context.Context, p *proc.Client) (any, error) {
			return p.AddVirtualDeviceInstance(ctx, []byte{1, 255})
		}, "addVirtualDeviceInstance", []value.Value{value.Array{value.Int(1), value.Int(255)}}, value.Bool(false), false, str("")},
		{
			"SearchDevices", func(ctx context.Context, p *proc.Client) (any, error) { return p.SearchDevices(ctx) },
			"searchDevices", nil, value.Int(2), 2, value.Bool(true),
		},
		{"GetParamsetDescription", func(ctx context.Context, p *proc.Client) (any, error) {
			return p.GetParamsetDescription(ctx, "A:1", "VALUES")
		}, "getParamsetDescription", []value.Value{str("A:1"), str("VALUES")}, value.Struct{}, proc.ParamsetDescription{Parameters: []proc.ParameterDescription{}}, value.Array{}},
		{
			"GetParamsetID", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetParamsetID(ctx, "A:1", "MASTER") },
			"getParamsetId",
			[]value.Value{str("A:1"), str("MASTER")},
			str("id"), "id", value.Int(0),
		},
		{
			"GetParamset", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetParamset(ctx, "A:1", "VALUES") },
			"getParamset",
			[]value.Value{str("A:1"), str("VALUES")},
			set, set,
			value.Array{},
		},
		{"GetParamsetMode", func(ctx context.Context, p *proc.Client) (any, error) {
			return p.GetParamsetMode(ctx, "A:1", "VALUES", 1)
		}, "getParamset", []value.Value{str("A:1"), str("VALUES"), value.Int(1)}, set, set, str("")},
		{"PutParamset", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.PutParamset(ctx, "A:1", "MASTER", set))
		}, "putParamset", []value.Value{str("A:1"), str("MASTER"), set}, str(""), ok, nil},
		{"PutParamsetRxMode", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.PutParamsetRxMode(ctx, "A:1", "MASTER", set, proc.RxModeBurst))
		}, "putParamset", []value.Value{str("A:1"), str("MASTER"), set, str("BURST")}, str(""), ok, nil},
		{
			"GetValue", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetValue(ctx, "A:1", "STATE") },
			"getValue",
			[]value.Value{str("A:1"), str("STATE")},
			value.Bool(true), value.Bool(true), nil,
		},
		{
			"GetValueMode", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetValueMode(ctx, "A:1", "STATE", 1) },
			"getValue",
			[]value.Value{str("A:1"), str("STATE"), value.Int(1)},
			value.Int(3), value.Int(3), nil,
		},
		{"SetValue", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.SetValue(ctx, "A:1", "LEVEL", value.Double(0.5)))
		}, "setValue", []value.Value{str("A:1"), str("LEVEL"), value.Double(0.5)}, str(""), ok, nil},
		{"SetValueRxMode", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.SetValueRxMode(ctx, "A:1", "STATE", value.Bool(true), proc.RxModeWakeup))
		}, "setValue", []value.Value{str("A:1"), str("STATE"), value.Bool(true), str("WAKEUP")}, str(""), ok, nil},
		{"DetermineParameter", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.DetermineParameter(ctx, "A:1", "MASTER", "P"))
		}, "determineParameter", []value.Value{str("A:1"), str("MASTER"), str("P")}, str(""), ok, nil},
		{"ReportValueUsage", func(ctx context.Context, p *proc.Client) (any, error) {
			return p.ReportValueUsage(ctx, "A:1", "STATE", 2)
		}, "reportValueUsage", []value.Value{str("A:1"), str("STATE"), value.Int(2)}, value.Bool(false), false, value.Int(0)},
		{"GetLinks", func(ctx context.Context, p *proc.Client) (any, error) {
			return p.GetLinks(ctx, "", proc.GetLinksSenderParamset|proc.GetLinksReceiverDescription)
		}, "getLinks", []value.Value{str(""), value.Int(0x12)}, value.Array{}, []proc.Link{}, str("")},
		{
			"GetLinkPeers", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetLinkPeers(ctx, "A:1") },
			"getLinkPeers",
			[]value.Value{str("A:1")},
			value.Array{str("B:2")},
			[]string{"B:2"},
			value.Array{value.Int(1)},
		},
		{
			"GetLinkInfo", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetLinkInfo(ctx, "A:1", "B:2") },
			"getLinkInfo",
			[]value.Value{str("A:1"), str("B:2")},
			strct("NAME", "n", "DESCRIPTION", "d"),
			proc.LinkInfo{Name: "n", Description: "d", Raw: strct("NAME", "n", "DESCRIPTION", "d")},
			value.Array{str("n"), str("d")},
		},
		{"SetLinkInfo", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.SetLinkInfo(ctx, "A:1", "B:2", "n", "d"))
		}, "setLinkInfo", []value.Value{str("A:1"), str("B:2"), str("n"), str("d")}, str(""), ok, nil},
		{
			"AddLink", func(ctx context.Context, p *proc.Client) (any, error) { return noResult(p.AddLink(ctx, "A:1", "B:2")) },
			"addLink",
			[]value.Value{str("A:1"), str("B:2")},
			str(""), ok, nil,
		},
		{"AddLinkWithInfo", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.AddLinkWithInfo(ctx, "A:1", "B:2", "n", "d"))
		}, "addLink", []value.Value{str("A:1"), str("B:2"), str("n"), str("d")}, str(""), ok, nil},
		{
			"RemoveLink", func(ctx context.Context, p *proc.Client) (any, error) {
				return noResult(p.RemoveLink(ctx, "A:1", "B:2"))
			},
			"removeLink",
			[]value.Value{str("A:1"), str("B:2")},
			str(""), ok, nil,
		},
		{"ActivateLinkParamset", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.ActivateLinkParamset(ctx, "A:1", "B:2", true))
		}, "activateLinkParamset", []value.Value{str("A:1"), str("B:2"), value.Bool(true)}, str(""), ok, nil},
		{
			"SetTeam", func(ctx context.Context, p *proc.Client) (any, error) { return noResult(p.SetTeam(ctx, "A:1", "")) },
			"setTeam",
			[]value.Value{str("A:1"), str("")},
			str(""), ok, nil,
		},
		{
			"GetInstallMode", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetInstallMode(ctx) },
			"getInstallMode", nil, value.Int(42), 42, str("42"),
		},
		{
			"SetInstallMode", func(ctx context.Context, p *proc.Client) (any, error) {
				return noResult(p.SetInstallMode(ctx, true, 60))
			},
			"setInstallMode",
			[]value.Value{value.Bool(true), value.Int(60)},
			str(""), ok, nil,
		},
		{"SetInstallModeWithMode", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.SetInstallModeWithMode(ctx, true, 60, proc.InstallNormal))
		}, "setInstallMode", []value.Value{value.Bool(true), value.Int(60), value.Int(1)}, str(""), ok, nil},
		{"SetInstallModeForSerial", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.SetInstallModeForSerial(ctx, 60, "SER"))
		}, "setInstallMode", []value.Value{value.Bool(true), value.Int(60), str("SER")}, str(""), ok, nil},
		{
			"GetKeyMismatchDevice", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetKeyMismatchDevice(ctx, true) },
			"getKeyMismatchDevice",
			[]value.Value{value.Bool(true)},
			str("SER"), "SER", value.Bool(false),
		},
		{
			"ListBidcosInterfaces", func(ctx context.Context, p *proc.Client) (any, error) { return p.ListBidcosInterfaces(ctx) },
			"listBidcosInterfaces", nil,
			value.Array{},
			[]proc.BidcosInterface{},
			value.Array{str("x")},
		},
		{"SetBidcosInterface", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.SetBidcosInterface(ctx, "A", "I", false))
		}, "setBidcosInterface", []value.Value{str("A"), str("I"), value.Bool(false)}, str(""), ok, nil},
		{
			"SetInterfaceClock", func(ctx context.Context, p *proc.Client) (any, error) { return p.SetInterfaceClock(ctx, 1000, 60) },
			"setInterfaceClock",
			[]value.Value{value.Int(1000), value.Int(60)},
			value.Bool(true), true, str(""),
		},
		{"SetRFLGWInfoLED", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.SetRFLGWInfoLED(ctx, proc.LEDBlinkSlow))
		}, "setRFLGWInfoLED", []value.Value{value.Int(2)}, str(""), ok, nil},
		{
			"GetLGWStatus", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetLGWStatus(ctx) },
			"getLGWStatus", nil, strct("SERIAL", "S", "CONNECTED", true),
			proc.LGWStatus{Serial: "S", Connected: true, Raw: strct("SERIAL", "S", "CONNECTED", true)},
			value.Array{},
		},
		{
			"RSSIInfo", func(ctx context.Context, p *proc.Client) (any, error) { return p.RSSIInfo(ctx) },
			"rssiInfo", nil, set, set,
			value.Array{},
		},
		{
			"GetServiceMessages", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetServiceMessages(ctx) },
			"getServiceMessages", nil,
			value.Array{value.Array{str("A:0"), str("UNREACH"), value.Bool(true)}},
			[]proc.ServiceMessage{{Address: "A:0", ID: "UNREACH", Value: value.Bool(true), Raw: value.Array{str("A:0"), str("UNREACH"), value.Bool(true)}}},
			str("x"),
		},
		{
			"GetMetadata", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetMetadata(ctx, "A", "D") },
			"getMetadata",
			[]value.Value{str("A"), str("D")},
			value.Int(1), value.Int(1), nil,
		},
		{"SetMetadata", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.SetMetadata(ctx, "A", "D", value.Int(1)))
		}, "setMetadata", []value.Value{str("A"), str("D"), value.Int(1)}, str(""), ok, nil},
		{
			"GetAllMetadata", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetAllMetadata(ctx, "A") },
			"getAllMetadata",
			[]value.Value{str("A")},
			set, set, str(""),
		},
		{
			"GetVolatileMetadata", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetVolatileMetadata(ctx, "D") },
			"getVolatileMetadata",
			[]value.Value{str("D")},
			str("v"), str("v"), nil,
		},
		{
			"HasVolatileMetadata", func(ctx context.Context, p *proc.Client) (any, error) { return p.HasVolatileMetadata(ctx, "D") },
			"hasVolatileMetadata",
			[]value.Value{str("D")},
			value.Bool(true), true, value.Int(1),
		},
		{"SetVolatileMetadata", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.SetVolatileMetadata(ctx, "D", str("v")))
		}, "setVolatileMetadata", []value.Value{str("D"), str("v")}, str(""), ok, nil},
		{"DeleteVolatileMetadata", func(ctx context.Context, p *proc.Client) (any, error) {
			return noResult(p.DeleteVolatileMetadata(ctx, "D"))
		}, "deleteVolatileMetadata", []value.Value{str("D")}, str(""), ok, nil},
		{
			"GetVersion", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetVersion(ctx) },
			"getVersion", nil, str("1.0"), "1.0", value.Int(1),
		},
		{
			"GetLogLevel", func(ctx context.Context, p *proc.Client) (any, error) { return p.GetLogLevel(ctx) },
			"logLevel", nil, value.Int(2), 2, str("2"),
		},
		{
			"SetLogLevel", func(ctx context.Context, p *proc.Client) (any, error) { return p.SetLogLevel(ctx, 4) },
			"logLevel",
			[]value.Value{value.Int(4)},
			value.Int(4), 4, str("4"),
		},
		{
			"ListMethods", func(ctx context.Context, p *proc.Client) (any, error) { return p.ListMethods(ctx) },
			"system.listMethods", nil,
			value.Array{str("ping")},
			[]string{"ping"},
			str("ping"),
		},
		{
			"MethodHelp", func(ctx context.Context, p *proc.Client) (any, error) { return p.MethodHelp(ctx, "ping") },
			"system.methodHelp",
			[]value.Value{str("ping")},
			str(""), "",
			value.Array{},
		},
	}
}

// TestEveryMethodSendsItsArguments checks the wire method and argument list
// of every typed method and the decoding of a well-formed answer.
func TestEveryMethodSendsItsArguments(t *testing.T) {
	for _, c := range calls() {
		r := &recorder{result: c.answer}
		got, err := c.invoke(context.Background(), proc.New(r))
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		if r.method != c.method || !reflect.DeepEqual(r.params, c.params) {
			t.Errorf("%s sent %s%v, want %s%v", c.name, r.method, r.params, c.method, c.params)
		}
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s decoded %#v, want %#v", c.name, got, c.want)
		}
	}
}

// TestCallerErrorsAreReturnedUnchanged checks that every method returns the
// Caller's error itself, not a wrapped copy.
func TestCallerErrorsAreReturnedUnchanged(t *testing.T) {
	sentinel := &hmrpc.Fault{Code: -2, Message: "Invalid device"}
	for _, c := range calls() {
		r := &recorder{err: sentinel}
		_, err := c.invoke(context.Background(), proc.New(r))
		if err != sentinel { //nolint:errorlint // identity is the property under test
			t.Errorf("%s returned %v, want the Caller's error", c.name, err)
		}
	}
}

// TestWrongShapeIsMalformed checks that an answer of the wrong shape is an
// error wrapping hmrpc.ErrMalformed.
func TestWrongShapeIsMalformed(t *testing.T) {
	for _, c := range calls() {
		if c.bad == nil {
			continue
		}
		r := &recorder{result: c.bad}
		_, err := c.invoke(context.Background(), proc.New(r))
		if !errors.Is(err, hmrpc.ErrMalformed) {
			t.Errorf("%s with %s answered %v, want ErrMalformed", c.name, value.Format(c.bad), err)
		}
	}
}
