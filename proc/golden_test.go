// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package proc_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/hmrpctest"
	"sukramj.dev/go-hmrpc/proc"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// replay is a Caller that serves one captured exchange. It encodes the call
// in the exchange's protocol and requires the bytes to equal the captured
// request, then answers with the captured response, a fault as *hmrpc.Fault.
type replay struct {
	t     *testing.T
	e     hmrpctest.Exchange
	calls int
}

func (r *replay) Call(_ context.Context, method string, params ...value.Value) (value.Value, error) {
	r.t.Helper()
	r.calls++
	want, err := r.e.Request()
	if err != nil {
		r.t.Fatal(err)
	}
	var got []byte
	switch r.e.Protocol {
	case "xmlrpc":
		got, err = xmlrpc.MarshalBytes(&xmlrpc.MethodCall{Method: method, Params: params})
	case "binrpc":
		var b bytes.Buffer
		err = binrpc.WriteRequest(&b, method, params)
		got = b.Bytes()
	default:
		r.t.Fatalf("protocol %s", r.e.Protocol)
	}
	if err != nil {
		r.t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		r.t.Errorf("%s/%s/%s: request differs from the capture\n got %q\nwant %q", r.e.Protocol, r.e.Target, r.e.Name, got, want)
	}
	resp, err := r.e.Response()
	if err != nil {
		r.t.Fatal(err)
	}
	if r.e.Protocol == "xmlrpc" {
		mr, err := xmlrpc.DecodeResponse(bytes.NewReader(resp))
		if err != nil {
			r.t.Fatal(err)
		}
		if mr.Fault != nil {
			return nil, mr.Fault
		}
		return mr.Params[0], nil
	}
	br, err := binrpc.ReadResponse(bytes.NewReader(resp))
	if err != nil {
		r.t.Fatal(err)
	}
	if br.Fault != nil {
		return nil, br.Fault
	}
	return br.Value, nil
}

// golden returns a client that replays the exchange protocol/target/name.
func golden(t *testing.T, protocol, target, name string) (*proc.Client, *replay) {
	t.Helper()
	ex, err := hmrpctest.Exchanges()
	if err != nil {
		t.Fatal(err)
	}
	for i := range ex {
		if e := ex[i]; e.Protocol == protocol && e.Target == target && e.Name == name {
			r := &replay{t: t, e: e}
			return proc.New(r), r
		}
	}
	t.Fatalf("no exchange %s/%s/%s", protocol, target, name)
	return nil, nil
}

// rawKind returns the wire kind of member name, to pin in a test which kind
// a fixture carries.
func rawKind(t *testing.T, s value.Struct, name string) value.Kind {
	t.Helper()
	v, ok := s.Get(name)
	if !ok {
		t.Fatalf("member %s missing", name)
	}
	return v.Kind()
}

func TestRegistrationMatchesTheCaptures(t *testing.T) {
	ctx := context.Background()
	const xmlURL = "http://540.40.9.714:58718/"
	p, r := golden(t, "xmlrpc", "BidCoS-RF", "init_xmlrpc")
	if err := p.Init(ctx, xmlURL, "hmrpc-capture-BidCoS-RF"); err != nil || r.calls != 1 {
		t.Fatalf("Init: %v, %d calls", err, r.calls)
	}
	p, _ = golden(t, "xmlrpc", "BidCoS-RF", "deinit_xmlrpc")
	if err := p.Deinit(ctx, xmlURL); err != nil {
		t.Fatal(err)
	}
	p, _ = golden(t, "xmlrpc", "HmIP-RF", "init_binrpc")
	if err := p.Init(ctx, "xmlrpc_bin://540.40.9.714:58731", "hmrpc-capture-HmIP-RF"); err != nil {
		t.Fatal(err)
	}
	p, _ = golden(t, "binrpc", "CUxD", "init_binrpc")
	if err := p.Init(ctx, "xmlrpc_bin://540.40.9.714:58755", "hmrpc-capture-CUxD"); err != nil {
		t.Fatal(err)
	}
	p, _ = golden(t, "binrpc", "CUxD", "deinit_xmlrpc")
	if err := p.Deinit(ctx, "http://540.40.9.714:58749/"); err != nil {
		t.Fatal(err)
	}
}

// TestPingAcceptsArrayAndBoolean pins the two answer shapes of ping: rfd
// and CUxD answer [true], the HMIPServer processes a bare true.
func TestPingAcceptsArrayAndBoolean(t *testing.T) {
	for _, c := range []struct {
		protocol, target string
		kind             value.Kind
	}{
		{"xmlrpc", "BidCoS-RF", value.KindArray},
		{"binrpc", "CUxD", value.KindArray},
		{"xmlrpc", "HmIP-RF", value.KindBool},
		{"xmlrpc", "VirtualDevices", value.KindBool},
	} {
		p, r := golden(t, c.protocol, c.target, "ping_xmlrpc")
		raw, _ := r.Call(context.Background(), "ping", value.String("hmrpc-capture-"+c.target))
		if raw.Kind() != c.kind {
			t.Fatalf("%s: fixture answers %s, want %s", c.target, raw.Kind(), c.kind)
		}
		if err := p.Ping(context.Background(), "hmrpc-capture-"+c.target); err != nil {
			t.Errorf("%s: %v", c.target, err)
		}
	}
}

func TestGetDeviceDescriptionBidCosRF(t *testing.T) {
	p, _ := golden(t, "xmlrpc", "BidCoS-RF", "getDeviceDescription")
	d, err := p.GetDeviceDescription(context.Background(), "BidCoS-RF")
	if err != nil {
		t.Fatal(err)
	}
	if d.Address != "BidCoS-RF" || d.Type != "HM-RCV-50" || d.Firmware != "3.89.14.20261121" ||
		d.Interface != "LQM5949196" || d.RFAddress != 6026391 || d.Version != 6 || d.Parent != "" {
		t.Errorf("decoded %+v", d)
	}
	if d.Flags != proc.FlagVisible|proc.FlagDontDelete || d.RxMode != proc.RxAlways {
		t.Errorf("flags %d, rx mode %d", d.Flags, d.RxMode)
	}
	if len(d.Children) != 51 || d.Children[0] != "NcpQfR-QN:4" || !slices.Equal(d.Paramsets, []string{"MASTER"}) {
		t.Errorf("children %d %v, paramsets %v", len(d.Children), d.Children[:1], d.Paramsets)
	}
	// rfd sends UPDATABLE and ROAMING as integers.
	if rawKind(t, d.Raw, "UPDATABLE") != value.KindInt || rawKind(t, d.Raw, "ROAMING") != value.KindInt {
		t.Fatal("fixture no longer carries integer UPDATABLE / ROAMING")
	}
	if d.Updatable || d.Roaming {
		t.Errorf("UPDATABLE 0 / ROAMING 0 decoded as %v / %v", d.Updatable, d.Roaming)
	}
	if len(d.Raw.Members) != 13 {
		t.Errorf("Raw has %d members, the fixture 13", len(d.Raw.Members))
	}
}

func TestGetDeviceDescriptionHmIPRF(t *testing.T) {
	p, _ := golden(t, "xmlrpc", "HmIP-RF", "getDeviceDescription")
	d, err := p.GetDeviceDescription(context.Background(), "2983P8101RGD1Y")
	if err != nil {
		t.Fatal(err)
	}
	if d.Type != "HmIP-SMO230" || d.Subtype != "SMO230" || d.RFAddress != 4095648 || d.Firmware != "3.10.12" ||
		d.AvailableFirmware != "3.10.12" || d.FirmwareUpdateState != "UP_TO_DATE" || d.Version != 1 ||
		d.Flags != proc.FlagVisible || d.Direction != proc.DirectionNone || d.RxMode != 0 {
		t.Errorf("decoded %+v", d)
	}
	if len(d.Children) != 15 || d.Children[14] != "2983P8101RGD1Y:14" ||
		!slices.Equal(d.Paramsets, []string{"MASTER", "SERVICE"}) || len(d.TeamChannels) != 0 {
		t.Errorf("children %v, paramsets %v, team channels %v", d.Children, d.Paramsets, d.TeamChannels)
	}
	// The HMIPServer sends UPDATABLE as a boolean and AES_ACTIVE as an
	// integer.
	if rawKind(t, d.Raw, "UPDATABLE") != value.KindBool || rawKind(t, d.Raw, "AES_ACTIVE") != value.KindInt {
		t.Fatal("fixture no longer carries boolean UPDATABLE / integer AES_ACTIVE")
	}
	if !d.Updatable || !d.AESActive {
		t.Errorf("UPDATABLE true / AES_ACTIVE 1 decoded as %v / %v", d.Updatable, d.AESActive)
	}
}

func TestGetDeviceDescriptionVirtualDevicesAndCUxD(t *testing.T) {
	p, _ := golden(t, "xmlrpc", "VirtualDevices", "getDeviceDescription")
	d, err := p.GetDeviceDescription(context.Background(), "LNP6729310")
	if err != nil {
		t.Fatal(err)
	}
	if d.Type != "HmIP-HEATING" || d.Version != 131072 || d.RxMode != proc.RxAlways || !d.Updatable || len(d.Children) != 7 {
		t.Errorf("VirtualDevices decoded %+v", d)
	}
	p, _ = golden(t, "binrpc", "CUxD", "getDeviceDescription")
	d, err = p.GetDeviceDescription(context.Background(), "YAE4332720")
	if err != nil {
		t.Fatal(err)
	}
	if d.Type != "HM-RC-19" || d.Firmware != "1.11" || d.Version != 1 || d.Flags != proc.FlagVisible ||
		len(d.Children) != 17 || d.AESActive || d.Updatable {
		t.Errorf("CUxD decoded %+v", d)
	}
}

func TestListDevicesPerProcess(t *testing.T) {
	for _, c := range []struct {
		protocol, target string
		count            int
		second           proc.DeviceDescription
	}{
		{"xmlrpc", "BidCoS-RF", 52, proc.DeviceDescription{Address: "NcpQfR-QN:4", Parent: "BidCoS-RF", ParentType: "HM-RCV-50", Type: "MAINTENANCE", Flags: proc.FlagVisible | proc.FlagInternal, Version: 6}},
		{"xmlrpc", "HmIP-RF", 1101, proc.DeviceDescription{Address: "2983P8101RGD1Y:0", Parent: "2983P8101RGD1Y", ParentType: "HmIP-SMO230", Type: "MAINTENANCE", Flags: proc.FlagVisible, Version: 1}},
		{"xmlrpc", "VirtualDevices", 8, proc.DeviceDescription{Address: "LNP6729310:0", Parent: "LNP6729310", ParentType: "HmIP-HEATING", Type: "MAINTENANCE", Flags: proc.FlagVisible, Version: 131072}},
		{"binrpc", "CUxD", 72, proc.DeviceDescription{Address: "YAE4332720:0", Parent: "YAE4332720", ParentType: "HM-RC-19", Type: "MAINTENANCE", Flags: proc.FlagVisible | proc.FlagInternal, Version: 1}},
	} {
		p, _ := golden(t, c.protocol, c.target, "listDevices")
		ds, err := p.ListDevices(context.Background())
		if err != nil {
			t.Fatalf("%s: %v", c.target, err)
		}
		if len(ds) != c.count {
			t.Fatalf("%s: %d descriptions, want %d", c.target, len(ds), c.count)
		}
		got := ds[1]
		if got.Address != c.second.Address || got.Parent != c.second.Parent || got.ParentType != c.second.ParentType ||
			got.Type != c.second.Type || got.Flags != c.second.Flags || got.Version != c.second.Version || got.Index != 0 {
			t.Errorf("%s: second entry %+v", c.target, got)
		}
		if len(got.Children) != 0 {
			t.Errorf("%s: a channel with children %v", c.target, got.Children)
		}
	}
}

// TestChildrenEmptyStringIsAnEmptyList pins the VirtualDevices variant of
// CHILDREN on a channel: an empty string where HmIP-RF sends an empty array.
func TestChildrenEmptyStringIsAnEmptyList(t *testing.T) {
	p, _ := golden(t, "xmlrpc", "VirtualDevices", "listDevices")
	ds, err := p.ListDevices(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if k := rawKind(t, ds[1].Raw, "CHILDREN"); k != value.KindString {
		t.Fatalf("fixture channel CHILDREN is %s, the variant is a string", k)
	}
	if ds[1].Children != nil {
		t.Errorf("children %v", ds[1].Children)
	}
	p, _ = golden(t, "xmlrpc", "HmIP-RF", "listDevices")
	ds, err = p.ListDevices(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if k := rawKind(t, ds[1].Raw, "CHILDREN"); k != value.KindArray {
		t.Fatalf("HmIP-RF channel CHILDREN is %s", k)
	}
}

func TestGetParamsetDescriptionHmIPRF(t *testing.T) {
	p, _ := golden(t, "xmlrpc", "HmIP-RF", "getParamsetDescription_VALUES")
	pd, err := p.GetParamsetDescription(context.Background(), "2983P8101RGD1Y:1", "VALUES")
	if err != nil {
		t.Fatal(err)
	}
	if len(pd.Parameters) != len(pd.Raw.Members) || pd.Parameters[0].ID != "MOTION" || pd.Parameters[1].ID != "RESET_MOTION" {
		t.Fatalf("parameters out of wire order: %d / %d", len(pd.Parameters), len(pd.Raw.Members))
	}
	m, ok := pd.Lookup("MOTION")
	if !ok || m.Type != proc.TypeBool || m.Operations != proc.OperationRead|proc.OperationEvent || m.Flags != proc.ParameterFlagVisible ||
		m.Control != "MOTIONDETECTOR_TRANSCEIVER.MOTION_DETECTION_STATE" || m.Default != value.Bool(false) || m.Max != value.Bool(true) {
		t.Errorf("MOTION %+v", m)
	}
	il, _ := pd.Lookup("ILLUMINATION")
	if il.Type != proc.TypeFloat || il.Max != value.Double(163830.0) || il.Min != value.Double(0) {
		t.Errorf("ILLUMINATION %+v", il)
	}
	if _, ok := pd.Lookup("NO_SUCH_PARAMETER"); ok {
		t.Error("Lookup found a missing parameter")
	}
	// The HMIPServer sends no TAB_ORDER and no UNIT here; they stay zero.
	if _, ok := m.Raw.Get("TAB_ORDER"); ok || m.TabOrder != 0 || m.Unit != "" {
		t.Errorf("TAB_ORDER %d, UNIT %q", m.TabOrder, m.Unit)
	}
}

// TestEnumBoundsKeepTheirWireKind pins that VirtualDevices sends MIN, MAX and
// DEFAULT of an ENUM as value names, where rfd's libhsscomm writes integer
// indices (src/libhsscomm/HSSLogicalTypeOption.cpp:101-103).
func TestEnumBoundsKeepTheirWireKind(t *testing.T) {
	p, _ := golden(t, "xmlrpc", "VirtualDevices", "getParamsetDescription_VALUES")
	pd, err := p.GetParamsetDescription(context.Background(), "LNP6729310:1", "VALUES")
	if err != nil {
		t.Fatal(err)
	}
	ls, ok := pd.Lookup("LEVEL_STATUS")
	if !ok || ls.Type != proc.TypeEnum {
		t.Fatalf("LEVEL_STATUS %+v", ls)
	}
	if ls.Min != value.String("NORMAL") || ls.Max != value.String("ERROR") || ls.Default != value.String("NORMAL") {
		t.Errorf("bounds %v %v %v", ls.Min, ls.Max, ls.Default)
	}
	if !slices.Equal(ls.ValueList, []string{"NORMAL", "UNKNOWN", "OVERFLOW", "UNDERFLOW", "ERROR"}) {
		t.Errorf("value list %v", ls.ValueList)
	}
	adj, _ := pd.Lookup("VALVE_STATE_ADJUSTMENT_TOO_BIG")
	if adj.Flags != proc.ParameterFlagVisible|proc.ParameterFlagService || adj.Operations != proc.OperationEvent {
		t.Errorf("VALVE_STATE_ADJUSTMENT_TOO_BIG flags %d operations %d", adj.Flags, adj.Operations)
	}
}

func TestGetParamsetDescriptionBidCosRFAndCUxD(t *testing.T) {
	p, _ := golden(t, "xmlrpc", "BidCoS-RF", "getParamsetDescription_VALUES")
	pd, err := p.GetParamsetDescription(context.Background(), "PszXfJ-TJ:1", "VALUES")
	if err != nil {
		t.Fatal(err)
	}
	lv, _ := pd.Lookup("LEVEL")
	if lv.Unit != "100%" || lv.TabOrder != 2 || lv.Control != "NONE" || lv.Operations != proc.OperationWrite || lv.Type != proc.TypeFloat {
		t.Errorf("LEVEL %+v", lv)
	}
	p, _ = golden(t, "xmlrpc", "BidCoS-RF", "getParamsetDescription_MASTER")
	pd, err = p.GetParamsetDescription(context.Background(), "BidCoS-RF", "MASTER")
	if err != nil || len(pd.Parameters) != 0 {
		t.Fatalf("empty MASTER: %v, %d", err, len(pd.Parameters))
	}
	p, _ = golden(t, "binrpc", "CUxD", "getParamsetDescription_VALUES")
	pd, err = p.GetParamsetDescription(context.Background(), "YAE4332720:1", "VALUES")
	if err != nil {
		t.Fatal(err)
	}
	ts, _ := pd.Lookup("TIMER_SET")
	tg, _ := pd.Lookup("TIMER_GET")
	if ts.Type != proc.TypeString || ts.Default != value.String("") || ts.TabOrder != 0 ||
		tg.Unit != "s" || tg.TabOrder != 4 || tg.Operations != proc.OperationRead|proc.OperationEvent {
		t.Errorf("TIMER_SET %+v, TIMER_GET %+v", ts, tg)
	}
}

func TestParamsetAndValueReads(t *testing.T) {
	ctx := context.Background()
	p, _ := golden(t, "xmlrpc", "HmIP-RF", "getParamset_VALUES")
	ps, err := p.GetParamset(ctx, "2983P8101RGD1Y:1", "VALUES")
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := ps.Get("ILLUMINATION"); v != value.Double(0.21) || ps.Members[0].Name != "MOTION" {
		t.Errorf("paramset %s", value.Format(ps))
	}
	p, _ = golden(t, "binrpc", "CUxD", "getParamset_VALUES")
	ps, err = p.GetParamset(ctx, "YAE4332720:1", "VALUES")
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := ps.Get("STATE"); v != value.Bool(true) || len(ps.Members) != 9 {
		t.Errorf("CUxD paramset %s", value.Format(ps))
	}
	p, _ = golden(t, "xmlrpc", "HmIP-RF", "getValue")
	v, err := p.GetValue(ctx, "2983P8101RGD1Y:1", "MOTION")
	if err != nil || v != value.Bool(false) {
		t.Errorf("getValue %v, %v", v, err)
	}
}

// TestSetValueMatchesTheCaptures checks that the arguments a SetValue call
// encodes are the captured request bytes, over XML-RPC and BIN-RPC.
func TestSetValueMatchesTheCaptures(t *testing.T) {
	for _, c := range []struct {
		protocol, target, name, address, key string
		v                                    value.Value
	}{
		{"xmlrpc", "HmIP-RF", "write_setValue_on", "23313OR5957489:4", "STATE", value.Bool(true)},
		{"xmlrpc", "HmIP-RF", "write_setValue_off", "23313OR5957489:4", "STATE", value.Bool(false)},
		{"binrpc", "CUxD", "setValue_dimmer_half", "RSN1280244:1", "LEVEL", value.Double(0.5)},
		{"binrpc", "CUxD", "setValue_dimmer_off", "RSN1280244:1", "LEVEL", value.Double(0)},
		{"binrpc", "CUxD", "setValue_blind_third", "AQE3447781:1", "LEVEL", value.Double(0.2999999998137355)},
		{"binrpc", "CUxD", "setValue_switch_on", "ZUX0517527:1", "STATE", value.Bool(true)},
	} {
		p, r := golden(t, c.protocol, c.target, c.name)
		if err := p.SetValue(context.Background(), c.address, c.key, c.v); err != nil || r.calls != 1 {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}

func TestProcessReads(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct{ target, version string }{
		{"BidCoS-RF", "2.7.1"}, {"HmIP-RF", "3.89.14.20261121"}, {"VirtualDevices", "UNDEFINED"},
	} {
		p, _ := golden(t, "xmlrpc", c.target, "getVersion")
		if v, err := p.GetVersion(ctx); err != nil || v != c.version {
			t.Errorf("%s getVersion %q, %v", c.target, v, err)
		}
	}
	p, _ := golden(t, "xmlrpc", "HmIP-RF", "getInstallMode")
	if n, err := p.GetInstallMode(ctx); err != nil || n != 0 {
		t.Errorf("getInstallMode %d, %v", n, err)
	}
	p, _ = golden(t, "binrpc", "CUxD", "system.listMethods")
	ms, err := p.ListMethods(ctx)
	if err != nil || len(ms) != 14 || ms[0] != "system.listMethods" || ms[13] != "ping" {
		t.Errorf("listMethods %v, %v", ms, err)
	}
	p, _ = golden(t, "xmlrpc", "BidCoS-RF", "listBidcosInterfaces")
	ifs, err := p.ListBidcosInterfaces(ctx)
	if err != nil || len(ifs) != 1 {
		t.Fatalf("listBidcosInterfaces %v, %v", ifs, err)
	}
	if bi := ifs[0]; bi.Address != "NSA3326416" || !bi.Connected || !bi.Default || bi.Description != "" ||
		bi.DutyCycle != 22 || bi.FirmwareVersion != "4.4.22" || bi.Type != "CCU2" || len(bi.Raw.Members) != 7 {
		t.Errorf("interface %+v", bi)
	}
}

func TestGetLinksSendsTheFlags(t *testing.T) {
	for _, c := range []struct{ target, address string }{
		{"BidCoS-RF", "PszXfJ-TJ:1"}, {"HmIP-RF", "2983P8101RGD1Y:1"}, {"VirtualDevices", "LNP6729310:1"},
	} {
		p, r := golden(t, "xmlrpc", c.target, "getLinks")
		ls, err := p.GetLinks(context.Background(), c.address, 0)
		if err != nil || len(ls) != 0 || r.calls != 1 {
			t.Errorf("%s: %v, %v", c.target, ls, err)
		}
	}
}

// TestServiceMessagesEmptyAnswer pins the two empty answers of
// getServiceMessages: rfd leaves the result unset (an empty value), the
// HMIPServer sends an empty array.
func TestServiceMessagesEmptyAnswer(t *testing.T) {
	for _, c := range []struct {
		target string
		kind   value.Kind
	}{{"BidCoS-RF", value.KindString}, {"HmIP-RF", value.KindArray}} {
		p, r := golden(t, "xmlrpc", c.target, "getServiceMessages")
		raw, _ := r.Call(context.Background(), "getServiceMessages")
		if raw.Kind() != c.kind {
			t.Fatalf("%s: fixture answers %s, want %s", c.target, raw.Kind(), c.kind)
		}
		ms, err := p.GetServiceMessages(context.Background())
		if err != nil || len(ms) != 0 {
			t.Errorf("%s: %v, %v", c.target, ms, err)
		}
	}
}

// TestFaultsPassThroughUnchanged checks that a fault answer reaches the
// caller as the *hmrpc.Fault the transport returned.
func TestFaultsPassThroughUnchanged(t *testing.T) {
	for _, c := range []struct {
		protocol, target string
		code             hmrpc.FaultCode
	}{{"xmlrpc", "BidCoS-RF", -2}, {"xmlrpc", "HmIP-RF", -2}, {"binrpc", "CUxD", -2}} {
		p, _ := golden(t, c.protocol, c.target, "fault_unknown_device")
		_, err := p.GetValue(context.Background(), hmrpctest.UnknownAddress, "STATE")
		var f *hmrpc.Fault
		if !errors.As(err, &f) || f.Code != c.code || !errors.Is(err, hmrpc.ErrClientException) {
			t.Errorf("%s: %v", c.target, err)
		}
	}
	p, _ := golden(t, "xmlrpc", "BidCoS-RF", "fault_unknown_paramset")
	if _, err := p.GetParamset(context.Background(), "BidCoS-RF", "NO_SUCH_SET"); hmrpc.FaultFrom(err) == nil {
		t.Errorf("getParamset NO_SUCH_SET: %v", err)
	}
}

// TestThroughTheFixtureServer runs the typed reads through the real XML-RPC
// client against the captured answers. The fixture server matches requests
// by their exact bytes, so a differently encoded argument fails with 404.
func TestThroughTheFixtureServer(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct{ target, device, channel, key string }{
		{"BidCoS-RF", "BidCoS-RF", "PszXfJ-TJ:1", ""},
		{"HmIP-RF", "2983P8101RGD1Y", "2983P8101RGD1Y:1", "MOTION"},
		{"VirtualDevices", "LNP6729310", "LNP6729310:1", "VALVE_ADAPTION"},
	} {
		t.Run(c.target, func(t *testing.T) {
			srv, err := hmrpctest.NewFixtureServer(c.target)
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()
			xc, err := xmlrpc.NewClient(srv.URL, xmlrpc.WithResponseLimit(64<<20))
			if err != nil {
				t.Fatal(err)
			}
			p := proc.New(xc)
			if _, err := p.ListDevices(ctx); err != nil {
				t.Errorf("listDevices: %v", err)
			}
			if d, err := p.GetDeviceDescription(ctx, c.device); err != nil || d.Address != c.device {
				t.Errorf("getDeviceDescription: %v, %v", d.Address, err)
			}
			if _, err := p.GetParamsetDescription(ctx, c.channel, "VALUES"); err != nil {
				t.Errorf("getParamsetDescription: %v", err)
			}
			if _, err := p.GetParamset(ctx, c.channel, "VALUES"); err != nil {
				t.Errorf("getParamset: %v", err)
			}
			if _, err := p.GetLinks(ctx, c.channel, 0); err != nil {
				t.Errorf("getLinks: %v", err)
			}
			if _, err := p.GetVersion(ctx); err != nil {
				t.Errorf("getVersion: %v", err)
			}
			if _, err := p.ListMethods(ctx); err != nil {
				t.Errorf("listMethods: %v", err)
			}
			if err := p.Ping(ctx, "hmrpc-capture-"+c.target); err != nil {
				t.Errorf("ping: %v", err)
			}
			if c.key != "" {
				if _, err := p.GetValue(ctx, c.channel, c.key); err != nil {
					t.Errorf("getValue: %v", err)
				}
			}
		})
	}
}

// TestTransportErrorsPassThrough checks that a reply the transport could not
// decode reaches the caller as the transport's error: VirtualDevices
// answers getServiceMessages with a document the XML-RPC client rejects
// (hmrpctest/golden/xmlrpc/VirtualDevices/getServiceMessages.response).
func TestTransportErrorsPassThrough(t *testing.T) {
	srv, err := hmrpctest.NewFixtureServer("VirtualDevices")
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	xc, err := xmlrpc.NewClient(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, err = proc.New(xc).GetServiceMessages(context.Background())
	var ce *hmrpc.ContextError
	if !errors.Is(err, hmrpc.ErrMalformed) || !errors.As(err, &ce) {
		t.Errorf("getServiceMessages: %v", err)
	}
}
