// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package proc_test

import (
	"context"
	"errors"
	"testing"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/proc"
	"sukramj.dev/go-hmrpc/value"
)

// The golden corpus holds no link and no SPECIAL member, so these answers are
// built in the shape the open source writes: a link at OpenCCU-Base
// src/rfd/RFChannel.cpp:647-706, a special value at
// src/libhsscomm/HSSLogicalTypeInteger.cpp:60-70.

func TestGetLinksDecodesEveryMember(t *testing.T) {
	ps := strct("SHORT_ON_TIME", 1.5)
	desc := strct("ADDRESS", "B:2", "TYPE", "SWITCH")
	link := strct("NAME", "n", "DESCRIPTION", "d", "SENDER", "A:1", "RECEIVER", "B:2", "FLAGS", 0x05,
		"SENDER_PARAMSET", ps, "RECEIVER_DESCRIPTION", desc)
	r := &recorder{result: value.Array{link}}
	ls, err := proc.New(r).GetLinks(context.Background(), "A:1", proc.GetLinksSenderParamset|proc.GetLinksReceiverDescription)
	if err != nil || len(ls) != 1 {
		t.Fatalf("%v, %v", ls, err)
	}
	l := ls[0]
	if l.Sender != "A:1" || l.Receiver != "B:2" || l.Name != "n" || l.Description != "d" ||
		l.Flags != proc.LinkSenderInvalid|proc.LinkSenderUnknown {
		t.Errorf("link %+v", l)
	}
	if !l.HasSenderParamset || l.HasReceiverParamset || len(l.SenderParamset.Members) != 1 {
		t.Errorf("paramsets %v %v", l.HasSenderParamset, l.HasReceiverParamset)
	}
	if l.SenderDescription != nil || l.ReceiverDescription == nil || l.ReceiverDescription.Type != "SWITCH" {
		t.Errorf("descriptions %v %v", l.SenderDescription, l.ReceiverDescription)
	}
	if len(l.Raw.Members) != 7 {
		t.Errorf("Raw has %d members", len(l.Raw.Members))
	}
}

func TestParameterDescriptionSpecialValues(t *testing.T) {
	param := strct("ID", "P", "TYPE", "INTEGER", "MIN", 0, "MAX", 100, "DEFAULT", 0,
		"SPECIAL", []any{map[string]any{"ID": "NOT_USED", "VALUE": 255}})
	pd, err := proc.DecodeParamsetDescription(value.Struct{Members: []value.Member{{Name: "P", Value: param}}})
	if err != nil {
		t.Fatal(err)
	}
	p := pd.Parameters[0]
	if p.Type != proc.TypeInteger || p.Max != value.Int(100) || len(p.Special) != 1 ||
		p.Special[0].ID != "NOT_USED" || p.Special[0].Value != value.Int(255) {
		t.Errorf("parameter %+v", p)
	}
}

// TestMalformedMembers checks that a member of a kind no process sends is
// reported, not silently read as its zero value.
func TestMalformedMembers(t *testing.T) {
	bad := []struct {
		name string
		run  func() error
	}{
		{"device ADDRESS int", func() error { _, err := proc.DecodeDeviceDescription(strct("ADDRESS", 1)); return err }},
		{"device VERSION string", func() error { _, err := proc.DecodeDeviceDescription(strct("VERSION", "1")); return err }},
		{"device UPDATABLE string", func() error { _, err := proc.DecodeDeviceDescription(strct("UPDATABLE", "yes")); return err }},
		{"device CHILDREN non-empty string", func() error {
			_, err := proc.DecodeDeviceDescription(strct("CHILDREN", "A:1"))
			return err
		}},
		{"device CHILDREN of ints", func() error {
			_, err := proc.DecodeDeviceDescription(strct("CHILDREN", []any{1}))
			return err
		}},
		{"paramset description not a struct", func() error { _, err := proc.DecodeParamsetDescription(value.Array{}); return err }},
		{"parameter not a struct", func() error {
			_, err := proc.DecodeParamsetDescription(strct("P", 1))
			return err
		}},
		{"parameter TYPE int", func() error {
			_, err := proc.DecodeParamsetDescription(strct("P", map[string]any{"TYPE": 1}))
			return err
		}},
		{"parameter SPECIAL not an array", func() error {
			_, err := proc.DecodeParamsetDescription(strct("P", map[string]any{"SPECIAL": "x"}))
			return err
		}},
		{"parameter SPECIAL entry not a struct", func() error {
			_, err := proc.DecodeParamsetDescription(strct("P", map[string]any{"SPECIAL": []any{1}}))
			return err
		}},
		{"parameter SPECIAL ID int", func() error {
			_, err := proc.DecodeParamsetDescription(strct("P", map[string]any{"SPECIAL": []any{map[string]any{"ID": 1}}}))
			return err
		}},
		{"link not a struct", func() error { return getLinks(value.Array{str("x")}) }},
		{"link FLAGS string", func() error { return getLinks(value.Array{strct("FLAGS", "1")}) }},
		{"link SENDER_PARAMSET array", func() error { return getLinks(value.Array{strct("SENDER_PARAMSET", []any{})}) }},
		{"link SENDER_DESCRIPTION array", func() error { return getLinks(value.Array{strct("SENDER_DESCRIPTION", []any{})}) }},
		{"link info NAME int", func() error {
			_, err := proc.New(&recorder{result: strct("NAME", 1)}).GetLinkInfo(context.Background(), "A", "B")
			return err
		}},
		{"interface DUTY_CYCLE string", func() error {
			_, err := proc.New(&recorder{result: value.Array{strct("DUTY_CYCLE", "1")}}).ListBidcosInterfaces(context.Background())
			return err
		}},
		{"LGW CONNECTED string", func() error {
			_, err := proc.New(&recorder{result: strct("CONNECTED", "1")}).GetLGWStatus(context.Background())
			return err
		}},
		{"service message not an array", func() error { return serviceMessages(value.Array{str("x")}) }},
		{"service message of two", func() error { return serviceMessages(value.Array{value.Array{str("A"), str("B")}}) }},
		{"service message address int", func() error {
			return serviceMessages(value.Array{value.Array{value.Int(1), str("B"), value.Bool(true)}})
		}},
		{"service message id int", func() error {
			return serviceMessages(value.Array{value.Array{str("A"), value.Int(1), value.Bool(true)}})
		}},
		{"absent result", func() error { _, err := proc.New(&recorder{}).GetVersion(context.Background()); return err }},
	}
	for _, c := range bad {
		if err := c.run(); !errors.Is(err, hmrpc.ErrMalformed) {
			t.Errorf("%s: %v, want ErrMalformed", c.name, err)
		}
	}
}

func getLinks(answer value.Value) error {
	_, err := proc.New(&recorder{result: answer}).GetLinks(context.Background(), "", 0)
	return err
}

func serviceMessages(answer value.Value) error {
	_, err := proc.New(&recorder{result: answer}).GetServiceMessages(context.Background())
	return err
}

// TestBooleanMembersAcceptIntegers checks the integer form of the members
// one process sends as an integer and another as a boolean.
func TestBooleanMembersAcceptIntegers(t *testing.T) {
	d, err := proc.DecodeDeviceDescription(strct("UPDATABLE", 1, "ROAMING", 1, "AES_ACTIVE", 0))
	if err != nil || !d.Updatable || !d.Roaming || d.AESActive {
		t.Errorf("%+v, %v", d, err)
	}
	d, err = proc.DecodeDeviceDescription(strct("UPDATABLE", false, "AES_ACTIVE", true))
	if err != nil || d.Updatable || !d.AESActive {
		t.Errorf("%+v, %v", d, err)
	}
}
