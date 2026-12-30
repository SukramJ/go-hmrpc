// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package proc

import (
	"sukramj.dev/go-hmrpc/internal/clip"
	"sukramj.dev/go-hmrpc/value"
)

// DescriptionFlags is the FLAGS member of a [DeviceDescription]. rfd and
// hs485d define different bits for a device and for a channel; the
// HMIPServer processes send the member too, but no open source states their
// bits.
type DescriptionFlags int

// The bits of [DescriptionFlags], as rfd and hs485d define them.
const (
	// FlagVisible: the device or channel is meant to be shown (OpenCCU-Base
	// src/rfd/RFDeviceDescription.h:62, src/rfd/RFChannelDescription.h:50).
	FlagVisible DescriptionFlags = 1 << 0
	// FlagInternal: the channel is for internal use only
	// (src/rfd/RFChannelDescription.h:51); defined for channels only.
	FlagInternal DescriptionFlags = 1 << 1
	// FlagDontDelete: the process does not let the device go
	// (src/rfd/RFDeviceDescription.h:63); defined for devices only.
	FlagDontDelete DescriptionFlags = 1 << 3
)

// RxModes is the RX_MODE member of a device description: the ways the
// device's receiver can be reached, as bits (OpenCCU-Base
// src/rfd/RFDeviceDescription.h:42-46, parsed from the device XML at
// src/rfd/RFDeviceDescription.cpp:110-117).
type RxModes int

// The bits of [RxModes].
const (
	// RxAlways: a frame reaches the device at any time.
	RxAlways RxModes = 1 << 0
	// RxBurst: the device is reached by wake-on-radio.
	RxBurst RxModes = 1 << 1
	// RxConfig: the device listens once it has sent a sysinfo frame.
	RxConfig RxModes = 1 << 2
	// RxWakeup: a wakeup message that follows a transmission of the device
	// reaches it.
	RxWakeup RxModes = 1 << 3
	// RxLazyConfig: a CallCCU telegram gets through to the device.
	RxLazyConfig RxModes = 1 << 4
)

// Direction is the DIRECTION member of a channel description: the role of
// the channel in a direct link (OpenCCU-Base src/rfd/RFChannelDescription.h:43-45,
// src/hs485d/HS485ChannelDescription.h:37). rfd sets both bits for a channel
// whose device XML names both roles (src/rfd/RFChannelDescription.cpp:146-149).
type Direction int

// The bits of [Direction].
const (
	// DirectionNone: the channel takes no part in direct links.
	DirectionNone Direction = 0
	// DirectionSender: the channel stands on the sending side.
	DirectionSender Direction = 1
	// DirectionReceiver: the channel stands on the receiving side.
	DirectionReceiver Direction = 2
)

// DeviceDescription is one device or channel description, as listDevices,
// getDeviceDescription, listTeams, listReplaceableDevices and addDevice
// return it and newDevices announces it.
//
// rfd writes the device members at OpenCCU-Base src/rfd/RFDevice.cpp:242-274
// and the channel members at src/rfd/RFChannel.cpp:978-1003 (TEAM_CHANNELS at
// src/rfd/RFTeam.cpp:46-53), hs485d at src/hs485d/HS485Device.cpp:308-336 and
// src/hs485d/HS485Channel.cpp:303-317. Both append the free-form fields of the
// device XML (src/libhsscomm/HSSDescription.cpp:21-27), which only Raw
// carries. SUBTYPE and FIRMWARE_UPDATE_STATE appear only in the HmIP-RF and
// VirtualDevices answers (hmrpctest/golden/xmlrpc/HmIP-RF/getDeviceDescription.response).
type DeviceDescription struct {
	Type    string
	Subtype string
	Address string
	// Parent is the device address of a channel; empty for a device.
	Parent     string
	ParentType string
	// Children are the channel addresses of a device. VirtualDevices sends
	// an empty string for a channel, which decodes as an empty list.
	Children []string
	// Index is the channel number of a channel.
	Index     int
	Paramsets []string
	Firmware  string
	// AvailableFirmware is set when a firmware file for the device is
	// present (src/rfd/RFDevice.cpp:252-255).
	AvailableFirmware string
	// Updatable arrives as an integer from BidCos-RF and as a boolean from
	// HmIP-RF and VirtualDevices; see docs/proc.md.
	Updatable bool
	// FirmwareUpdateState is the HMIPServer's state name, e.g. "UP_TO_DATE"
	// (hmrpctest/golden/xmlrpc/HmIP-RF/getDeviceDescription.response); see
	// docs/proc.md for the names the WebUI tells apart.
	FirmwareUpdateState string
	Version             int
	Flags               DescriptionFlags
	RFAddress           int
	// Interface is the address of the BidCos interface the device is
	// assigned to (src/rfd/RFDevice.cpp:248).
	Interface string
	// Roaming arrives as an integer; rfd holds it as a boolean
	// (src/rfd/RFDevice.h:442).
	Roaming bool
	RxMode  RxModes
	// AESActive arrives as an integer from rfd, CUxD and the HMIPServer;
	// rfd holds it as a boolean (src/rfd/RFChannel.h:319), hs485d writes
	// false (src/hs485d/HS485Channel.cpp:313).
	AESActive       bool
	Direction       Direction
	LinkSourceRoles string
	LinkTargetRoles string
	// Group is the address of the other channel of a channel pair
	// (src/rfd/RFChannel.cpp:992-994).
	Group string
	// Team is the address of the team channel (src/rfd/RFChannel.cpp:995-997).
	Team    string
	TeamTag string
	// TeamChannels are the channel addresses of a team channel
	// (src/rfd/RFTeam.cpp:50-52).
	TeamChannels []string
	// Raw is the struct as received.
	Raw value.Struct
}

// DecodeDeviceDescription decodes one device or channel description, for
// example one of the descriptions a newDevices callback carries.
func DecodeDeviceDescription(v value.Value) (DeviceDescription, error) {
	m, err := newMembers("device description", v)
	if err != nil {
		return DeviceDescription{}, err
	}
	d := DeviceDescription{
		Type:                m.str("TYPE"),
		Subtype:             m.str("SUBTYPE"),
		Address:             m.str("ADDRESS"),
		Parent:              m.str("PARENT"),
		ParentType:          m.str("PARENT_TYPE"),
		Children:            m.strings("CHILDREN"),
		Index:               m.int("INDEX"),
		Paramsets:           m.strings("PARAMSETS"),
		Firmware:            m.str("FIRMWARE"),
		AvailableFirmware:   m.str("AVAILABLE_FIRMWARE"),
		Updatable:           m.boolish("UPDATABLE"),
		FirmwareUpdateState: m.str("FIRMWARE_UPDATE_STATE"),
		Version:             m.int("VERSION"),
		Flags:               DescriptionFlags(m.int("FLAGS")),
		RFAddress:           m.int("RF_ADDRESS"),
		Interface:           m.str("INTERFACE"),
		Roaming:             m.boolish("ROAMING"),
		RxMode:              RxModes(m.int("RX_MODE")),
		AESActive:           m.boolish("AES_ACTIVE"),
		Direction:           Direction(m.int("DIRECTION")),
		LinkSourceRoles:     m.str("LINK_SOURCE_ROLES"),
		LinkTargetRoles:     m.str("LINK_TARGET_ROLES"),
		Group:               m.str("GROUP"),
		Team:                m.str("TEAM"),
		TeamTag:             m.str("TEAM_TAG"),
		TeamChannels:        m.strings("TEAM_CHANNELS"),
		Raw:                 m.s,
	}
	if m.err != nil {
		return DeviceDescription{}, m.err
	}
	return d, nil
}

func decodeDeviceDescriptions(what string, v value.Value) ([]DeviceDescription, error) {
	a, err := arrayOf[value.Struct](what, "device description", v)
	if err != nil {
		return nil, err
	}
	out := make([]DeviceDescription, 0, len(a))
	for _, e := range a {
		d, err := DecodeDeviceDescription(e)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, nil
}

// Operations is the OPERATIONS member of a parameter description, as bits
// (OpenCCU-Base src/libhsscomm/HSSParameter.h:53-58).
type Operations int

// The bits of [Operations].
const (
	// OperationRead: a read returns the value.
	OperationRead Operations = 1
	// OperationWrite: a write is accepted.
	OperationWrite Operations = 2
	// OperationEvent: changes arrive as events.
	OperationEvent Operations = 4
	// OperationDetermine: determineParameter works on the parameter.
	OperationDetermine Operations = 8
)

// ParameterFlags is the FLAGS member of a parameter description, as bits
// (OpenCCU-Base src/libhsscomm/HSSParameter.h:63-69).
type ParameterFlags int

// The bits of [ParameterFlags].
const (
	// ParameterFlagVisible: obsolete according to the header.
	ParameterFlagVisible ParameterFlags = 1 << 0
	// ParameterFlagInternal: the parameter is for internal use and a user
	// interface leaves it out.
	ParameterFlagInternal ParameterFlags = 1 << 1
	// ParameterFlagTransform: after a write the channel may have another
	// description.
	ParameterFlagTransform ParameterFlags = 1 << 2
	// ParameterFlagService: the value is reported as a service message.
	ParameterFlagService ParameterFlags = 1 << 3
	// ParameterFlagSticky: the service message stays pending until it is
	// reset, even when its cause is gone.
	ParameterFlagSticky ParameterFlags = 1 << 4
)

// The TYPE values of a parameter description, as libhsscomm writes them.
const (
	TypeAction  = "ACTION"  // src/libhsscomm/HSSLogicalTypeAction.cpp:71
	TypeBool    = "BOOL"    // src/libhsscomm/HSSLogicalTypeBoolean.cpp:69
	TypeFloat   = "FLOAT"   // src/libhsscomm/HSSLogicalTypeFloat.cpp:109
	TypeInteger = "INTEGER" // src/libhsscomm/HSSLogicalTypeInteger.cpp:107
	TypeEnum    = "ENUM"    // src/libhsscomm/HSSLogicalTypeOption.cpp:100
	TypeString  = "STRING"  // src/libhsscomm/HSSLogicalTypeString.cpp:59
)

// SpecialValue is one entry of the SPECIAL member: a named value outside
// the parameter's regular range (OpenCCU-Base
// src/libhsscomm/HSSLogicalTypeInteger.cpp:60-70, an integer VALUE;
// src/libhsscomm/HSSLogicalTypeFloat.cpp:60-70, a double VALUE).
type SpecialValue struct {
	ID    string
	Value value.Value
	// Raw is the struct as received.
	Raw value.Struct
}

// ParameterDescription describes one parameter of a paramset. libhsscomm
// writes ID, OPERATIONS, FLAGS, TAB_ORDER and CONTROL at OpenCCU-Base
// src/libhsscomm/HSSParameter.cpp:205-216, UNIT at
// src/libhsscomm/HSSLogicalType.cpp:56, and TYPE, MIN, MAX, DEFAULT, SPECIAL and
// VALUE_LIST per logical type (src/libhsscomm/HSSLogicalType*.cpp).
type ParameterDescription struct {
	// ID is the name of the paramset member that carries the description.
	ID         string
	Type       string
	Operations Operations
	Flags      ParameterFlags
	TabOrder   int
	Control    string
	Unit       string
	// Min, Max and Default keep their wire kind, which differs by TYPE and
	// by process: an ENUM bound is an integer index from rfd
	// (src/libhsscomm/HSSLogicalTypeOption.cpp:101-103) and the value name
	// from VirtualDevices; see docs/proc.md.
	Min       value.Value
	Max       value.Value
	Default   value.Value
	ValueList []string
	Special   []SpecialValue
	// Raw is the struct as received.
	Raw value.Struct
}

// ParamsetDescription is the answer of getParamsetDescription: one
// [ParameterDescription] per parameter, in wire order.
type ParamsetDescription struct {
	Parameters []ParameterDescription
	// Raw is the struct as received.
	Raw value.Struct
}

// Lookup returns the description of the parameter id.
func (p ParamsetDescription) Lookup(id string) (ParameterDescription, bool) {
	for i := range p.Parameters {
		if p.Parameters[i].ID == id {
			return p.Parameters[i], true
		}
	}
	return ParameterDescription{}, false
}

// DecodeParamsetDescription decodes the answer of getParamsetDescription.
func DecodeParamsetDescription(v value.Value) (ParamsetDescription, error) {
	s, err := asStruct("paramset description", v)
	if err != nil {
		return ParamsetDescription{}, err
	}
	for i := range s.Members { // before the result is allocated, as in arrayOf
		if _, ok := s.Members[i].Value.(value.Struct); !ok {
			return ParamsetDescription{}, malformed("parameter description "+clip.Name(s.Members[i].Name), s.Members[i].Value)
		}
	}
	out := ParamsetDescription{Raw: s, Parameters: make([]ParameterDescription, 0, len(s.Members))}
	for i := range s.Members {
		d, err := decodeParameterDescription(s.Members[i].Name, s.Members[i].Value)
		if err != nil {
			return ParamsetDescription{}, err
		}
		out.Parameters = append(out.Parameters, d)
	}
	return out, nil
}

func decodeParameterDescription(id string, v value.Value) (ParameterDescription, error) {
	what := "parameter description " + clip.Name(id)
	m, err := newMembers(what, v)
	if err != nil {
		return ParameterDescription{}, err
	}
	d := ParameterDescription{
		ID:         id,
		Type:       m.str("TYPE"),
		Operations: Operations(m.int("OPERATIONS")),
		Flags:      ParameterFlags(m.int("FLAGS")),
		TabOrder:   m.int("TAB_ORDER"),
		Control:    m.str("CONTROL"),
		Unit:       m.str("UNIT"),
		Min:        m.val("MIN"),
		Max:        m.val("MAX"),
		Default:    m.val("DEFAULT"),
		ValueList:  m.strings("VALUE_LIST"),
		Raw:        m.s,
	}
	if m.err != nil {
		return ParameterDescription{}, m.err
	}
	if sv, ok := m.s.Get("SPECIAL"); ok {
		a, err := asArray(what+" member SPECIAL", sv)
		if err != nil {
			return ParameterDescription{}, err
		}
		for _, e := range a {
			em, err := newMembers("special value of "+clip.Name(id), e)
			if err != nil {
				return ParameterDescription{}, err
			}
			s := SpecialValue{ID: em.str("ID"), Value: em.val("VALUE"), Raw: em.s}
			if em.err != nil {
				return ParameterDescription{}, em.err
			}
			d.Special = append(d.Special, s)
		}
	}
	return d, nil
}

// GetLinksFlags selects what getLinks returns besides the link itself
// (OpenCCU-Base src/libhsscomm/LogicalInstance.h:33-37, documented at
// src/rfd/XmlRpcMethods.cpp:384-391).
type GetLinksFlags int32

// The bits of [GetLinksFlags].
const (
	// GetLinksGroup widens the answer to all channels of the group, such as
	// a key pair, the channel belongs to.
	GetLinksGroup GetLinksFlags = 0x01
	// GetLinksSenderParamset fills [Link.SenderParamset].
	GetLinksSenderParamset GetLinksFlags = 0x02
	// GetLinksReceiverParamset fills [Link.ReceiverParamset].
	GetLinksReceiverParamset GetLinksFlags = 0x04
	// GetLinksSenderDescription fills [Link.SenderDescription].
	GetLinksSenderDescription GetLinksFlags = 0x08
	// GetLinksReceiverDescription fills [Link.ReceiverDescription].
	GetLinksReceiverDescription GetLinksFlags = 0x10
)

// LinkFlags is the FLAGS member of a [Link], as bits (OpenCCU-Base
// src/libhsscomm/LogicalInstance.h:42-45, set at src/rfd/RFChannel.cpp:659-694).
type LinkFlags int

// The bits of [LinkFlags].
const (
	// LinkSenderInvalid: the sender's half of the link is defective.
	LinkSenderInvalid LinkFlags = 0x01
	// LinkReceiverInvalid: the receiver's half of the link is defective.
	LinkReceiverInvalid LinkFlags = 0x02
	// LinkSenderUnknown: the CCU knows no such sender.
	LinkSenderUnknown LinkFlags = 0x04
	// LinkReceiverUnknown: the CCU knows no such receiver.
	LinkReceiverUnknown LinkFlags = 0x08
)

// Link is one entry of the getLinks answer (OpenCCU-Base
// src/rfd/XmlRpcMethods.cpp:393-402, written at src/rfd/RFChannel.cpp:647-706).
// The paramsets and descriptions are present only when the matching
// [GetLinksFlags] bit was requested.
type Link struct {
	Sender      string
	Receiver    string
	Name        string
	Description string
	Flags       LinkFlags
	// SenderParamset and ReceiverParamset are the link paramsets of each
	// side; the Has fields report whether the member was present.
	SenderParamset      value.Struct
	HasSenderParamset   bool
	ReceiverParamset    value.Struct
	HasReceiverParamset bool
	SenderDescription   *DeviceDescription
	ReceiverDescription *DeviceDescription
	// Raw is the struct as received.
	Raw value.Struct
}

func decodeLink(v value.Value) (Link, error) {
	m, err := newMembers("link", v)
	if err != nil {
		return Link{}, err
	}
	l := Link{
		Sender:      m.str("SENDER"),
		Receiver:    m.str("RECEIVER"),
		Name:        m.str("NAME"),
		Description: m.str("DESCRIPTION"),
		Flags:       LinkFlags(m.int("FLAGS")),
		Raw:         m.s,
	}
	l.SenderParamset, l.HasSenderParamset = m.strct("SENDER_PARAMSET")
	l.ReceiverParamset, l.HasReceiverParamset = m.strct("RECEIVER_PARAMSET")
	if m.err != nil {
		return Link{}, m.err
	}
	for _, side := range []struct {
		name string
		dst  **DeviceDescription
	}{{"SENDER_DESCRIPTION", &l.SenderDescription}, {"RECEIVER_DESCRIPTION", &l.ReceiverDescription}} {
		dv, ok := m.s.Get(side.name)
		if !ok {
			continue
		}
		d, err := DecodeDeviceDescription(dv)
		if err != nil {
			return Link{}, err
		}
		*side.dst = &d
	}
	return l, nil
}

// LinkInfo is the answer of getLinkInfo: a struct with NAME and DESCRIPTION
// (OpenCCU-Base src/rfd/XmlRpcMethods.cpp:484-486,
// src/hs485d/XmlRpcMethods.cpp:391-393).
type LinkInfo struct {
	Name        string
	Description string
	// Raw is the struct as received.
	Raw value.Struct
}

// BidcosInterface is one entry of the listBidcosInterfaces answer
// (OpenCCU-Base src/rfd/RFManager.cpp:1262-1269).
type BidcosInterface struct {
	// Address is the serial number of the interface.
	Address         string
	Description     string
	Type            string
	DutyCycle       int
	FirmwareVersion string
	// Default reports the default interface.
	Default bool
	// Connected reports a current connection to the transceiver.
	Connected bool
	// Raw is the struct as received.
	Raw value.Struct
}

// ServiceMessage is one entry of the getServiceMessages answer: an array of
// channel address, parameter name and value (OpenCCU-Base
// src/libhsscomm/HSSManager.cpp:380-393).
type ServiceMessage struct {
	Address string
	ID      string
	Value   value.Value
	// Raw is the array as received.
	Raw value.Array
}

// LGWStatus is the answer of getLGWStatus on BidCos-Wired (OpenCCU-Base
// src/hs485d/XmlRpcMethods.cpp:593-605).
type LGWStatus struct {
	Serial    string
	Connected bool
	// Raw is the struct as received.
	Raw value.Struct
}
