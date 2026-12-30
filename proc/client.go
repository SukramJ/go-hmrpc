// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package proc

import (
	"context"
	"strconv"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/value"
)

// Client calls the methods of one interface process through a Caller. It
// holds no state of its own and is safe for concurrent use when the Caller
// is.
//
// Source citations below are path:line in OpenCCU-Base at the revision
// [hmrpc.CatalogRevision]; rfd is src/rfd/XmlRpcMethods.cpp, hs485d is
// src/hs485d/XmlRpcMethods.cpp. [hmrpc.LookupMethod] lists the processes
// that serve each method.
type Client struct {
	c hmrpc.Caller
}

// New returns a Client that sends every call through c.
func New(c hmrpc.Caller) *Client { return &Client{c: c} }

// call sends method and returns its result unchanged.
func (p *Client) call(ctx context.Context, method string, params ...value.Value) (value.Value, error) {
	return p.c.Call(ctx, method, params...)
}

// exec sends a method whose result carries nothing: rfd leaves it unset,
// which the wire carries as an empty value.
func (p *Client) exec(ctx context.Context, method string, params ...value.Value) error {
	_, err := p.call(ctx, method, params...)
	return err
}

func (p *Client) callBool(ctx context.Context, method string, params ...value.Value) (bool, error) {
	v, err := p.call(ctx, method, params...)
	if err != nil {
		return false, err
	}
	return asBool(method, v)
}

func (p *Client) callInt(ctx context.Context, method string, params ...value.Value) (int, error) {
	v, err := p.call(ctx, method, params...)
	if err != nil {
		return 0, err
	}
	return asInt(method, v)
}

func (p *Client) callString(ctx context.Context, method string, params ...value.Value) (string, error) {
	v, err := p.call(ctx, method, params...)
	if err != nil {
		return "", err
	}
	return asString(method, v)
}

func (p *Client) callStruct(ctx context.Context, method string, params ...value.Value) (value.Struct, error) {
	v, err := p.call(ctx, method, params...)
	if err != nil {
		return value.Struct{}, err
	}
	return asStruct(method, v)
}

func (p *Client) callDevices(ctx context.Context, method string, params ...value.Value) ([]DeviceDescription, error) {
	v, err := p.call(ctx, method, params...)
	if err != nil {
		return nil, err
	}
	return decodeDeviceDescriptions(method, v)
}

// --- registration ---------------------------------------------------------

// Init registers a callback server: init(url, interface_id). The process
// then calls the server at url and names itself interfaceID in every
// callback (rfd :597, hs485d :501).
func (p *Client) Init(ctx context.Context, url, interfaceID string) error {
	return p.exec(ctx, "init", value.String(url), value.String(interfaceID))
}

// Deinit removes the registration of url: init with the URL alone. rfd reads
// the missing interface_id as empty, which deregisters (rfd :590, :600);
// hmrpctest/golden/xmlrpc/*/deinit_xmlrpc.request is this call.
func (p *Client) Deinit(ctx context.Context, url string) error {
	return p.exec(ctx, "init", value.String(url))
}

// Ping asks the process for a PONG event that carries callerID. The event goes
// to every registered callback server (rfd :1226, hs485d :634,
// src/libhsscomm/HSSManager.cpp:543-547). rfd answers
// an array holding true (rfd :1237,
// hmrpctest/golden/xmlrpc/BidCoS-RF/ping_xmlrpc.response), HmIP-RF a bare
// boolean (hmrpctest/golden/xmlrpc/HmIP-RF/ping_xmlrpc.response); both are
// accepted.
func (p *Client) Ping(ctx context.Context, callerID string) error {
	v, err := p.call(ctx, "ping", value.String(callerID))
	if err != nil {
		return err
	}
	_, err = asBoolOrSingleton("ping", v)
	return err
}

// --- devices --------------------------------------------------------------

// ListDevices returns every device and channel description the process
// knows (rfd :67, hs485d :56).
func (p *Client) ListDevices(ctx context.Context) ([]DeviceDescription, error) {
	return p.callDevices(ctx, "listDevices")
}

// ListTeams returns the descriptions of the teams, for example smoke
// detector groups (rfd :86).
func (p *Client) ListTeams(ctx context.Context) ([]DeviceDescription, error) {
	return p.callDevices(ctx, "listTeams")
}

// GetDeviceDescription returns the description of one device or channel
// (rfd :106, hs485d :95).
func (p *Client) GetDeviceDescription(ctx context.Context, address string) (DeviceDescription, error) {
	v, err := p.call(ctx, "getDeviceDescription", value.String(address))
	if err != nil {
		return DeviceDescription{}, err
	}
	return DecodeDeviceDescription(v)
}

// DeleteFlags select how deleteDevice deletes (rfd :122-125, the bits
// defined at src/rfd/RFManager.h:53-55).
type DeleteFlags int32

// The bits of [DeleteFlags].
const (
	// DeleteReset first returns the device to its factory settings.
	DeleteReset DeleteFlags = 0x01
	// DeleteForce also removes a device that does not answer.
	DeleteForce DeleteFlags = 0x02
	// DeleteDefer leaves the deletion of a device that does not answer
	// pending until it can be done.
	DeleteDefer DeleteFlags = 0x04
)

// DeleteDevice deletes a device: deleteDevice(address, flags), with flags
// as an integer (rfd :132, hs485d :206).
func (p *Client) DeleteDevice(ctx context.Context, address string, flags DeleteFlags) error {
	return p.exec(ctx, "deleteDevice", value.String(address), value.Int(flags))
}

// AbortDeleteDevice cancels a deferred deletion (rfd :157).
func (p *Client) AbortDeleteDevice(ctx context.Context, address string) error {
	return p.exec(ctx, "abortDeleteDevice", value.String(address))
}

// InstallMode is the mode argument of setInstallMode and addDevice
// (OpenCCU-Base src/rfd/RFManager.h:28-34). setInstallMode accepts the values
// from InstallOff to InstallPushDefaultConfig (rfd :628).
type InstallMode int32

// The values of [InstallMode].
const (
	InstallOff               InstallMode = 0
	InstallNormal            InstallMode = 1
	InstallPushDefaultConfig InstallMode = 2
)

// AddDevice teaches in a device by its serial number and returns its
// description (rfd :753).
func (p *Client) AddDevice(ctx context.Context, serial string) (DeviceDescription, error) {
	return p.addDevice(ctx, value.String(serial))
}

// AddDeviceWithMode is [Client.AddDevice] with the install mode as the
// second argument (rfd :756-758).
func (p *Client) AddDeviceWithMode(ctx context.Context, serial string, mode InstallMode) (DeviceDescription, error) {
	return p.addDevice(ctx, value.String(serial), value.Int(mode))
}

func (p *Client) addDevice(ctx context.Context, params ...value.Value) (DeviceDescription, error) {
	v, err := p.call(ctx, "addDevice", params...)
	if err != nil {
		return DeviceDescription{}, err
	}
	return DecodeDeviceDescription(v)
}

// ReplaceLevel is the replace_level argument of listReplaceableDevices
// (OpenCCU-Base src/rfd/RFManager.h:62-67). rfd defaults to ReplaceMap
// (src/rfd/RFManager.h:538); hs485d accepts and ignores it (hs485d :614-615).
type ReplaceLevel int32

// The values of [ReplaceLevel].
const (
	ReplaceAllPossible ReplaceLevel = 0
	ReplaceTypeMatch   ReplaceLevel = 1
	ReplaceMap         ReplaceLevel = 2
)

// ListReplaceableDevices returns the descriptions of the devices that the
// device newAddress can replace (rfd :1159, hs485d :610; filled at
// src/rfd/RFManager.cpp:1410-1434).
func (p *Client) ListReplaceableDevices(ctx context.Context, newAddress string) ([]DeviceDescription, error) {
	return p.callDevices(ctx, "listReplaceableDevices", value.String(newAddress))
}

// ListReplaceableDevicesLevel is [Client.ListReplaceableDevices] with the
// replace level as the second argument.
func (p *Client) ListReplaceableDevicesLevel(ctx context.Context, newAddress string, level ReplaceLevel) ([]DeviceDescription, error) {
	return p.callDevices(ctx, "listReplaceableDevices", value.String(newAddress), value.Int(level))
}

// ReplaceDevice replaces the device oldAddress by newAddress and returns the
// process's success flag (rfd :1126, hs485d :579).
func (p *Client) ReplaceDevice(ctx context.Context, oldAddress, newAddress string) (bool, error) {
	return p.callBool(ctx, "replaceDevice", value.String(oldAddress), value.String(newAddress))
}

// UpdateFirmware updates the firmware of one device and reports success
// (rfd :1112-1119). rfd answers a boolean, hs485d an array with one boolean
// per address argument (hs485d :519-525); both are accepted.
func (p *Client) UpdateFirmware(ctx context.Context, address string) (bool, error) {
	v, err := p.call(ctx, "updateFirmware", value.String(address))
	if err != nil {
		return false, err
	}
	return asBoolOrSingleton("updateFirmware", v)
}

// RefreshDeployedDeviceFirmwareList makes rfd read the list of
// user-deployed device firmware files again (rfd :1210).
func (p *Client) RefreshDeployedDeviceFirmwareList(ctx context.Context) error {
	return p.exec(ctx, "refreshDeployedDeviceFirmwareList")
}

// ClearConfigCache drops what the process has stored of a device's
// configuration; it is meant for debugging (rfd :524, hs485d :430).
func (p *Client) ClearConfigCache(ctx context.Context, address string) error {
	return p.exec(ctx, "clearConfigCache", value.String(address))
}

// RestoreConfigToDevice writes the configuration the process has stored back
// to the device (rfd :543, hs485d :448).
func (p *Client) RestoreConfigToDevice(ctx context.Context, address string) error {
	return p.exec(ctx, "restoreConfigToDevice", value.String(address))
}

// AddVirtualDeviceInstance passes a sysinfo frame, one integer per byte, and
// returns rfd's success flag (rfd :1140-1152).
func (p *Client) AddVirtualDeviceInstance(ctx context.Context, sysinfo []byte) (bool, error) {
	a := make(value.Array, len(sysinfo))
	for i, b := range sysinfo {
		a[i] = value.Int(b)
	}
	return p.callBool(ctx, "addVirtualDeviceInstance", a)
}

// SearchDevices scans the BidCos-Wired bus for new devices and returns the
// number found (hs485d :65-81).
func (p *Client) SearchDevices(ctx context.Context) (int, error) {
	return p.callInt(ctx, "searchDevices")
}

// --- paramsets and values -------------------------------------------------

// GetParamsetDescription returns the description of a paramset;
// paramsetKey is "MASTER", "VALUES" or "LINK" (rfd :180, hs485d :115).
func (p *Client) GetParamsetDescription(ctx context.Context, address, paramsetKey string) (ParamsetDescription, error) {
	v, err := p.call(ctx, "getParamsetDescription", value.String(address), value.String(paramsetKey))
	if err != nil {
		return ParamsetDescription{}, err
	}
	return DecodeParamsetDescription(v)
}

// GetParamsetID returns the id of a paramset, which the WebUI uses to pick
// an easymode page (rfd :705, hs485d :135).
func (p *Client) GetParamsetID(ctx context.Context, address, paramsetType string) (string, error) {
	return p.callString(ctx, "getParamsetId", value.String(address), value.String(paramsetType))
}

// GetParamset reads a whole paramset; paramsetKey is "MASTER", "VALUES" or
// the address of a link peer (rfd :238, hs485d :182).
func (p *Client) GetParamset(ctx context.Context, address, paramsetKey string) (value.Struct, error) {
	return p.callStruct(ctx, "getParamset", value.String(address), value.String(paramsetKey))
}

// GetParamsetMode is [Client.GetParamset] with rfd's mode argument (rfd
// :243-247). rfd refuses a mode above 1, and mode 1 for any paramset but
// VALUES (src/rfd/RFManager.cpp:69-72, :81-84). With mode 1 each member is a
// struct {VALUE, UNDEFINED}: a parameter marked undefined that has no value
// is answered with its default and UNDEFINED true, where mode 0 fails the
// whole read (src/libhsscomm/HSSParameter.cpp:252-282,
// src/libhsscomm/HSSParamset.cpp:162-175).
func (p *Client) GetParamsetMode(ctx context.Context, address, paramsetKey string, mode int32) (value.Struct, error) {
	return p.callStruct(ctx, "getParamset", value.String(address), value.String(paramsetKey), value.Int(mode))
}

// RxMode is the optional rx_mode argument of setValue and putParamset: the
// receive mode used for this one call. rfd accepts "WAKEUP" and "BURST" and
// refuses anything else with fault -5 (src/rfd/RFManager.cpp:105-113,
// :181-189; documented at rfd :324).
type RxMode string

// The values of [RxMode].
const (
	RxModeWakeup RxMode = "WAKEUP"
	RxModeBurst  RxMode = "BURST"
)

// PutParamset writes the members of set, and only those, into a paramset
// (rfd :207, hs485d :160).
func (p *Client) PutParamset(ctx context.Context, address, paramsetKey string, set value.Struct) error {
	return p.exec(ctx, "putParamset", value.String(address), value.String(paramsetKey), set)
}

// PutParamsetRxMode is [Client.PutParamset] with the rx_mode argument
// (rfd :211-215).
func (p *Client) PutParamsetRxMode(ctx context.Context, address, paramsetKey string, set value.Struct, mode RxMode) error {
	return p.exec(ctx, "putParamset", value.String(address), value.String(paramsetKey), set, value.String(mode))
}

// GetValue reads one value of the VALUES paramset (rfd :297,
// hs485d :232).
func (p *Client) GetValue(ctx context.Context, address, valueKey string) (value.Value, error) {
	return p.call(ctx, "getValue", value.String(address), value.String(valueKey))
}

// GetValueMode is [Client.GetValue] with rfd's mode argument (rfd :301-305);
// rfd refuses a mode above 1 (src/rfd/RFManager.cpp:154-157), and mode 1
// answers the struct [Client.GetParamsetMode] describes in place of the bare
// value.
func (p *Client) GetValueMode(ctx context.Context, address, valueKey string, mode int32) (value.Value, error) {
	return p.call(ctx, "getValue", value.String(address), value.String(valueKey), value.Int(mode))
}

// SetValue writes one value of the VALUES paramset (rfd :331,
// hs485d :254).
func (p *Client) SetValue(ctx context.Context, address, valueKey string, v value.Value) error {
	return p.exec(ctx, "setValue", value.String(address), value.String(valueKey), v)
}

// SetValueRxMode is [Client.SetValue] with the rx_mode argument
// (rfd :335-339).
func (p *Client) SetValueRxMode(ctx context.Context, address, valueKey string, v value.Value, mode RxMode) error {
	return p.exec(ctx, "setValue", value.String(address), value.String(valueKey), v, value.String(mode))
}

// DetermineParameter makes the device find a parameter's value by itself
// (rfd :273).
func (p *Client) DetermineParameter(ctx context.Context, address, paramsetKey, parameterID string) error {
	return p.exec(ctx, "determineParameter", value.String(address), value.String(paramsetKey), value.String(parameterID))
}

// ReportValueUsage passes the number of uses a value has in the logic layer.
// A false result means the device did not get the change yet: the process
// keeps it and passes it on when the device can next be configured (rfd :716-727, :734; hs485d :547).
func (p *Client) ReportValueUsage(ctx context.Context, address, valueID string, refCounter int32) (bool, error) {
	return p.callBool(ctx, "reportValueUsage", value.String(address), value.String(valueID), value.Int(refCounter))
}

// --- links ----------------------------------------------------------------

// GetLinks returns the links of a channel or device, or of the whole process
// when address is empty (rfd :409, hs485d :320). The flags argument
// is always sent, as the golden captures do
// (hmrpctest/golden/xmlrpc/BidCoS-RF/getLinks.request).
func (p *Client) GetLinks(ctx context.Context, address string, flags GetLinksFlags) ([]Link, error) {
	v, err := p.call(ctx, "getLinks", value.String(address), value.Int(flags))
	if err != nil {
		return nil, err
	}
	a, err := arrayOf[value.Struct]("getLinks", "link", v)
	if err != nil {
		return nil, err
	}
	out := make([]Link, 0, len(a))
	for _, e := range a {
		l, err := decodeLink(e)
		if err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, nil
}

// GetLinkPeers returns the addresses a channel is linked with. Such an
// address is a paramsetKey of GetParamset and PutParamset (rfd :362,
// hs485d :276).
func (p *Client) GetLinkPeers(ctx context.Context, address string) ([]string, error) {
	v, err := p.call(ctx, "getLinkPeers", value.String(address))
	if err != nil {
		return nil, err
	}
	return asStrings("getLinkPeers", v)
}

// GetLinkInfo returns name and description of a link (rfd :480,
// hs485d :387).
func (p *Client) GetLinkInfo(ctx context.Context, sender, receiver string) (LinkInfo, error) {
	v, err := p.call(ctx, "getLinkInfo", value.String(sender), value.String(receiver))
	if err != nil {
		return LinkInfo{}, err
	}
	m, err := newMembers("getLinkInfo", v)
	if err != nil {
		return LinkInfo{}, err
	}
	li := LinkInfo{Name: m.str("NAME"), Description: m.str("DESCRIPTION"), Raw: m.s}
	if m.err != nil {
		return LinkInfo{}, m.err
	}
	return li, nil
}

// SetLinkInfo sets name and description of a link (rfd :458,
// hs485d :367).
func (p *Client) SetLinkInfo(ctx context.Context, sender, receiver, name, description string) error {
	return p.exec(ctx, "setLinkInfo", value.String(sender), value.String(receiver), value.String(name), value.String(description))
}

// AddLink creates a link between sender and receiver (rfd :431,
// hs485d :341).
func (p *Client) AddLink(ctx context.Context, sender, receiver string) error {
	return p.exec(ctx, "addLink", value.String(sender), value.String(receiver))
}

// AddLinkWithInfo creates a link and sets its name and description in the
// same call (rfd :438-443).
func (p *Client) AddLinkWithInfo(ctx context.Context, sender, receiver, name, description string) error {
	return p.exec(ctx, "addLink", value.String(sender), value.String(receiver), value.String(name), value.String(description))
}

// RemoveLink deletes the link between sender and receiver (rfd :504,
// hs485d :411).
func (p *Client) RemoveLink(ctx context.Context, sender, receiver string) error {
	return p.exec(ctx, "removeLink", value.String(sender), value.String(receiver))
}

// ActivateLinkParamset runs the channel's link paramset for peer without a
// key press at peer; longPress picks the long-press half of it
// (rfd :567; hs485d does not register it, :668).
func (p *Client) ActivateLinkParamset(ctx context.Context, address, peer string, longPress bool) error {
	return p.exec(ctx, "activateLinkParamset", value.String(address), value.String(peer), value.Bool(longPress))
}

// SetTeam puts a channel into a team. With an empty team the channel goes
// back to the team of its own (rfd :840).
func (p *Client) SetTeam(ctx context.Context, channel, team string) error {
	return p.exec(ctx, "setTeam", value.String(channel), value.String(team))
}

// --- install mode ---------------------------------------------------------

// GetInstallMode returns the remaining install-mode time in seconds; 0 means
// the install mode is off (rfd :663).
func (p *Client) GetInstallMode(ctx context.Context) (int, error) {
	return p.callInt(ctx, "getInstallMode")
}

// SetInstallMode switches the install mode on for seconds, or off; rfd
// documents at most 600 seconds (rfd :610, :617).
func (p *Client) SetInstallMode(ctx context.Context, on bool, seconds int32) error {
	return p.exec(ctx, "setInstallMode", value.Bool(on), value.Int(seconds))
}

// SetInstallModeWithMode is [Client.SetInstallMode] with the mode as the
// third argument (rfd :625-631).
func (p *Client) SetInstallModeWithMode(ctx context.Context, on bool, seconds int32, mode InstallMode) error {
	return p.exec(ctx, "setInstallMode", value.Bool(on), value.Int(seconds), value.Int(mode))
}

// SetInstallModeForSerial switches the install mode on for seconds, limited
// to the device with the given serial number: a string third argument
// selects that mode (rfd :636-638, src/rfd/RFManager.h:33).
func (p *Client) SetInstallModeForSerial(ctx context.Context, seconds int32, serial string) error {
	return p.exec(ctx, "setInstallMode", value.Bool(true), value.Int(seconds), value.String(serial))
}

// GetKeyMismatchDevice returns the serial number of the device whose
// teach-in failed last over its AES key; reset empties the record
// (rfd :683, src/rfd/RFManager.cpp:1141-1146).
func (p *Client) GetKeyMismatchDevice(ctx context.Context, reset bool) (string, error) {
	return p.callString(ctx, "getKeyMismatchDevice", value.Bool(reset))
}

// --- interfaces -----------------------------------------------------------

// ListBidcosInterfaces returns the BidCos interfaces (rfd :911; members
// at src/rfd/RFManager.cpp:1262-1269).
func (p *Client) ListBidcosInterfaces(ctx context.Context) ([]BidcosInterface, error) {
	v, err := p.call(ctx, "listBidcosInterfaces")
	if err != nil {
		return nil, err
	}
	a, err := arrayOf[value.Struct]("listBidcosInterfaces", "BidCos interface", v)
	if err != nil {
		return nil, err
	}
	out := make([]BidcosInterface, 0, len(a))
	for _, e := range a {
		m, err := newMembers("BidCos interface", e)
		if err != nil {
			return nil, err
		}
		bi := BidcosInterface{
			Address:         m.str("ADDRESS"),
			Description:     m.str("DESCRIPTION"),
			Type:            m.str("TYPE"),
			DutyCycle:       m.int("DUTY_CYCLE"),
			FirmwareVersion: m.str("FIRMWARE_VERSION"),
			Default:         m.boolish("DEFAULT"),
			Connected:       m.boolish("CONNECTED"),
			Raw:             m.s,
		}
		if m.err != nil {
			return nil, m.err
		}
		out = append(out, bi)
	}
	return out, nil
}

// SetBidcosInterface assigns a device to a BidCos interface. With roaming
// set rfd may pick another one by reception strength (rfd :885).
func (p *Client) SetBidcosInterface(ctx context.Context, deviceAddress, interfaceAddress string, roaming bool) error {
	return p.exec(ctx, "setBidcosInterface", value.String(deviceAddress), value.String(interfaceAddress), value.Bool(roaming))
}

// SetInterfaceClock sets the clock of every BidCos interface and reports
// whether all accepted it (rfd :1094-1098, src/rfd/RFManager.cpp:1305-1320).
func (p *Client) SetInterfaceClock(ctx context.Context, utcSeconds, offsetMinutes int32) (bool, error) {
	return p.callBool(ctx, "setInterfaceClock", value.Int(utcSeconds), value.Int(offsetMinutes))
}

// LEDState is the argument of setRFLGWInfoLED (rfd :1181-1184).
type LEDState int32

// The values of [LEDState].
const (
	LEDOff       LEDState = 0
	LEDOn        LEDState = 1
	LEDBlinkSlow LEDState = 2
	LEDBlinkFast LEDState = 3
)

// SetRFLGWInfoLED sets the info LED of an RF LAN gateway (rfd :1191).
func (p *Client) SetRFLGWInfoLED(ctx context.Context, state LEDState) error {
	return p.exec(ctx, "setRFLGWInfoLED", value.Int(state))
}

// GetLGWStatus returns serial number and connection state of the
// BidCos-Wired LAN gateway (hs485d :596-603).
func (p *Client) GetLGWStatus(ctx context.Context) (LGWStatus, error) {
	v, err := p.call(ctx, "getLGWStatus")
	if err != nil {
		return LGWStatus{}, err
	}
	m, err := newMembers("getLGWStatus", v)
	if err != nil {
		return LGWStatus{}, err
	}
	st := LGWStatus{Serial: m.str("SERIAL"), Connected: m.boolish("CONNECTED"), Raw: m.s}
	if m.err != nil {
		return LGWStatus{}, m.err
	}
	return st, nil
}

// RSSIInfo returns the reception strengths between devices: a struct keyed
// by device address whose members are structs keyed by the peer address
// (rfd :851-855, :862). An entry [a][b] is an array of two strengths in dBm:
// element 0 is what a received from b, element 1 what b received from a, and
// 65536 stands for no data (src/rfd/RFManager.cpp:1148-1171, :1293-1295). The
// answer is returned as received.
func (p *Client) RSSIInfo(ctx context.Context) (value.Struct, error) {
	return p.callStruct(ctx, "rssiInfo")
}

// --- service messages -----------------------------------------------------

// GetServiceMessages returns the pending service messages (rfd :937,
// filled at src/libhsscomm/HSSManager.cpp:380-393). With no message, rfd
// leaves the result unset, which arrives as an empty value
// (hmrpctest/golden/xmlrpc/BidCoS-RF/getServiceMessages.response); HmIP-RF
// sends an empty array (hmrpctest/golden/xmlrpc/HmIP-RF/getServiceMessages.response).
// Both decode to an empty list.
func (p *Client) GetServiceMessages(ctx context.Context) ([]ServiceMessage, error) {
	v, err := p.call(ctx, "getServiceMessages")
	if err != nil {
		return nil, err
	}
	a, err := emptyOrArray("getServiceMessages", v)
	if err != nil {
		return nil, err
	}
	out := make([]ServiceMessage, 0, len(a))
	for _, e := range a {
		ea, err := asArray("service message", e)
		if err != nil {
			return nil, err
		}
		if len(ea) != 3 {
			return nil, malformed("service message of length "+strconv.Itoa(len(ea)), ea)
		}
		addr, err := asString("service message address", ea[0])
		if err != nil {
			return nil, err
		}
		id, err := asString("service message id", ea[1])
		if err != nil {
			return nil, err
		}
		out = append(out, ServiceMessage{Address: addr, ID: id, Value: ea[2], Raw: ea})
	}
	return out, nil
}

// --- metadata -------------------------------------------------------------

// GetMetadata returns one metadata entry of an object, usually a device or
// channel address (rfd :959).
func (p *Client) GetMetadata(ctx context.Context, objectID, dataID string) (value.Value, error) {
	return p.call(ctx, "getMetadata", value.String(objectID), value.String(dataID))
}

// SetMetadata sets one metadata entry of an object (rfd :985).
func (p *Client) SetMetadata(ctx context.Context, objectID, dataID string, v value.Value) error {
	return p.exec(ctx, "setMetadata", value.String(objectID), value.String(dataID), v)
}

// GetAllMetadata returns every metadata entry of an object (rfd :1009).
func (p *Client) GetAllMetadata(ctx context.Context, objectID string) (value.Struct, error) {
	return p.callStruct(ctx, "getAllMetadata", value.String(objectID))
}

// GetVolatileMetadata returns a volatile metadata entry (rfd :1022).
func (p *Client) GetVolatileMetadata(ctx context.Context, dataID string) (value.Value, error) {
	return p.call(ctx, "getVolatileMetadata", value.String(dataID))
}

// HasVolatileMetadata reports whether a volatile metadata entry exists
// (rfd :1037).
func (p *Client) HasVolatileMetadata(ctx context.Context, dataID string) (bool, error) {
	return p.callBool(ctx, "hasVolatileMetadata", value.String(dataID))
}

// SetVolatileMetadata sets a volatile metadata entry (rfd :1051).
func (p *Client) SetVolatileMetadata(ctx context.Context, dataID string, v value.Value) error {
	return p.exec(ctx, "setVolatileMetadata", value.String(dataID), v)
}

// DeleteVolatileMetadata deletes a volatile metadata entry (rfd :1068).
func (p *Client) DeleteVolatileMetadata(ctx context.Context, dataID string) error {
	return p.exec(ctx, "deleteVolatileMetadata", value.String(dataID))
}

// --- process --------------------------------------------------------------

// GetVersion returns the version string of the process (rfd :1083).
func (p *Client) GetVersion(ctx context.Context) (string, error) {
	return p.callString(ctx, "getVersion")
}

// GetLogLevel returns the process's current log level: logLevel without an
// argument (rfd :819, hs485d :566). The levels run from 0, log everything,
// to 6, fatal errors only (src/libelvutils/Logger.h:25).
func (p *Client) GetLogLevel(ctx context.Context) (int, error) {
	return p.callInt(ctx, "logLevel")
}

// SetLogLevel sets the log level and returns the level now in effect.
func (p *Client) SetLogLevel(ctx context.Context, level int32) (int, error) {
	return p.callInt(ctx, "logLevel", value.Int(level))
}

// ListMethods returns the method names the process serves
// (src/libXmlRpc/src/XmlRpcServer.cpp:229-232).
func (p *Client) ListMethods(ctx context.Context) ([]string, error) {
	v, err := p.call(ctx, "system.listMethods")
	if err != nil {
		return nil, err
	}
	return asStrings("system.listMethods", v)
}

// MethodHelp returns the help text of a method
// (src/libXmlRpc/src/XmlRpcServer.cpp:244-254).
func (p *Client) MethodHelp(ctx context.Context, method string) (string, error) {
	return p.callString(ctx, "system.methodHelp", value.String(method))
}
