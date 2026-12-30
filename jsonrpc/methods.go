// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors. Portions derived from aiohomematic, Copyright 2021-2026 SukramJ and Daniel Perna, MIT.

package jsonrpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	hmrpc "sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/internal/clip"
)

// backupDownloadTimeout is the per-request HTTP timeout for the CCU backup
// download. The CCU creates the archive before serving it, which takes longer
// than an API call.
const backupDownloadTimeout = 5 * time.Minute

// The methods in this file are typed wrappers around [Client.Call]. Each
// sends at least the argument names the method table declares for its method
// (a test checks the wrappers against [Methods], or against the table's own
// lines for a method the catalogue does not list) and decodes the result into
// a Go type.

// DeviceDetail holds a single entry returned by [Client.GetDeviceDetails].
// Device.listAllDetail answers an array with one object per device
// (OpenCCU-Base www/api/methods/device/listalldetail.tcl:211-300).
type DeviceDetail = map[string]any

// DeleteSystemVariable removes the system variable identified by name.
//
// Wire: SysVar.deleteSysVarByName, params: {name: name}.
func (c *Client) DeleteSystemVariable(ctx context.Context, name string) error {
	return c.Call(ctx, "SysVar.deleteSysVarByName", Params{
		"name": name,
	}, nil)
}

// RenameChannel sets the display name of the channel identified by its
// ISE-ID.
//
// Wire: Channel.setName, params: {id: iseID, name: newName}.
func (c *Client) RenameChannel(ctx context.Context, iseID, newName string) error {
	return c.Call(ctx, "Channel.setName", Params{
		"id":   iseID,
		"name": newName,
	}, nil)
}

// RenameDevice sets the display name of the device identified by its ISE-ID.
//
// Wire: Device.setName, params: {id: iseID, name: newName}.
func (c *Client) RenameDevice(ctx context.Context, iseID, newName string) error {
	return c.Call(ctx, "Device.setName", Params{
		"id":   iseID,
		"name": newName,
	}, nil)
}

// SetLinkInfo updates the name and description of a direct-link between two
// channels on the given interface.
//
// Wire: Interface.setLinkInfo, params: {interface, sender, receiver, name,
// description}.
//
// The two address keys are the short form. The method table names the same two
// addresses senderAddress and receiverAddress for Interface.getLinkInfo
// (OpenCCU-Base www/api/methods.conf:129-134, :351-356); sending those here
// leaves a declared argument unset, and the API rejects the call.
func (c *Client) SetLinkInfo(ctx context.Context, iface, sender, receiver, name, description string) error {
	return c.Call(ctx, "Interface.setLinkInfo", Params{
		"interface":   iface,
		"sender":      sender,
		"receiver":    receiver,
		"name":        name,
		"description": description,
	}, nil)
}

// SetInstallModeHMIP enters or leaves HmIP pairing mode on the given
// interface. duration is the pairing window in seconds (0 to exit
// immediately).
//
// The pairing is open to every device: the call selects installMode ALL, for
// which the CCU's script reads neither address nor key; only installMode LOCAL
// does, and it needs the device's key (OpenCCU-Base
// www/api/methods/interface/setinstallmodehmip.tcl:55-68). A deviceAddress
// together with on is therefore refused with [hmrpc.ErrUnsupported] before
// anything is sent, instead of opening the interface to more than was asked
// for. The XML-RPC method setInstallModeWithWhitelist of HmIP-RF limits the
// pairing to named devices.
//
// Wire: Interface.setInstallModeHMIP, with on as the string "true" or "false",
//
// params: {interface, on, time, installMode, address, key, keymode}.
func (c *Client) SetInstallModeHMIP(ctx context.Context, iface string, on bool, duration int, deviceAddress string) error {
	if on && deviceAddress != "" {
		return c.wrap("Interface.setInstallModeHMIP", fmt.Errorf("pairing limited to device %q: %w", deviceAddress, hmrpc.ErrUnsupported))
	}
	onStr := "false"
	if on {
		onStr = "true"
	}
	return c.Call(ctx, "Interface.setInstallModeHMIP", Params{
		"interface":   iface,
		"on":          onStr,
		"time":        duration,
		"installMode": "ALL",
		"address":     deviceAddress,
		"key":         "",
		"keymode":     "",
	}, nil)
}

// GetDeviceDetails returns the full detail map for all known devices. The
// returned slice contains one map per device; the CCU's keys are id, name,
// address, interface, type and channels among others
// (hmrpctest/golden/jsonrpc/api/Device.listAllDetail).
//
// Wire: Device.listAllDetail (no params).
func (c *Client) GetDeviceDetails(ctx context.Context) ([]DeviceDetail, error) {
	var result []DeviceDetail
	if err := c.Call(ctx, "Device.listAllDetail", nil, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// SuppressServiceMessage sets or clears the suppression flag on a service
// message for the given channel parameter.
//
// Wire: Interface.suppressServiceMessages,
//
// params: {interface, channelAddress, parameterId, suppress}.
func (c *Client) SuppressServiceMessage(ctx context.Context, iface, channelAddress, parameterID string, suppress bool) error {
	return c.Call(ctx, "Interface.suppressServiceMessages", Params{
		"interface":      iface,
		"channelAddress": channelAddress,
		"parameterId":    parameterID,
		"suppress":       suppress,
	}, nil)
}

// InterfaceGetLinks returns the direct-link list for the channel identified
// by channelAddress on the given interface.
//
// Wire: Interface.getLinks,
//
// params: {interface, address, flags}.
func (c *Client) InterfaceGetLinks(ctx context.Context, iface, channelAddress string, flags int) ([]map[string]any, error) {
	var result []map[string]any
	if err := c.Call(ctx, "Interface.getLinks", Params{
		"interface": iface,
		"address":   channelAddress,
		"flags":     flags,
	}, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// ExecuteProgram runs the CCU automation program identified by its ISE-ID.
// The CCU answers whether the program ran (OpenCCU-Base
// www/api/methods/program/execute.tcl:12-21); a false is not reported as an
// error.
//
// Wire: Program.execute, params: {id: iseID}.
func (c *Client) ExecuteProgram(ctx context.Context, iseID string) error {
	return c.Call(ctx, "Program.execute", Params{
		"id": iseID,
	}, nil)
}

// RoomEntry is the typed shape returned by [Client.GetAllRoomsRaw].
// It has the shape of the CCU's Room.getAll answer: each entry carries the
// room's ISE-ID, the operator-assigned name, and the list of channel
// ISE-IDs assigned to it.
type RoomEntry struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	ChannelIDs []string `json:"channelIds"`
}

// SubsectionEntry is the same envelope as [RoomEntry] but for
// "Gewerke" / functions. The CCU treats rooms and functions as
// parallel taxonomies.
type SubsectionEntry struct {
	ID         string   `json:"id"`
	Name       string   `json:"name"`
	ChannelIDs []string `json:"channelIds"`
}

// GetAllRoomsRaw returns every room with its name and member channels in
// one round trip.
//
// Wire: Room.getAll (no params).
func (c *Client) GetAllRoomsRaw(ctx context.Context) ([]RoomEntry, error) {
	var result []RoomEntry
	if err := c.Call(ctx, "Room.getAll", nil, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// GetAllFunctionsRaw returns every function (Subsection) with its name and
// member channels.
//
// Wire: Subsection.getAll (no params).
func (c *Client) GetAllFunctionsRaw(ctx context.Context) ([]SubsectionEntry, error) {
	var result []SubsectionEntry
	if err := c.Call(ctx, "Subsection.getAll", nil, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// IsInterfacePresent reports whether the process behind the given interface
// answers the CCU's system.listMethods now (OpenCCU-Base
// www/api/methods/interface/ispresent.tcl:12-16).
//
// Wire: Interface.isPresent, params: {interface: iface}.
func (c *Client) IsInterfacePresent(ctx context.Context, iface string) (bool, error) {
	var result bool
	if err := c.Call(ctx, "Interface.isPresent", Params{
		"interface": iface,
	}, &result); err != nil {
		return false, err
	}
	return result, nil
}

// SetSystemVariableBool sets a boolean system variable on the CCU. The value
// goes out as 0 or 1: the CCU's script compares it with these and turns
// anything else into one of them by a >= comparison (OpenCCU-Base
// www/api/methods/sysvar/setbool.tcl:16-23).
//
// Wire: SysVar.setBool, params: {name, value}.
func (c *Client) SetSystemVariableBool(ctx context.Context, name string, value bool) error {
	intVal := 0
	if value {
		intVal = 1
	}
	return c.Call(ctx, "SysVar.setBool", Params{
		"name":  name,
		"value": intVal,
	}, nil)
}

// SetSystemVariableFloat sets a numeric (float or enum-index) system
// variable. Both float and integer/enum sysvars use the same SysVar.setFloat
// wire call.
//
// Wire: SysVar.setFloat, params: {name, value}.
func (c *Client) SetSystemVariableFloat(ctx context.Context, name string, value float64) error {
	return c.Call(ctx, "SysVar.setFloat", Params{
		"name":  name,
		"value": value,
	}, nil)
}

// CreateSystemVariableBool creates a new boolean system variable on the CCU.
// initVal is the initial state (false = 0, true = 1).
//
// Wire: SysVar.createBool, params: {name, init_val, internal, chnID}.
func (c *Client) CreateSystemVariableBool(ctx context.Context, name string, initVal bool) (map[string]any, error) {
	iv := 0
	if initVal {
		iv = 1
	}
	var result map[string]any
	if err := c.Call(ctx, "SysVar.createBool", Params{
		"name":     name,
		"init_val": iv,
		"internal": 0,
		"chnID":    -1,
	}, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// CreateSystemVariableFloat creates a new float system variable on the CCU.
// minValue and maxValue define the allowed range; the CCU has no default for
// either.
//
// Wire: SysVar.createFloat, params: {name, minValue, maxValue, internal,
// chnID}.
func (c *Client) CreateSystemVariableFloat(ctx context.Context, name string, minValue, maxValue float64) (map[string]any, error) {
	var result map[string]any
	if err := c.Call(ctx, "SysVar.createFloat", Params{
		"name":     name,
		"minValue": minValue,
		"maxValue": maxValue,
		"internal": 0,
		"chnID":    -1,
	}, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// GetAllSystemVariables fetches the raw list of all system variables from the
// CCU. Marker-based filtering is the caller's responsibility.
//
// Wire: SysVar.getAll (no params).
func (c *Client) GetAllSystemVariables(ctx context.Context) ([]map[string]any, error) {
	var result []map[string]any
	if err := c.Call(ctx, "SysVar.getAll", nil, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// GetAllPrograms fetches the raw list of all automation programs from the
// CCU. Marker-based filtering is the caller's responsibility.
//
// Wire: Program.getAll (no params).
func (c *Client) GetAllPrograms(ctx context.Context) ([]map[string]any, error) {
	var result []map[string]any
	if err := c.Call(ctx, "Program.getAll", nil, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// PutParamset writes a set of key/value pairs to a paramset on the CCU.
// values is the slice of parameters to apply (CCU "set" field), each a map
// with name, type and value (OpenCCU-Base
// www/api/methods/interface/putparamset.tcl:9-13).
//
// Wire: Interface.putParamset, params: {interface, address, paramsetKey,
// set}.
func (c *Client) PutParamset(ctx context.Context, iface, address, paramsetKey string, values []map[string]any) error {
	return c.Call(ctx, "Interface.putParamset", Params{
		"interface":   iface,
		"address":     address,
		"paramsetKey": paramsetKey,
		"set":         values,
	}, nil)
}

// SetValue writes a single parameter to the CCU. valueType names the XML-RPC
// type the CCU sends the value as: string, int, double or bool (OpenCCU-Base
// www/api/methods/interface/setvalue.tcl:9).
//
// Wire: Interface.setValue, params: {interface, address, valueKey, type,
// value}.
func (c *Client) SetValue(ctx context.Context, iface, address, parameter, valueType string, value any) error {
	return c.Call(ctx, "Interface.setValue", Params{
		"interface": iface,
		"address":   address,
		"valueKey":  parameter,
		"type":      valueType,
		"value":     value,
	}, nil)
}

// SetSystemVariable sets a system variable on the CCU with automatic type
// dispatch: a bool goes to [Client.SetSystemVariableBool] (SysVar.setBool), a
// float64 to [Client.SetSystemVariableFloat] (SysVar.setFloat).
//
// Returns [hmrpc.ErrUnsupported] for string values: a string variable is
// written by a ReGa script ([Client.RunScript]).
func (c *Client) SetSystemVariable(ctx context.Context, name string, value any) error {
	switch v := value.(type) {
	case bool:
		return c.SetSystemVariableBool(ctx, name, v)
	case float64:
		return c.SetSystemVariableFloat(ctx, name, v)
	case float32:
		return c.SetSystemVariableFloat(ctx, name, float64(v))
	case int:
		return c.SetSystemVariableFloat(ctx, name, float64(v))
	case int32:
		return c.SetSystemVariableFloat(ctx, name, float64(v))
	case int64:
		return c.SetSystemVariableFloat(ctx, name, float64(v))
	default:
		return fmt.Errorf("jsonrpc.SetSystemVariable: unsupported value type %T for sysvar %q: %w", value, name, hmrpc.ErrUnsupported)
	}
}

// GetInstallMode returns the current pairing mode for the given interface (0
// = off, >0 = remaining seconds).
//
// Wire: Interface.getInstallMode, params: {interface: iface}.
func (c *Client) GetInstallMode(ctx context.Context, iface string) (int, error) {
	var result int
	if err := c.Call(ctx, "Interface.getInstallMode", Params{
		"interface": iface,
	}, &result); err != nil {
		return 0, err
	}
	return result, nil
}

// BidcosInterface is one gateway entry returned by
// [Client.ListBidcosInterfaces]. It carries the per-gateway radio
// utilisation the CCU exposes for a BidCos interface (the CCU's own
// antenna plus any LAN gateways). DutyCycle and CarrierSense are
// percentages in the 0..100 range, or -1 when the CCU did not report
// the value.
type BidcosInterface struct {
	// Address is the gateway serial number (e.g. "OEQ1234567").
	Address string
	// Description is the human-readable gateway description.
	Description string
	// Type is the gateway type string (e.g. "CCU2", "HM-LGW").
	Type string
	// DutyCycle is the transmit duty cycle in percent (0..100), or -1
	// when unknown.
	DutyCycle int
	// CarrierSense is the receive carrier-sense load in percent (0..100),
	// or -1 when unknown. The CCU's Interface.listBidcosInterfaces does not
	// answer it (OpenCCU-Base
	// www/api/methods/interface/listbidcosinterfaces.tcl:28-36).
	CarrierSense int
	// Connected reports whether the gateway is currently reachable.
	Connected bool
	// Default reports whether this gateway is the interface's default
	// (primary) gateway.
	Default bool
}

// ListBidcosInterfaces returns the BidCos gateways attached to the named
// interface together with their radio utilisation. It only reads.
//
// Wire: Interface.listBidcosInterfaces, params: {interface: iface}. The
// CCU emits per gateway: address, description, dutyCycle, isConnected,
// isDefault, fwVersion, type (OpenCCU-Base
// www/api/methods/interface/listbidcosinterfaces.tcl:28-36). dutyCycle arrives
// as a JSON string, isConnected and isDefault as booleans.
func (c *Client) ListBidcosInterfaces(ctx context.Context, iface string) ([]BidcosInterface, error) {
	var raw []map[string]any
	if err := c.Call(ctx, "Interface.listBidcosInterfaces", Params{
		"interface": iface,
	}, &raw); err != nil {
		return nil, err
	}
	return DecodeBidcosInterfaces(raw), nil
}

// DecodeBidcosInterfaces converts gateway maps keyed the way
// Interface.listBidcosInterfaces answers (address, description, type,
// dutyCycle, carrierSense, isConnected, isDefault). Values may be strings
// (the JSON-RPC wrapper), JSON numbers or native integers and booleans (an
// XML-RPC answer renamed to these keys).
func DecodeBidcosInterfaces(raw []map[string]any) []BidcosInterface {
	out := make([]BidcosInterface, 0, len(raw))
	for _, m := range raw {
		out = append(out, BidcosInterface{
			Address:      bidcosString(m, "address"),
			Description:  bidcosString(m, "description"),
			Type:         bidcosString(m, "type"),
			DutyCycle:    bidcosPercent(m, "dutyCycle"),
			CarrierSense: bidcosPercent(m, "carrierSense"),
			Connected:    bidcosBool(m, "isConnected"),
			Default:      bidcosBool(m, "isDefault"),
		})
	}
	return out
}

// bidcosString extracts a string value from a decoded JSON map, returning
// "" when the key is absent or not a string.
func bidcosString(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}

// bidcosBool extracts a boolean value from a decoded JSON map. It accepts
// a native JSON bool as well as the strings "true" and "1"; anything else
// is false.
func bidcosBool(m map[string]any, key string) bool {
	switch v := m[key].(type) {
	case bool:
		return v
	case string:
		return v == "true" || v == "1"
	default:
		return false
	}
}

// bidcosPercent coerces a duty-cycle / carrier-sense field into a 0..100
// integer percentage. The CCU quotes the duty cycle, so both the string and
// native-number shapes are handled. Returns -1 when the
// key is absent or cannot be parsed.
func bidcosPercent(m map[string]any, key string) int {
	switch v := m[key].(type) {
	case float64:
		return int(v)
	case int:
		return v
	case json.Number:
		if n, err := v.Int64(); err == nil {
			return int(n)
		}
	case string:
		if v == "" {
			return -1
		}
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			return n
		}
	}
	return -1
}

// GetSystemVariable reads the current value of the named CCU system variable.
// The CCU answers a string whatever the variable's type, empty for a variable
// that does not exist (OpenCCU-Base
// www/api/methods/sysvar/getvaluebyname.tcl:21). An answer of another JSON
// type is passed on as encoding/json decodes it, null as nil.
//
// Wire: SysVar.getValueByName, params: {name: name}.
func (c *Client) GetSystemVariable(ctx context.Context, name string) (any, error) {
	var result any
	if err := c.Call(ctx, "SysVar.getValueByName", Params{
		"name": name,
	}, &result); err != nil {
		return nil, err
	}
	return result, nil
}

// DownloadBackup downloads a fresh CCU config backup from the CCU's
// cp_security.cgi endpoint. The CCU creates the archive on demand. Returns the
// raw archive bytes.
//
// The call requires an active JSON-RPC session because the CCU's CGI uses the
// session ID for authentication. The CGI finds the ID in the URL only between
// two @ signs and strips them for the lookup (OpenCCU-Base
// www/tcl/eq3_old/session.tcl:312, :339), while the JSON-RPC login answers the
// bare ID. The WebUI's own backup button opens the same URL
// (www/config/cp_security.cgi:1027), whose action answers with the .sbk archive
// (www/config/backup.tcl:24-56). A session ID holds letters and digits only, so
// url.QueryEscape changes nothing unless a backend uses other characters.
//
// Wire: GET
// {baseURL}/config/cp_security.cgi?sid=@{session_id}@&action=create_backup
// (5-minute timeout).
//
// The archive is read into memory whatever its size: how large a CCU's backup
// gets is not recorded, so there is no limit to name here.
// [Client.DownloadBackupTo] leaves the limit to the caller. An answer that is no
// archive is an error. An empty one matches [hmrpc.ErrMalformed]: the CGI
// prints nothing for a session it does not accept
// (www/config/cp_security.cgi:1632). So does an HTML page. The CGI's own report
// "ERROR: creating backup" (www/config/backup.tcl:48) matches
// [hmrpc.ErrInternalBackendException].
func (c *Client) DownloadBackup(ctx context.Context) ([]byte, error) {
	var b bytes.Buffer
	if _, err := c.DownloadBackupTo(ctx, &b); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// DownloadBackupTo is [Client.DownloadBackup] for an archive that goes to w as it
// arrives, a file for one, and returns how many bytes w took. An error of w ends
// the download, so a w that refuses more than it wants to hold is the limit of
// its size. An answer that is no archive writes nothing; after any other error w
// may hold a part of the archive.
func (c *Client) DownloadBackupTo(ctx context.Context, w io.Writer) (int64, error) {
	c.mu.Lock()
	sid := c.sessionID
	c.mu.Unlock()
	if sid == "" {
		return 0, c.wrap("download_backup", fmt.Errorf("no active JSON-RPC session: %w", hmrpc.ErrAuthFailure))
	}

	base := c.backupBaseURL()
	if base == "" {
		return 0, c.wrap("download_backup", fmt.Errorf("cannot derive the base URL from the endpoint: %w", hmrpc.ErrUnsupported))
	}

	downloadURL := base + "/config/cp_security.cgi?sid=@" + url.QueryEscape(sid) + "@&action=create_backup"

	// The archive is created before it is served, which takes far longer
	// than an API call; keep the client, replace the timeout.
	hc := *c.httpClient
	hc.Timeout = backupDownloadTimeout

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, downloadURL, http.NoBody)
	if err != nil {
		return 0, c.wrap("download_backup", fmt.Errorf("build request: %w", withoutURL(err)))
	}

	resp, err := hc.Do(req)
	if err != nil {
		return 0, c.wrap("download_backup", fmt.Errorf("%w: %w", hmrpc.ErrNoConnection, withoutURL(err)))
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		// The body is left unread: nothing uses it, and it has no known end.
		return 0, c.wrap("download_backup", fmt.Errorf("CCU returned HTTP %d: %w", resp.StatusCode, hmrpc.ErrInternalBackendException))
	}

	head := make([]byte, archiveHead)
	n, err := io.ReadFull(resp.Body, head)
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return 0, c.wrap("download_backup", fmt.Errorf("read response body: %w", err))
	}
	head = head[:n]
	if err := checkArchive(head); err != nil {
		return 0, c.wrap("download_backup", err)
	}
	written, err := io.Copy(w, io.MultiReader(bytes.NewReader(head), resp.Body))
	if err != nil {
		return written, c.wrap("download_backup", fmt.Errorf("copy the archive: %w", err))
	}
	return written, nil
}

// archiveHead is how much of a backup answer tells whether it is an archive:
// what [http.DetectContentType] looks at.
const archiveHead = 512

// withoutURL drops the URL net/http puts in front of a transport error: the
// backup's URL carries the session ID, and the error may reach a log.
func withoutURL(err error) error {
	if ue, ok := errors.AsType[*url.Error](err); ok {
		return ue.Err
	}
	return err
}

// checkArchive reports by its beginning an answer of the backup CGI that is no
// archive.
func checkArchive(data []byte) error {
	switch {
	case len(data) == 0:
		return fmt.Errorf("empty answer instead of an archive: %w", hmrpc.ErrMalformed)
	case strings.HasPrefix(http.DetectContentType(data), "text/html"):
		return fmt.Errorf("HTML page instead of an archive: %w", hmrpc.ErrMalformed)
	case bytes.HasPrefix(bytes.TrimLeft(data, "\r\n"), []byte("ERROR: creating backup")):
		return fmt.Errorf("the CCU could not create the backup: %w", hmrpc.ErrInternalBackendException)
	}
	return nil
}

// GetHTTPSRedirectEnabled queries the CCU for its current HTTPS-redirect flag.
// The CCU answers with the number 1 or 0 (OpenCCU-Base
// www/api/methods/ccu/gethttpsredirectenabled.tcl:12); a JSON boolean reads the
// same, no result reads as false, and any other answer is
// [hmrpc.ErrMalformed].
//
// Wire: CCU.getHttpsRedirectEnabled (no params).
func (c *Client) GetHTTPSRedirectEnabled(ctx context.Context) (bool, error) {
	return c.callFlag(ctx, "CCU.getHttpsRedirectEnabled")
}

// GetAuthEnabled queries the CCU for whether authentication is required.
// The CCU answers with the number 1 or 0 (OpenCCU-Base
// www/api/methods/ccu/getauthenabled.tcl:12-16); a JSON boolean reads the same,
// no result reads as false, and any other answer is [hmrpc.ErrMalformed].
//
// Wire: CCU.getAuthEnabled (no params).
func (c *Client) GetAuthEnabled(ctx context.Context) (bool, error) {
	return c.callFlag(ctx, "CCU.getAuthEnabled")
}

// callFlag calls a method without parameters that answers a flag, as the
// number 1 or 0 or as a JSON boolean.
func (c *Client) callFlag(ctx context.Context, method string) (bool, error) {
	var result any
	if err := c.Call(ctx, method, nil, &result); err != nil {
		return false, err
	}
	switch v := result.(type) {
	case nil:
		return false, nil
	case bool:
		return v, nil
	case float64:
		if v == 0 || v == 1 {
			return v == 1, nil
		}
	}
	return false, c.wrap(method, fmt.Errorf("flag answered as %s: %w", clip.Name(fmt.Sprint(result)), hmrpc.ErrMalformed))
}

// InterfaceEntry is one entry returned by [Client.ListInterfaces].
type InterfaceEntry struct {
	// Type is the answer's type or, as the CCU sends none, its name
	// (e.g. "HmIP-RF", "BidCos-RF").
	Type string `json:"type"`
	// Address is the answer's address or, as the CCU sends none, its name:
	// the identifier the other Interface.* methods take.
	Address string `json:"address"`
	// Port is the XML-RPC port on which the interface listens.
	Port int `json:"port"`
	// URL is the answer's url; the CCU sends none.
	URL string `json:"url"`
}

// ListInterfaces enumerates the CCU's interfaces: every entry of its
// interface list (OpenCCU-Base
// src/webui/www/api/methods/interface/listinterfaces.tcl:18-29).
//
// Wire: Interface.listInterfaces (no params).
func (c *Client) ListInterfaces(ctx context.Context) ([]InterfaceEntry, error) {
	var raw []map[string]any
	if err := c.Call(ctx, "Interface.listInterfaces", nil, &raw); err != nil {
		return nil, err
	}
	out := make([]InterfaceEntry, 0, len(raw))
	for _, m := range raw {
		entry := InterfaceEntry{}
		// The CCU answers with name, port and info only
		// (hmrpctest/golden/jsonrpc/api/Interface.listInterfaces.response).
		// name is the interface identifier, so it seeds both fields; an
		// explicit type or address of another backend wins.
		if v, ok := m["name"].(string); ok {
			entry.Type = v
			entry.Address = v
		}
		if v, ok := m["type"].(string); ok && v != "" {
			entry.Type = v
		}
		if v, ok := m["address"].(string); ok && v != "" {
			entry.Address = v
		}
		if v, ok := m["port"].(float64); ok {
			entry.Port = int(v)
		}
		if v, ok := m["url"].(string); ok {
			entry.URL = v
		}
		out = append(out, entry)
	}
	return out, nil
}

// backupBaseURL derives the CCU base URL from the configured JSON-RPC endpoint
// by stripping the "/api/homematic.cgi" suffix. The JSON-RPC entry point and
// the config CGIs lie side by side under the CCU's document root (OpenCCU-Base
// www/api/homematic.cgi, www/config/cp_security.cgi), so the trimmed prefix
// plus "/config/…" addresses the same server. An endpoint without the suffix
// yields its scheme and host; one that cannot be parsed yields "".
func (c *Client) backupBaseURL() string {
	const jsonRPCPath = "/api/homematic.cgi"
	ep := strings.TrimRight(c.cfg.endpoint, "/")
	if before, ok := strings.CutSuffix(ep, jsonRPCPath); ok {
		return before
	}
	// Fallback: try to use the URL up to the path root.
	u, err := url.Parse(ep)
	if err != nil {
		return ""
	}
	return u.Scheme + "://" + u.Host
}
