// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"

	hmrpc "sukramj.dev/go-hmrpc"
)

// upnpLimit caps the UPnP description read.
const upnpLimit = 64 << 10

// upnpPath is the box's open UPnP device description.
const upnpPath = "/upnp/basic_dev.cgi"

// UPnPDevice is the device element of the box's open UPnP description at
// /upnp/basic_dev.cgi: manufacturer and model name are "openccu-lite",
// SerialNumber is the HomematicIP radio module's SGTIN, else the board
// serial, else the host name, and FriendlyName is "openccu-lite - " and the
// host name (occulited internal/ssdp/ssdp.go:270-275 at 492a141).
type UPnPDevice struct {
	DeviceType       string `xml:"deviceType"`
	FriendlyName     string `xml:"friendlyName"`
	Manufacturer     string `xml:"manufacturer"`
	ModelName        string `xml:"modelName"`
	ModelDescription string `xml:"modelDescription"`
	SerialNumber     string `xml:"serialNumber"`
	UDN              string `xml:"UDN"`
}

type upnpRoot struct {
	Device UPnPDevice `xml:"device"`
}

// ParseUPnP decodes a UPnP device description. The namespace is not
// checked; a document without a serial number is an [ErrProtocol] error.
func ParseUPnP(r io.Reader) (UPnPDevice, error) {
	var root upnpRoot
	if err := xml.NewDecoder(io.LimitReader(r, upnpLimit)).Decode(&root); err != nil {
		return UPnPDevice{}, fmt.Errorf("%w: UPnP description: %w", ErrProtocol, err)
	}
	if root.Device.SerialNumber == "" {
		return UPnPDevice{}, fmt.Errorf("%w: UPnP description without serialNumber", ErrProtocol)
	}
	return root.Device, nil
}

// UPnP reads and parses GET /upnp/basic_dev.cgi. The description is open, so
// the request carries no token.
func (c *Client) UPnP(ctx context.Context) (UPnPDevice, error) {
	req, err := http.NewRequestWithContext(withoutCredential(ctx), http.MethodGet, c.endpoint(upnpPath, nil), http.NoBody)
	if err != nil {
		return UPnPDevice{}, c.withContext(fmt.Errorf("occulited: build request: %w", err), upnpPath)
	}
	resp, err := c.calls.Do(req)
	if err != nil {
		return UPnPDevice{}, c.withContext(fmt.Errorf("occulited: GET %s: %w: %w", upnpPath, hmrpc.ErrNoConnection, err), upnpPath)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, errorBodyLimit))
		return UPnPDevice{}, c.withContext(parseAPIError(resp, req, raw), upnpPath)
	}
	d, err := ParseUPnP(resp.Body)
	return d, c.withContext(err, upnpPath)
}
