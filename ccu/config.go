// SPDX-License-Identifier: MIT
// Copyright (C) 2026 SukramJ.

package ccu

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/callback"
	"sukramj.dev/go-hmrpc/receiver"
)

// SystemType names the kind of system a [Connection] talks to.
type SystemType uint8

const (
	// SystemCCU is a CCU or a CCU-compatible system running the CCU's
	// interface processes, ReGaHss and its WebUI (OpenCCU, RaspberryMatic,
	// a CCU3).
	SystemCCU SystemType = iota
)

// String returns "ccu".
func (t SystemType) String() string {
	switch t {
	case SystemCCU:
		return "ccu"
	default:
		return "unknown"
	}
}

// Credentials authenticate against a CCU with authentication enabled: HTTP
// Basic on the interface ports and on /tclrega.exe, Session.login on
// JSON-RPC. A CCU with authentication enabled answers every call without
// them with HTTP 401 (docs/xmlrpc.md, "Wire facts").
type Credentials struct {
	Username string
	Password string
}

// Interface is one interface process the connection registers with.
type Interface struct {
	// Name is the interface process's name as the CCU knows it, such as
	// "HmIP-RF" or "BidCos-RF". It is matched against the CCU's own
	// interface list case-insensitively.
	Name string
	// URL is the endpoint of the interface process. Empty takes
	// [DefaultURL]; an interface without a default needs one.
	URL string
}

// Config configures a [Connection].
type Config struct {
	// Name identifies the connection: the routing key of its XML-RPC
	// callback route (/RPC2/<Name>) and, by default, part of every
	// interface id. It must be a [receiver.ValidName] and unique per
	// receiver.
	Name string
	// InstanceID keeps two processes registered with one CCU apart: the CCU
	// keys its callback registrations by interface id, so two processes
	// announcing the same id overwrite each other. Optional.
	InstanceID string
	// InterfaceID builds the interface id announced in init for one
	// interface. Nil takes [DefaultInterfaceID]. The id must be stable
	// across restarts: deinit before init clears a registration by URL,
	// and the id is what the CCU echoes back in every callback.
	InterfaceID func(instanceID, name, iface string) string

	// SystemType is the kind of system; the zero value is [SystemCCU].
	SystemType SystemType
	// Host is the CCU's host name or address, without port.
	Host string
	// Interfaces are the interface processes to register with. At least
	// one is required; names must be unique.
	Interfaces []Interface
	// JSONRPCPort overrides the port of the WebUI's JSON-RPC API and of
	// /ise/checkrega.cgi. Zero takes 80, or 443 with TLS.
	JSONRPCPort int
	// ReGaPort overrides the port of /tclrega.exe. Zero takes 8181, or
	// 48181 with TLS.
	ReGaPort int

	// Credentials authenticate every call; nil sends none.
	Credentials *Credentials
	// TLS, when set, makes every default endpoint use its TLS port and the
	// connection's HTTP client use this configuration. Ignored for the
	// transport when HTTPClient is set, but the default endpoints still
	// switch to their TLS ports.
	TLS *tls.Config
	// HTTPClient carries every HTTP request of the connection: interface
	// calls, JSON-RPC, ReGa and the readiness probe. Nil builds one from
	// TLS. Proxies and dialers are the consumer's to set here.
	HTTPClient *http.Client

	// Receiver is the shared callback receiver. Required, with its XML-RPC
	// listener configured.
	Receiver *receiver.Receiver
	// CallbackHost is the host put into the callback URL announced in
	// init. Empty asks [receiver.Receiver.AdvertisedHost] for the address
	// the CCU reaches this process at, at every registration.
	CallbackHost string

	// Handler receives the CCU's callbacks for every interface. PONG events
	// never reach it; they are the connection's own keep-alive. Required.
	Handler callback.Handler
	// Hooks are where the consumer's own order enters.
	Hooks Hooks
	// Watcher receives every [Event]; nil drops them.
	Watcher Watcher
	// Observer sees every call the connection makes; nil sees none.
	Observer hmrpc.Observer
	// Policy holds every threshold; zero fields take [DefaultPolicy].
	Policy Policy
	// Logger receives diagnostics; nil logs nothing.
	Logger *slog.Logger
}

// Configuration errors.
var (
	// ErrInvalidConfig wraps every validation failure of [New].
	ErrInvalidConfig = errors.New("ccu: invalid configuration")
)

// DefaultInterfaceID joins the non-empty parts with "-": instance id,
// connection name, interface name. The instance id is left out when it
// equals the name, so a consumer that defaults both to the host name does
// not repeat it in every CCU log line.
func DefaultInterfaceID(instanceID, name, iface string) string {
	parts := make([]string, 0, 3)
	if instanceID != "" && instanceID != name {
		parts = append(parts, instanceID)
	}
	if name != "" {
		parts = append(parts, name)
	}
	return strings.Join(append(parts, iface), "-")
}

// defaultEndpoint is the CCU's externally reachable endpoint of one
// interface process.
type defaultEndpoint struct {
	port, tlsPort int
	path          string
}

// defaultEndpoints are the ports lighttpd forwards to each interface
// process on a CCU (OpenCCU
// buildroot-external/overlay/base/etc/lighttpd/conf.d/webui_remoteapi.conf:72-162),
// and the path VirtualDevices serves under (OpenCCU
// buildroot-external/overlay/base/etc/config_templates/InterfacesList.xml:10).
// The TLS ports serve the same processes (docs/xmlrpc.md, "Wire facts").
// HmIP-Wired and CUxD have no entry: their endpoints are not part of that
// configuration, so a consumer names them.
var defaultEndpoints = map[string]defaultEndpoint{
	"bidcos-rf":      {port: 2001, tlsPort: 42001},
	"bidcos-wired":   {port: 2000, tlsPort: 42000},
	"hmip-rf":        {port: 2010, tlsPort: 42010},
	"virtualdevices": {port: 9292, tlsPort: 49292, path: "/groups"},
}

// DefaultURL returns the endpoint of the interface process iface on host,
// on its TLS port when useTLS is set. ok is false for an interface without
// a known default.
func DefaultURL(host, iface string, useTLS bool) (string, bool) {
	ep, ok := defaultEndpoints[strings.ToLower(iface)]
	if !ok {
		return "", false
	}
	scheme, port := "http", ep.port
	if useTLS {
		scheme, port = "https", ep.tlsPort
	}
	path := ep.path
	if path == "" {
		path = "/"
	}
	return scheme + "://" + net.JoinHostPort(host, strconv.Itoa(port)) + path, true
}

// validate checks cfg and returns the resolved interface URLs in order.
func (cfg *Config) validate() ([]string, error) {
	fail := func(format string, a ...any) ([]string, error) {
		return nil, fmt.Errorf("%w: "+format, append([]any{ErrInvalidConfig}, a...)...)
	}
	if cfg.SystemType != SystemCCU {
		return fail("system type %s is not supported", cfg.SystemType)
	}
	if !receiver.ValidName(cfg.Name) {
		return fail("name %q (letters, digits, - and _ only)", cfg.Name)
	}
	if cfg.Host == "" {
		return fail("no host")
	}
	if strings.ContainsAny(cfg.Host, "/@?#") {
		return fail("host %q must be a bare host name or address", cfg.Host)
	}
	if cfg.Receiver == nil {
		return fail("no receiver")
	}
	if cfg.Handler == nil {
		return fail("no handler")
	}
	if len(cfg.Interfaces) == 0 {
		return fail("no interfaces")
	}
	idOf := cfg.InterfaceID
	if idOf == nil {
		idOf = DefaultInterfaceID
	}
	urls := make([]string, 0, len(cfg.Interfaces))
	names := make(map[string]struct{}, len(cfg.Interfaces))
	ids := make(map[string]struct{}, len(cfg.Interfaces))
	for _, itf := range cfg.Interfaces {
		if itf.Name == "" {
			return fail("interface without a name")
		}
		key := strings.ToLower(itf.Name)
		if _, dup := names[key]; dup {
			return fail("interface %q listed twice", itf.Name)
		}
		names[key] = struct{}{}
		id := idOf(cfg.InstanceID, cfg.Name, itf.Name)
		if id == "" {
			return fail("empty interface id for %q", itf.Name)
		}
		if _, dup := ids[id]; dup {
			return fail("interface id %q built twice", id)
		}
		ids[id] = struct{}{}
		u := itf.URL
		if u == "" {
			var ok bool
			if u, ok = DefaultURL(cfg.Host, itf.Name, cfg.TLS != nil); !ok {
				return fail("interface %q has no default endpoint; set its URL", itf.Name)
			}
		}
		pu, err := url.Parse(u)
		if err != nil || (pu.Scheme != "http" && pu.Scheme != "https") || pu.Host == "" {
			return fail("interface %q: URL %q is not an http(s) URL", itf.Name, u)
		}
		urls = append(urls, u)
	}
	return urls, nil
}

// webURL returns the base URL of the WebUI side (JSON-RPC, checkrega.cgi).
func (cfg *Config) webURL() string {
	scheme, port := "http", cfg.JSONRPCPort
	if cfg.TLS != nil {
		scheme = "https"
	}
	if port == 0 {
		return scheme + "://" + hostOnly(cfg.Host)
	}
	return scheme + "://" + net.JoinHostPort(cfg.Host, strconv.Itoa(port))
}

// regaURL returns the /tclrega.exe endpoint. The ports are lighttpd's
// (OpenCCU buildroot-external/overlay/base/etc/lighttpd/conf.d/webui_remoteapi.conf:4-42).
func (cfg *Config) regaURL() string {
	scheme, port := "http", 8181
	if cfg.TLS != nil {
		scheme, port = "https", 48181
	}
	if cfg.ReGaPort != 0 {
		port = cfg.ReGaPort
	}
	return scheme + "://" + net.JoinHostPort(cfg.Host, strconv.Itoa(port)) + "/tclrega.exe"
}

// hostOnly brackets an IPv6 literal for use in a URL without a port.
func hostOnly(host string) string {
	if strings.Contains(host, ":") {
		return "[" + host + "]"
	}
	return host
}
