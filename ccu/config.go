// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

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
	// SystemHomegear is a Homegear instance: one RPC server for every
	// device family, with no ReGaHss, no WebUI JSON-RPC API and no
	// readiness marker. The connection registers, supervises and recovers
	// as on a CCU and leaves out what a Homegear instance does not have.
	SystemHomegear
	// SystemLite is an openccu-lite box: occulited holds every interface
	// process's callback subscription itself and refuses a client's init,
	// proxies calls per interface and reports what the processes send on
	// its event stream (docs/occulited.md). The connection reads that
	// stream instead of registering; see [Lite].
	SystemLite
)

// String returns "ccu", "homegear" or "openccu-lite".
func (t SystemType) String() string {
	switch t {
	case SystemCCU:
		return "ccu"
	case SystemHomegear:
		return "homegear"
	case SystemLite:
		return "openccu-lite"
	default:
		return "unknown"
	}
}

// Credentials authenticate against a CCU with authentication enabled: HTTP
// Basic on the interface ports and on /tclrega.exe, Session.login on
// JSON-RPC. A CCU with authentication enabled answers a call without them
// on those two HTTP surfaces with HTTP 401 (docs/xmlrpc.md and docs/rega.md,
// "Wire facts").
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
	// URL is the endpoint of the interface process. Its scheme selects
	// the protocol: http:// or https:// for XML-RPC, xmlrpc_bin://host:port
	// for BIN-RPC, the notation the CCU's own interface list uses. Empty
	// takes [DefaultURL] on a CCU and [DefaultHomegearURL] on Homegear; an
	// interface without a default needs one.
	URL string
}

// Config configures a [Connection].
type Config struct {
	// Name identifies the connection: the routing key of its XML-RPC
	// callback route (/RPC2/<Name> without a CallbackPathSecret) and, by default, part of every
	// interface id. It must be a [receiver.ValidName] and unique per
	// receiver.
	Name string
	// InstanceID keeps two processes registered with one CCU apart: every
	// client receives every client's PONG and tells its own by the
	// interface id (docs/ccu.md, "Wire facts"), so two processes announcing
	// the same id take each other's PONGs for their own. Optional.
	InstanceID string
	// InterfaceID builds the interface id announced in init for one
	// interface. Nil takes [DefaultInterfaceID]. The id must be stable
	// across restarts: it is what the CCU echoes back in every callback,
	// and rfd and hs485d key a registration by its callback URL and keep
	// the id of the first init for that URL, so a new id takes effect only
	// through the deinit that precedes every init (OpenCCU-Base
	// src/libhsscomm/HSSManager.cpp:271-275, :346-347).
	InterfaceID func(instanceID, name, iface string) string

	// SystemType is the kind of system; the zero value is [SystemCCU].
	SystemType SystemType
	// Host is the host name or address of the CCU or Homegear instance,
	// without port.
	Host string
	// Interfaces are the interface processes to register with. At least
	// one is required; names must be unique.
	Interfaces []Interface
	// JSONRPCPort overrides the port of the WebUI's JSON-RPC API and of
	// /ise/checkrega.cgi. Zero takes 80, or 443 with TLS. CCU only.
	JSONRPCPort int
	// ReGaPort overrides the port of /tclrega.exe. Zero takes 8181, or
	// 48181 with TLS. CCU only.
	ReGaPort int

	// Lite configures the connection to an openccu-lite box; required for
	// [SystemLite] and refused otherwise. A lite connection ignores Host,
	// Receiver, CallbackHost and CallbackPathSecret and refuses Credentials, TLS and
	// HTTPClient: the box's client carries its address, token and TLS pin,
	// and nothing calls back.
	Lite *Lite

	// Credentials authenticate every HTTP call; nil sends none. BIN-RPC
	// carries no credentials. Every HTTP call includes those to an
	// [Interface.URL] with http:// or on another host than Host; an http://
	// one is logged as a warning when TLS is set.
	Credentials *Credentials
	// TLS, when set, makes every default endpoint use its TLS port and the
	// connection's HTTP client use this configuration. Ignored for the
	// transport when HTTPClient is set, but the default endpoints still
	// switch to their TLS ports.
	TLS *tls.Config
	// HTTPClient carries every HTTP request of the connection: interface
	// calls, JSON-RPC, ReGa and the readiness probe. Nil builds one from
	// TLS that bounds each request to [xmlrpc.DefaultTimeout] and follows a
	// redirect only to the same server or from http to https on the same
	// host. Proxies and dialers are the consumer's to set here, and so is
	// then a Timeout: a call without a deadline to a process that never
	// answers otherwise holds up every later write to it. The client's own
	// CheckRedirect applies. Without one the calls follow no redirect, and the
	// readiness probe follows one to any host.
	HTTPClient *http.Client

	// Receiver is the shared callback receiver. Required, with its XML-RPC
	// listener configured when an interface speaks XML-RPC and its BIN-RPC
	// listener when one speaks BIN-RPC.
	Receiver *receiver.Receiver
	// CallbackHost is the host put into the callback URL announced in
	// init. Empty asks [receiver.Receiver.AdvertisedHost] for the address
	// the CCU reaches this process at, at every registration.
	CallbackHost string
	// CallbackPathSecret, when set, is the path segment of the XML-RPC
	// callback route in place of Name: the URL announced in init is
	// /RPC2/<CallbackPathSecret>, and a callback to /RPC2/<Name> is
	// answered 404. Empty keeps /RPC2/<Name>.
	//
	// The callback protocols carry no authentication, and supervision
	// rests on callbacks, so only the CCU should reach the route. Name and
	// interface id are no secret. A segment nobody else knows keeps other
	// hosts from the route.
	//
	// It must be a [receiver.ValidName], differ from Name and not be part
	// of an interface id; take at least 128 random bits, such as
	// crypto/rand.Text returns. It must be stable across restarts, like
	// the interface id: the deinit that precedes init names the URL, so a
	// new value leaves a registration that an unclean stop left behind in
	// place until the process drops it. The connection and the receiver do
	// not log it, but it is no secret to the CCU, which logs callback URLs
	// (OpenCCU-Base src/libhsscomm/HSSManager.cpp:123, :138), nor to
	// whoever reads the unencrypted callbacks on the network.
	//
	// BIN-RPC has no path: for a BIN-RPC interface this field changes
	// nothing, and [receiver.Config.PeerAllowlist] is the protection.
	CallbackPathSecret string

	// CallbackObserver sees every callback dispatched to the connection's
	// routes on the receiver, PONGs included; nil sees none. It is passed
	// to [receiver.WithObserver] for each route the connection registers.
	// An openccu-lite connection registers no route and ignores it.
	CallbackObserver receiver.Observer

	// Handler receives the CCU's callbacks for every interface. PONG events
	// never reach it; they are the connection's own keep-alive. Required.
	// On an openccu-lite connection, where it runs on the connection's own
	// goroutines, a panic in it is logged and ends only the call it
	// happened in.
	Handler callback.Handler
	// Hooks are where the consumer's own order enters.
	Hooks Hooks
	// Watcher receives every [Event]; nil drops them. A panic in it is
	// logged and loses that event.
	Watcher Watcher
	// Observer sees the calls of the connection's clients (interface
	// processes, JSON-RPC, ReGa), not its requests to checkrega.cgi or to
	// an openccu-lite box's HTTP API; nil sees none.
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
// interface process. A BIN-RPC endpoint has no TLS port.
type defaultEndpoint struct {
	port, tlsPort int
	path          string
	binrpc        bool
}

// binrpcScheme is the URL scheme of a BIN-RPC endpoint, as the CCU's
// interface list writes it.
const binrpcScheme = "xmlrpc_bin"

// defaultEndpoints are the ports lighttpd forwards to each interface
// process on a CCU (OpenCCU
// buildroot-external/overlay/base/etc/lighttpd/conf.d/webui_remoteapi.conf:72-162),
// and the path VirtualDevices serves under (OpenCCU
// buildroot-external/overlay/base/etc/config_templates/InterfacesList.xml:10).
// The TLS ports serve the same processes (docs/xmlrpc.md, "Wire facts").
// CUxD is the add-on's own BIN-RPC server on port 8701, where the golden
// corpus hmrpctest/golden/binrpc/CUxD was captured (docs/ccu.md, "Wire
// facts"). HmIP-Wired has no entry: that configuration defines none, so a
// consumer names a URL, which is accepted, not witnessed.
var defaultEndpoints = map[string]defaultEndpoint{
	"bidcos-rf":      {port: 2001, tlsPort: 42001},
	"bidcos-wired":   {port: 2000, tlsPort: 42000},
	"hmip-rf":        {port: 2010, tlsPort: 42010},
	"virtualdevices": {port: 9292, tlsPort: 49292, path: "/groups"},
	"cuxd":           {port: 8701, binrpc: true},
}

// Homegear's RPC servers as its shipped configuration defines them:
// XML-RPC on 2001 without TLS and on 2002 with TLS, both without
// authentication (Homegear misc/Config Directory/rpcservers.conf at
// 635834908ebc8566231400e5125ab92749f9a592, RPCServer1 and RPCServer2).
const (
	homegearPort    = 2001
	homegearTLSPort = 2002
)

// DefaultURL returns the endpoint of the interface process iface on a CCU
// at host, on its TLS port when useTLS is set. ok is false for an
// interface without a known default; CUxD's BIN-RPC endpoint has no TLS
// port, so it is plain whatever useTLS says.
func DefaultURL(host, iface string, useTLS bool) (string, bool) {
	ep, ok := defaultEndpoints[strings.ToLower(iface)]
	if !ok {
		return "", false
	}
	if ep.binrpc {
		return binrpcScheme + "://" + net.JoinHostPort(host, strconv.Itoa(ep.port)), true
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

// DefaultHomegearURL returns the XML-RPC endpoint of a Homegear instance at
// host, on its TLS port when useTLS is set. Homegear serves every device
// family on it, so every interface of a Homegear connection defaults to it.
func DefaultHomegearURL(host string, useTLS bool) string {
	if useTLS {
		return "https://" + net.JoinHostPort(host, strconv.Itoa(homegearTLSPort)) + "/"
	}
	return "http://" + net.JoinHostPort(host, strconv.Itoa(homegearPort)) + "/"
}

// isBINRPC reports whether rawURL names a BIN-RPC endpoint.
func isBINRPC(rawURL string) bool {
	scheme, _, ok := strings.Cut(rawURL, "://")
	return ok && strings.EqualFold(scheme, binrpcScheme)
}

// isHTTPS reports whether rawURL names an endpoint reached over TLS.
func isHTTPS(rawURL string) bool {
	scheme, _, ok := strings.Cut(rawURL, "://")
	return ok && strings.EqualFold(scheme, "https")
}

// redactUserinfo hides the user and password of a URL or host for an error
// message. It works on the text, because the messages are about values
// [url.Parse] may refuse, and hides everything up to the last "@": rather
// too much than a part of a password that was not escaped.
func redactUserinfo(raw string) string {
	scheme, rest, ok := strings.Cut(raw, "://")
	if !ok {
		scheme, rest = "", raw
	}
	at := strings.LastIndex(rest, "@")
	if at < 0 {
		return raw
	}
	rest = "xxxxx" + rest[at:]
	if !ok {
		return rest
	}
	return scheme + "://" + rest
}

// validHostPort reports whether addr is host:port with a host and a port
// in 1..65535, and nothing else.
func validHostPort(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" || strings.ContainsAny(host, "/?#@") {
		return false
	}
	n, err := strconv.Atoi(port)
	return err == nil && n > 0 && n <= 65535
}

// binrpcAddr returns the host:port of a BIN-RPC endpoint URL.
func binrpcAddr(rawURL string) string {
	_, addr, _ := strings.Cut(rawURL, "://")
	return strings.TrimSuffix(addr, "/")
}

// validate checks cfg and returns the resolved interface URLs in order.
func (cfg *Config) validate() ([]string, error) {
	fail := func(format string, a ...any) ([]string, error) {
		return nil, fmt.Errorf("%w: "+format, append([]any{ErrInvalidConfig}, a...)...)
	}
	if cfg.SystemType == SystemLite {
		return cfg.validateLite()
	}
	if cfg.Lite != nil {
		return fail("Lite is set, but the system type is %s", cfg.SystemType)
	}
	switch cfg.SystemType {
	case SystemCCU:
	case SystemHomegear:
		if cfg.JSONRPCPort != 0 || cfg.ReGaPort != 0 {
			return fail("a Homegear instance has no JSON-RPC API and no ReGa; leave JSONRPCPort and ReGaPort unset")
		}
	default:
		return fail("system type %s is not supported", cfg.SystemType)
	}
	if !receiver.ValidName(cfg.Name) {
		return fail("name %q (letters, digits, - and _ only)", cfg.Name)
	}
	if cfg.Host == "" {
		return fail("no host")
	}
	if strings.ContainsAny(cfg.Host, "/@?#") {
		return fail("host %q must be a bare host name or address", redactUserinfo(cfg.Host))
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
	// The messages about the secret leave its value out.
	secret := cfg.CallbackPathSecret
	if secret != "" && !receiver.ValidName(secret) {
		return fail("CallbackPathSecret is not a path segment (letters, digits, - and _ only)")
	}
	if secret == cfg.Name {
		return fail("CallbackPathSecret must not be the connection's name")
	}
	urls := make([]string, 0, len(cfg.Interfaces))
	names := make(map[string]struct{}, len(cfg.Interfaces))
	ids := make(map[string]struct{}, len(cfg.Interfaces))
	endpoints := make(map[string]string, len(cfg.Interfaces))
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
		if secret != "" && strings.Contains(id, secret) {
			return fail("CallbackPathSecret must not be part of an interface id, which every client of the CCU receives (%q)", itf.Name)
		}
		u := itf.URL
		if u == "" {
			if cfg.SystemType == SystemHomegear {
				u = DefaultHomegearURL(cfg.Host, cfg.TLS != nil)
			} else {
				var ok bool
				if u, ok = DefaultURL(cfg.Host, itf.Name, cfg.TLS != nil); !ok {
					return fail("interface %q has no default endpoint; set its URL", itf.Name)
				}
			}
		}
		if isBINRPC(u) {
			if !validHostPort(binrpcAddr(u)) {
				return fail("interface %q: URL %q is not xmlrpc_bin://host:port", itf.Name, redactUserinfo(u))
			}
			if !cfg.Receiver.BINRPCAddr().IsValid() {
				return fail("interface %q speaks BIN-RPC, but the receiver has no BIN-RPC listener", itf.Name)
			}
		} else {
			pu, err := url.Parse(u)
			if err != nil || (pu.Scheme != "http" && pu.Scheme != "https") || pu.Host == "" {
				return fail("interface %q: URL %q is neither an http(s) nor an xmlrpc_bin URL", itf.Name, redactUserinfo(u))
			}
			if !cfg.Receiver.XMLRPCAddr().IsValid() {
				return fail("interface %q speaks XML-RPC, but the receiver has no XML-RPC listener", itf.Name)
			}
		}
		// One process registered twice under the same callback URL: the
		// second registration's deinit before init removes the first.
		if prev, dup := endpoints[strings.ToLower(u)]; dup {
			return fail("interfaces %q and %q share the endpoint %s; list the process once", prev, itf.Name, redactUserinfo(u))
		}
		endpoints[strings.ToLower(u)] = itf.Name
		urls = append(urls, u)
	}
	return urls, nil
}

// validateLite checks a configuration of [SystemLite]. Its interfaces have
// no URL: the box proxies each at a path of its own.
func (cfg *Config) validateLite() ([]string, error) {
	fail := func(format string, a ...any) ([]string, error) {
		return nil, fmt.Errorf("%w: "+format, append([]any{ErrInvalidConfig}, a...)...)
	}
	switch {
	case !receiver.ValidName(cfg.Name):
		return fail("name %q (letters, digits, - and _ only)", cfg.Name)
	case cfg.Lite == nil || cfg.Lite.Client == nil:
		return fail("an openccu-lite connection needs Lite.Client")
	case cfg.Handler == nil:
		return fail("no handler")
	case len(cfg.Interfaces) == 0:
		return fail("no interfaces")
	case cfg.JSONRPCPort != 0 || cfg.ReGaPort != 0:
		return fail("an openccu-lite box has no ReGa; leave JSONRPCPort and ReGaPort unset")
	case cfg.Credentials != nil || cfg.TLS != nil || cfg.HTTPClient != nil:
		// Basic auth would displace the box client's bearer token, and the
		// box client carries its own TLS pin and transport.
		return fail("an openccu-lite connection takes its token and TLS from Lite.Client; leave Credentials, TLS and HTTPClient unset")
	}
	idOf := cfg.InterfaceID
	if idOf == nil {
		idOf = DefaultInterfaceID
	}
	names := map[string]struct{}{}
	ids := map[string]struct{}{}
	urls := make([]string, 0, len(cfg.Interfaces))
	for _, itf := range cfg.Interfaces {
		key := strings.ToLower(itf.Name)
		id := idOf(cfg.InstanceID, cfg.Name, itf.Name)
		_, dupName := names[key]
		_, dupID := ids[id]
		if err := liteInterfaceErr(itf, id); err != nil {
			return fail("%w", err)
		}
		switch {
		case dupName:
			return fail("interface %q listed twice", itf.Name)
		case dupID:
			return fail("interface id %q built twice", id)
		}
		names[key], ids[id] = struct{}{}, struct{}{}
		urls = append(urls, cfg.Lite.Client.XMLRPCURL(itf.Name))
	}
	return urls, nil
}

// liteInterfaceErr checks one interface of an openccu-lite connection
// whose interface id is id, on its own.
func liteInterfaceErr(itf Interface, id string) error {
	switch {
	case itf.Name == "":
		return errors.New("interface without a name")
	case id == "":
		return fmt.Errorf("empty interface id for %q", itf.Name)
	case itf.URL != "":
		return fmt.Errorf("interface %q: the box proxies every interface itself; leave its URL unset", itf.Name)
	}
	return nil
}

// hasWebUI reports whether the system has the CCU's WebUI side: the
// readiness marker, the JSON-RPC API and ReGa.
func (cfg *Config) hasWebUI() bool { return cfg.SystemType == SystemCCU }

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
