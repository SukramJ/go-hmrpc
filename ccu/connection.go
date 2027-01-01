// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package ccu

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"sukramj.dev/go-hmrpc"
	"sukramj.dev/go-hmrpc/binrpc"
	"sukramj.dev/go-hmrpc/jsonrpc"
	"sukramj.dev/go-hmrpc/occulited"
	"sukramj.dev/go-hmrpc/proc"
	"sukramj.dev/go-hmrpc/receiver"
	"sukramj.dev/go-hmrpc/rega"
	"sukramj.dev/go-hmrpc/reliability"
	"sukramj.dev/go-hmrpc/value"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// Hooks are the two places where the consumer's own order enters. Both
// run on the connection's goroutines with a context that ends on
// [Connection.Close]; nil skips a hook. A panic counts as an error: it is
// logged with its stack and reported as [HookFailed].
type Hooks struct {
	// BeforeRegister runs once, after the readiness gate and before the
	// first interface is registered: what must exist before devices are
	// announced is loaded here (device names, for a consumer that labels
	// devices). An error is reported as [HookFailed]; the registration
	// goes ahead, because an interface left unregistered loses every
	// event.
	BeforeRegister func(ctx context.Context) error
	// AfterReconnect runs after an interface that had been connected is
	// registered again, before it reports [StateConnected]. Calls through
	// [Connection.Interface] already pass, so the consumer reads back the
	// values it may have missed here. An error fails the recovery attempt,
	// which is retried after the backoff. On an openccu-lite connection it
	// also runs for a connected interface whose events the stream may have
	// missed; the interface then stays connected whatever it returns.
	AfterReconnect func(ctx context.Context, iface string) error
}

// Errors of a [Connection].
var (
	// ErrNotConnected is returned by a call on an interface that is not
	// registered; it wraps [hmrpc.ErrNoConnection].
	ErrNotConnected = fmt.Errorf("ccu: interface not connected: %w", hmrpc.ErrNoConnection)
	// ErrStillRunning is returned by [Connection.Close] when code of the
	// consumer, which the error names, did not return in time.
	ErrStillRunning = errors.New("ccu: consumer code still running")
	// ErrUnknownInterface is returned for an interface name the
	// configuration does not list.
	ErrUnknownInterface = errors.New("ccu: unknown interface")
	// ErrNoCallbackHost is returned by a registration when neither
	// [Config.CallbackHost] nor the receiver names the host the CCU should
	// call back.
	ErrNoCallbackHost = errors.New("ccu: no callback host")
	// ErrStarted is returned by a second [Connection.Start].
	ErrStarted = errors.New("ccu: already started")
	// ErrClosed is returned by [Connection.Start],
	// [Connection.AddInterface] and [Connection.RemoveInterface] after
	// [Connection.Close].
	ErrClosed = errors.New("ccu: closed")
	// ErrInterfaceExists is returned by [Connection.AddInterface] for a
	// name the connection already carries.
	ErrInterfaceExists = errors.New("ccu: interface already on the connection")
	// ErrUnsupported is returned by a method the connection's system type
	// does not offer: [Connection.AddInterface] and
	// [Connection.RemoveInterface] outside [SystemLite].
	ErrUnsupported = errors.New("ccu: not supported for this system type")
)

// Connection is one supervised connection to a CCU, a Homegear instance or
// an openccu-lite box. Its methods are safe for concurrent use.
type Connection struct {
	cfg    Config
	pol    Policy
	log    *slog.Logger
	hc     *http.Client
	webURL string
	json   *jsonrpc.Client
	rega   *rega.Client

	// set is the interfaces the connection carries. It is replaced, never
	// changed in place, so a reader ranges over a snapshot without a lock;
	// setMu orders the replacements ([Connection.AddInterface],
	// [Connection.RemoveInterface]) and Close's final read.
	set   atomic.Pointer[ifaceSet]
	setMu sync.Mutex

	// liteMu orders what the event stream says about the box's interfaces
	// against a change of set, so an interface added or removed between
	// two stream messages is judged by the box's latest word; openccu-lite
	// only.
	liteMu  sync.Mutex
	liteBox liteBox

	notifyMu sync.Mutex

	mu      sync.Mutex
	started bool
	closed  bool
	// runCtx is the context of the running connection, for an interface
	// added after Start.
	runCtx    context.Context
	cancel    context.CancelFunc
	booted    chan struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error

	// runs counts the consumer's code in progress, by name.
	runningMu sync.Mutex
	runs      map[string]int
}

// New validates cfg and builds the connection's clients. Nothing is sent
// before [Connection.Start].
func New(cfg Config) (*Connection, error) {
	urls, err := cfg.validate()
	if err != nil {
		return nil, err
	}
	if err := cfg.Policy.validate(); err != nil {
		return nil, err
	}
	pol := cfg.Policy.withDefaults()
	// An openccu-lite connection sends no ping and judges no silence.
	if cfg.SystemType != SystemLite {
		if err := pol.validateSupervision(); err != nil {
			return nil, err
		}
	}
	c := &Connection{
		cfg:    cfg,
		pol:    pol,
		log:    cfg.Logger,
		hc:     cfg.HTTPClient,
		webURL: cfg.webURL(),
		booted: make(chan struct{}),
	}
	if c.log == nil {
		c.log = slog.New(slog.DiscardHandler)
	}
	c.log = c.log.With(slog.String("ccu", cfg.Name))
	if cfg.Observer != nil {
		c.cfg.Observer = guardedObserver{c: c, next: cfg.Observer}
	}
	if c.hc == nil {
		c.hc = newHTTPClient(cfg.TLS)
	}

	if cfg.SystemType == SystemLite {
		c.hc = cfg.Lite.Client.HTTPClient()
	}
	if cfg.hasWebUI() {
		if err := c.newWebClients(); err != nil {
			return nil, err
		}
	}

	idOf := cfg.InterfaceID
	if idOf == nil {
		idOf = DefaultInterfaceID
	}
	set := &ifaceSet{byName: map[string]*iface{}, byID: map[string]*iface{}}
	for i, itf := range cfg.Interfaces {
		ic, err := c.newIface(itf.Name, idOf(cfg.InstanceID, cfg.Name, itf.Name), urls[i])
		if err != nil {
			for _, done := range set.list {
				done.rel.Close()
			}
			return nil, err
		}
		set = set.with(ic)
	}
	c.set.Store(set)
	return c, nil
}

// ifaceSet is one snapshot of the interfaces a connection carries.
type ifaceSet struct {
	list   []*iface
	byName map[string]*iface // lower-case interface name
	byID   map[string]*iface // interface id announced in init
}

// with returns a copy of s that carries ic too.
func (s *ifaceSet) with(ic *iface) *ifaceSet {
	out := &ifaceSet{
		list:   append(slices.Clip(s.list), ic),
		byName: maps.Clone(s.byName),
		byID:   maps.Clone(s.byID),
	}
	out.byName[strings.ToLower(ic.name)] = ic
	out.byID[ic.id] = ic
	return out
}

// without returns a copy of s that no longer carries ic.
func (s *ifaceSet) without(ic *iface) *ifaceSet {
	out := &ifaceSet{
		list:   slices.DeleteFunc(slices.Clone(s.list), func(x *iface) bool { return x == ic }),
		byName: maps.Clone(s.byName),
		byID:   maps.Clone(s.byID),
	}
	delete(out.byName, strings.ToLower(ic.name))
	delete(out.byID, ic.id)
	return out
}

// ifaces returns the interfaces the connection carries now.
func (c *Connection) ifaces() []*iface { return c.set.Load().list }

// find returns the interface name, matched case-insensitively.
func (c *Connection) find(name string) (*iface, bool) {
	ic, ok := c.set.Load().byName[strings.ToLower(name)]
	return ic, ok
}

// newWebClients builds the clients of the CCU's WebUI side: JSON-RPC and
// /tclrega.exe.
func (c *Connection) newWebClients() error {
	cfg := c.cfg
	jopts := []jsonrpc.Option{jsonrpc.WithHTTPClient(c.hc), jsonrpc.WithHost(cfg.Host), jsonrpc.WithLogger(c.log)}
	ropts := []rega.Option{rega.WithHTTPClient(c.hc)}
	if cfg.Credentials != nil {
		jopts = append(jopts, jsonrpc.WithCredentials(cfg.Credentials.Username, cfg.Credentials.Password))
		ropts = append(ropts, rega.WithBasicAuth(cfg.Credentials.Username, cfg.Credentials.Password))
	}
	if cfg.Observer != nil {
		jopts = append(jopts, jsonrpc.WithObserver(cfg.Observer))
		ropts = append(ropts, rega.WithObserver(cfg.Observer))
	}
	var err error
	if c.json, err = jsonrpc.NewClient(c.webURL+"/api/homematic.cgi", jopts...); err != nil {
		return fmt.Errorf("ccu: json-rpc client: %w", err)
	}
	if c.rega, err = rega.NewClient(cfg.regaURL(), ropts...); err != nil {
		return fmt.Errorf("ccu: rega client: %w", err)
	}
	return nil
}

// newIface builds the transport and the reliability layer of one
// interface: BIN-RPC for an xmlrpc_bin:// URL, XML-RPC otherwise.
func (c *Connection) newIface(name, id, rawURL string) (*iface, error) {
	bin := isBINRPC(rawURL)
	var raw hmrpc.Caller
	var err error
	if bin {
		bopts := []binrpc.Option{binrpc.WithInterface(name)}
		if c.cfg.Observer != nil {
			bopts = append(bopts, binrpc.WithObserver(c.cfg.Observer))
		}
		raw, err = binrpc.NewClient(binrpcAddr(rawURL), bopts...)
	} else {
		xopts := []xmlrpc.Option{xmlrpc.WithHTTPClient(c.hc), xmlrpc.WithInterface(name)}
		if cr := c.cfg.Credentials; cr != nil {
			if c.cfg.TLS != nil && !isHTTPS(rawURL) {
				c.log.Warn("credentials are sent over plain HTTP: the interface has an http URL although TLS is set", slog.String("interface", name))
			}
			xopts = append(xopts, xmlrpc.WithBasicAuth(cr.Username, cr.Password))
		}
		if c.cfg.Observer != nil {
			xopts = append(xopts, xmlrpc.WithObserver(c.cfg.Observer))
		}
		raw, err = xmlrpc.NewClient(rawURL, xopts...)
	}
	if err != nil {
		return nil, fmt.Errorf("ccu: interface %s: %w", name, err)
	}
	if c.cfg.SystemType == SystemLite {
		// The lite-rpc proxy answers a call the token lacks the tier for
		// with a generic fault; classified here, beneath the reliability
		// layer, it reaches the retrier and the consumer as a scope refusal
		// instead of a transient fault.
		raw = liteCaller{raw}
	}
	ic := &iface{c: c, name: name, id: id, url: rawURL, bin: bin, raw: raw, kick: make(chan loss, 1), types: map[string]map[string]string{}}
	ic.rel = reliability.Wrap(raw,
		reliability.WithPolicy(c.pol.Calls),
		reliability.WithStateListener(func(from, to reliability.State) {
			c.emit(CircuitChanged{Base: c.base(), Interface: name, From: from, To: to})
		}),
		reliability.WithCoalesceHook(func(key string, waiters int) {
			c.emit(CallCoalesced{Base: c.base(), Interface: name, Key: key, Waiters: waiters})
		}),
		reliability.WithExhaustedHook(func(method string, attempts int, err error) {
			c.emit(RetryExhausted{Base: c.base(), Interface: name, Method: method, Attempts: attempts, Err: err})
		}),
	)
	ic.proc = proc.New(gate{ic})
	return ic, nil
}

// liteCaller passes every error of an openccu-lite proxy call through
// [occulited.ClassifyFault].
type liteCaller struct{ next hmrpc.Caller }

// Call implements [hmrpc.Caller].
func (l liteCaller) Call(ctx context.Context, method string, params ...value.Value) (value.Value, error) {
	v, err := l.next.Call(ctx, method, params...)
	if err != nil {
		return nil, occulited.ClassifyFault(err)
	}
	return v, nil
}

// Name returns [Config.Name].
func (c *Connection) Name() string { return c.cfg.Name }

// Start registers the connection's callback route and starts the
// connection in the background: readiness, [Hooks.BeforeRegister],
// registration, supervision. It returns once the route is registered;
// progress is reported to the [Watcher]. The connection runs until ctx
// ends or [Connection.Close]. When ctx ends, every interface is
// [StateStopped] and refuses calls; only Close unregisters the interfaces
// from the CCU.
func (c *Connection) Start(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch {
	case c.closed:
		return ErrClosed
	case c.started:
		return ErrStarted
	}
	lite := c.cfg.SystemType == SystemLite
	if !lite {
		if err := c.registerRoutes(); err != nil {
			return err
		}
	}
	c.started = true
	runCtx, cancel := context.WithCancel(ctx)
	c.runCtx, c.cancel = runCtx, cancel
	if lite {
		// An interface added from here on is started by AddInterface,
		// which waits for c.mu; the set read here is complete.
		ifaces := c.ifaces()
		for _, ic := range ifaces {
			ic.setState(StateWaitingForCCU, loss{})
		}
		c.wg.Add(1)
		go func() {
			defer c.wg.Done()
			c.runLite(runCtx)
		}()
		for _, ic := range ifaces {
			c.goLite(runCtx, ic)
		}
		return nil
	}

	ifaces := c.ifaces()
	if c.cfg.hasWebUI() {
		for _, ic := range ifaces {
			ic.setState(StateWaitingForCCU, loss{})
		}
	}
	c.wg.Add(2 + len(ifaces))
	go func() {
		defer c.wg.Done()
		c.boot(runCtx)
	}()
	go func() {
		defer c.wg.Done()
		c.probes(runCtx)
	}()
	for _, ic := range ifaces {
		go func() {
			defer c.wg.Done()
			ic.run(runCtx)
		}()
	}
	return nil
}

// registerRoutes registers the connection's callback routes: the XML-RPC
// route /RPC2/<Name> when an interface speaks XML-RPC, and one BIN-RPC
// route per BIN-RPC interface, keyed by the interface id the process
// echoes in every callback. Nothing stays registered on an error.
func (c *Connection) registerRoutes() error {
	r := c.cfg.Receiver
	var opts []receiver.RouteOption
	if c.cfg.CallbackObserver != nil {
		opts = append(opts, receiver.WithObserver(c.cfg.CallbackObserver))
	}
	xml := false
	var bins []string
	for _, ic := range c.ifaces() {
		if ic.bin {
			if err := r.RegisterBINRPC(ic.id, dispatch{c: c}, opts...); err != nil {
				for _, id := range bins {
					r.DeregisterBINRPC(id)
				}
				return fmt.Errorf("ccu: bin-rpc callback route %s: %w", ic.id, err)
			}
			bins = append(bins, ic.id)
		} else {
			xml = true
		}
	}
	if xml {
		opts = append(opts, receiver.WithSecretSegment(c.cfg.CallbackPathSecret))
		if err := r.Register(c.cfg.Name, dispatch{c: c}, opts...); err != nil {
			for _, id := range bins {
				r.DeregisterBINRPC(id)
			}
			return fmt.Errorf("ccu: callback route: %w", err)
		}
	}
	return nil
}

// deregisterRoutes removes what registerRoutes registered.
func (c *Connection) deregisterRoutes() {
	xml := false
	for _, ic := range c.ifaces() {
		if ic.bin {
			c.cfg.Receiver.DeregisterBINRPC(ic.id)
		} else {
			xml = true
		}
	}
	if xml {
		c.cfg.Receiver.Deregister(c.cfg.Name)
	}
}

// boot runs the readiness gate and the BeforeRegister hook, then lets the
// interfaces register. A Homegear instance has no readiness marker; its
// interfaces register at once and a failing registration recovers.
func (c *Connection) boot(ctx context.Context) {
	if c.cfg.hasWebUI() {
		c.gate(ctx)
	}
	if ctx.Err() != nil {
		return
	}
	if h := c.cfg.Hooks.BeforeRegister; h != nil {
		if err := c.guard("BeforeRegister", func() error { return h(ctx) }); err != nil && ctx.Err() == nil {
			c.log.Warn("before-register hook failed", slog.Any("err", err))
			c.emit(HookFailed{Base: c.base(), Hook: "BeforeRegister", Err: err})
		}
	}
	if ctx.Err() == nil {
		close(c.booted)
	}
}

// gate waits for the CCU's readiness marker and reports the outcome.
func (c *Connection) gate(ctx context.Context) {
	ready, reason := c.waitReady(ctx, c.pol.Readiness.BootTimeout, func(reason string) {
		c.log.Info("ccu not ready, waiting", slog.String("reason", reason))
		c.emit(ReadinessChanged{Base: c.base(), Phase: ReadinessWaiting, Reason: reason})
	})
	if ctx.Err() != nil {
		return
	}
	if ready {
		c.emit(ReadinessChanged{Base: c.base(), Phase: ReadinessReady})
	} else {
		c.log.Warn("ccu readiness timed out, registering anyway", slog.String("reason", reason))
		c.emit(ReadinessChanged{Base: c.base(), Phase: ReadinessTimedOut, Reason: reason})
	}
}

// probes runs the connection-wide checks: the CCU's interface list and
// ReGa liveness. A Homegear instance has neither.
func (c *Connection) probes(ctx context.Context) {
	if !c.cfg.hasWebUI() {
		return
	}
	select {
	case <-ctx.Done():
		return
	case <-c.booted:
	}
	var listC, regaC <-chan time.Time
	if !c.pol.Supervision.DisableInterfaceListProbe && c.cfg.Credentials != nil && c.pol.Supervision.CheckInterval > 0 {
		t := time.NewTicker(c.pol.Supervision.CheckInterval)
		defer t.Stop()
		listC = t.C
	}
	var regaAlive *bool
	checkReGa := func() {
		alive, reason := c.probeReady(ctx)
		if ctx.Err() != nil || (regaAlive != nil && *regaAlive == alive) {
			return
		}
		regaAlive = &alive
		c.emit(ReGaLivenessChanged{Base: c.base(), Alive: alive, Reason: reason})
	}
	if c.pol.Supervision.ReGaLivenessInterval > 0 {
		t := time.NewTicker(c.pol.Supervision.ReGaLivenessInterval)
		defer t.Stop()
		regaC = t.C
		checkReGa()
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-listC:
			c.checkInterfaceList(ctx)
		case <-regaC:
			checkReGa()
		}
	}
}

// checkInterfaceList asks the CCU which interfaces it runs and reports a
// connected interface it listed before and no longer lists as lost. The
// list is the WebUI's INTERFACE_LIST (OpenCCU-Base
// www/api/methods/interface/listinterfaces.tcl:18-30), which need not name
// every process a consumer registers with; one it never named is not
// judged by it.
//
// An empty list judges nothing: the CCU answers one, without an error, when
// it cannot read its interface file (OpenCCU-Base www/api/eq3/ipc.tcl:25-71,
// www/api/eq3/common.tcl:59-69), which says nothing about a process.
//
// An interface lost this way counts as never listed until the CCU lists it
// again: a process that takes a new registration is there, and would
// otherwise be dropped again at every check.
func (c *Connection) checkInterfaceList(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, c.pol.CallTimeout)
	defer cancel()
	entries, err := c.json.ListInterfaces(ctx)
	if err != nil {
		if ctx.Err() == nil {
			c.log.Debug("interface list probe failed", slog.Any("err", err))
		}
		return
	}
	if len(entries) == 0 {
		c.log.Debug("interface list probe: empty list ignored")
		return
	}
	listed := make(map[string]struct{}, len(entries))
	for _, e := range entries {
		listed[strings.ToLower(e.Address)] = struct{}{}
	}
	for _, ic := range c.ifaces() {
		_, ok := listed[strings.ToLower(ic.name)]
		ic.mu.Lock()
		gone := !ok && ic.listed && ic.state == StateConnected
		if ok || gone {
			ic.listed = ok
		}
		ic.mu.Unlock()
		if gone {
			ic.signal(loss{cause: CauseNotListed, reason: "interface no longer in the CCU's interface list"})
		}
	}
}

// Interface returns the typed client of the interface name. Its calls run
// through the reliability layer and fail with [ErrNotConnected] while the
// interface is not registered.
func (c *Connection) Interface(name string) (*proc.Client, error) {
	ic, err := c.lookup(name)
	if err != nil {
		return nil, err
	}
	return ic.proc, nil
}

// Caller returns the [hmrpc.Caller] behind [Connection.Interface], for a
// method the typed client does not carry.
func (c *Connection) Caller(name string) (hmrpc.Caller, error) {
	ic, err := c.lookup(name)
	if err != nil {
		return nil, err
	}
	return gate{ic}, nil
}

// InterfaceID returns the interface id announced in init for name.
func (c *Connection) InterfaceID(name string) (string, error) {
	ic, err := c.lookup(name)
	if err != nil {
		return "", err
	}
	return ic.id, nil
}

// JSONRPC returns the session-managed client of the CCU's JSON-RPC API;
// nil on Homegear and on an openccu-lite connection.
func (c *Connection) JSONRPC() *jsonrpc.Client { return c.json }

// ReGa returns the client for ReGa scripts over /tclrega.exe; nil on
// Homegear and on an openccu-lite connection.
func (c *Connection) ReGa() *rega.Client { return c.rega }

// State returns the state of the interface name.
func (c *Connection) State(name string) (State, error) {
	ic, err := c.lookup(name)
	if err != nil {
		return StateIdle, err
	}
	return ic.State(), nil
}

// States returns the state of every interface, keyed by its name.
func (c *Connection) States() map[string]State {
	ifaces := c.ifaces()
	out := make(map[string]State, len(ifaces))
	for _, ic := range ifaces {
		out[ic.name] = ic.State()
	}
	return out
}

// CallStats returns a snapshot of the counters of the reliability layer
// that calls through [Connection.Interface] and [Connection.Caller] of
// the interface name run through: breaker, retries, the three throttles
// and the coalescer. The connection's own calls (init, deinit, ping, the
// recovery probe) bypass that layer and are not counted.
func (c *Connection) CallStats(name string) (reliability.Stats, error) {
	ic, err := c.lookup(name)
	if err != nil {
		return reliability.Stats{}, err
	}
	return ic.rel.Stats(), nil
}

// Reconnect asks for the interface name to be registered again: a
// connected interface is treated as lost, one in recovery skips its
// current wait.
func (c *Connection) Reconnect(name string) error {
	ic, err := c.lookup(name)
	if err != nil {
		return err
	}
	if c.cfg.SystemType == SystemLite {
		ic.liteBounce(reconnectRequested)
		return nil
	}
	ic.signal(reconnectRequested)
	return nil
}

// stopping reports whether Close has begun.
func (c *Connection) stopping() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

// Close stops the connection: the goroutines end, every registered
// interface is unregistered with deinit within [Policy.DeinitTimeout], the
// callback route is removed and the JSON-RPC session is handed back; calls on
// [Connection.JSONRPC] then fail. It returns the deinit errors and is
// idempotent.
//
// A hook, watcher or handler that has not returned [Policy.DeinitTimeout]
// after its context ended is not waited for: Close goes on, and its error
// wraps [ErrStillRunning] and names it. A callback the receiver has already
// dispatched may also reach the handler after Close.
func (c *Connection) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		started := c.started
		cancel := c.cancel
		c.mu.Unlock()
		if cancel != nil {
			cancel()
		}
		var hangs error
		wait := func(f func()) {
			if hangs == nil && !within(c.pol.DeinitTimeout, f) {
				hangs = fmt.Errorf("%w after %s: %s", ErrStillRunning, c.pol.DeinitTimeout, c.stillRunning())
				c.log.Error("close does not wait any longer", slog.Any("err", hangs))
			}
		}
		// An AddInterface or RemoveInterface in progress finishes first;
		// every later one sees closed.
		wait(func() {
			c.wg.Wait()
			c.setMu.Lock()
			defer c.setMu.Unlock()
		})
		ifaces := c.ifaces()
		var wg sync.WaitGroup
		errs := make([]error, len(ifaces))
		for i, ic := range ifaces {
			wg.Go(func() { errs[i] = ic.unregister() })
		}
		wg.Wait()
		if started && c.cfg.SystemType != SystemLite {
			c.deregisterRoutes()
		}
		if c.json != nil {
			ctx, cancelLogout := context.WithTimeout(context.Background(), c.pol.DeinitTimeout)
			if err := c.json.Close(ctx); err != nil {
				c.log.Warn("json-rpc logout failed; the CCU ends the session by its idle timeout", slog.Any("err", err))
			}
			cancelLogout()
		}
		for _, ic := range ifaces {
			ic.rel.Close()
		}
		if hangs == nil {
			wait(func() {
				for _, ic := range ifaces {
					ic.setState(StateStopped, loss{})
				}
			})
		}
		if hangs != nil {
			// A watcher that hangs hears nothing more.
			for _, ic := range ifaces {
				ic.mu.Lock()
				ic.state = StateStopped
				ic.mu.Unlock()
			}
		}
		c.closeErr = errors.Join(errors.Join(errs...), hangs)
	})
	return c.closeErr
}

// reconnectRequested is the loss [Connection.Reconnect] signals.
var reconnectRequested = loss{cause: CauseReconnectRequested, reason: "reconnect requested"}

func (c *Connection) lookup(name string) (*iface, error) {
	ic, ok := c.find(name)
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownInterface, name)
	}
	return ic, nil
}

// base stamps an event.
func (c *Connection) base() Base { return Base{Name: c.cfg.Name, Time: time.Now()} }

// emit hands e to the watcher, one event at a time.
func (c *Connection) emit(e Event) {
	if c.cfg.Watcher == nil {
		return
	}
	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()
	_ = c.guard("Watcher", func() error {
		c.cfg.Watcher.Notify(e)
		return nil
	})
}
