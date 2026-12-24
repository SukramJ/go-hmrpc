// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package jsonrpc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// The ValueChange methods deliver the value changes of system variables (or
// of other ReGaHss objects) by long polling: a subscribed client calls
// [Client.PollValueChanges] in a loop, and each poll waits on the CCU until a
// value changes or the client's maximum wait ends.
//
// They are in OpenCCU-Base since 29a8db15 (src/webui/www/api/methods.conf:637-663)
// and released since 3.89.15. The method catalogue is generated from an older
// revision ([CatalogueRevision]) and does not list them; a CCU that lacks them
// answers [CodeMethodNotFound]. The CCU documents them in
// the ValueChange page of src/webui/www/api; the code is methods/valuechange/*.tcl.
const (
	MethodValueChangeSubscribe   = "ValueChange.subscribe"
	MethodValueChangePoll        = "ValueChange.poll"
	MethodValueChangeGetValues   = "ValueChange.getValues"
	MethodValueChangeUnsubscribe = "ValueChange.unsubscribe"
)

// Error codes of the ValueChange methods.
const (
	// CodeUnknownClient: the client is not registered (any more), or another
	// session registered it (methods/valuechange/common.tcl:96, :105, :156).
	// The client subscribes again and reads all values.
	CodeUnknownClient = 404
	// CodeInvalidArgument: an argument is malformed, e.g. ids with
	// something other than IDs or "sysvars" (common.tcl:32, :37, :53).
	CodeInvalidArgument = 406
	// CodeNoFreeClient: every client of ReGaHss is in use, 16 across all
	// sessions (subscribe.tcl:45; the count is the CCU documentation's).
	CodeNoFreeClient = 409
)

// ErrValueChangeUnknownClient is matched by the error of a ValueChange call
// answered with [CodeUnknownClient].
var ErrValueChangeUnknownClient = errors.New("jsonrpc: unknown value-change client")

// ErrValueChangeNoFreeClient is matched by the error of
// [Client.SubscribeValueChanges] answered with [CodeNoFreeClient].
var ErrValueChangeNoFreeClient = errors.New("jsonrpc: no free value-change client")

// The CCU's own bounds of a poll's maximum wait (common.tcl:18-19): the
// default when none is sent, and the ceiling it clamps a larger value to.
const (
	valueChangeDefaultMaxWait = 30 * time.Second
	valueChangeMaxWaitLimit   = 60 * time.Second
)

// valueChangePollGrace is added to a subscription's maximum wait for the
// deadline of a poll: the CCU answers an empty poll after the maximum wait,
// so a poll still open well after it has lost its answer. A variable so a
// test can shorten it.
var valueChangePollGrace = 10 * time.Second

// ValueChangeOptions configures [Client.SubscribeValueChanges].
type ValueChangeOptions struct {
	// IDs are the ReGaHss object IDs to subscribe, or "sysvars" for every
	// system variable, also those created later. Empty subscribes
	// "sysvars", the CCU's default.
	IDs []string
	// MaxWait is the longest a poll waits for a change. Zero leaves the
	// CCU's default, 30 s; the CCU clamps anything above 60 s. A client that
	// does not poll for about twice its MaxWait is dropped by the CCU.
	MaxWait time.Duration
	// MinWait is how long a poll keeps collecting after the first change
	// before it answers. Zero answers at once; the CCU clamps it to MaxWait.
	MinWait time.Duration
}

// ValueChangeSubscription is a registered client. It belongs to the session
// that registered it: after a new login every call on it answers
// [ErrValueChangeUnknownClient].
type ValueChangeSubscription struct {
	// Client is the CCU's ID of the client.
	Client string
	// MaxWait is the maximum wait the CCU applies to a poll of this client,
	// after its default and its clamp.
	MaxWait time.Duration
}

// ValueChange is one change of one object.
type ValueChange struct {
	// ID is the ReGaHss object ID, as SysVar.getAll reports it.
	ID string `json:"id"`
	// Time is the CCU's local time of the change, "YYYY-MM-DD hh:mm:ss"
	// without a zone; empty in an answer of [Client.ValueChangeValues].
	Time string `json:"time,omitempty"`
	// Value is the value as the CCU typed it from the object's value type
	// (common.tcl:129-143): a logic value as a JSON bool, a number or the
	// index into a value list as a JSON number, anything else as a string.
	// What the value means is the object's: for an alarm variable it is
	// Value(), not its alarm state.
	Value json.RawMessage `json:"value"`
}

// ValueChanges is the answer of a poll or of [Client.ValueChangeValues].
type ValueChanges struct {
	// Changes are the changes in the order they happened. A value written
	// twice is two changes.
	Changes []ValueChange `json:"changes"`
	// Lost counts the changes the CCU dropped because the client's buffer
	// was full; the client reads all values again when it is not zero. A
	// poll that failed may have consumed changes without counting them
	// here, so after any failed poll the client reads all values too.
	Lost int `json:"lost"`
}

// SubscribeValueChanges registers a client for the value changes of
// opts.IDs. The call is never sent twice: a second registration would hold
// one of the CCU's few clients until it expires.
func (c *Client) SubscribeValueChanges(ctx context.Context, opts ValueChangeOptions) (ValueChangeSubscription, error) {
	params := Params{}
	if len(opts.IDs) > 0 {
		params["ids"] = strings.Join(opts.IDs, ",")
	}
	maxWait := valueChangeDefaultMaxWait
	if opts.MaxWait > 0 {
		params["maxWait"] = opts.MaxWait.Milliseconds()
		maxWait = min(opts.MaxWait, valueChangeMaxWaitLimit)
	}
	if opts.MinWait > 0 {
		params["minWait"] = opts.MinWait.Milliseconds()
	}
	var out struct {
		Client json.RawMessage `json:"client"`
	}
	if err := c.Call(ctx, MethodValueChangeSubscribe, params, &out); err != nil {
		return ValueChangeSubscription{}, valueChangeError(err)
	}
	id, err := clientID(out.Client)
	if err != nil {
		return ValueChangeSubscription{}, c.wrap(MethodValueChangeSubscribe, err)
	}
	return ValueChangeSubscription{Client: id, MaxWait: maxWait}, nil
}

// PollValueChanges waits for the changes of sub's objects and returns every
// change since the last poll; it answers with no changes after sub.MaxWait.
//
// A poll waits on the CCU by design, so it is a [LongPoll]: it takes none of
// the client's in-flight slots, and an observer sees it marked. Its
// deadline is sub.MaxWait plus a margin, or ctx's when that is earlier. It
// is never sent twice: a poll hands its changes over and drops them, so a
// resent one would find them gone.
func (c *Client) PollValueChanges(ctx context.Context, sub ValueChangeSubscription) (ValueChanges, error) {
	ctx, cancel := context.WithTimeout(ctx, sub.MaxWait+valueChangePollGrace)
	defer cancel()
	var out ValueChanges
	if err := c.Call(ctx, MethodValueChangePoll, Params{"client": sub.Client}, &out, LongPoll()); err != nil {
		return ValueChanges{}, valueChangeError(err)
	}
	return out, nil
}

// ValueChangeValues returns the current values of sub's objects, in no
// particular order and without [ValueChange.Time]. It does not keep the
// client alive: only a poll does.
func (c *Client) ValueChangeValues(ctx context.Context, sub ValueChangeSubscription) (ValueChanges, error) {
	var out ValueChanges
	if err := c.Call(ctx, MethodValueChangeGetValues, Params{"client": sub.Client}, &out, RepeatAfterLostReply()); err != nil {
		return ValueChanges{}, valueChangeError(err)
	}
	return out, nil
}

// UnsubscribeValueChanges unregisters sub's client and ends a poll waiting
// on it, which then answers [ErrValueChangeUnknownClient]. It reports false
// when the CCU had already dropped the client.
func (c *Client) UnsubscribeValueChanges(ctx context.Context, sub ValueChangeSubscription) (bool, error) {
	var out bool
	if err := c.Call(ctx, MethodValueChangeUnsubscribe, Params{"client": sub.Client}, &out); err != nil {
		return false, valueChangeError(err)
	}
	return out, nil
}

// valueChangeError adds the ValueChange sentinel for the codes only these
// methods answer.
func valueChangeError(err error) error {
	var e *Error
	if !errors.As(err, &e) {
		return err
	}
	switch e.Code {
	case CodeUnknownClient:
		return fmt.Errorf("%w: %w", ErrValueChangeUnknownClient, err)
	case CodeNoFreeClient:
		return fmt.Errorf("%w: %w", ErrValueChangeNoFreeClient, err)
	}
	return err
}

// clientID reads the client ID: a string of digits (subscribe.tcl:49), the
// only form the CCU accepts back (common.tcl:95). A bare number is taken
// as well.
func clientID(raw json.RawMessage) (string, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		var n json.Number
		if err := json.Unmarshal(raw, &n); err != nil {
			s = ""
		} else {
			s = n.String()
		}
	}
	if _, err := strconv.ParseUint(s, 10, 64); err != nil {
		return "", fmt.Errorf("jsonrpc: %s answered no client id: %s", MethodValueChangeSubscribe, raw)
	}
	return s, nil
}
