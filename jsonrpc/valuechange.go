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

	"sukramj.dev/go-hmrpc/internal/clip"
)

// With the ValueChange methods a caller keeps up with system variables without
// reading them all again and again: it registers once
// ([Client.SubscribeValueChanges]) and then keeps one [Client.PollValueChanges]
// open at a time, which returns with the changes or empty.
//
// They are in OpenCCU-Base since 29a8db15 (src/webui/www/api/methods.conf:637-663)
// and released since 3.89.15. The method catalogue is generated from an older
// revision ([CatalogueRevision]) and does not list them; a CCU that lacks them
// answers [CodeMethodNotFound]. They are
// described on the page ValueChange of src/webui/www/api, their scripts are
// methods/valuechange/*.tcl beside it; both are cited below at 29a8db15.
const (
	MethodValueChangeSubscribe   = "ValueChange.subscribe"
	MethodValueChangePoll        = "ValueChange.poll"
	MethodValueChangeGetValues   = "ValueChange.getValues"
	MethodValueChangeUnsubscribe = "ValueChange.unsubscribe"
)

// Error codes of the ValueChange methods.
const (
	// CodeUnknownClient: this session holds no such client
	// (methods/valuechange/common.tcl:96, :105, :156). The subscription is
	// lost: a new one is needed, and changes since the last poll are missed.
	CodeUnknownClient = 404
	// CodeInvalidArgument: the script could not read ids, maxWait or
	// minWait (common.tcl:32, :37, :53).
	CodeInvalidArgument = 406
	// CodeNoFreeClient: ReGaHss gave out no client (subscribe.tcl:44-46). It
	// has 16 for all sessions together (page ValueChange, lines 31-32).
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
	// IDs selects what to watch. Empty is right for system variables: the
	// CCU then takes "sysvars", which covers the present and the future ones
	// (subscribe.tcl:8-10, :26). Any other ReGaHss object is named by its ID.
	IDs []string
	// MaxWait bounds an idle poll. Zero sends nothing, which means 30 s on
	// the CCU; more than 60 s counts as 60 s (common.tcl:18-19, :56). It also
	// sets how long the client may pause between polls: ReGaHss drops one
	// that stays away for twice this time (common.tcl:69-71).
	MaxWait time.Duration
	// MinWait trades latency for fewer answers: a poll that finds a change
	// still does not answer before MinWait has passed (subscribe.tcl:13-15).
	// Zero answers at the first change; the CCU cuts it to MaxWait (:31).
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
	// ids are the IDs the client was registered for, separated by commas;
	// empty when none were named.
	ids string
}

// ValueChange is one change of one object.
type ValueChange struct {
	// ID is the object's ReGaHss ID; [Client.GetAllSystemVariables] maps the
	// ID of a system variable to its name.
	ID string `json:"id"`
	// Time has the form "YYYY-MM-DD hh:mm:ss" on the CCU's own clock and
	// names no zone (poll.tcl:15). [Client.ValueChangeValues] leaves it empty.
	Time string `json:"time,omitempty"`
	// Value is a JSON bool, number or string, chosen by the script from the
	// object's value type (common.tcl:129-143). A value list delivers the
	// index of its entry, not the text (page ValueChange, lines 59-60).
	Value json.RawMessage `json:"value"`
}

// ValueChanges is the answer of a poll or of [Client.ValueChangeValues].
type ValueChanges struct {
	// Changes holds the oldest change first (poll.tcl:13).
	Changes []ValueChange `json:"changes"`
	// Lost is not zero when the client's buffer on the CCU overflowed
	// between two polls (poll.tcl:17-18); [Client.ValueChangeValues] then
	// restores the current state. A poll whose answer was lost may have taken
	// changes with it that Lost does not count, so a failed poll calls for
	// the same.
	Lost int `json:"lost"`
}

// SubscribeValueChanges registers a client for the value changes of
// opts.IDs. The call is never sent twice: a second registration would hold
// one of ReGaHss's 16 clients until it expires.
func (c *Client) SubscribeValueChanges(ctx context.Context, opts ValueChangeOptions) (ValueChangeSubscription, error) {
	params := Params{}
	ids := strings.Join(opts.IDs, ",")
	if ids != "" {
		params["ids"] = ids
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
	return ValueChangeSubscription{Client: id, MaxWait: maxWait, ids: ids}, nil
}

// PollValueChanges returns what changed since the last poll of sub, waiting
// for a change when there is none yet. An empty answer after sub.MaxWait is
// the normal end of a quiet poll, not an error.
//
// A poll waits on the CCU by design, so it is a [LongPoll]: it takes none of
// the client's in-flight slots, and an observer sees it marked. It is given
// up after sub.MaxWait plus a margin or at ctx's deadline, whichever comes
// first; the timeout of the HTTP client does not cut it. A poll is never sent
// twice: a poll hands its changes over and drops them, so a resent one would
// find them gone.
func (c *Client) PollValueChanges(ctx context.Context, sub ValueChangeSubscription) (ValueChanges, error) {
	ctx, cancel := context.WithTimeout(ctx, sub.MaxWait+valueChangePollGrace)
	defer cancel()
	var out ValueChanges
	if err := c.Call(ctx, MethodValueChangePoll, Params{"client": sub.Client}, &out, LongPoll()); err != nil {
		return ValueChanges{}, valueChangeError(err)
	}
	return out, nil
}

// ValueChangeValues returns the current values of the system variables sub
// watches, in no particular order and without [ValueChange.Time]. It asks for
// the IDs sub was registered with; for a sub registered without IDs, or not
// made by [Client.SubscribeValueChanges], it names none, for which the CCU
// takes "sysvars" (getvalues.tcl:20-23). Only a poll keeps the client alive, this
// call does not (common.tcl:70-71).
func (c *Client) ValueChangeValues(ctx context.Context, sub ValueChangeSubscription) (ValueChanges, error) {
	params := Params{"client": sub.Client}
	if sub.ids != "" {
		params["ids"] = sub.ids
	}
	var out ValueChanges
	if err := c.Call(ctx, MethodValueChangeGetValues, params, &out, RepeatAfterLostReply()); err != nil {
		return ValueChanges{}, valueChangeError(err)
	}
	return out, nil
}

// UnsubscribeValueChanges unregisters sub's client and ends a poll waiting
// on it, which then answers [ErrValueChangeUnknownClient]. It reports false
// when ReGaHss had dropped the client but the CCU's record of its owner still
// stood (unsubscribe.tcl:16-25); once a call has been answered
// [ErrValueChangeUnknownClient] the record is gone, and this one is too
// (common.tcl:104-105, :153-156).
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
		return "", fmt.Errorf("jsonrpc: %s answered no client id: %s", MethodValueChangeSubscribe, clip.Name(string(raw)))
	}
	return s, nil
}
