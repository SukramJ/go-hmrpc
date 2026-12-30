// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited

import (
	"context"
	"net/http"
)

// Add-on notices, which the box's Status page shows. The calls below take
// the add-on's control token as a parameter: the token decides whose notices
// a call reads or writes, and an API token is refused. The client does not
// store it, because every start of occulited replaces it; a caller reads it
// again before a call (occulited internal/httpapi/addonnotices.go:12-17,
// internal/system/addonctl.go:19-21 at 492a141).

const noticesBase = systemBase + "/addon-notices"

// Notice severities.
const (
	NoticeError   = "error"
	NoticeWarning = "warning"
	NoticeInfo    = "info"
)

// CodeTooManyNotices answers a new notice past the number an add-on may
// hold (409).
const CodeTooManyNotices = "too-many"

// NoticeText is a notice's title or text. The box requires both
// languages.
type NoticeText struct {
	DE string `json:"de"`
	EN string `json:"en"`
}

// Notice is one add-on notice as the box holds it.
type Notice struct {
	// ID is chosen by the add-on. The box takes up to 64 lower-case
	// letters, digits, ".", "_" and "-", the first a letter or a digit.
	ID       string      `json:"id"`
	Severity string      `json:"severity"`
	Title    NoticeText  `json:"title"`
	Text     *NoticeText `json:"text,omitempty"`
	// Link is the path, without scheme and host, that the notice's button
	// opens in the box's web UI. Without one the button opens
	// /addon-settings/<add-on id>.
	Link string `json:"link,omitempty"`
}

// noticeWrite is the body of a notice post: a [Notice] without its id,
// which is the path's.
type noticeWrite struct {
	Severity string      `json:"severity"`
	Title    NoticeText  `json:"title"`
	Text     *NoticeText `json:"text,omitempty"`
	Link     string      `json:"link,omitempty"`
}

// NoticeList is GET /addon-notices: the add-on the token names, how many
// notices it may hold, and the ones it holds, the first posted first.
type NoticeList struct {
	Addon   string   `json:"addon"`
	Notices []Notice `json:"notices"`
	Max     int      `json:"max"`
}

// controlRequest is a request that carries an add-on control token in
// place of the client's own credential.
func controlRequest(ctx context.Context, controlToken string, r request) (context.Context, request) {
	r.header = http.Header{"Authorization": {"Bearer " + controlToken}}
	return withoutCredential(ctx), r
}

// AddonNotices lists the notices of the add-on controlToken names.
func (c *Client) AddonNotices(ctx context.Context, controlToken string) (NoticeList, error) {
	ctx, r := controlRequest(ctx, controlToken, request{method: http.MethodGet, path: noticesBase})
	return call[NoticeList](ctx, c, r)
}

// PutAddonNotice posts n, or replaces the notice of the same id. The box
// keeps a replaced notice's first posting time and an administrator's
// silence of it.
func (c *Client) PutAddonNotice(ctx context.Context, controlToken string, n Notice) error {
	path, err := route(noticesBase, n.ID)
	if err != nil {
		return err
	}
	raw, err := marshal(noticeWrite{Severity: n.Severity, Title: n.Title, Text: n.Text, Link: n.Link})
	if err != nil {
		return err
	}
	ctx, r := controlRequest(ctx, controlToken, request{
		method: http.MethodPut, path: path, body: raw,
	})
	_, err = call[Notice](ctx, c, r)
	return err
}

// DeleteAddonNotice clears the notice id. Clearing one the add-on does
// not hold is an [*APIError] with status 404.
func (c *Client) DeleteAddonNotice(ctx context.Context, controlToken, id string) error {
	path, err := route(noticesBase, id)
	if err != nil {
		return err
	}
	raw, err := marshal(emptyBody{})
	if err != nil {
		return err
	}
	ctx, r := controlRequest(ctx, controlToken, request{
		method: http.MethodDelete, path: path, body: raw,
	})
	resp, err := c.send(ctx, c.calls, r)
	if err != nil {
		return err
	}
	return resp.Body.Close()
}
