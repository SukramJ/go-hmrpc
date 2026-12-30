// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"sukramj.dev/go-hmrpc/occulited"
	"sukramj.dev/go-hmrpc/xmlrpc"
)

// segmentCalls is every method that puts a caller's value into the path of a
// request, with that value as v.
var segmentCalls = map[string]func(ctx context.Context, c *occulited.Client, v string) error{
	"Object": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.Object(ctx, v)
		return err
	},
	"PutObject": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.PutObject(ctx, v, occulited.ObjectWrite{}, occulited.WriteOptions{})
		return err
	},
	"PatchObject": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.PatchObject(ctx, v, occulited.ObjectPatch{}, occulited.WriteOptions{})
		return err
	},
	"DeleteObject": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.DeleteObject(ctx, v, occulited.WriteOptions{})
		return err
	},
	"EnumTree": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.EnumTree(ctx, v)
		return err
	},
	"PatchEnum": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.PatchEnum(ctx, v, nil, occulited.WriteOptions{})
		return err
	},
	"DeleteEnum": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.DeleteEnum(ctx, v, true, occulited.WriteOptions{})
		return err
	},
	"CreateNode": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.CreateNode(ctx, v, occulited.NodeCreate{}, occulited.WriteOptions{})
		return err
	},
	"PatchNode enum": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.PatchNode(ctx, v, "eg", occulited.NodePatch{}, occulited.WriteOptions{})
		return err
	},
	"PatchNode path": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.PatchNode(ctx, "room", v, occulited.NodePatch{}, occulited.WriteOptions{})
		return err
	},
	"DeleteNode enum": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.DeleteNode(ctx, v, "eg", true, occulited.WriteOptions{})
		return err
	},
	"DeleteNode path": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.DeleteNode(ctx, "room", v, true, occulited.WriteOptions{})
		return err
	},
	"PutAddonNotice": func(ctx context.Context, c *occulited.Client, v string) error {
		return c.PutAddonNotice(ctx, "control", occulited.Notice{ID: v})
	},
	"DeleteAddonNotice": func(ctx context.Context, c *occulited.Client, v string) error {
		return c.DeleteAddonNotice(ctx, "control", v)
	},
	"ParamsetDescriptions": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.ParamsetDescriptions(ctx, v, []string{switchChannel}, "VALUES")
		return err
	},
	"PollPairing": func(ctx context.Context, c *occulited.Client, v string) error {
		_, err := c.PollPairing(ctx, &occulited.Pairing{ID: v}, 0)
		return err
	},
	"CancelPairing": func(ctx context.Context, c *occulited.Client, v string) error {
		return c.CancelPairing(ctx, &occulited.Pairing{ID: v})
	},
}

// countingBox answers every request with an empty document and counts them.
func countingBox(t *testing.T) (*occulited.Client, *atomic.Int64) {
	t.Helper()
	n := new(atomic.Int64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n.Add(1)
		writeJSON(w, http.StatusOK, `{}`)
	}))
	t.Cleanup(srv.Close)
	return newClient(t, srv.URL, testToken), n
}

// TestValuesThatChangeThePathAreRefused: an empty or a dot segment would make
// the request one for another route of the box, so the call fails before
// anything is sent. A value holding an escaped slash is judged by its parts: a
// web server may decode the slash before it resolves dot segments.
func TestValuesThatChangeThePathAreRefused(t *testing.T) {
	t.Parallel()
	c, n := countingBox(t)
	for name, call := range segmentCalls {
		for _, v := range []string{"", ".", "..", "a/..", "../a", "a/../b", "a/./b", "a//b", "/a", "a/"} {
			if err := call(context.Background(), c, v); !errors.Is(err, occulited.ErrPathSegment) {
				t.Errorf("%s(%q) = %v, want ErrPathSegment", name, v, err)
			}
		}
	}
	if got := n.Load(); got != 0 {
		t.Errorf("%d requests left the client", got)
	}
}

// TestValuesWithDotsInsideASegmentAreSent is the other side: only a whole
// segment of one or two dots is refused.
func TestValuesWithDotsInsideASegmentAreSent(t *testing.T) {
	t.Parallel()
	c, n := countingBox(t)
	want := int64(0)
	for name, call := range segmentCalls {
		for _, v := range []string{"a.b", "...", ".a", "a..", "BidCos-RF.VCU0000321:1", "%2e%2e"} {
			if err := call(context.Background(), c, v); errors.Is(err, occulited.ErrPathSegment) {
				t.Errorf("%s(%q) = %v", name, v, err)
			}
			want++
		}
	}
	if got := n.Load(); got != want {
		t.Errorf("%d requests, want %d", got, want)
	}
}

// TestXMLRPCURLOfAnUnusableNameIsEmpty: the method returns no error, so a
// refused name yields a URL no client accepts.
func TestXMLRPCURLOfAnUnusableNameIsEmpty(t *testing.T) {
	t.Parallel()
	c, _ := countingBox(t)
	for _, v := range []string{"", ".", "..", "../../system/v1"} {
		u := c.XMLRPCURL(v)
		if _, err := xmlrpc.NewClient(u); u != "" || err == nil {
			t.Errorf("XMLRPCURL(%q) = %q, NewClient: %v", v, u, err)
		}
	}
	if got, want := c.XMLRPCURL(hmipRF), c.BaseURL()+"/api/rpc/v1/xmlrpc/HmIP-RF"; got != want {
		t.Errorf("XMLRPCURL = %q, want %q", got, want)
	}
}
