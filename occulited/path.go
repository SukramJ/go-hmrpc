// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package occulited

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// ErrPathSegment reports a value that cannot stand in the path of a request: it
// is empty, or one of its parts between slashes is empty, "." or "..". Such a
// path names another route of the box than the one the method is for, so
// nothing is sent.
var ErrPathSegment = errors.New("occulited: value cannot stand in a request path")

// segment escapes a caller's value for a request path with escape, or refuses
// it with [ErrPathSegment]. Every value from outside goes through here on its
// way into a path.
//
// The parts between slashes are judged even where escape turns the slash into
// %2F: a web server in front of the box may decode it before it resolves dot
// segments.
func segment(v string, escape func(string) string) (string, error) {
	for part := range strings.SplitSeq(v, "/") {
		if part == "" || part == "." || part == ".." {
			return "", fmt.Errorf("%w: %q", ErrPathSegment, v)
		}
	}
	return escape(v), nil
}

// route appends v as one path segment to base.
func route(base, v string) (string, error) {
	s, err := segment(v, url.PathEscape)
	if err != nil {
		return "", err
	}
	return base + "/" + s, nil
}

// objectRoute is the path of a metadata object.
func objectRoute(ref string) (string, error) {
	s, err := segment(ref, EscapeRef)
	if err != nil {
		return "", err
	}
	return metaBase + "/objects/" + s, nil
}

// enumRoute is the path of an enum.
func enumRoute(enum string) (string, error) { return route(metaBase+"/enums", enum) }

// nodeRoute is the path of the node at path below enum.
func nodeRoute(enum, path string) (string, error) {
	base, err := enumRoute(enum)
	if err != nil {
		return "", err
	}
	s, err := segment(path, escapeNodePath)
	if err != nil {
		return "", err
	}
	return base + "/nodes/" + s, nil
}

// EscapeRef escapes a ref for a URL path; the box wants ":" encoded too
// ("BidCos-RF.JEQ0230153%3A1"). It only escapes: an empty ref, "." and ".." come
// back as they are, where the methods of [Client] refuse them with
// [ErrPathSegment].
func EscapeRef(ref string) string {
	return strings.ReplaceAll(url.PathEscape(ref), ":", "%3A")
}

// escapeNodePath escapes every segment of a node path.
func escapeNodePath(p string) string {
	segs := strings.Split(p, "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	return strings.Join(segs, "/")
}
