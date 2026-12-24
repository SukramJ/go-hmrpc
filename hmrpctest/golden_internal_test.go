// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpctest

import (
	"testing"
	"testing/fstest"
)

func TestLoaderErrors(t *testing.T) {
	if _, err := exchanges(fstest.MapFS{}); err == nil {
		t.Fatal("missing index accepted")
	}
	bad := fstest.MapFS{"index.json": {Data: []byte("{")}}
	if _, err := exchanges(bad); err == nil {
		t.Fatal("broken index accepted")
	}
	notGz := fstest.MapFS{"x.gz": {Data: []byte("plain")}}
	if _, err := read(notGz, "x.gz"); err == nil {
		t.Fatal("non-gzip .gz accepted")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("invalid sub path did not panic")
		}
	}()
	mustSub(fstest.MapFS{}, "../x")
}
