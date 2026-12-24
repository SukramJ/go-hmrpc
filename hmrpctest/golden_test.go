// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

package hmrpctest_test

import (
	"io/fs"
	"strings"
	"testing"

	"sukramj.dev/go-hmrpc/hmrpctest"
)

// TestGoldenIndexCoversEveryFile checks that every indexed fixture loads
// and that no fixture file sits outside the index.
func TestGoldenIndexCoversEveryFile(t *testing.T) {
	ex, err := hmrpctest.Exchanges()
	if err != nil {
		t.Fatal(err)
	}
	indexed := map[string]bool{"index.json": true}
	for _, e := range ex {
		if e.Protocol == "" || e.Target == "" || e.Method == "" || e.Name == "" {
			t.Errorf("incomplete entry %+v", e)
		}
		if _, err := e.Request(); err != nil {
			t.Errorf("%s request: %v", e.Name, err)
		}
		if _, err := e.Response(); err != nil {
			t.Errorf("%s response: %v", e.Name, err)
		}
		indexed[e.RequestPath] = true
		indexed[e.ResponsePath] = true
	}
	err = fs.WalkDir(hmrpctest.Golden(), ".", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if !indexed[p] {
			t.Errorf("fixture %s is not in the index", p)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestGoldenResponseDecompresses(t *testing.T) {
	ex, _ := hmrpctest.Exchanges()
	for _, e := range ex {
		if !strings.HasSuffix(e.ResponsePath, ".gz") {
			continue
		}
		b, err := e.Response()
		if err != nil || len(b) < 64<<10 {
			t.Fatalf("%s: %d bytes, %v", e.Name, len(b), err)
		}
		return
	}
	t.Fatal("no gzipped fixture")
}

func TestMissingPathIsEmpty(t *testing.T) {
	b, err := hmrpctest.Exchange{}.Response()
	if b != nil || err != nil {
		t.Fatalf("got %v, %v", b, err)
	}
	if _, err := (hmrpctest.Exchange{RequestPath: "nope"}).Request(); err == nil {
		t.Fatal("missing file must fail")
	}
	if _, err := (hmrpctest.Exchange{RequestPath: "index.json.gz"}).Request(); err == nil {
		t.Fatal("missing gz must fail")
	}
}
