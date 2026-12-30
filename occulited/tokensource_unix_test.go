// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

//go:build unix

package occulited

import (
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

// TestFileTokenRefusesWhatIsNotAFile: a pipe would hold every request until
// somebody writes to it, and a device may never end.
func TestFileTokenRefusesWhatIsNotAFile(t *testing.T) {
	t.Parallel()
	fifo := filepath.Join(t.TempDir(), "pipe")
	if err := syscall.Mkfifo(fifo, 0o600); err != nil {
		t.Skipf("no named pipe here: %v", err)
	}
	for _, path := range []string{fifo, "/dev/null"} {
		got := make(chan error, 1)
		go func() {
			_, err := FileToken(path)()
			got <- err
		}()
		select {
		case err := <-got:
			if err == nil || !strings.Contains(err.Error(), path+" is not a regular file") {
				t.Errorf("%s: %v", path, err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s: still reading", path)
		}
	}
}
