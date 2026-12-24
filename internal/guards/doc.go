// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package guards holds repository-wide guard tests and no production code.
//
// Each guard scans the source tree or the Markdown documents and fails on a
// pattern that must not enter the repository: tracking tags in comments,
// citations of closed-firmware internals, and dead Markdown links. The package
// is test-only so it never ends up in a build.
package guards
