// SPDX-License-Identifier: MIT
// Copyright (C) 2026 The go-hmrpc Authors.

// Package repeatlog logs what can happen with every callback, day and night,
// without filling the log.
package repeatlog

import (
	"log/slog"
	"sync"
	"time"
)

// Every is how often a record that keeps coming is logged.
const Every = time.Hour

// maxRepeats is how many records are told apart.
const maxRepeats = 256

// Log logs records that can come with every callback: the first of its kind at once, then one per [Every] with the number
// left out in between.
type Log struct {
	logger *slog.Logger
	mu     sync.Mutex
	kinds  map[string]*repeats
	now    func() time.Time
}

type repeats struct {
	last    time.Time
	skipped int
}

// New returns a Log that writes to logger.
func New(logger *slog.Logger) *Log {
	return &Log{logger: logger, kinds: map[string]*repeats{}, now: time.Now}
}

// Log logs msg as an error, or as a warning below that level; records with the same kind count as repeats.
func (l *Log) Log(level slog.Level, kind, msg string, attrs ...slog.Attr) {
	now := l.now()
	l.mu.Lock()
	r := l.kinds[kind]
	if r == nil {
		if len(l.kinds) >= maxRepeats {
			for k, old := range l.kinds {
				if now.Sub(old.last) >= Every {
					delete(l.kinds, k)
				}
			}
		}
		if len(l.kinds) >= maxRepeats {
			// Too many kinds at once to tell apart: one record stands for
			// the rest.
			kind = ""
			r = l.kinds[kind]
		}
		if r == nil {
			r = &repeats{}
			l.kinds[kind] = r
		}
	}
	if !r.last.IsZero() && now.Sub(r.last) < Every {
		r.skipped++
		l.mu.Unlock()
		return
	}
	skipped := r.skipped
	r.last, r.skipped = now, 0
	l.mu.Unlock()
	args := make([]any, 0, len(attrs)+1)
	for _, a := range attrs {
		args = append(args, a)
	}
	if skipped > 0 {
		args = append(args, slog.Int("not_logged_since", skipped))
	}
	if level >= slog.LevelError {
		l.logger.Error(msg, args...)
		return
	}
	l.logger.Warn(msg, args...)
}
