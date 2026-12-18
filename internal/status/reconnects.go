// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package status

import (
	"net/url"
	"strings"
	"sync/atomic"

	"github.com/sirupsen/logrus"
)

// This file holds what the agent reads in Machine Room's log. Machine
// Room tells the agent nothing of its connections to the uplink, but its
// stream-replicator logs each reconnect of each connection, at warn,
// Machine Room's default level, to the logger Machine Room hands its
// ReadyFunc too. TestReconnectedPattern checks the words against the
// stream-replicator go.mod pins.

// reconnectedPrefix starts the message stream-replicator logs when one of
// its NATS connections reconnects. The URL it connected to follows.
const reconnectedPrefix = "NATS client reconnected after a previous disconnection, connected to "

// ReconnectHook is a logrus hook that counts the reconnects
// stream-replicator logs of its connections to the uplink. The count is
// approximate: it starts at zero when the hook is added, misses reconnects
// at a level the logger leaves out, and would miss all of them if
// stream-replicator changed its words.
type ReconnectHook struct {
	host string
	n    atomic.Int64
}

// NewReconnectHook returns a hook that counts reconnects to the host of the
// uplink's URL.
func NewReconnectHook(uplinkURL string) *ReconnectHook {
	h := &ReconnectHook{}
	if u, err := url.Parse(uplinkURL); err == nil {
		h.host = u.Hostname()
	}
	return h
}

// Levels returns the level stream-replicator logs a reconnect at.
func (h *ReconnectHook) Levels() []logrus.Level { return []logrus.Level{logrus.WarnLevel} }

// Fire counts the entry if it is a reconnect to the uplink.
func (h *ReconnectHook) Fire(e *logrus.Entry) error {
	rest, ok := strings.CutPrefix(e.Message, reconnectedPrefix)
	if !ok || h.host == "" {
		return nil
	}
	if u, err := url.Parse(strings.TrimSpace(rest)); err == nil && strings.EqualFold(u.Hostname(), h.host) {
		h.n.Add(1)
	}
	return nil
}

// Count returns how many reconnects the hook counted.
func (h *ReconnectHook) Count() int64 { return h.n.Load() }
