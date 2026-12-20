// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package submit hands messages to Machine Room's submission spool, from
// which the site's server publishes them to its SUBMIT stream, which
// Machine Room replicates to the hub. The project agent submits its usage
// reports this way, and the broker its reports and answers.
package submit

import (
	"time"

	"github.com/choria-io/go-choria/submission"
)

// Spool submits messages to Machine Room's submission spool.
type Spool struct {
	Spool interface {
		NewMessage() *submission.Message
		Submit(*submission.Message) error
	}
	// TTL is how long a message may wait in the spool before Choria
	// discards it.
	TTL time.Duration
	// Priority is the Choria priority of each message, 0 the highest and
	// 4 the lowest.
	Priority uint
}

// Submit spools payload with the subject, as a reliable message whose ID,
// the Nats-Msg-Id the streams remove duplicates by, is id.
func (s *Spool) Submit(subject, id string, payload []byte) error {
	m := s.Spool.NewMessage()
	m.ID = id
	m.Subject = subject
	m.Payload = payload
	m.Reliable = true
	m.Priority = s.Priority
	m.TTL = s.TTL.Seconds()
	return s.Spool.Submit(m)
}
