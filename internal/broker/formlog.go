// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"sync"
	"time"

	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
)

// formLogKeptFor is how long the console keeps a change that ended, and waits
// for a late answer to it.
const formLogKeptFor = 24 * time.Hour

// FormLog keeps how each change of a form ended, by the ID of its request,
// for formLogKeptFor. The bucket is read again from its first record at each
// start, and a change that ended must not be made again then: somebody may have
// undone it since. One whose answer did not reach the console is answered again,
// also after its record expired. It holds nothing that a person filled in. It is safe for
// concurrent use.
type FormLog struct {
	// File keeps the log on the broker's volume. With none, the log is in
	// memory alone.
	File string

	mu     sync.Mutex
	loaded bool
	ended  map[string]formEnd
}

// formEnd is how one change ended, as the broker answered it.
type formEnd struct {
	State   delegationv1.Answer_State  `json:"state"`
	Reason  delegationv1.Answer_Reason `json:"reason,omitempty"`
	Words   string                     `json:"words"`
	Expires time.Time                  `json:"expires"`
}

// get returns how the change of the request id ended, and whether it did.
func (l *FormLog) get(id string) (formEnd, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.load(); err != nil {
		return formEnd{}, false, err
	}
	e, ok := l.ended[id]
	return e, ok, nil
}

// put keeps how the change of the request id ended, and forgets those that
// expired. An error is of the file alone: the log in memory has the change.
func (l *FormLog) put(id string, e formEnd, now time.Time) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.load(); err != nil {
		return err
	}
	for k, held := range l.ended {
		if now.After(held.Expires) {
			delete(l.ended, k)
		}
	}
	l.ended[id] = e
	if l.File == "" {
		return nil
	}
	b, err := json.Marshal(l.ended)
	if err != nil {
		return err
	}
	if err := writeFile(l.File, b); err != nil {
		return fmt.Errorf("write %s: %w", l.File, err)
	}
	return nil
}

func (l *FormLog) load() error {
	if l.loaded {
		return nil
	}
	m := map[string]formEnd{}
	if l.File != "" {
		b, err := os.ReadFile(l.File)
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("read the changes of forms that ended: %w", err)
		}
		// A file that does not parse holds nothing to use, and the next change
		// writes it again.
		if err == nil && json.Unmarshal(b, &m) != nil || m == nil {
			m = map[string]formEnd{}
		}
	}
	l.ended, l.loaded = m, true
	return nil
}
