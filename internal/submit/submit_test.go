// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package submit

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/choria-io/go-choria/submission"
	"github.com/sirupsen/logrus"
)

// TestSpool spools a message as a reliable Choria submission with the
// ID, priority and TTL given.
func TestSpool(t *testing.T) {
	dir := t.TempDir()
	sp, err := submission.New("choria", "site-test", submission.Directory, logrus.NewEntry(logrus.New()),
		submission.WithSpoolDirectory(dir), submission.WithMaxSpoolEntries(10))
	if err != nil {
		t.Fatal(err)
	}
	if err := (&Spool{Spool: sp, TTL: 24 * time.Hour, Priority: 4}).Submit("holos.console.usage", "req-1", []byte(`{"name":"x"}`)); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "P4", "*.msg"))
	if len(files) != 1 {
		t.Fatalf("spooled %d messages at priority 4, want 1", len(files))
	}
	b, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	var m submission.Message
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	if m.TTL != (24*time.Hour).Seconds() || m.Priority != 4 {
		t.Errorf("spooled TTL %v and priority %d, want a day and 4", m.TTL, m.Priority)
	}
	if m.ID != "req-1" || m.Subject != "holos.console.usage" || !m.Reliable || m.Sender != "site-test" || string(m.Payload) != `{"name":"x"}` {
		t.Errorf("spooled %+v", m)
	}
}
