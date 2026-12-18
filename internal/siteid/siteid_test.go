// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package siteid

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/choria-io/go-choria/config"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"

	"github.com/holos-run/agent/internal/layout"
)

func TestNew(t *testing.T) {
	a, b := New(), New()
	for _, id := range []string{a, b} {
		if err := Valid(id); err != nil {
			t.Error(err)
		}
		if !strings.HasPrefix(id, prefix) || len(id) != len(prefix)+26 {
			t.Errorf("identity %q: want %s and 26 characters", id, prefix)
		}
	}
	if a == b {
		t.Fatalf("two new identities are both %q", a)
	}
}

func TestValid(t *testing.T) {
	for _, id := range []string{"site-abc", "a", "holos-agent-0", strings.Repeat("a", 63)} {
		if err := Valid(id); err != nil {
			t.Errorf("Valid(%q): %v", id, err)
		}
	}
	for _, id := range []string{"", "Site-abc", "-a", "a-", "a.b", "a*", "a>", "a b", strings.Repeat("a", 64)} {
		if err := Valid(id); err == nil {
			t.Errorf("Valid(%q) is nil", id)
		}
	}
}

// TestEnsureKeeps: the identity is made once and kept, so a restart, which
// calls Ensure again, keeps it.
func TestEnsureKeeps(t *testing.T) {
	dir := t.TempDir()
	if _, err := Read(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Read of an empty directory: %v", err)
	}
	id, created, err := Ensure(dir)
	if err != nil || !created {
		t.Fatalf("Ensure: %q %v %v", id, created, err)
	}
	again, created, err := Ensure(dir)
	if err != nil || created || again != id {
		t.Fatalf("Ensure again: %q %v %v, want %q kept", again, created, err, id)
	}
	if got, err := Read(dir); err != nil || got != id {
		t.Fatalf("Read: %q %v, want %q", got, err, id)
	}
	matches, err := filepath.Glob(filepath.Join(dir, ".*"))
	if err != nil || len(matches) != 0 {
		t.Fatalf("left temporary files: %v %v", matches, err)
	}

	// The volume is reset: a new identity.
	if err := os.Remove(filepath.Join(dir, layout.SiteIdentityFile)); err != nil {
		t.Fatal(err)
	}
	if next, _, err := Ensure(dir); err != nil || next == id {
		t.Fatalf("Ensure after a reset: %q %v, want a new identity", next, err)
	}
}

// TestEnsureReplacesInvalid: an identity that is not valid is replaced
// while Machine Room has made no key under it.
func TestEnsureReplacesInvalid(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, layout.SiteIdentityFile), []byte("Not.Valid\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	id, created, err := Ensure(dir)
	if err != nil || !created || Valid(id) != nil {
		t.Fatalf("Ensure: %q %v %v, want a new identity", id, created, err)
	}
}

// TestEnsureKeepsKeyName: a NATS key made before the agent kept an
// identity, by a site enrolled or enrolling under Choria's host name, keeps
// that name, since the hub binds the token to the key and the name.
func TestEnsureKeepsKeyName(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, layout.NKeyFile), []byte("key"), 0o600); err != nil {
		t.Fatal(err)
	}
	if id, created, err := Ensure(dir); err != nil || created || id != "" {
		t.Fatalf("Ensure: %q %v %v, want no identity", id, created, err)
	}
	if _, err := Read(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("made an identity: %v", err)
	}

	// An identity that is not valid is not replaced under the key.
	if err := os.WriteFile(filepath.Join(dir, layout.SiteIdentityFile), []byte("Not.Valid\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if id, _, err := Ensure(dir); !errors.Is(err, ErrInvalid) || id != "" {
		t.Fatalf("Ensure: %q %v, want ErrInvalid", id, err)
	}

	// A kept identity stays with the key.
	if err := os.WriteFile(filepath.Join(dir, layout.SiteIdentityFile), []byte("site-abc\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if id, created, err := Ensure(dir); err != nil || created || id != "site-abc" {
		t.Fatalf("Ensure: %q %v %v, want site-abc", id, created, err)
	}
}

// TestResolverConfigure: the configuration Machine Room enrolls with,
// which names no identity, is given the site's; the enrolled one, which
// names one, keeps it.
func TestResolverConfigure(t *testing.T) {
	dir := t.TempDir()
	id, _, err := Ensure(dir)
	if err != nil {
		t.Fatal(err)
	}
	configFile := filepath.Join(dir, layout.ConfigFile)
	log, hook := test.NewNullLogger()
	r := NewResolver()
	r.Configure(context.Background(), nil, logrus.NewEntry(log))

	// Machine Room's provisioning configuration: Choria's defaults.
	prov, err := config.NewDefaultSystemConfig(true)
	if err != nil {
		t.Fatal(err)
	}
	prov.ConfigFile = configFile
	r.Configure(context.Background(), prov, logrus.NewEntry(log))
	if prov.Identity != id {
		t.Fatalf("the provisioning identity is %q, want %q", prov.Identity, id)
	}

	// The enrolled configuration names the identity the site enrolled with.
	if err := os.WriteFile(configFile, []byte("identity = enrolled-name\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	enrolled, err := config.NewConfig(configFile)
	if err != nil {
		t.Fatal(err)
	}
	r.Configure(context.Background(), enrolled, logrus.NewEntry(log))
	if enrolled.Identity != "enrolled-name" {
		t.Fatalf("the enrolled identity is %q, want enrolled-name", enrolled.Identity)
	}
	if n := len(hook.AllEntries()); n != 0 {
		t.Fatalf("logged %d entries: %v", n, hook.LastEntry().Message)
	}

	// No identity kept: Choria's host name stays, and the resolver says
	// why.
	prov, err = config.NewDefaultSystemConfig(true)
	if err != nil {
		t.Fatal(err)
	}
	hostname := prov.Identity
	prov.ConfigFile = filepath.Join(t.TempDir(), layout.ConfigFile)
	r.Configure(context.Background(), prov, logrus.NewEntry(log))
	if prov.Identity != hostname || hook.LastEntry() == nil || hook.LastEntry().Level != logrus.ErrorLevel {
		t.Fatalf("identity %q, last entry %v", prov.Identity, hook.LastEntry())
	}
}
