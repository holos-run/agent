// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package site

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"filippo.io/edwards25519"
	machineroom "github.com/choria-io/machine-room"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"

	"github.com/holos-run/agent/internal/facts"
	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/siteid"
	"github.com/holos-run/agent/internal/status"
)

// TestNoProductKey checks the derivation the comment on
// NoProductKey gives: the first counter whose digest is a canonical,
// not small order point.
func TestNoProductKey(t *testing.T) {
	for n := 0; ; n++ {
		sum := sha256.Sum256(fmt.Appendf(nil, "holos-agent: no product signing key %d", n))
		p, err := new(edwards25519.Point).SetBytes(sum[:])
		if err != nil || !bytes.Equal(p.Bytes(), sum[:]) {
			continue
		}
		if new(edwards25519.Point).MultByCofactor(p).Equal(edwards25519.NewIdentityPoint()) == 1 {
			continue
		}
		if n != 4 {
			t.Errorf("the counter is %d, want 4 as the comment says", n)
		}
		if got := hex.EncodeToString(sum[:]); got != NoProductKey {
			t.Errorf("derived %s, want %s", got, NoProductKey)
		}
		return
	}
}

func TestCheckConfigDir(t *testing.T) {
	tests := []struct {
		dir string
		ok  bool
	}{
		{dir: "/var/lib/holos-agent", ok: true},
		{dir: "/tmp/TestX123/001", ok: true},
		{dir: ""},
		{dir: "/var/lib/holos agent"},
		{dir: "/var/lib/holos\tagent"},
		{dir: "/var/lib/{{.Name}}"},
		{dir: `/var/lib/"agent"`},
		{dir: `/var/lib/agent\`},
		{dir: "/var/lib/#agent"},
	}
	for _, tt := range tests {
		err := CheckConfigDir("HOLOS_AGENT_CONFIG_DIR", tt.dir)
		if (err == nil) != tt.ok {
			t.Errorf("CheckConfigDir(%q) = %v, want ok %v", tt.dir, err, tt.ok)
		}
	}
}

// runtimeOptions are Machine Room's options of a configuration directory.
type runtimeOptions struct {
	machineroom.RuntimeOptions
	dir string
}

func (o runtimeOptions) ConfigurationDirectory() string { return o.dir }

// TestFactsReadEnrollment: the facts report the organization and project
// the enrolled configuration file names, unless the environment set them.
func TestFactsReadEnrollment(t *testing.T) {
	dir := t.TempDir()
	opts := runtimeOptions{dir: dir}
	if err := facts.Write(dir, facts.Site{Namespace: "tax-team", Project: "books", DeliveryMode: facts.OverTheAir}); err != nil {
		t.Fatal(err)
	}

	// Before enrollment there is no configuration file.
	m, err := AdditionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m["organization"] != "" || m["project"] != "books" {
		t.Fatalf("before enrollment got organization %q and project %q, want \"\" and books", m["organization"], m["project"])
	}

	conf := "plugin.holos.agent_id=0f8b2c1e-1d2a-4b3c-8d4e-5f6a7b8c9d0e\nplugin.holos.organization=acme\nplugin.holos.project=tax\n"
	if err := os.WriteFile(filepath.Join(dir, layout.ConfigFile), []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err = AdditionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m["organization"] != "acme" || m["project"] != "books" {
		t.Fatalf("got organization %q and project %q, want acme from enrollment and books from the environment", m["organization"], m["project"])
	}
}

// TestFactsSiteIdentity: before enrollment the facts report the identity the
// agent keeps, and no agent; once enrolled, the identity and the agent the
// configuration file names.
func TestFactsSiteIdentity(t *testing.T) {
	dir := t.TempDir()
	opts := runtimeOptions{dir: dir}
	if err := facts.Write(dir, facts.Site{Namespace: "tax-team", DeliveryMode: facts.OverTheAir}); err != nil {
		t.Fatal(err)
	}
	m, err := AdditionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m[facts.SiteIdentityKey]; ok {
		t.Fatalf("reported an identity the agent has not made: %v", m)
	}

	id, _, err := siteid.Ensure(dir)
	if err != nil {
		t.Fatal(err)
	}
	m, err = AdditionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m[facts.AgentIDKey]; ok || m[facts.SiteIdentityKey] != id {
		t.Fatalf("before enrollment got %v, want %s %q and no %s", m, facts.SiteIdentityKey, id, facts.AgentIDKey)
	}

	agent := "0f8b2c1e-1d2a-4b3c-8d4e-5f6a7b8c9d0e"
	conf := "identity=" + id + "\nplugin.holos.agent_id=" + agent + "\n"
	if err := os.WriteFile(filepath.Join(dir, layout.ConfigFile), []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err = AdditionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m[facts.AgentIDKey] != agent || m[facts.SiteIdentityKey] != id {
		t.Fatalf("once enrolled got %v, want agent %s as %s", m, agent, id)
	}

	// A site enrolled before the agent kept an identity runs as the one
	// its configuration names.
	conf = "identity=holos-agent-0\nplugin.holos.agent_id=" + agent + "\n"
	if err := os.WriteFile(filepath.Join(dir, layout.ConfigFile), []byte(conf), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err = AdditionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if m[facts.SiteIdentityKey] != "holos-agent-0" {
		t.Fatalf("got %s %v, want the enrolled holos-agent-0", facts.SiteIdentityKey, m[facts.SiteIdentityKey])
	}
}

// TestReadyCountsReconnects: Ready hooks the logger Machine Room hands it,
// and the count reaches the status and, from the status file, the facts.
func TestReadyCountsReconnects(t *testing.T) {
	dir := t.TempDir()
	if err := facts.Write(dir, facts.Site{Namespace: "tax-team", DeliveryMode: facts.OverTheAir}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, layout.ConfigFile), []byte("machine_room.source.host=wss://uplink.example:443?credentials=/x\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	opts := runtimeOptions{dir: dir}

	m, err := AdditionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := m[facts.UplinkReconnectsKey]; ok {
		t.Fatal("reported reconnects before Machine Room ran")
	}

	log, _ := test.NewNullLogger()
	log.SetLevel(logrus.WarnLevel)
	conditions := status.NewWriter(nil, "tax-team", logrus.NewEntry(log))
	conditions.File = filepath.Join(dir, layout.StatusFile)
	f := Ready(conditions)
	f(t.Context(), opts, logrus.NewEntry(log))
	f(t.Context(), opts, logrus.NewEntry(log)) // a second call adds no second hook
	log.WithField("stream", "SUBMIT").Warn("NATS client reconnected after a previous disconnection, connected to wss://uplink.example:443")
	if err := conditions.Flush(t.Context()); err != nil {
		t.Fatal(err)
	}

	m, err = AdditionalFacts(t.Context(), opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := m[facts.UplinkReconnectsKey]; got != int64(1) {
		t.Fatalf("the fact %s is %v, want 1", facts.UplinkReconnectsKey, got)
	}
}

func TestRemoveBrokerTLS(t *testing.T) {
	dir := t.TempDir()
	for _, name := range BrokerTLS {
		// Machine Room writes the key read-only, as a start leaves it.
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o400); err != nil {
			t.Fatal(err)
		}
	}
	keep := filepath.Join(dir, layout.NKeyFile)
	if err := os.WriteFile(keep, []byte("seed"), 0o400); err != nil {
		t.Fatal(err)
	}
	if err := RemoveBrokerTLS(dir); err != nil {
		t.Fatal(err)
	}
	for _, name := range BrokerTLS {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("%s: want removed, got %v", name, err)
		}
	}
	if _, err := os.Stat(keep); err != nil {
		t.Errorf("%s: want kept, got %v", layout.NKeyFile, err)
	}
	// A first start finds none of them.
	if err := RemoveBrokerTLS(dir); err != nil {
		t.Errorf("second remove: %v", err)
	}
}
