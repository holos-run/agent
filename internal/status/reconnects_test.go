// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package status

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"
)

func TestReconnectHook(t *testing.T) {
	log, _ := test.NewNullLogger()
	log.SetLevel(logrus.WarnLevel)
	h := NewReconnectHook("wss://uplink.holos.build:443?credentials=/var/lib/holos-agent/nats.creds")
	log.AddHook(h)
	entry := log.WithField("stream", "SUBMIT").WithField("connection", "target")

	entry.Warnf(reconnectedPrefix+"%s", "wss://uplink.holos.build:443")
	entry.Warnf(reconnectedPrefix+"%s", "wss://UPLINK.holos.build:443")
	// The connections to the site's own broker are not the uplink's.
	entry.Warnf(reconnectedPrefix+"%s", "nats://localhost:9222")
	entry.Warnf("NATS client connection got disconnected: %v", "EOF")
	entry.Infof("Sleeping %v till the next reconnection attempt", "1s")
	if got := h.Count(); got != 2 {
		t.Fatalf("counted %d reconnects, want 2", got)
	}

	if got := NewReconnectHook("%").Fire(entry.WithField("x", 1)); got != nil {
		t.Fatal(got)
	}
}

// TestReconnectedPattern checks the words the hook matches against the
// stream-replicator go.mod pins: the message, its level, and that Machine
// Room logs at warn unless told otherwise.
func TestReconnectedPattern(t *testing.T) {
	replicator := moduleDir(t, "github.com/choria-io/stream-replicator")
	src := readFile(t, filepath.Join(replicator, "internal", "util", "util.go"))
	want := `log.Warnf("` + reconnectedPrefix + `%s", nc.ConnectedUrlRedacted())`
	if !strings.Contains(src, want) {
		t.Fatalf("the pinned stream-replicator no longer logs a reconnect as %s", want)
	}

	room := moduleDir(t, "github.com/choria-io/machine-room")
	src = readFile(t, filepath.Join(room, "util.go"))
	if !strings.Contains(src, "default:\n\t\tlog.SetLevel(logrus.WarnLevel)") {
		t.Fatal("the pinned machine-room no longer logs at warn by default")
	}
	src = readFile(t, filepath.Join(room, "server.go"))
	if !strings.Contains(src, `s.opts.ReadyFunc(ctx, s.opts.roCopy(), s.log.WithField("machine_room", "readyfunc"))`) {
		t.Fatal("the pinned machine-room no longer hands ReadyFunc the logger of its server")
	}
}

// moduleDir returns the directory of a module the build uses.
func moduleDir(t *testing.T, path string) string {
	t.Helper()
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", path).Output()
	if err != nil {
		t.Fatalf("go list -m %s: %v", path, err)
	}
	dir := strings.TrimSpace(string(out))
	if dir == "" {
		t.Fatalf("the module %s is not downloaded", path)
	}
	return dir
}

func readFile(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
