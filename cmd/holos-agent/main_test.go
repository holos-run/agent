// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"filippo.io/edwards25519"

	"github.com/holos-run/agent/internal/facts"
)

// TestMachineSigningKey checks the derivation the comment on
// machineSigningKey gives: the first counter whose digest is a canonical,
// not small order point.
func TestMachineSigningKey(t *testing.T) {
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
		if got := hex.EncodeToString(sum[:]); got != machineSigningKey {
			t.Errorf("derived %s, want %s", got, machineSigningKey)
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
		err := checkConfigDir(tt.dir)
		if (err == nil) != tt.ok {
			t.Errorf("checkConfigDir(%q) = %v, want ok %v", tt.dir, err, tt.ok)
		}
	}
}

// build builds holos-agent into a temporary directory and returns its path.
func build(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "holos-agent")
	out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput()
	if err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	return bin
}

// output collects the lines a process writes.
type output struct {
	mu    sync.Mutex
	lines []string
}

func (o *output) add(line string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.lines = append(o.lines, line)
}

func (o *output) contains(s string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, l := range o.lines {
		if strings.Contains(l, s) {
			return true
		}
	}
	return false
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return strings.Join(o.lines, "\n")
}

// TestStartsAndWaitsForToken starts the binary with an empty configuration
// directory, as a first boot does. It must say it waits for a provisioning
// token, keep running, and exit cleanly on SIGTERM.
func TestStartsAndWaitsForToken(t *testing.T) {
	if testing.Short() {
		t.Skip("builds the binary")
	}
	bin := build(t)
	configDir := t.TempDir()

	cmd := exec.CommandContext(t.Context(), bin)
	cmd.Env = []string{
		configDirEnv + "=" + configDir,
		facts.NamespaceEnv + "=tax-team",
		facts.OrganizationEnv + "=acme",
		facts.ProjectEnv + "=tax",
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}

	// One goroutine reads the output and then waits for the process, since
	// Wait closes the pipe. It never touches t.
	var out output
	var waitErr error
	exited := make(chan struct{})
	go func() {
		s := bufio.NewScanner(stderr)
		for s.Scan() {
			out.add(s.Text())
		}
		waitErr = cmd.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-exited
	})

	want := "Waiting for a provisioning token at " + filepath.Join(configDir, "provisioning.jwt")
	deadline := time.After(30 * time.Second)
	for !out.contains(want) {
		select {
		case <-exited:
			t.Fatalf("holos-agent exited (%v) before it logged %q:\n%s", waitErr, want, &out)
		case <-deadline:
			t.Fatalf("holos-agent did not log %q:\n%s", want, &out)
		case <-time.After(50 * time.Millisecond):
		}
	}

	// It keeps waiting.
	select {
	case <-exited:
		t.Fatalf("holos-agent exited (%v) while it waited for a token:\n%s", waitErr, &out)
	case <-time.After(3 * time.Second):
	}

	site, err := facts.Read(configDir)
	if err != nil {
		t.Fatal(err)
	}
	if site.Namespace != "tax-team" || site.DeliveryMode != facts.OverTheAir {
		t.Fatalf("unexpected facts: %+v", site)
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case <-exited:
		if waitErr != nil {
			t.Fatalf("holos-agent did not exit cleanly on SIGTERM: %v\n%s", waitErr, &out)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("holos-agent did not exit on SIGTERM:\n%s", &out)
	}
	t.Log(out.String())

	// Nothing but the facts file was written while it waited.
	entries, err := os.ReadDir(configDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != facts.FileName {
		t.Fatalf("want only %s in the configuration directory, got %v", facts.FileName, entries)
	}
}
