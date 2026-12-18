// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package provision

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/choria-io/tokens"
	"github.com/sirupsen/logrus"
)

func waiter(t *testing.T) Waiter {
	t.Helper()
	log := logrus.New()
	log.SetOutput(io.Discard)
	return Waiter{
		ConfigFile:   filepath.Join(t.TempDir(), "machine-room.conf"),
		PollInterval: 10 * time.Millisecond,
		LogInterval:  time.Hour,
		Log:          logrus.NewEntry(log),
	}
}

// token returns a signed provisioning token.
func token(t *testing.T) string {
	t.Helper()
	claims, err := tokens.NewProvisioningClaims(true, true, "", "", "", []string{"nats://provisioner.example:4222"}, "", "", "", "", "test", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	_, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	s, err := tokens.SignToken(claims, key)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestTokenFile(t *testing.T) {
	if got, want := TokenFile("/var/lib/holos-agent/machine-room.conf"), "/var/lib/holos-agent/provisioning.jwt"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestReady(t *testing.T) {
	config := []string{"machine-room.conf", JWTFileName, SeedFileName, NKeyFileName}
	tests := []struct {
		name    string
		files   map[string]string
		ready   bool
		wantWhy string
	}{
		{
			name:    "empty directory",
			wantWhy: "no provisioning token",
		},
		{
			name:    "valid token",
			files:   map[string]string{TokenFileName: token(t)},
			ready:   true,
			wantWhy: "Found a provisioning token",
		},
		{
			name:    "empty token",
			files:   map[string]string{TokenFileName: "\n"},
			wantWhy: "is empty",
		},
		{
			name:    "token that does not parse",
			files:   map[string]string{TokenFileName: "not a token"},
			wantWhy: "does not parse",
		},
		{
			name:    "complete configuration",
			files:   files(config...),
			ready:   true,
			wantWhy: "Found the configuration",
		},
		{
			name:    "configuration file alone",
			files:   files("machine-room.conf"),
			wantWhy: "lacks server.jwt, server.seed, nats.nkey",
		},
		{
			name:    "configuration without nkey",
			files:   files(config[:3]...),
			wantWhy: "lacks nats.nkey",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := waiter(t)
			dir := filepath.Dir(w.ConfigFile)
			for name, content := range tt.files {
				write(t, filepath.Join(dir, name), content)
			}
			ready, why := w.Ready()
			if ready != tt.ready || !strings.Contains(why, tt.wantWhy) {
				t.Fatalf("got (%v, %q), want (%v, a reason with %q)", ready, why, tt.ready, tt.wantWhy)
			}
		})
	}
}

func TestReadyStatError(t *testing.T) {
	w := waiter(t)
	// A configuration file inside a regular file cannot be stat'd.
	notDir := filepath.Join(t.TempDir(), "file")
	write(t, notDir, "x")
	w.ConfigFile = filepath.Join(notDir, "machine-room.conf")
	ready, why := w.Ready()
	if ready || !strings.Contains(why, "not a directory") {
		t.Fatalf("got (%v, %q), want a reason with %q", ready, why, "not a directory")
	}
}

func TestWait(t *testing.T) {
	w := waiter(t)
	done := make(chan error, 1)
	go func() { done <- w.Wait(t.Context()) }()

	// An invalid token does not end the wait.
	write(t, TokenFile(w.ConfigFile), "not a token")
	select {
	case err := <-done:
		t.Fatalf("Wait returned %v before a valid token was written", err)
	case <-time.After(100 * time.Millisecond):
	}

	tmp := TokenFile(w.ConfigFile) + ".tmp"
	write(t, tmp, token(t))
	if err := os.Rename(tmp, TokenFile(w.ConfigFile)); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return after a valid token was written")
	}
}

func TestWaitReadyAtStart(t *testing.T) {
	w := waiter(t)
	w.PollInterval, w.LogInterval = 0, 0 // the defaults; a zero interval must not panic
	write(t, TokenFile(w.ConfigFile), token(t))
	if err := w.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestWaitCanceled(t *testing.T) {
	w := waiter(t)
	w.PollInterval, w.LogInterval = 0, 0
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := w.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want %v, got %v", context.DeadlineExceeded, err)
	}
}

func files(names ...string) map[string]string {
	m := map[string]string{}
	for _, n := range names {
		m[n] = "x"
	}
	return m
}

func write(t *testing.T, name, content string) {
	t.Helper()
	if err := os.WriteFile(name, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}
