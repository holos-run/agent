// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package provision waits until Machine Room has what it needs to start.
//
// Machine Room's run command starts from the configuration of an earlier
// provisioning when its configuration directory holds the configuration file,
// server.jwt, server.seed and nats.nkey. Otherwise it provisions, and fails
// unless the directory holds a provisioning token. The agent waits for one of
// the two before it runs Machine Room, so a missing file makes it wait, not
// crash and restart.
//
// Deliver the token by writing it to a temporary file in the configuration
// directory and renaming it to provisioning.jwt, so the waiter never reads a
// partial token.
package provision

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/choria-io/tokens"
	"github.com/sirupsen/logrus"
)

// The names of the files Machine Room reads in its configuration directory.
const (
	TokenFileName = "provisioning.jwt"
	JWTFileName   = "server.jwt"
	SeedFileName  = "server.seed"
	NKeyFileName  = "nats.nkey"
)

// The intervals a Waiter uses when its own are not set.
const (
	DefaultPollInterval = 2 * time.Second
	DefaultLogInterval  = time.Minute
)

// TokenFile returns the path of the provisioning token Machine Room reads
// when its configuration file is configFile.
func TokenFile(configFile string) string {
	return filepath.Join(filepath.Dir(configFile), TokenFileName)
}

// Waiter waits for a valid provisioning token or a complete configuration.
type Waiter struct {
	// ConfigFile is Machine Room's configuration file. The other files are
	// looked for in the same directory.
	ConfigFile string
	// PollInterval is how often to look for the files. DefaultPollInterval
	// if not positive.
	PollInterval time.Duration
	// LogInterval is how often to log again what the waiter waits for.
	// DefaultLogInterval if not positive.
	LogInterval time.Duration
	// Log is where the waiter logs.
	Log *logrus.Entry
}

// Wait returns nil once the configuration directory holds a valid
// provisioning token, or the configuration file and every file provisioning
// writes beside it. It waits without limit, and returns the context's error if
// the context ends first.
func (w Waiter) Wait(ctx context.Context) error {
	ready, why := w.Ready()
	if ready {
		w.Log.Info(why)
		return nil
	}

	poll := time.NewTicker(positive(w.PollInterval, DefaultPollInterval))
	defer poll.Stop()
	remind := time.NewTicker(positive(w.LogInterval, DefaultLogInterval))
	defer remind.Stop()
	start := time.Now()
	w.Log.Infof("Waiting for a provisioning token at %s or the configuration of an earlier provisioning in %s: %s",
		TokenFile(w.ConfigFile), filepath.Dir(w.ConfigFile), why)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-remind.C:
			w.Log.Infof("Still waiting after %s: %s", time.Since(start).Round(time.Second), why)
		case <-poll.C:
			was := why
			ready, why = w.Ready()
			if ready {
				w.Log.Info(why)
				return nil
			}
			if why != was {
				w.Log.Infof("Waiting: %s", why)
			}
		}
	}
}

// Ready reports whether Machine Room can start, and why or why not.
func (w Waiter) Ready() (bool, string) {
	token := TokenFile(w.ConfigFile)
	tokenErr := checkToken(token)
	if tokenErr == nil {
		return true, fmt.Sprintf("Found a provisioning token at %s", token)
	}

	dir := filepath.Dir(w.ConfigFile)
	var missing, failed []string
	for _, f := range []string{
		w.ConfigFile,
		filepath.Join(dir, JWTFileName),
		filepath.Join(dir, SeedFileName),
		filepath.Join(dir, NKeyFileName),
	} {
		_, err := os.Stat(f)
		switch {
		case errors.Is(err, fs.ErrNotExist):
			missing = append(missing, filepath.Base(f))
		case err != nil:
			failed = append(failed, err.Error())
		}
	}
	if len(missing) == 0 && len(failed) == 0 {
		return true, fmt.Sprintf("Found the configuration of an earlier provisioning in %s", dir)
	}

	why := tokenErr.Error()
	if len(missing) > 0 {
		why += "; the configuration lacks " + strings.Join(missing, ", ")
	}
	if len(failed) > 0 {
		why += "; " + strings.Join(failed, "; ")
	}
	return false, why
}

// checkToken returns nil if name holds a provisioning token that parses. It
// does not verify the token's signature, as Machine Room does not before it
// provisions.
func checkToken(name string) error {
	b, err := os.ReadFile(name)
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("no provisioning token at %s", name)
	}
	if err != nil {
		return fmt.Errorf("could not read the provisioning token: %w", err)
	}
	if len(bytes.TrimSpace(b)) == 0 {
		return fmt.Errorf("the provisioning token at %s is empty", name)
	}
	if _, err := tokens.ParseProvisionTokenUnverified(string(b)); err != nil {
		return fmt.Errorf("the provisioning token at %s does not parse: %w", name, err)
	}
	return nil
}

func positive(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}
