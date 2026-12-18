// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Command holos-agent is the Holos agent: a Machine Room site that runs in
// one namespace.
//
// With no arguments it runs the site. It reads the site's facts from its
// environment, waits until Machine Room's configuration directory holds a
// provisioning token or the configuration of an earlier provisioning, then
// runs Machine Room's run command with the configuration file in that
// directory. The directory is HOLOS_AGENT_CONFIG_DIR, /var/lib/holos-agent by
// default.
//
// With arguments it hands them to Machine Room's command line unchanged.
// Machine Room refreshes its facts that way, by running
// "holos-agent facts --config <file>".
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"unicode"

	"github.com/choria-io/go-choria/plugin"
	machineroom "github.com/choria-io/machine-room"
	"github.com/sirupsen/logrus"

	"github.com/holos-run/agent/internal/facts"
	"github.com/holos-run/agent/internal/provision"
)

// version is set at build time with -ldflags "-X main.version=<tag>".
var version = "dev"

const (
	// configDirEnv names Machine Room's configuration directory, which is on
	// the agent's volume.
	configDirEnv     = "HOLOS_AGENT_CONFIG_DIR"
	defaultConfigDir = "/var/lib/holos-agent"
	// configFileName is the configuration file provisioning writes in the
	// configuration directory. Machine Room takes its configuration
	// directory to be the directory of this file.
	configFileName = "machine-room.conf"
)

// machineSigningKey is the hex encoded ed25519 public key Machine Room
// checks the signature of an autonomous agent against. Machine Room requires
// one. The key of Holos products is not set yet, so this is a key nobody
// holds the private half of: the SHA-256 of "holos-agent: no product signing
// key 4". The digests of the same string ending 0 to 3 are not points on the
// curve; this one is a point, encoded canonically, and not of small order, so
// no signature can be made or forged for it. TestMachineSigningKey checks
// the derivation.
const machineSigningKey = "34623e32d7143563a8f943199f433012629f852011f6ab5c21190eab46e0a3db"

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "holos-agent: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	opts := options()

	// With arguments, Machine Room's command line does what they say.
	if len(os.Args) > 1 {
		app, err := machineroom.New(opts)
		if err != nil {
			return err
		}
		return app.Run(ctx)
	}

	log := logrus.NewEntry(logrus.New())

	site, err := facts.FromEnv(os.Getenv, version)
	if err != nil {
		return err
	}
	configDir := os.Getenv(configDirEnv)
	if configDir == "" {
		configDir = defaultConfigDir
	}
	if err := checkConfigDir(configDir); err != nil {
		return err
	}
	configFile := filepath.Join(configDir, configFileName)
	if err := facts.Write(configDir, site); err != nil {
		return err
	}
	log.Infof("Starting holos-agent %s for namespace %s with configuration directory %s", version, site.Namespace, configDir)

	opts.Args = []string{"run", "--config", configFile}
	app, err := machineroom.New(opts)
	if err != nil {
		return err
	}

	w := provision.Waiter{ConfigFile: configFile, Log: log}
	if err := w.Wait(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			log.Info("Stopped before provisioning")
			return nil
		}
		return err
	}

	return app.Run(ctx)
}

// checkConfigDir returns an error if Machine Room cannot use dir as its
// configuration directory. Machine Room refreshes its facts with a command
// that names the configuration file. It expands {{ }} in the command as a
// template, then splits it as a shell would, on white space and with quotes,
// backslashes and # comments.
func checkConfigDir(dir string) error {
	if dir == "" || strings.ContainsFunc(dir, unicode.IsSpace) || strings.ContainsAny(dir, "\"'\\#") || strings.Contains(dir, "{{") {
		return fmt.Errorf("%s is %q: it must not be empty or hold white space, quotes, backslashes, # or {{", configDirEnv, dir)
	}
	return nil
}

// options returns the Machine Room options of the agent.
func options() machineroom.Options {
	return machineroom.Options{
		Name:              "holos-agent",
		Help:              "The Holos agent, a Machine Room site in one namespace",
		Contact:           "https://github.com/holos-run/agent",
		Version:           version,
		MachineSigningKey: machineSigningKey,

		// The site is a namespace, not a host, so the agent reports none of
		// the host's facts. Machine Room does not act on NoStandardFacts
		// yet, so each kind of fact is turned off too.
		NoStandardFacts: true,
		NoHostFacts:     true,
		NoNetworkFacts:  true,
		NoCPUFacts:      true,
		NoMemoryFacts:   true,
		NoSwapFacts:     true,
		NoDiskFacts:     true,
		AdditionalFacts: additionalFacts,

		// Later work adds the agent's plugins and what it does once the site
		// is ready.
		Plugins:   map[string]plugin.Pluggable{},
		ReadyFunc: ready,
	}
}

// additionalFacts returns the site's facts from the file the agent wrote in
// the configuration directory when it started.
func additionalFacts(_ context.Context, opts machineroom.RuntimeOptions, _ *logrus.Entry) (map[string]any, error) {
	site, err := facts.Read(opts.ConfigurationDirectory())
	if err != nil {
		return nil, err
	}
	return site.Map(), nil
}

// ready is called once provisioning completes and the site is running.
func ready(_ context.Context, _ machineroom.RuntimeOptions, log *logrus.Entry) {
	log.Info("Site is ready")
}
