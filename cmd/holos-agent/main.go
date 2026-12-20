// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Command holos-agent is the Holos agent: a Machine Room site that runs in
// one namespace.
//
// With no arguments it runs the site. It reads the site's facts from its
// environment, enrolls the site from the provisioning Secret unless
// Machine Room's configuration directory holds an identity to keep, then
// keeps the site's Choria identity in that directory, making it if there is
// none, then runs Machine Room's run command with the configuration file in
// that directory, and beside it finishes the enrollment once the site reaches the
// uplink, and probes the uplink once it did. Once the site runs enrolled,
// its server reports the namespace's previews to the console: see package
// usage. From its start it writes its
// conditions to the ConfigMap holos-agent-status. The directory is
// HOLOS_AGENT_CONFIG_DIR, /var/lib/holos-agent by default. The agent reaches
// the Kubernetes API from inside its pod, or through the kubeconfig
// KUBECONFIG names.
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
	"syscall"
	"time"

	"github.com/choria-io/go-choria/plugin"
	machineroom "github.com/choria-io/machine-room"
	"github.com/sirupsen/logrus"

	"github.com/holos-run/agent/internal/enroll"
	"github.com/holos-run/agent/internal/facts"
	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/site"
	"github.com/holos-run/agent/internal/siteid"
	"github.com/holos-run/agent/internal/status"
	"github.com/holos-run/agent/internal/usage"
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
	configFileName = layout.ConfigFile

	// pollIntervalEnv sets how often the agent reads its provisioning
	// Secret, for the tests. It is not documented.
	pollIntervalEnv = "HOLOS_AGENT_TEST_POLL_INTERVAL"

	// stopGrace is how long the agent waits for Machine Room to stop before
	// it starts again anyway.
	stopGrace = 15 * time.Second
)

// machineSigningKey is the hex encoded ed25519 public key Machine Room
// checks the signature of an autonomous agent against. The key of Holos
// products is not set yet, so it is site.NoProductKey, which nobody holds.
const machineSigningKey = site.NoProductKey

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

	sf, err := facts.FromEnv(facts.AgentEnv, os.Getenv, version)
	if err != nil {
		return err
	}
	configDir := os.Getenv(configDirEnv)
	if configDir == "" {
		configDir = defaultConfigDir
	}
	if err := site.CheckConfigDir(configDirEnv, configDir); err != nil {
		return err
	}
	configFile := filepath.Join(configDir, configFileName)
	if err := facts.Write(configDir, sf); err != nil {
		return err
	}
	log.Infof("Starting holos-agent %s for namespace %s with configuration directory %s", version, sf.Namespace, configDir)

	client, dyn, err := site.KubeClients("holos-agent/" + version)
	if err != nil {
		return err
	}
	// The conditions are written from the start, so a site that cannot
	// enroll says why in the ConfigMap as well as in the log.
	conditions := status.NewWriter(client, sf.Namespace, log)
	conditions.File = filepath.Join(configDir, layout.StatusFile)
	go conditions.Run(ctx)
	// The last conditions are written as the agent stops, with a context
	// of their own, since ctx may have ended.
	defer site.FlushStatus(conditions)

	opts.Args = []string{"run", "--config", configFile}
	opts.ReadyFunc = site.Ready(conditions)
	// The usage reporter runs beside the enrolled site's server. Every
	// report passes the publish rule, which this release does not apply
	// yet: usage.AllowAll is where it goes.
	opts.Plugins["holos_usage"] = usage.Plugin(usage.Options{
		Version:    version,
		Namespace:  sf.Namespace,
		Dynamic:    dyn,
		Discovery:  client.Discovery(),
		Conditions: conditions,
		Publish:    usage.AllowAll,
	})
	app, err := machineroom.New(opts)
	if err != nil {
		return err
	}

	e := &enroll.Enroller{
		ConfigDir: configDir,
		DataDir:   layout.DataDir,
		Namespace: sf.Namespace,
		Client:    client,
		Log:       log,
		Status:    conditions,
	}
	if v := os.Getenv(pollIntervalEnv); v != "" {
		if e.PollInterval, err = time.ParseDuration(v); err != nil {
			return fmt.Errorf("%s: %w", pollIntervalEnv, err)
		}
	}
	if err := e.Prepare(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			log.Info("Stopped before enrolling")
			return nil
		}
		return err
	}
	// Prepare may have reset the site, its identity with it, so the
	// identity is made after it.
	if err := site.EnsureIdentity(configDir, log); err != nil {
		return err
	}

	// Machine Room tells nothing of the uplink: its ReadyFunc runs once the
	// site's server connects to the site's own broker. So the enrollment is
	// finished beside it, by connecting to the uplink as the site.
	supervised := make(chan error, 1)
	go func() {
		if err := e.Supervise(ctx); err != nil {
			supervised <- err
		}
	}()
	ran := make(chan error, 1)
	go func() { ran <- app.Run(ctx) }()

	select {
	case err := <-ran:
		return err
	case err := <-supervised:
		stop()
		select {
		case <-ran:
		case <-time.After(stopGrace):
			log.Warnf("Machine Room did not stop within %s", stopGrace)
		}
		if !errors.Is(err, enroll.ErrRestart) {
			return err
		}
		log.Info("Starting again")
		// The new process replaces this one, and runs no deferred call.
		site.FlushStatus(conditions)
		return site.Restart()
	}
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
		AdditionalFacts: site.AdditionalFacts,

		// The provisioning target resolver names the site by its own
		// identity. run adds the usage reporter, which needs the
		// agent's clients of the Kubernetes API, and sets ReadyFunc.
		Plugins: map[string]plugin.Pluggable{
			"holos_site_identity": siteid.Plugin(),
		},
	}
}
