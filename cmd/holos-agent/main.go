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
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	"github.com/choria-io/go-choria/plugin"
	machineroom "github.com/choria-io/machine-room"
	"github.com/sirupsen/logrus"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/holos-run/agent/internal/enroll"
	"github.com/holos-run/agent/internal/facts"
	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/siteid"
	"github.com/holos-run/agent/internal/status"
	"github.com/holos-run/agent/internal/uplink"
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

	// apiTimeout bounds each request to the Kubernetes API.
	apiTimeout = 15 * time.Second
	// stopGrace is how long the agent waits for Machine Room to stop before
	// it starts again anyway.
	stopGrace = 15 * time.Second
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

	client, dyn, err := kubeClients()
	if err != nil {
		return err
	}
	// The conditions are written from the start, so a site that cannot
	// enroll says why in the ConfigMap as well as in the log.
	conditions := status.NewWriter(client, site.Namespace, log)
	conditions.File = filepath.Join(configDir, layout.StatusFile)
	go conditions.Run(ctx)
	// The last conditions are written as the agent stops, with a context
	// of their own, since ctx may have ended.
	defer flushStatus(conditions)

	opts.Args = []string{"run", "--config", configFile}
	opts.ReadyFunc = ready(conditions)
	// The usage reporter runs beside the enrolled site's server. Every
	// report passes the publish rule, which this release does not apply
	// yet: usage.AllowAll is where it goes.
	opts.Plugins["holos_usage"] = usage.Plugin(usage.Options{
		Version:    version,
		Namespace:  site.Namespace,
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
		Namespace: site.Namespace,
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
	if err := ensureIdentity(configDir, log); err != nil {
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
		flushStatus(conditions)
		return restart()
	}
}

// ensureIdentity makes the site's Choria identity if it needs one, and logs
// the identity Machine Room runs as: the one the enrolled configuration
// names, or else the one the agent keeps, or else Choria's host name.
func ensureIdentity(configDir string, log *logrus.Entry) error {
	id, created, err := siteid.Ensure(configDir)
	if errors.Is(err, siteid.ErrInvalid) {
		log.Warnf("The site keeps an identity that is not valid, and Machine Room made its key under another name already; Machine Room runs as Choria's host name: %v", err)
	} else if err != nil {
		return err
	}
	cfg, _ := uplink.ReadConfig(filepath.Join(configDir, layout.ConfigFile))
	switch {
	case cfg.Identity() != "":
		log.Infof("Site identity is %s, as the site enrolled", cfg.Identity())
	case created:
		log.Infof("Made a new site identity %s", id)
	case id != "":
		log.Infof("Site identity is %s", id)
	default:
		log.Info("Site identity is Choria's host name, under which Machine Room made the site's key")
	}
	return nil
}

// flushTimeout bounds the last write of the conditions as the agent stops.
const flushTimeout = 5 * time.Second

// flushStatus writes the conditions once more, if they changed since the
// last write, with a short context of its own.
func flushStatus(conditions *status.Writer) {
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	_ = conditions.Flush(ctx)
}

// kubeClients returns clients of the Kubernetes API: the one of the pod's
// ServiceAccount, or outside a cluster, of the kubeconfig KUBECONFIG names.
// The typed client bounds each request by apiTimeout. The dynamic client,
// which watches the namespace's Stacks, has no such bound, since a watch
// is meant to last.
func kubeClients() (kubernetes.Interface, dynamic.Interface, error) {
	cfg, err := rest.InClusterConfig()
	if errors.Is(err, rest.ErrNotInCluster) {
		path := os.Getenv(clientcmd.RecommendedConfigPathEnvVar)
		if path == "" {
			return nil, nil, fmt.Errorf("not in a Kubernetes pod, and %s is not set", clientcmd.RecommendedConfigPathEnvVar)
		}
		cfg, err = clientcmd.BuildConfigFromFlags("", path)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("configure the Kubernetes client: %w", err)
	}
	cfg.UserAgent = "holos-agent/" + version
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("configure the Kubernetes client: %w", err)
	}
	cfg.Timeout = apiTimeout
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("configure the Kubernetes client: %w", err)
	}
	return client, dyn, nil
}

// restart replaces the process with a new one of the same binary, as
// Machine Room does once it enrolled, so the new process starts from what
// is in the configuration directory and the Secret. It returns only if it
// fails.
func restart() error {
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("start again: %w", err)
	}
	if err := syscall.Exec(exe, os.Args, os.Environ()); err != nil {
		return fmt.Errorf("start again: %w", err)
	}
	return nil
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

		// The provisioning target resolver names the site by its own
		// identity. run adds the usage reporter, which needs the
		// agent's clients of the Kubernetes API, and sets ReadyFunc.
		Plugins: map[string]plugin.Pluggable{
			"holos_site_identity": siteid.Plugin(),
		},
	}
}

// additionalFacts returns the site's facts from the file the agent wrote in
// the configuration directory when it started, with the organization and
// project from the enrolled configuration file where the environment set
// none, the agent's id and the site's Choria identity, and the count of the
// uplink's reconnects from the status the agent last wrote there, if it
// counts them.
func additionalFacts(_ context.Context, opts machineroom.RuntimeOptions, _ *logrus.Entry) (map[string]any, error) {
	dir := opts.ConfigurationDirectory()
	site, err := facts.Read(dir)
	if err != nil {
		return nil, err
	}
	// Before enrollment the file is missing or names none of them, and the
	// facts stay as the environment set them.
	var agentID, identity string
	if cfg, err := uplink.ReadConfig(filepath.Join(dir, layout.ConfigFile)); err == nil {
		site = site.Enrolled(cfg.Organization(), cfg.Project())
		agentID, identity = cfg.AgentID(), cfg.Identity()
	}
	// The enrolled configuration names the identity the site runs with;
	// before enrollment, it is the one the agent keeps.
	if identity == "" {
		identity, _ = siteid.Read(dir)
	}
	m := site.Map()
	if agentID != "" {
		m[facts.AgentIDKey] = agentID
	}
	if identity != "" {
		m[facts.SiteIdentityKey] = identity
	}
	if st, err := status.ReadFile(filepath.Join(dir, layout.StatusFile)); err == nil && st.UplinkReconnects != nil {
		m[facts.UplinkReconnectsKey] = *st.UplinkReconnects
	}
	return m, nil
}

// ready returns the function Machine Room calls once the site runs
// enrolled. It counts the reconnects of Machine Room's connections to the
// uplink, from the logger Machine Room hands it, which its
// stream-replicator logs to, into the conditions' UplinkReconnects.
func ready(conditions *status.Writer) machineroom.ReadyFunc {
	var once sync.Once
	return func(_ context.Context, opts machineroom.RuntimeOptions, log *logrus.Entry) {
		once.Do(func() {
			cfg, err := uplink.ReadConfig(filepath.Join(opts.ConfigurationDirectory(), layout.ConfigFile))
			if err != nil {
				log.Warnf("Not counting the uplink's reconnects: %v", err)
				return
			}
			hook := status.NewReconnectHook(cfg[uplink.SourceHostKey])
			log.Logger.AddHook(hook)
			conditions.CountReconnects(hook.Count)
			log.Info("Site is ready")
		})
	}
}
