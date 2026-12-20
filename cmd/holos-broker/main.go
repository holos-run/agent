// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Command holos-broker is the Holos broker: the platform team's Machine
// Room site on a cluster, which acts on the projects the console's people
// claim there.
//
// With no arguments it runs the site. It reads the UID of the cluster's
// kube-system namespace, which it reports so the console can tell one
// cluster from another, waiting until it can. It enrolls the site from the
// Secret holos-broker-provisioning unless Machine Room's configuration
// directory holds an identity to keep, waiting for the Secret without
// limit, then runs Machine Room's run command, and beside it finishes the
// enrollment and probes the uplink, as the project agent does. Once the
// site runs enrolled, it reads every record of its bucket, at its start
// and at each change: see package broker. From its start it writes its
// conditions to the ConfigMap holos-broker-status of its namespace. The
// directory is HOLOS_BROKER_CONFIG_DIR, /var/lib/holos-broker by default.
//
// The broker takes no product over the air: Machine Room's reader of the
// product list checks each product against a key nobody holds, as the
// project agent's does, so none runs.
//
// With arguments it hands them to Machine Room's command line unchanged.
// Machine Room refreshes its facts that way, by running
// "holos-broker facts --config <file>".
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/choria-io/go-choria/plugin"
	machineroom "github.com/choria-io/machine-room"
	"github.com/sirupsen/logrus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/holos-run/agent/internal/broker"
	"github.com/holos-run/agent/internal/enroll"
	"github.com/holos-run/agent/internal/facts"
	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/site"
	"github.com/holos-run/agent/internal/siteid"
	"github.com/holos-run/agent/internal/status"
)

// version is set at build time with -ldflags "-X main.version=<tag>".
var version = "dev"

const (
	// configDirEnv names Machine Room's configuration directory, which is on
	// the broker's volume.
	configDirEnv     = "HOLOS_BROKER_CONFIG_DIR"
	defaultConfigDir = "/var/lib/holos-broker"

	// namespaceEnv is the broker's namespace, from the downward API, which
	// holds its Secret and its status ConfigMap.
	namespaceEnv = "HOLOS_BROKER_NAMESPACE"

	// pollIntervalEnv sets how often the broker reads its provisioning
	// Secret and the kube-system namespace, for the tests. It is not
	// documented.
	pollIntervalEnv = "HOLOS_BROKER_TEST_POLL_INTERVAL"

	// kubeSystem is the namespace whose UID names the cluster.
	kubeSystem = "kube-system"
)

// env is where the broker's facts come from: its namespace alone. The
// organization and cluster come from enrollment, and a broker has no
// project or delivery mode.
var env = facts.Env{Namespace: namespaceEnv}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "holos-broker: %v\n", err)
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

	sf, err := facts.FromEnv(env, os.Getenv, version)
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
	var poll time.Duration
	if v := os.Getenv(pollIntervalEnv); v != "" {
		if poll, err = time.ParseDuration(v); err != nil {
			return fmt.Errorf("%s: %w", pollIntervalEnv, err)
		}
	}
	log.Infof("Starting holos-broker %s in namespace %s with configuration directory %s", version, sf.Namespace, configDir)

	client, _, err := site.KubeClients("holos-broker/" + version)
	if err != nil {
		return err
	}
	// The conditions are written from the start, so a broker that cannot
	// enroll says why in the ConfigMap as well as in the log.
	conditions := status.NewWriterWith(client, sf.Namespace, log, broker.InitialConditions())
	conditions.ConfigMap = broker.StatusConfigMap
	conditions.FieldManager = broker.Name
	conditions.Remedies = broker.Remedies
	conditions.File = filepath.Join(configDir, layout.StatusFile)
	go conditions.Run(ctx)
	// The last conditions are written as the broker stops, with a context
	// of their own, since ctx may have ended.
	defer site.FlushStatus(conditions)

	// The console enrolls a broker only if it reports its cluster's
	// kube-system UID, so the facts carry it before Machine Room starts.
	sf.KubeSystemUID, err = clusterUID(ctx, client, conditions, poll)
	if err != nil {
		log.Info("Stopped before reading the cluster's identity")
		return nil
	}
	if err := facts.Write(configDir, sf); err != nil {
		return err
	}
	log.Infof("Cluster identity, the UID of the namespace %s, is %s", kubeSystem, sf.KubeSystemUID)

	opts.Args = []string{"run", "--config", filepath.Join(configDir, layout.ConfigFile)}
	opts.ReadyFunc = site.Ready(conditions)
	// The loop over the bucket runs beside the enrolled site's server.
	// This release registers no handler: every record goes to
	// broker.ReportUnknown.
	opts.Plugins["holos_broker"] = broker.Plugin(broker.Options{Conditions: conditions})
	app, err := machineroom.New(opts)
	if err != nil {
		return err
	}

	e := &enroll.Enroller{
		ConfigDir:    configDir,
		DataDir:      layout.DataDir,
		Namespace:    sf.Namespace,
		SecretName:   broker.SecretName,
		Client:       client,
		Log:          log,
		Status:       conditions,
		PollInterval: poll,
	}
	return site.Run(ctx, stop, e, app.Run, conditions, log)
}

// clusterUID returns the UID of the kube-system namespace. It tries again
// without limit while it cannot read it, and says why in Enrolled, until
// ctx ends.
func clusterUID(ctx context.Context, client kubernetes.Interface, conditions *status.Writer, poll time.Duration) (string, error) {
	if poll <= 0 {
		poll = enroll.DefaultPollInterval
	}
	for {
		ns, err := client.CoreV1().Namespaces().Get(ctx, kubeSystem, metav1.GetOptions{})
		if err == nil && ns.UID != "" {
			return string(ns.UID), nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		msg := fmt.Sprintf("could not read the UID of the namespace %s, which the broker reports to enroll: %v", kubeSystem, err)
		if err == nil {
			msg = fmt.Sprintf("the namespace %s has no UID, which the broker reports to enroll", kubeSystem)
		} else if apierrors.IsForbidden(err) {
			msg = fmt.Sprintf("the broker may not get the namespace %s, whose UID it reports to enroll: %v", kubeSystem, err)
		}
		conditions.Set(status.Condition{Type: status.Enrolled, Status: status.Unknown, Reason: broker.ClusterIdentityUnknown, Message: msg})
		t := time.NewTimer(poll)
		select {
		case <-ctx.Done():
			t.Stop()
			return "", ctx.Err()
		case <-t.C:
		}
	}
}

// options returns the Machine Room options of the broker.
func options() machineroom.Options {
	return machineroom.Options{
		Name:    "holos-broker",
		Help:    "The Holos broker, the platform team's Machine Room site on a cluster",
		Contact: "https://github.com/holos-run/agent",
		Version: version,
		// The broker takes no product over the air. Machine Room runs the
		// products of a list in its bucket that this key signed, and
		// nobody holds it, so none runs.
		MachineSigningKey: site.NoProductKey,

		// The site is a cluster's broker, not a host, so it reports none
		// of the host's facts. Machine Room does not act on
		// NoStandardFacts yet, so each kind of fact is turned off too.
		NoStandardFacts: true,
		NoHostFacts:     true,
		NoNetworkFacts:  true,
		NoCPUFacts:      true,
		NoMemoryFacts:   true,
		NoSwapFacts:     true,
		NoDiskFacts:     true,
		AdditionalFacts: site.AdditionalFacts,

		// The provisioning target resolver names the site by its own
		// identity. run adds the loop over the bucket and sets
		// ReadyFunc.
		Plugins: map[string]plugin.Pluggable{
			"holos_site_identity": siteid.Plugin(),
		},
	}
}
