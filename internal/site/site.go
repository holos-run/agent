// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package site holds what the project agent and the broker share as they
// run a Machine Room site: the clients of the Kubernetes API, the check of
// the configuration directory, the site's identity, the count of the
// uplink's reconnects, the last write of the conditions and the start
// again with a new process.
package site

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"

	machineroom "github.com/choria-io/machine-room"
	"github.com/sirupsen/logrus"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/holos-run/agent/internal/enroll"
	"github.com/holos-run/agent/internal/facts"
	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/siteid"
	"github.com/holos-run/agent/internal/status"
	"github.com/holos-run/agent/internal/uplink"
)

// NoProductKey is the hex encoded ed25519 public key Machine Room checks
// the signature of an autonomous agent against. Machine Room requires one,
// and runs the products of a list it reads from the CONFIG bucket that the
// key signed. This is a key nobody holds the private half of: the SHA-256
// of "holos-agent: no product signing key 4". The digests of the same
// string ending 0 to 3 are not points on the curve; this one is a point,
// encoded canonically, and not of small order, so no signature can be made
// or forged for it, and no product passes. TestNoProductKey checks the
// derivation.
const NoProductKey = "34623e32d7143563a8f943199f433012629f852011f6ab5c21190eab46e0a3db"

// APITimeout bounds each request of the typed client to the Kubernetes
// API.
const APITimeout = 15 * time.Second

// KubeClients returns clients of the Kubernetes API: the one of the pod's
// ServiceAccount, or outside a cluster, of the kubeconfig KUBECONFIG
// names, with the user agent given. The typed client bounds each request
// by APITimeout. The dynamic client has no such bound, since a watch is
// meant to last.
func KubeClients(userAgent string) (kubernetes.Interface, dynamic.Interface, error) {
	cfg, err := kubeConfig(userAgent)
	if err != nil {
		return nil, nil, err
	}
	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("configure the Kubernetes client: %w", err)
	}
	cfg.Timeout = APITimeout
	client, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("configure the Kubernetes client: %w", err)
	}
	return client, dyn, nil
}

// KubeMetadata returns a client of the API that KubeClients reaches which asks for
// the metadata of objects alone.
func KubeMetadata(userAgent string) (metadata.Interface, error) {
	cfg, err := kubeConfig(userAgent)
	if err != nil {
		return nil, err
	}
	client, err := metadata.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("configure the Kubernetes client: %w", err)
	}
	return client, nil
}

func kubeConfig(userAgent string) (*rest.Config, error) {
	cfg, err := rest.InClusterConfig()
	if errors.Is(err, rest.ErrNotInCluster) {
		path := os.Getenv(clientcmd.RecommendedConfigPathEnvVar)
		if path == "" {
			return nil, fmt.Errorf("not in a Kubernetes pod, and %s is not set", clientcmd.RecommendedConfigPathEnvVar)
		}
		cfg, err = clientcmd.BuildConfigFromFlags("", path)
	}
	if err != nil {
		return nil, fmt.Errorf("configure the Kubernetes client: %w", err)
	}
	cfg.UserAgent = userAgent
	return cfg, nil
}

// CheckConfigDir returns an error if Machine Room cannot use dir as its
// configuration directory. env names the variable dir came from, for the
// error. Machine Room refreshes its facts with a command that names the
// configuration file. It expands {{ }} in the command as a template, then
// splits it as a shell would, on white space and with quotes, backslashes
// and # comments.
func CheckConfigDir(env, dir string) error {
	if dir == "" || strings.ContainsFunc(dir, unicode.IsSpace) || strings.ContainsAny(dir, "\"'\\#") || strings.Contains(dir, "{{") {
		return fmt.Errorf("%s is %q: it must not be empty or hold white space, quotes, backslashes, # or {{", env, dir)
	}
	return nil
}

// EnsureIdentity makes the site's Choria identity if it needs one, and
// logs the identity Machine Room runs as: the one the enrolled
// configuration names, or else the one the site keeps, or else Choria's
// host name.
func EnsureIdentity(configDir string, log *logrus.Entry) error {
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

// BrokerTLS are the files of the single use CA, certificate and key of
// the site's own broker, which Machine Room makes at each start.
var BrokerTLS = []string{layout.CAFile, layout.CertFile, layout.KeyFile}

// RemoveBrokerTLS removes the broker's CA, certificate and key that an
// earlier start of Machine Room left in configDir. Machine Room writes the
// key with mode 0400 and writes it again at each start, so a second start
// on the same volume fails with permission denied unless they are gone.
// The files are made again at once, so nothing is lost.
func RemoveBrokerTLS(configDir string) error {
	for _, name := range BrokerTLS {
		if err := os.Remove(filepath.Join(configDir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("could not remove the broker's %s an earlier start left: %w", name, err)
		}
	}
	return nil
}

// flushTimeout bounds the last write of the conditions as a site stops.
const flushTimeout = 5 * time.Second

// FlushStatus writes the conditions once more, if they changed since the
// last write, with a short context of its own, since the site's may have
// ended.
func FlushStatus(conditions *status.Writer) {
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	_ = conditions.Flush(ctx)
}

// Restart replaces the process with a new one of the same binary, as
// Machine Room does once it enrolled, so the new process starts from what
// is in the configuration directory and the Secret. It returns only if it
// fails.
func Restart() error {
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("start again: %w", err)
	}
	if err := syscall.Exec(exe, os.Args, os.Environ()); err != nil {
		return fmt.Errorf("start again: %w", err)
	}
	return nil
}

// Ready returns the function Machine Room calls once the site runs
// enrolled. It counts the reconnects of Machine Room's connections to the
// uplink, from the logger Machine Room hands it, which its
// stream-replicator logs to, into the conditions' UplinkReconnects.
func Ready(conditions *status.Writer) machineroom.ReadyFunc {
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

// AdditionalFacts returns the site's facts from the file the program wrote
// in the configuration directory when it started, with the organization
// and project from the enrolled configuration file where the environment
// set none, the agent's id and the site's Choria identity, when that
// identity expires, and the count
// of the uplink's reconnects from the status last written there, if it
// counts them. It is Machine Room's AdditionalFacts of both programs.
func AdditionalFacts(_ context.Context, opts machineroom.RuntimeOptions, _ *logrus.Entry) (map[string]any, error) {
	dir := opts.ConfigurationDirectory()
	s, err := facts.Read(dir)
	if err != nil {
		return nil, err
	}
	// Before enrollment the file is missing or names none of them, and the
	// facts stay as the environment set them.
	var agentID, identity string
	if cfg, err := uplink.ReadConfig(filepath.Join(dir, layout.ConfigFile)); err == nil {
		s = s.Enrolled(cfg.Organization(), cfg.Project())
		agentID, identity = cfg.AgentID(), cfg.Identity()
	}
	// The enrolled configuration names the identity the site runs with;
	// before enrollment, it is the one the program keeps.
	if identity == "" {
		identity, _ = siteid.Read(dir)
	}
	m := s.Map()
	if agentID != "" {
		m[facts.AgentIDKey] = agentID
	}
	if identity != "" {
		m[facts.SiteIdentityKey] = identity
	}
	if exp, err := enroll.IdentityExpiry(dir); err == nil && !exp.IsZero() {
		m[facts.IdentityExpireTimeKey] = exp.UTC().Format(time.RFC3339)
	}
	if st, err := status.ReadFile(filepath.Join(dir, layout.StatusFile)); err == nil && st.UplinkReconnects != nil {
		m[facts.UplinkReconnectsKey] = *st.UplinkReconnects
	}
	return m, nil
}

// StopGrace is how long Run waits for Machine Room to stop before it
// starts again anyway.
const StopGrace = 15 * time.Second

// Run runs the site once the program made its Enroller and Machine Room's
// app. It waits for the Enroller's Prepare, which waits without limit for
// the provisioning Secret while the site has no identity, makes the site's
// Choria identity, then runs Machine Room with run, and beside it the
// Enroller's Supervise. When Supervise says the site must start again, it
// stops Machine Room with stop, which ends ctx, writes the conditions once
// more, and replaces the process with a new one. It returns nil if ctx
// ends before the site enrolled.
func Run(ctx context.Context, stop context.CancelFunc, e *enroll.Enroller, run func(context.Context) error, conditions *status.Writer, log *logrus.Entry) error {
	if err := e.Prepare(ctx); err != nil {
		if errors.Is(err, context.Canceled) {
			log.Info("Stopped before enrolling")
			return nil
		}
		return err
	}
	// Prepare may have reset the site, its identity with it, so the
	// identity is made after it.
	if err := EnsureIdentity(e.ConfigDir, log); err != nil {
		return err
	}
	if err := RemoveBrokerTLS(e.ConfigDir); err != nil {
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
	go func() { ran <- run(ctx) }()

	select {
	case err := <-ran:
		return err
	case err := <-supervised:
		stop()
		select {
		case <-ran:
		case <-time.After(StopGrace):
			log.Warnf("Machine Room did not stop within %s", StopGrace)
		}
		if !errors.Is(err, enroll.ErrRestart) {
			return err
		}
		log.Info("Starting again")
		// The new process replaces this one, and runs no deferred call.
		FlushStatus(conditions)
		return Restart()
	}
}
