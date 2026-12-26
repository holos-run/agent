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
// The one thing it takes outside GitOps is an emergency update of its own
// image, signed by the offline Holos release key: see broker.Updater.
//
// The broker takes no product over the air: Machine Room's reader of the
// product list checks each product against a key nobody holds, as the
// project agent's does, so none runs.
//
// Beside that it reports what the cluster offers its projects, the
// Capability objects of the Holos API: see broker.Catalog. And it reports the
// projects the platform team claimed in git, see broker.GitProjects, and what
// each project made with the capabilities, see broker.Objects.
//
// What the broker's own code sends to the console passes the outbound
// allowlist first: the rules of package broker, and the platform's own
// publishRule, from HOLOS_BROKER_PUBLISH_RULE.
//
// "holos-broker check-rule <expression>" tries a publishRule on a sample of
// each message, and connects to nothing. With other arguments it hands them
// to Machine Room's command line unchanged.
// Machine Room refreshes its facts that way, by running
// "holos-broker facts --config <file>".
package main

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/choria-io/go-choria/plugin"
	machineroom "github.com/choria-io/machine-room"
	"github.com/sirupsen/logrus"
	"go.holos.run/authenticator/delegated"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/holos-run/api/brokerupdate"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/broker"
	"github.com/holos-run/agent/internal/enroll"
	"github.com/holos-run/agent/internal/facts"
	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/renew"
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

	// The cluster's values of the broker's handlers, which the distro's
	// package sets: the cluster's identifier the console issued, the
	// console's issuer URL, the base URLs of the authenticator's two
	// Backends of delegated writes, and whether the cluster's API server
	// has constrained impersonation, true unless it says false.
	clusterEnv                  = "HOLOS_BROKER_CLUSTER"
	issuerEnv                   = "HOLOS_BROKER_CONSOLE_ISSUER"
	writesBackendEnv            = "HOLOS_BROKER_WRITES_BACKEND"
	firstWriteBackendEnv        = "HOLOS_BROKER_FIRST_WRITE_BACKEND"
	constrainedImpersonationEnv = "HOLOS_BROKER_CONSTRAINED_IMPERSONATION"

	// The base URLs of the authenticator's Backend for the forms of the
	// console, and of the Holos API, which shares a static site for a form.
	// The broker takes the changes of forms where both are set.
	formsBackendEnv = "HOLOS_BROKER_FORMS_BACKEND"
	holosAPIURLEnv  = "HOLOS_BROKER_HOLOS_API_URL"

	// releaseKeyEnv is the release public key the broker trusts to sign its
	// emergency update, in place of broker.ReleaseKey, for a test key.
	releaseKeyEnv = "HOLOS_BROKER_RELEASE_KEY"

	// publishRuleEnv is the platform's own rule of what the broker sends to
	// the console, a CEL expression that narrows the broker's rules.
	publishRuleEnv = "HOLOS_BROKER_PUBLISH_RULE"

	// connectorEnv is the address of the cluster's own connector, the Holos
	// API's MCP endpoint, and connectorReachableEnv whether Claude's cloud
	// can reach it, true or false. The broker reports both to the console
	// with the cluster's capabilities, which it reads from the namespace
	// holosAPINamespaceEnv.
	connectorEnv          = "HOLOS_BROKER_CONNECTOR_URL"
	connectorReachableEnv = "HOLOS_BROKER_CONNECTOR_CLOUD_REACHABLE"
	holosAPINamespaceEnv  = "HOLOS_BROKER_HOLOS_API_NAMESPACE"

	// gitProjectsEnv is the file of the projects claimed in git, which the
	// distro's package mounts. It is empty where the package gives none.
	gitProjectsEnv = "HOLOS_BROKER_GIT_PROJECTS_FILE"

	// hostListsEnv is the file of the hosts outside the cluster that no owner
	// of a project can approve, which the distro's package mounts. It is empty
	// where the package gives none, and the broker then takes no approval.
	hostListsEnv = "HOLOS_BROKER_HOST_LISTS_FILE"

	// limitsEnv is the file of the limits of a project and the maximums that an
	// owner may raise them to, which the distro's package mounts. It is empty
	// where the package gives none, and the broker then takes no raise and
	// reports no limit.
	limitsEnv = "HOLOS_BROKER_LIMITS_FILE"

	// modelBudgetsEnv is the file of what each project may spend on models in a
	// day, which the distro's package mounts. It is empty where the package gives
	// none, and the broker then reports no budget.
	modelBudgetsEnv = "HOLOS_BROKER_MODEL_BUDGETS_FILE"

	// stopKindsEnv are the kinds whose controllers on the cluster obey a stop,
	// joined with commas, and stopsEnv is the file of the stops in Git, which the
	// distro's package mounts. The broker takes no stop where the first is empty,
	// and writes no stop of Git to its log where the second is.
	stopKindsEnv = "HOLOS_BROKER_STOP_KINDS"
	stopsEnv     = "HOLOS_BROKER_STOPS_FILE"

	// shareKindsEnv are the kinds of app and agent whose names the cluster's model
	// gateway knows, joined with commas. The broker takes no share of a project's
	// model budget where it is empty.
	shareKindsEnv = "HOLOS_BROKER_MODEL_SHARE_KINDS"

	// pathListsEnv is the file of the paths of apps that no owner of a project can open
	// to programs, which the distro's package mounts. It is empty where the package
	// gives none, and the broker then takes no approval of a path.
	pathListsEnv = "HOLOS_BROKER_PATH_LISTS_FILE"

	// accessApprovalsEnv is "true" where a controller of the cluster turns the callers
	// that a project's owners let in into policies of the mesh. The broker takes no such
	// approval elsewhere.
	accessApprovalsEnv = "HOLOS_BROKER_ACCESS_APPROVALS"

	// deletesEnv is the file of the kinds whose objects the broker deletes for a
	// person, which the distro's package mounts. It is empty where the package
	// gives none, and the broker then deletes none.
	deletesEnv = "HOLOS_BROKER_DELETES_FILE"

	// argoCDNamespaceEnv is the namespace of Argo CD's own Applications.
	argoCDNamespaceEnv = "HOLOS_BROKER_ARGOCD_NAMESPACE"

	// sitesNamespaceEnv is the ingress gateway's namespace, where the broker
	// deletes the Secret of the certificate of a deleted project's static
	// sites. It is empty where the cluster has no static sites.
	sitesNamespaceEnv = "HOLOS_BROKER_SITES_NAMESPACE"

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
	if len(os.Args) > 1 && os.Args[1] == checkRuleCommand {
		os.Exit(checkRule(os.Args[2:], os.Stdout, os.Stderr))
	}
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

	client, dyn, err := site.KubeClients("holos-broker/" + version)
	if err != nil {
		return err
	}
	meta, err := site.KubeMetadata("holos-broker/" + version)
	if err != nil {
		return err
	}
	releaseKey, err := brokerReleaseKey(os.Getenv)
	if err != nil {
		return err
	}
	// A publishRule that is not valid denies every message. The broker
	// enrolls and acts on its records all the same, and says so in its
	// condition Publishing.
	gate, err := allowlist.New(broker.Publisher(), os.Getenv(publishRuleEnv), log.WithField("component", "holos_broker"))
	if err != nil {
		return err
	}
	if err := gate.Invalid(); err != nil {
		log.Warnf("%s: %v", publishRuleEnv, err)
	}
	// The conditions are written from the start, so a broker that cannot
	// enroll says why in the ConfigMap as well as in the log.
	conditions := status.NewWriterWith(client, sf.Namespace, log, broker.InitialConditions())
	conditions.ConfigMap = broker.StatusConfigMap
	conditions.FieldManager = broker.Name
	conditions.Remedies = broker.Remedies
	conditions.File = filepath.Join(configDir, layout.StatusFile)
	conditions.Set(broker.PublishingCondition(gate))
	conditions.CountDenied(gate.Denied)
	go conditions.Run(ctx)
	// The last conditions are written as the broker stops, with a context
	// of their own, since ctx may have ended.
	defer site.FlushStatus(conditions)

	// The broker compares its image with git's pin from the start, enrolled
	// or not, so an emergency image that cannot reach the console still
	// gives way to git's next pin.
	updater := &broker.Updater{
		Client:     client,
		Namespace:  sf.Namespace,
		Version:    version,
		Key:        releaseKey,
		File:       filepath.Join(configDir, layout.UpdateFile),
		Conditions: conditions,
		Log:        log.WithField("component", "emergency_update"),
	}
	go updater.Run(ctx)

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
	// The loop over the bucket runs beside the enrolled site's server,
	// with the handlers of claims and owner changes where the cluster's
	// values are set, and those of the emergency update and of the renewal
	// of the broker's identity always. Any other
	// record goes to broker.ReportUnknown.
	// The broker's loop reads the bucket already, so it hands the renewal of
	// the broker's identity to a Taker.
	taker := &renew.Taker{ConfigDir: configDir, Log: log.WithField("component", "holos_renewal")}
	own := []broker.Route{updater.Route(), {Prefix: broker.RenewalKey, Handler: broker.HandlerFunc(func(_ context.Context, r broker.Record) error {
		return taker.Take(r.Value)
	})}}
	bopts := broker.Options{
		Conditions: conditions,
		Gate:       gate,
		Routes:     func(*broker.Reporter) []broker.Route { return own },
	}
	h, err := handlers(os.Getenv, client, dyn, sf.Namespace, log)
	if err != nil {
		return err
	}
	// What the cluster offers is reported with or without the values of the
	// handlers.
	catalog, err := newCatalog(os.Getenv, client, dyn, log)
	if err != nil {
		return err
	}
	catalog.File = filepath.Join(configDir, layout.CatalogFile)
	catalog.Conditions = conditions
	catalog.GitProjects = broker.GitProjectsFile(os.Getenv(gitProjectsEnv))
	catalog.UplinkDown = func() bool { return conditions.Get(status.UplinkConnected).Status == status.False }
	report := func(ctx context.Context, r *broker.Reporter) {
		go (&broker.GitProjects{
			Source:     os.Getenv(gitProjectsEnv),
			File:       filepath.Join(configDir, layout.GitProjectsFile),
			Conditions: conditions,
			Reporter:   r,
			UplinkDown: catalog.UplinkDown,
			Log:        log.WithField("component", "holos_git_projects"),
		}).Run(ctx)
		objects := &broker.Objects{
			Dynamic:         catalog.Dynamic,
			Discovery:       catalog.Discovery,
			Store:           catalog.Store,
			GitProjects:     catalog.GitProjects,
			ArgoCDNamespace: os.Getenv(argoCDNamespaceEnv),
			Limits:          broker.LimitsFile(os.Getenv(limitsEnv)),
			ModelBudgets:    broker.ModelBudgetsFile(os.Getenv(modelBudgetsEnv)),
			File:            filepath.Join(configDir, layout.ProjectObjectsFile),
			Conditions:      conditions,
			Reporter:        r,
			UplinkDown:      catalog.UplinkDown,
			Log:             log.WithField("component", "holos_project_objects"),
		}
		go objects.Run(ctx)
		go (&broker.GitStops{Source: os.Getenv(stopsEnv), Log: log.WithField("component", "holos_git_stops")}).Run(ctx)
		usage := &broker.Usage{
			Metadata:    meta,
			Discovery:   catalog.Discovery,
			Store:       catalog.Store,
			GitProjects: catalog.GitProjects,
			File:        filepath.Join(configDir, layout.UsageFile),
			Conditions:  conditions,
			Reporter:    r,
			UplinkDown:  catalog.UplinkDown,
			Log:         log.WithField("component", "holos_usage"),
		}
		go usage.Run(ctx)
		c := *catalog
		c.Reporter, c.OnRead, c.OnKinds = r, objects.Offer, usage.Offer
		c.Run(ctx)
	}
	bopts.Start = report
	if h == nil {
		log.Warnf("Acting on no claim: set %s, %s, %s and %s to act on claims and owner changes", clusterEnv, issuerEnv, writesBackendEnv, firstWriteBackendEnv)
	} else {
		bopts.Routes = func(r *broker.Reporter) []broker.Route {
			h.Reporter = r
			return append(h.Routes(), own...)
		}
		catalog.Store = h.Store
		if h.Forms, err = forms(os.Getenv, client, catalog); err != nil {
			return err
		}
		h.FormLog.File = filepath.Join(configDir, layout.FormChangesFile)
		bopts.Start = func(ctx context.Context, r *broker.Reporter) {
			go report(ctx, r)
			h.Run(ctx)
		}
	}
	opts.Plugins["holos_broker"] = broker.Plugin(bopts)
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

// handlers returns the broker's handlers of claims and owner changes, or
// nil when the cluster's values of them are not set, as in a manifest of
// an earlier release.
func handlers(getenv func(string) string, client kubernetes.Interface, dyn dynamic.Interface, namespace string, log *logrus.Entry) (*broker.Handlers, error) {
	audience, issuer := getenv(clusterEnv), getenv(issuerEnv)
	writes, firstWrite := getenv(writesBackendEnv), getenv(firstWriteBackendEnv)
	if audience == "" || issuer == "" || writes == "" || firstWrite == "" {
		return nil, nil
	}
	constrained := true
	if v := getenv(constrainedImpersonationEnv); v != "" {
		var err error
		if constrained, err = strconv.ParseBool(v); err != nil {
			return nil, fmt.Errorf("%s: %w", constrainedImpersonationEnv, err)
		}
	}
	// The default transport trusts the roots of SSL_CERT_DIR, where the
	// pod mounts the cluster's private root, which signs the Backends'
	// certificates.
	hc := &http.Client{Timeout: 30 * time.Second}
	keys := delegated.NewKeys(issuer, hc)
	roots := dyn.Resource(broker.RootResourceVersion)
	backend, err := delegated.New(delegated.Config{
		Issuer:   issuer,
		Audience: audience,
		Keys:     keys,
		Backends: delegated.Backends{Writes: writes, FirstWrite: firstWrite},
		Kinds: []delegated.Kind{{
			Group: broker.RootGroup, Version: broker.RootVersion, Kind: broker.RootKind, Resource: broker.RootResource,
		}},
		HTTP: hc,
		// The broker reads a root with its own account, so a first write
		// that meets a root of its name counts as done only for the same
		// first owner.
		RootOwners: func(ctx context.Context, name string) ([]string, error) {
			u, err := roots.Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return nil, err
			}
			owners, _, err := unstructured.NestedStringSlice(u.Object, "spec", "owners")
			return owners, err
		},
	})
	if err != nil {
		return nil, err
	}
	stopKinds, err := broker.AppKinds(getenv(stopKindsEnv))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", stopKindsEnv, err)
	}
	shareKinds, err := broker.AppKinds(getenv(shareKindsEnv))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", shareKindsEnv, err)
	}
	return &broker.Handlers{
		Issuer:                   issuer,
		Audience:                 audience,
		Keys:                     keys,
		Backend:                  backend,
		ConstrainedImpersonation: constrained,
		Dynamic:                  dyn,
		Namespace:                namespace,
		SitesNamespace:           getenv(sitesNamespaceEnv),
		GitProjects:              broker.GitProjectsFile(getenv(gitProjectsEnv)),
		HostLists:                broker.HostListsFile(getenv(hostListsEnv)),
		Limits:                   broker.LimitsFile(getenv(limitsEnv)),
		StopKinds:                stopKinds,
		ShareKinds:               shareKinds,
		PathLists:                broker.PathListsFile(getenv(pathListsEnv)),
		AccessApprovals:          getenv(accessApprovalsEnv) == "true",
		Store:                    &broker.PlacementStore{Client: client, Namespace: namespace, Changed: make(chan struct{}, 1)},
		Log:                      log.WithField("component", "holos_broker"),
	}, nil
}

// forms returns what makes the changes of the console's forms, or nil when the
// cluster's values of it are not set.
func forms(getenv func(string) string, client kubernetes.Interface, c *broker.Catalog) (*broker.Forms, error) {
	backend, holosAPI := getenv(formsBackendEnv), getenv(holosAPIURLEnv)
	if backend == "" && holosAPI == "" {
		return nil, nil
	}
	for name, v := range map[string]string{formsBackendEnv: backend, holosAPIURLEnv: holosAPI} {
		// The person's record is a bearer token at both.
		if u, err := url.Parse(v); err != nil || u.Scheme != "https" || u.Host == "" {
			return nil, fmt.Errorf("%s: %q is not an https URL; %s and %s go together", name, v, formsBackendEnv, holosAPIURLEnv)
		}
	}
	f := broker.NewForms(backend, holosAPI, &http.Client{Timeout: 10 * time.Second}, client.Discovery(), c)
	f.Deletable, f.ArgoCDNamespace = broker.DeletableKindsFile(getenv(deletesEnv)), getenv(argoCDNamespaceEnv)
	return f, nil
}

// newCatalog returns the report of what the cluster offers its projects, with
// the cluster's values of it.
func newCatalog(getenv func(string) string, client kubernetes.Interface, dyn dynamic.Interface, log *logrus.Entry) (*broker.Catalog, error) {
	reachable := false
	if v := getenv(connectorReachableEnv); v != "" {
		var err error
		if reachable, err = strconv.ParseBool(v); err != nil {
			return nil, fmt.Errorf("%s: %w", connectorReachableEnv, err)
		}
	}
	connector, err := broker.NewConnector(getenv(connectorEnv), reachable)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", connectorEnv, err)
	}
	return &broker.Catalog{
		Dynamic:   dyn,
		Discovery: client.Discovery(),
		Namespace: cmp.Or(getenv(holosAPINamespaceEnv), broker.DefaultHolosAPINamespace),
		Connector: connector,
		Log:       log.WithField("component", "holos_capabilities"),
	}, nil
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

// brokerReleaseKey returns the release public key the broker trusts: the
// site's, where it sets one, else the one compiled in.
func brokerReleaseKey(getenv func(string) string) (ed25519.PublicKey, error) {
	if v := getenv(releaseKeyEnv); v != "" {
		k, err := brokerupdate.ParsePublicKey(v)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", releaseKeyEnv, err)
		}
		return k, nil
	}
	return brokerupdate.ParsePublicKey(broker.ReleaseKey)
}

// additionalFacts are the site's facts, with those of the emergency update.
func additionalFacts(ctx context.Context, opts machineroom.RuntimeOptions, log *logrus.Entry) (map[string]any, error) {
	m, err := site.AdditionalFacts(ctx, opts, log)
	if err != nil {
		return nil, err
	}
	maps.Copy(m, broker.UpdateFacts(opts.ConfigurationDirectory()))
	return m, nil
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
		AdditionalFacts: additionalFacts,

		// The provisioning target resolver names the site by its own
		// identity. run adds the loop over the bucket and sets
		// ReadyFunc.
		Plugins: map[string]plugin.Pluggable{
			"holos_site_identity": siteid.Plugin(),
		},
	}
}
