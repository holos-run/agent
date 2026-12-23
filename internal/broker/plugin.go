// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"

	"github.com/choria-io/go-choria/config"
	"github.com/choria-io/go-choria/inter"
	"github.com/choria-io/go-choria/plugin"
	"github.com/choria-io/go-choria/server"
	"github.com/choria-io/go-choria/submission"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sirupsen/logrus"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/status"
	"github.com/holos-run/agent/internal/submit"
)

// Options are what the broker's plugin needs beyond what Choria gives it.
type Options struct {
	// Conditions is where the loop sets Records, and the Reporter
	// Publishing.
	Conditions Conditions
	// Gate is the outbound allowlist, which every report and answer passes.
	// Nil denies every one.
	Gate *allowlist.Gate
	// Routes returns the handlers of the kinds of record the broker acts
	// on, which report through the Reporter it is given. Nil is none, and
	// every record goes to ReportUnknown.
	Routes func(*Reporter) []Route
	// Start, if not nil, runs beside the loop until the context ends,
	// with the Reporter Routes was given, such as the watch of the roots
	// that reports each placement as its root changes.
	Start func(context.Context, *Reporter)
}

// Plugin returns the broker's loop as a Choria agent provider, for
// Machine Room's Options.Plugins. Choria calls it each time the site's
// server starts, with a context that ends when the server stops. It
// registers no RPC agent: it starts the Loop over the site's copy of the
// bucket, unless the server runs to enroll.
func Plugin(opts Options) plugin.Pluggable { return &provider{opts: opts} }

type provider struct{ opts Options }

func (p *provider) PluginInstance() any          { return p }
func (p *provider) PluginName() string           { return "Holos broker" }
func (p *provider) PluginType() inter.PluginType { return inter.AgentProviderPlugin }
func (p *provider) PluginVersion() string        { return "1" }

// Version names the provider, as choria buildinfo shows it.
func (p *provider) Version() string { return p.PluginName() + " version " + p.PluginVersion() }

// Initialize does nothing: the provider reads its configuration as the
// server starts.
func (p *provider) Initialize(*config.Config, *logrus.Entry) {}

// RegisterAgents starts the Loop beside the site's server. A broker that
// cannot start it says why in its condition Records, and the server runs
// on.
func (p *provider) RegisterAgents(ctx context.Context, mgr server.AgentManager, conn inter.AgentConnector, log *logrus.Entry) error {
	fw := mgr.Choria()
	if fw.ProvisionMode() {
		return nil
	}
	log = log.WithField("component", "holos_broker")
	l, reporter, err := p.loop(fw, conn, log)
	if err != nil {
		log.Errorf("Not reading the bucket: %v", err)
		if p.opts.Conditions != nil {
			p.opts.Conditions.Set(status.Condition{Type: Records, Status: status.False, Reason: BucketUnavailable,
				Message: "the broker does not read its bucket: " + err.Error()})
		}
		return nil
	}
	log.Infof("Reading the bucket %s", ConfigBucket)
	go l.Run(ctx)
	if p.opts.Start != nil {
		go p.opts.Start(ctx, reporter)
	}
	return nil
}

// loop returns the Loop of the site's server, and the Reporter its
// handlers report through.
func (p *provider) loop(fw inter.Framework, conn inter.AgentConnector, log *logrus.Entry) (*Loop, *Reporter, error) {
	nc, ok := conn.(interface{ Nats() *nats.Conn })
	if !ok {
		return nil, nil, fmt.Errorf("the server's connection %T has no NATS connection", conn)
	}
	js, err := jetstream.New(nc.Nats())
	if err != nil {
		return nil, nil, fmt.Errorf("JetStream of the site's broker: %w", err)
	}
	spool, err := submission.NewFromChoria(fw, submission.Directory)
	if err != nil {
		return nil, nil, fmt.Errorf("the submission spool: %w", err)
	}
	reporter := &Reporter{
		Submitter:  &submit.Spool{Spool: spool, TTL: SubmissionTTL, Priority: submissionPriority},
		Snapshots:  &submit.Spool{Spool: spool, TTL: SnapshotTTL, Priority: snapshotPriority},
		Objects:    &submit.Spool{Spool: spool, TTL: ObjectsTTL, Priority: objectsPriority},
		Gate:       p.opts.Gate,
		Conditions: p.opts.Conditions,
	}
	var routes []Route
	if p.opts.Routes != nil {
		routes = p.opts.Routes(reporter)
	}
	return &Loop{
		JetStream:  js,
		Routes:     routes,
		Conditions: p.opts.Conditions,
		Log:        log,
	}, reporter, nil
}
