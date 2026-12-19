// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package usage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/choria-io/go-choria/config"
	"github.com/choria-io/go-choria/inter"
	"github.com/choria-io/go-choria/plugin"
	"github.com/choria-io/go-choria/server"
	"github.com/choria-io/go-choria/submission"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sirupsen/logrus"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"

	"github.com/holos-run/agent/internal/status"
)

// Options are what the usage plugin needs beyond what Choria gives it.
type Options struct {
	// Version is the agent's version, the agent_version of each report.
	Version string
	// Namespace is the site's namespace, whose Stacks the agent counts.
	Namespace  string
	Dynamic    dynamic.Interface
	Discovery  discovery.DiscoveryInterface
	Conditions Conditions
	// Publish decides whether a report is submitted. Nil is AllowAll.
	Publish PublishFunc
}

// Plugin returns the usage reporter as a Choria agent provider, for
// Machine Room's Options.Plugins. Choria calls it each time the site's
// server starts, with a context that ends when the server stops. It
// registers no RPC agent: it starts the Reporter, unless the server runs
// to enroll.
func Plugin(opts Options) plugin.Pluggable { return &provider{opts: opts} }

type provider struct{ opts Options }

func (p *provider) PluginInstance() any          { return p }
func (p *provider) PluginName() string           { return "Holos usage reporter" }
func (p *provider) PluginType() inter.PluginType { return inter.AgentProviderPlugin }
func (p *provider) PluginVersion() string        { return "1" }

// Version names the provider, as choria buildinfo shows it.
func (p *provider) Version() string { return p.PluginName() + " version " + p.PluginVersion() }

// Initialize does nothing: the provider reads its configuration as the
// server starts.
func (p *provider) Initialize(*config.Config, *logrus.Entry) {}

// RegisterAgents starts the Reporter beside the site's server. A site
// that cannot report says why in its condition Reporting, and the server
// runs on.
func (p *provider) RegisterAgents(ctx context.Context, mgr server.AgentManager, conn inter.AgentConnector, log *logrus.Entry) error {
	fw := mgr.Choria()
	if fw.ProvisionMode() {
		return nil
	}
	log = log.WithField("component", "holos_usage")
	r, err := p.reporter(fw, conn, log)
	if err != nil {
		log.Errorf("Not reporting usage: %v", err)
		reason := status.SubmitFailed
		if errors.Is(err, ErrNotPlaced) {
			reason = status.NotPlaced
		}
		if p.opts.Conditions != nil {
			p.opts.Conditions.Set(status.Condition{Type: status.Reporting, Status: status.False, Reason: reason,
				Message: "the agent does not report usage: " + err.Error()})
		}
		return nil
	}
	log.Infof("Reporting usage as %s", r.Identity.Name)
	go r.Run(ctx)
	return nil
}

// reporter returns the Reporter of the site's server.
func (p *provider) reporter(fw inter.Framework, conn inter.AgentConnector, log *logrus.Entry) (*Reporter, error) {
	cfg := fw.Configuration()
	id, err := IdentityFromConfig(func(k string) string { return cfg.Option(k, "") })
	if err != nil {
		return nil, err
	}
	spool, err := submission.NewFromChoria(fw, submission.Directory)
	if err != nil {
		return nil, fmt.Errorf("the submission spool: %w", err)
	}
	nc, ok := conn.(interface{ Nats() *nats.Conn })
	if !ok {
		return nil, fmt.Errorf("the server's connection %T has no NATS connection", conn)
	}
	js, err := jetstream.New(nc.Nats())
	if err != nil {
		return nil, fmt.Errorf("JetStream of the site's broker: %w", err)
	}
	return &Reporter{
		Identity:   id,
		Version:    p.opts.Version,
		Stacks:     &Stacks{Dynamic: p.opts.Dynamic, Discovery: p.opts.Discovery, Namespace: p.opts.Namespace},
		Directives: &KVDirective{JetStream: js, Key: DirectiveKey(id.AgentID)},
		Submitter:  &Spool{Spool: spool},
		Publish:    p.opts.Publish,
		Conditions: p.opts.Conditions,
		Log:        log,
	}, nil
}

// SubmissionTTL is how long a report may wait in the spool before Choria
// discards it. A report that late tells the console little: the console
// counts preview-hours by when it receives each report, so an old count
// would land as if it were current. The site's SUBMIT stream keeps a
// report 24 hours too (its MaxAge), so a report goes no later either way.
const SubmissionTTL = 24 * time.Hour

// submissionPriority is the Choria priority of a report, as the console's
// stand-in for the agent sets it.
const submissionPriority = 4

// Spool submits reports to Machine Room's submission spool, from which
// the site's server publishes them to its SUBMIT stream, which Machine
// Room replicates to the hub.
type Spool struct {
	Spool interface {
		NewMessage() *submission.Message
		Submit(*submission.Message) error
	}
}

// Submit spools payload with the subject, as a reliable message whose ID,
// the Nats-Msg-Id the streams remove duplicates by, is id.
func (s *Spool) Submit(subject, id string, payload []byte) error {
	m := s.Spool.NewMessage()
	m.ID = id
	m.Subject = subject
	m.Payload = payload
	m.Reliable = true
	m.Priority = submissionPriority
	m.TTL = SubmissionTTL.Seconds()
	return s.Spool.Submit(m)
}
