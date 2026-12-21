// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package renew takes the renewal token the console writes to the site's
// CONFIG bucket before the site's identity expires, and keeps it for package
// enroll, whose Supervise then starts the site again to enroll with it.
//
// The project agent reads its key through a Choria agent provider, Plugin.
// The broker's loop hands its key to a Taker.
package renew

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/choria-io/go-choria/config"
	"github.com/choria-io/go-choria/inter"
	"github.com/choria-io/go-choria/plugin"
	"github.com/choria-io/go-choria/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/enroll"
	"github.com/holos-run/agent/internal/layout"
	"github.com/holos-run/agent/internal/uplink"
)

// Interval is how often the agent reads its renewal key.
const Interval = time.Minute

// configBucket is the key-value bucket Machine Room copies down to the site.
const configBucket = "CONFIG"

// Taker takes renewal directives for the site in ConfigDir.
type Taker struct {
	ConfigDir string
	Log       *logrus.Entry
	// Now returns the time. time.Now if nil.
	Now func() time.Time

	// noted is the last directive refused, so its reason is logged once.
	noted string
}

// Take keeps the token of the directive in value, in protobuf JSON, if the
// site needs it. It returns an error only for a failure that may pass, such
// as a volume that cannot be written; a directive the site cannot use is
// logged once and left.
func (t *Taker) Take(value []byte) error {
	d := &consolev1.IdentityRenewalDirective{}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(value, d); err != nil {
		t.note(value, fmt.Sprintf("it is not an IdentityRenewalDirective in protobuf JSON: %v", err))
		return nil
	}
	now := time.Now
	if t.Now != nil {
		now = t.Now
	}
	id, err := enroll.Offer(t.ConfigDir, d, now())
	var pathErr interface{ Timeout() bool }
	switch {
	case err == nil:
		if string(value) != t.noted {
			t.noted = string(value)
			t.Log.Infof("The console renews the site's identity, which expires at %s, with token %s", d.GetIdentityExpireTime().AsTime().UTC().Format(time.RFC3339), id)
		}
		return nil
	case errors.Is(err, enroll.ErrNotDue):
		return nil
	case errors.As(err, &pathErr):
		// An error of the file system.
		return err
	}
	t.note(value, err.Error())
	return nil
}

func (t *Taker) note(value []byte, why string) {
	if string(value) == t.noted {
		return
	}
	t.noted = string(value)
	t.Log.Warnf("Not renewing the site's identity with the console's directive: %s", why)
}

// Plugin returns the agent's renewal as a Choria agent provider, for Machine
// Room's Options.Plugins. It registers no RPC agent: it reads the agent's
// renewal key each Interval while the enrolled site's server runs.
func Plugin(configDir string) plugin.Pluggable { return &provider{configDir: configDir} }

type provider struct{ configDir string }

func (p *provider) PluginInstance() any          { return p }
func (p *provider) PluginName() string           { return "Holos identity renewal" }
func (p *provider) PluginType() inter.PluginType { return inter.AgentProviderPlugin }
func (p *provider) PluginVersion() string        { return "1" }

// Version names the provider, as choria buildinfo shows it.
func (p *provider) Version() string { return p.PluginName() + " version " + p.PluginVersion() }

// Initialize does nothing.
func (p *provider) Initialize(*config.Config, *logrus.Entry) {}

// RegisterAgents starts reading the key beside the site's server. A site
// that cannot says why in its log, and runs on.
func (p *provider) RegisterAgents(ctx context.Context, mgr server.AgentManager, conn inter.AgentConnector, log *logrus.Entry) error {
	if mgr.Choria().ProvisionMode() {
		return nil
	}
	log = log.WithField("component", "holos_renewal")
	cfg, err := uplink.ReadConfig(filepath.Join(p.configDir, layout.ConfigFile))
	if err != nil || cfg.AgentID() == "" {
		log.Errorf("Not renewing the site's identity: its configuration names no agent: %v", err)
		return nil
	}
	nc, ok := conn.(interface{ Nats() *nats.Conn })
	if !ok {
		log.Errorf("Not renewing the site's identity: the server's connection %T has no NATS connection", conn)
		return nil
	}
	js, err := jetstream.New(nc.Nats())
	if err != nil {
		log.Errorf("Not renewing the site's identity: JetStream of the site's broker: %v", err)
		return nil
	}
	go Watch(ctx, js, delegation.AgentRenewalKey(cfg.AgentID()), &Taker{ConfigDir: p.configDir, Log: log}, Interval)
	return nil
}

// Watch reads key of the site's bucket at once and every interval, and hands
// what it holds to t, until ctx ends.
func Watch(ctx context.Context, js jetstream.JetStream, key string, t *Taker, interval time.Duration) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		if err := read(ctx, js, key, t); err != nil && ctx.Err() == nil {
			t.Log.Warnf("Could not take the renewal of the site's identity, will try again: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func read(ctx context.Context, js jetstream.JetStream, key string, t *Taker) error {
	kv, err := js.KeyValue(ctx, configBucket)
	if errors.Is(err, jetstream.ErrBucketNotFound) {
		// Machine Room has not made it yet.
		return nil
	}
	if err != nil {
		return fmt.Errorf("bucket %s: %w", configBucket, err)
	}
	e, err := kv.Get(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read %s of bucket %s: %w", key, configBucket, err)
	}
	return t.Take(e.Value())
}
