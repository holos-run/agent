// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package siteid

import (
	"context"
	"path/filepath"

	"github.com/choria-io/go-choria/config"
	"github.com/choria-io/go-choria/inter"
	"github.com/choria-io/go-choria/plugin"
	"github.com/choria-io/go-choria/providers/provtarget/builddefaults"
	"github.com/sirupsen/logrus"
)

// identityKey is the key of Choria's configuration that names the server's
// identity.
const identityKey = "identity"

// Resolver is Choria's provisioning target resolver with the site's
// identity: it finds the enroll address as Choria's default resolver does,
// from the provisioning JWT, and names the server by the identity kept in
// the configuration directory where the configuration names none.
//
// Choria calls Configure with the configuration the server runs with,
// before it starts, in and out of provisioning mode.
type Resolver struct {
	next *builddefaults.Resolver
}

// NewResolver returns a Resolver.
func NewResolver() *Resolver {
	return &Resolver{next: builddefaults.Provider()}
}

// Name is the resolver's name, which choria buildinfo shows.
func (r *Resolver) Name() string { return "Holos site identity and " + r.next.Name() }

// Targets returns the enroll addresses of the provisioning JWT.
func (r *Resolver) Targets(ctx context.Context, log *logrus.Entry) []string {
	return r.next.Targets(ctx, log)
}

// Configure sets the identity of cfg to the site's, unless cfg names one,
// as the enrolled configuration does, then configures provisioning as
// Choria's default resolver does. The configuration directory is the
// directory of cfg's file. Without an identity kept there, it leaves the
// host name Choria chose and logs why. A nil cfg goes to the default
// resolver as it is.
func (r *Resolver) Configure(ctx context.Context, cfg *config.Config, log *logrus.Entry) {
	if cfg != nil && !cfg.HasOption(identityKey) && cfg.ConfigFile != "" {
		id, err := Read(filepath.Dir(cfg.ConfigFile))
		if err != nil {
			log.Errorf("Could not set the site's identity, using %s: %v", cfg.Identity, err)
		} else {
			cfg.Identity = id
		}
	}
	r.next.Configure(ctx, cfg, log)
}

// Plugin returns the Resolver as a Choria plugin, for Machine Room's
// Options.Plugins.
func Plugin() plugin.Pluggable { return resolverPlugin{NewResolver()} }

type resolverPlugin struct{ r *Resolver }

func (p resolverPlugin) PluginInstance() any          { return p.r }
func (p resolverPlugin) PluginName() string           { return p.r.Name() }
func (p resolverPlugin) PluginType() inter.PluginType { return inter.ProvisionTargetResolverPlugin }
func (p resolverPlugin) PluginVersion() string        { return "1" }
