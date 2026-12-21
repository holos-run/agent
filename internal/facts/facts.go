// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package facts holds the facts the agent adds to the ones Machine Room
// reports for its site: the namespace, organization and project the site
// belongs to, the agent's version and how changes reach the site.
//
// The agent reads them from its environment when it starts and writes them to
// a file in Machine Room's configuration directory. Machine Room refreshes its
// facts by running the agent's own binary again, in an environment that holds
// only a few variables of Machine Room's own and none of HOLOS_AGENT_*, so the
// facts are read back from that file rather than from the environment.
//
// The organization and project come from enrollment, which writes the ones
// the provisioning token was issued for to Machine Room's configuration file.
// The environment overrides them only where it sets them: see Enrolled.
//
// Machine Room reports the facts under machine_room.additional_facts, beside
// its own facts.
package facts

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// The environment variables the project agent's facts come from. The
// namespace comes from the downward API, and a HolosAgent's deliveryMode
// sets the delivery mode. The manifests leave the organization and project
// empty, so they come from enrollment; set, they override it.
const (
	NamespaceEnv    = "HOLOS_AGENT_NAMESPACE"
	OrganizationEnv = "HOLOS_AGENT_ORGANIZATION"
	ProjectEnv      = "HOLOS_AGENT_PROJECT"
	DeliveryModeEnv = "HOLOS_AGENT_DELIVERY_MODE"
)

// Env names the environment variables one program's facts come from. An
// empty name is a fact the program does not read from its environment.
type Env struct {
	Namespace    string
	Organization string
	Project      string
	DeliveryMode string
}

// AgentEnv is the project agent's environment.
var AgentEnv = Env{
	Namespace:    NamespaceEnv,
	Organization: OrganizationEnv,
	Project:      ProjectEnv,
	DeliveryMode: DeliveryModeEnv,
}

// KubeSystemUIDKey is the fact of the UID of the cluster's kube-system
// namespace, which a broker reports so the console can tell one cluster
// from another. The project agent does not report it.
const KubeSystemUIDKey = "kube_system_uid"

// FileName is the name of the file, in Machine Room's configuration
// directory, that holds the facts.
const FileName = "site.json"

// UplinkReconnectsKey is the fact of about how many times Machine Room's
// connections to the uplink reconnected since the agent started. The agent
// counts them from Machine Room's log, so the count is approximate. It is
// absent until Machine Room runs the enrolled site.
const UplinkReconnectsKey = "uplink_reconnects"

// AgentIDKey is the fact of the console's id of the site's agent, which
// enrollment writes to the configuration file. It is absent until the site
// enrolled.
const AgentIDKey = "agent_id"

// SiteIdentityKey is the fact of the site's Choria identity: the one the
// enrolled configuration names, or before enrollment, the one the agent
// keeps in the configuration directory. The console matches it with the
// agent's id.
const SiteIdentityKey = "site_identity"

// IdentityExpireTimeKey is the fact of when the site's identity expires, in
// RFC 3339 and UTC: the earliest of its server JWT's expiry, that JWT's
// issuer's and its NATS user JWT's. It is read from the identity on the
// volume each time, so it moves only when the site holds a new one. It is
// absent until the site enrolled, and when the identity does not expire.
const IdentityExpireTimeKey = "identity_expire_time"

// DeliveryMode says how changes reach the site.
type DeliveryMode string

const (
	// OverTheAir is the default delivery mode.
	OverTheAir DeliveryMode = "OverTheAir"
	// ChangeTicket is the delivery mode of a site whose changes go through a
	// change ticket.
	ChangeTicket DeliveryMode = "ChangeTicket"
)

// Site holds the facts of one site, which is one namespace.
//
// A site whose program reads no delivery mode, such as a broker, has none,
// and reports none. A broker reports the UID of its cluster's kube-system
// namespace, which the project agent does not.
type Site struct {
	Namespace     string       `json:"namespace"`
	Organization  string       `json:"organization"`
	Project       string       `json:"project"`
	AgentVersion  string       `json:"agent_version"`
	DeliveryMode  DeliveryMode `json:"delivery_mode,omitempty"`
	KubeSystemUID string       `json:"kube_system_uid,omitempty"`
}

// FromEnv returns the facts of the site from the environment env names,
// read with getenv, and the program's version. The namespace is required.
// An empty delivery mode is OverTheAir when env names its variable.
func FromEnv(env Env, getenv func(string) string, version string) (Site, error) {
	get := func(name string) string {
		if name == "" {
			return ""
		}
		return getenv(name)
	}
	s := Site{
		Namespace:    get(env.Namespace),
		Organization: get(env.Organization),
		Project:      get(env.Project),
		AgentVersion: version,
		DeliveryMode: DeliveryMode(get(env.DeliveryMode)),
	}
	if s.DeliveryMode == "" && env.DeliveryMode != "" {
		s.DeliveryMode = OverTheAir
	}
	if env.Namespace == "" {
		return Site{}, errors.New("facts: the environment names no namespace variable")
	}
	if err := s.Validate(); err != nil {
		var names []string
		for _, n := range []string{env.Namespace, env.Organization, env.Project, env.DeliveryMode} {
			if n != "" {
				names = append(names, n)
			}
		}
		list := names[0]
		if n := len(names); n > 1 {
			list = strings.Join(names[:n-1], ", ") + " and " + names[n-1]
		}
		return Site{}, fmt.Errorf("facts from %s: %w", list, err)
	}
	return s, nil
}

// Enrolled returns the facts with the organization and project the site
// enrolled for, each only where the environment set none.
func (s Site) Enrolled(organization, project string) Site {
	if s.Organization == "" {
		s.Organization = organization
	}
	if s.Project == "" {
		s.Project = project
	}
	return s
}

// Validate returns an error if the namespace is empty or the delivery mode is
// set and not one of the known modes.
func (s Site) Validate() error {
	var errs []error
	if s.Namespace == "" {
		errs = append(errs, errors.New("namespace is empty"))
	}
	switch s.DeliveryMode {
	case "", OverTheAir, ChangeTicket:
	default:
		errs = append(errs, fmt.Errorf("delivery mode is %q: want %q or %q", s.DeliveryMode, OverTheAir, ChangeTicket))
	}
	return errors.Join(errs...)
}

// Map returns the facts as Machine Room's AdditionalFacts expects them. A
// site with no delivery mode or kube-system UID reports neither.
func (s Site) Map() map[string]any {
	m := map[string]any{
		"namespace":     s.Namespace,
		"organization":  s.Organization,
		"project":       s.Project,
		"agent_version": s.AgentVersion,
	}
	if s.DeliveryMode != "" {
		m["delivery_mode"] = string(s.DeliveryMode)
	}
	if s.KubeSystemUID != "" {
		m[KubeSystemUIDKey] = s.KubeSystemUID
	}
	return m
}

// Write writes the facts to FileName in dir. It writes a temporary file and
// renames it, so a reader never sees a partial file.
func Write(dir string, s Site) error {
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, FileName+".*")
	if err != nil {
		return fmt.Errorf("could not write facts: %w", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(append(b, '\n')); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("could not write facts: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("could not write facts: %w", err)
	}
	if err := os.Rename(tmp.Name(), filepath.Join(dir, FileName)); err != nil {
		return fmt.Errorf("could not write facts: %w", err)
	}
	return nil
}

// Read reads the facts from FileName in dir and validates them.
func Read(dir string) (Site, error) {
	b, err := os.ReadFile(filepath.Join(dir, FileName))
	if err != nil {
		return Site{}, fmt.Errorf("could not read facts: %w", err)
	}
	var s Site
	if err := json.Unmarshal(b, &s); err != nil {
		return Site{}, fmt.Errorf("could not read facts: %s: %w", filepath.Join(dir, FileName), err)
	}
	if err := s.Validate(); err != nil {
		return Site{}, fmt.Errorf("could not read facts: %s: %w", filepath.Join(dir, FileName), err)
	}
	return s, nil
}
