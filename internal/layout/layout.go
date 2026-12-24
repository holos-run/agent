// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package layout names the files and directories of Machine Room and of the
// agent on the agent's volume.
package layout

// DataDir is Machine Room's data directory, which Machine Room fixes: its
// JetStream store, replication state, submission spool and status file.
const DataDir = "/var/lib/choria/machine-room"

// The names of the files and directories in Machine Room's configuration
// directory.
const (
	// ConfigFile is the configuration enrollment writes. Choria writes it
	// last, after server.jwt, by renaming a temporary file.
	ConfigFile = "machine-room.conf"
	// TokenFile is the provisioning token Machine Room enrolls with.
	TokenFile = "provisioning.jwt"
	JWTFile   = "server.jwt"
	SeedFile  = "server.seed"
	// NKeyFile is the site's NATS key. Machine Room makes it when it starts
	// and it has none.
	NKeyFile = "nats.nkey"
	// CredsFile is the site's NATS credentials, which Machine Room writes
	// from the enrolled configuration.
	CredsFile = "nats.creds"
	// The broker's single use CA, certificate and key, which Machine Room
	// makes at each start.
	CAFile   = "ca.pem"
	CertFile = "cert.pem"
	KeyFile  = "key.pem"
	// FactsFile is the facts Machine Room writes.
	FactsFile = "instance.json"
	// MachinesDir is Machine Room's store of autonomous agents.
	MachinesDir = "machines"
	// UpdateFile is what a broker keeps of the emergency update it runs, and
	// of the last one it read.
	UpdateFile = "emergency-update.json"
	// CatalogFile is what a broker keeps of the capabilities it reported: the
	// number of the last set.
	CatalogFile = "catalog.json"
	// GitProjectsFile is what a broker keeps of the projects claimed in git
	// it reported: the number of the last report.
	GitProjectsFile = "git-projects.json"
	// ProjectObjectsFile is what a broker keeps of what the projects made: the
	// highest number of a report.
	ProjectObjectsFile = "project-objects.json"
	// UsageFile is what a broker keeps of how many objects the projects had on
	// each of the last days.
	UsageFile = "usage.json"
	// FormChangesFile is what a broker keeps of the changes of the console's
	// forms that ended, until their records expire.
	FormChangesFile = "form-changes.json"
	// StateFile is the agent's own record of enrollment.
	StateFile = "enrollment.json"
	// RenewalFile is the renewal token the console wrote for the site, which
	// the agent enrolls again with.
	RenewalFile = "renewal.jwt"
	// StatusFile is the agent's status, as it writes it to the ConfigMap
	// holos-agent-status, which the agent's facts read.
	StatusFile = "status.json"
	// SiteIdentityFile is the site's Choria identity, which the agent
	// makes once and keeps here: see package siteid.
	SiteIdentityFile = "site-identity"
)

// Identity are the files of an enrolled site. Machine Room runs from them,
// without enrolling, when every one is present.
var Identity = []string{ConfigFile, JWTFile, SeedFile, NKeyFile}

// Reset are what the agent removes from the configuration directory to
// enroll the site again: what Machine Room's reset command removes, which
// is the identity, the NATS credentials, the broker's certificates, the
// facts and the autonomous agents, and the site's Choria identity, so the
// site enrolls under a new name. The configuration file is first, so a
// site whose reset stopped half way has no identity.
var Reset = []string{ConfigFile, JWTFile, SeedFile, NKeyFile, CredsFile, CAFile, CertFile, KeyFile, FactsFile, MachinesDir, SiteIdentityFile}
