// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"strings"

	"github.com/holos-run/api/delegation"
)

// The kinds of record the console writes to a broker's bucket, by the
// prefix of their keys, as holos-run/api's delegation package names them.
const (
	// KindPlacement is a project's claim or release,
	// holos.console.placements.{project}.
	KindPlacement = "placement"
	// KindOwners is a project's owner change, holos.console.owners.{project}.
	KindOwners = "owners"
	// KindDelegation is a delegation record for one object,
	// holos.console.delegations.{project}.{api_group}.{kind}.{name}.
	KindDelegation = "delegation"
	// KindForm is a change that a person filled in in a form,
	// holos.console.forms.{project}.{digest}.
	KindForm = "form"
	// KindEmergencyUpdate is the emergency update directive,
	// holos.console.broker.update.
	KindEmergencyUpdate = "emergency-update"
	// KindRenewal is the renewal of the broker's own identity,
	// holos.console.broker.renewal.
	KindRenewal = "renewal"
	// KindOther is any other key.
	KindOther = "other"
)

// The prefixes of the keys of each kind, for the Routes of a Loop.
const (
	PlacementPrefix  = delegation.PlacementKeyPrefix + "."
	OwnersPrefix     = delegation.OwnersKeyPrefix + "."
	DelegationPrefix = delegation.KeyPrefix + "."
	FormPrefix       = delegation.FormChangeKeyPrefix + "."
	// EmergencyUpdateKey is a key, not a prefix: a route of it matches
	// the one key, and any key that starts with it.
	EmergencyUpdateKey = delegation.EmergencyUpdateKey
	// RenewalKey is a key, as EmergencyUpdateKey is.
	RenewalKey = delegation.BrokerRenewalKey
)

// KindOf returns the kind of the record at key.
func KindOf(key string) string {
	switch {
	case strings.HasPrefix(key, PlacementPrefix):
		return KindPlacement
	case strings.HasPrefix(key, OwnersPrefix):
		return KindOwners
	case strings.HasPrefix(key, DelegationPrefix):
		return KindDelegation
	case strings.HasPrefix(key, FormPrefix):
		return KindForm
	case key == EmergencyUpdateKey:
		return KindEmergencyUpdate
	case key == RenewalKey:
		return KindRenewal
	}
	return KindOther
}

// ReportUnknown is the handler of a record no route matches. It acts on
// nothing and answers nothing to the console, since the console's answers
// are for records the broker read: it returns ErrUnknownKind with the
// record's kind, and the loop logs it and says so in the condition
// Records.
func ReportUnknown(_ context.Context, r Record) error {
	return fmt.Errorf("%w: the record is of the kind %s, which this release of the broker does not act on", ErrUnknownKind, KindOf(r.Key))
}
