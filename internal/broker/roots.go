// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// The ProjectRoot kind, the root of a console project, which KRO expands
// into the project's namespace. Cluster-scoped: a root is named for its
// project, and makes the Namespace of its own name.
const (
	RootGroup    = "console.holos.run"
	RootVersion  = "v1alpha1"
	RootKind     = "ProjectRoot"
	RootResource = "projectroots"
)

// RootResourceVersion is the ProjectRoot's resource.
var RootResourceVersion = schema.GroupVersionResource{Group: RootGroup, Version: RootVersion, Resource: RootResource}

// CreatedForAnnotation names, by email, the person a root was created for,
// its first owner. The broker sets it on a root it creates as itself,
// where the cluster has no constrained impersonation.
const CreatedForAnnotation = "console.holos.run/created-for"

// The spec fields of a root that list the project's people by role, which
// the broker writes from an owner change, and the field of its status that
// lists the ones of them with no account in the platform's Keycloak yet,
// which KRO writes from what holos-controller says of each group.
const (
	OwnersField         = "owners"
	EditorsField        = "editors"
	ViewersField        = "viewers"
	OwnersRevisionField = "ownersRevision"
	PendingMembersField = "pendingMembers"
)

// The states KRO writes to an instance's status.state, and the condition it
// is ready by.
const (
	kroActive = "ACTIVE"
	kroError  = "ERROR"
	kroReady  = "Ready"
)

// rootOwners returns a root's owners, and its ownersRevision.
func rootOwners(u *unstructured.Unstructured) ([]string, int64, error) {
	owners, _, err := unstructured.NestedStringSlice(u.Object, "spec", "owners")
	if err != nil {
		return nil, 0, fmt.Errorf("spec.owners of %s %s: %w", RootKind, u.GetName(), err)
	}
	rev, _, err := unstructured.NestedInt64(u.Object, "spec", "ownersRevision")
	if err != nil {
		return nil, 0, fmt.Errorf("spec.ownersRevision of %s %s: %w", RootKind, u.GetName(), err)
	}
	return owners, rev, nil
}

// rootMembers returns a root's owners, editors and viewers, and its
// ownersRevision, which counts the changes of all three.
func rootMembers(u *unstructured.Unstructured) (delegation.Members, int64, error) {
	owners, rev, err := rootOwners(u)
	m := delegation.Members{Owners: owners}
	if err != nil {
		return m, 0, err
	}
	for field, list := range map[string]*[]string{EditorsField: &m.Editors, ViewersField: &m.Viewers} {
		if *list, _, err = unstructured.NestedStringSlice(u.Object, "spec", field); err != nil {
			return m, 0, fmt.Errorf("spec.%s of %s %s: %w", field, RootKind, u.GetName(), err)
		}
	}
	return m, rev, nil
}

// pendingMembers returns the people of the root with no account in the
// platform's Keycloak yet, by email, sorted. They hold nothing back: each
// joins their group once they have an account. A nil root, and one of a
// definition that does not say, has none.
func pendingMembers(u *unstructured.Unstructured) []string {
	if u == nil {
		return nil
	}
	list, _, err := unstructured.NestedStringSlice(u.Object, "status", PendingMembersField)
	if err != nil || len(list) == 0 {
		return nil
	}
	return delegation.SortOwners(list)
}

// rootState is the state, reason and message of a claimed placement, from
// its root: READY once KRO made everything the root holds, and
// PENDING_BROKER with ROOT_NOT_READY until then, with KRO's own words when
// it could not apply the root, such as for a namespace of the root's name
// that another made. A nil root is one the broker does not see yet.
func rootState(u *unstructured.Unstructured) (consolev1.Placement_State, consolev1.Placement_Reason, string) {
	notReady := func(msg string) (consolev1.Placement_State, consolev1.Placement_Reason, string) {
		return consolev1.Placement_STATE_PENDING_BROKER, consolev1.Placement_REASON_ROOT_NOT_READY, msg
	}
	if u == nil {
		return notReady("the broker created the project's root and does not see it yet")
	}
	state, _, _ := unstructured.NestedString(u.Object, "status", "state")
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	var ready, failing map[string]any
	for _, c := range conds {
		m, ok := c.(map[string]any)
		if !ok {
			continue
		}
		if m["type"] == kroReady {
			ready = m
		}
		if m["status"] == "False" && failing == nil {
			failing = m
		}
	}
	switch {
	case state == kroActive && ready != nil && ready["status"] == "True" && stale(u, ready):
		// The Ready of an older spec, such as before the broker cleared a
		// release: KRO has not rendered the owners' access again yet.
		return notReady(fmt.Sprintf("KRO has not reconciled generation %d of the %s %s yet", u.GetGeneration(), RootKind, u.GetName()))
	case state == kroActive && ready != nil && ready["status"] == "True":
		return consolev1.Placement_STATE_READY, consolev1.Placement_REASON_UNSPECIFIED, ""
	case state == "":
		return notReady(fmt.Sprintf("KRO has not reconciled the %s %s yet; is the project-root definition installed?", RootKind, u.GetName()))
	case failing != nil:
		msg := fmt.Sprintf("KRO reports the %s %s %s: %v %v", RootKind, u.GetName(), state, failing["type"], failing["reason"])
		if m, _ := failing["message"].(string); m != "" {
			msg += ": " + m
		}
		return notReady(msg)
	case state == kroError:
		return notReady(fmt.Sprintf("KRO reports the %s %s %s", RootKind, u.GetName(), state))
	}
	return notReady(fmt.Sprintf("KRO is making what the %s %s holds: %s", RootKind, u.GetName(), state))
}

// stale reports whether a condition KRO wrote names an older generation of
// the root than the one it has. A condition that names none is not stale.
func stale(u *unstructured.Unstructured, cond map[string]any) bool {
	g, ok := cond["observedGeneration"]
	if !ok {
		return false
	}
	var observed int64
	switch v := g.(type) {
	case int64:
		observed = v
	case float64:
		observed = int64(v)
	default:
		return false
	}
	return observed < u.GetGeneration()
}
