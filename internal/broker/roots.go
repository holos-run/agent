// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"
	"slices"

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

// The spec fields of a root that hold the project's name and description,
// which the broker writes from an owner change too, and KRO copies to the
// annotations of the project's namespace.
const (
	DisplayNameField = "displayName"
	DescriptionField = "description"
)

// EnabledCapabilitiesField is the spec field of a root that lists the
// capabilities the project's owners enabled on the cluster, which the broker
// writes from an owner change too. KRO copies it to the annotation
// EnabledCapabilitiesAnnotation of the project's namespace.
const EnabledCapabilitiesField = "enabledCapabilities"

// ApprovedHostsField is the spec field of a root that lists the hosts outside
// the cluster that the project's owners approved, each as
// delegation.HostApproval.String, which the broker writes from an owner change
// too. KRO copies it to the annotation ApprovedHostsAnnotation of the project's
// namespace.
const ApprovedHostsField = "approvedHosts"

// LimitsField is the spec field of a root that holds the limits the project's
// owners raised, a map from the figure to its amount as delegation.ParseLimit
// gives it, which the broker writes from an owner change too. KRO sets them on
// the ResourceQuota of the project's namespace, and never above the maximum.
const LimitsField = "limits"

// ModelSharesField is the spec field of a root that lists the shares of the project's
// model budget that its owners set, each as delegation.ModelShare.String and sorted by
// app, which the broker writes from the owner changes too. KRO copies it to the
// annotation ModelSharesAnnotation of the project's namespace.
const ModelSharesField = "modelShares"

// ApprovedPathsField is the spec field of a root that lists the paths of the project's
// apps that its owners opened to programs, each as delegation.PathApproval.String and
// sorted, which the broker writes from the owner changes too. KRO copies it to the
// annotation ApprovedPathsAnnotation of the project's namespace.
const ApprovedPathsField = "approvedPaths"

// ApprovedAccessField is the spec field of a root that lists the apps of other projects
// and the blocks of addresses that the project's owners let in, each as
// delegation.AccessApproval.String and sorted, which the broker writes from the owner
// changes too. KRO copies it to the annotation ApprovedAccessAnnotation of the project's
// namespace.
const ApprovedAccessField = "approvedAccess"

// StopsField is the spec field of a root that lists what an owner of the project
// or the platform team stopped in the console, each as stops.Stop.Format, which the
// broker writes from an owner change too. KRO joins them in the annotation
// stops.Annotation of the project's namespace.
const StopsField = "stops"

// StopsRevisionField is the spec field of a root that holds the counter of the
// owner change that StopsField came from. It is not OwnersRevisionField, since the
// broker can take the stops of a change whose rest the cluster refuses, and an older
// record must then not bring one back or lift one.
const StopsRevisionField = "stopsRevision"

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

// rootDetails returns the project's name and description a root holds.
func rootDetails(u *unstructured.Unstructured) (name, desc string, err error) {
	for field, v := range map[string]*string{DisplayNameField: &name, DescriptionField: &desc} {
		if *v, _, err = unstructured.NestedString(u.Object, "spec", field); err != nil {
			return "", "", fmt.Errorf("spec.%s of %s %s: %w", field, RootKind, u.GetName(), err)
		}
	}
	return name, desc, nil
}

// rootCapabilities returns the capabilities that a root lists as enabled by the
// project's owners, sorted.
func rootCapabilities(u *unstructured.Unstructured) ([]string, error) {
	list, _, err := unstructured.NestedStringSlice(u.Object, "spec", EnabledCapabilitiesField)
	if err != nil {
		return nil, fmt.Errorf("spec.%s of %s %s: %w", EnabledCapabilitiesField, RootKind, u.GetName(), err)
	}
	slices.Sort(list)
	return slices.Compact(list), nil
}

// rootHosts returns the hosts that a root lists as approved by the project's
// owners, sorted.
func rootHosts(u *unstructured.Unstructured) ([]string, error) {
	list, _, err := unstructured.NestedStringSlice(u.Object, "spec", ApprovedHostsField)
	if err != nil {
		return nil, fmt.Errorf("spec.%s of %s %s: %w", ApprovedHostsField, RootKind, u.GetName(), err)
	}
	slices.Sort(list)
	return slices.Compact(list), nil
}

// rootLimits returns the limits that a root holds as raised by the project's
// owners.
func rootLimits(u *unstructured.Unstructured) (map[string]int64, error) {
	m, _, err := unstructured.NestedMap(u.Object, "spec", LimitsField)
	if err != nil {
		return nil, fmt.Errorf("spec.%s of %s %s: %w", LimitsField, RootKind, u.GetName(), err)
	}
	out := map[string]int64{}
	for f, v := range m {
		n, ok := v.(int64)
		if !ok {
			return nil, fmt.Errorf("spec.%s of %s %s: %s is %T, not a whole number", LimitsField, RootKind, u.GetName(), f, v)
		}
		out[f] = n
	}
	return out, nil
}

// pendingMembers returns the people of the root with no account in the
// platform's Keycloak yet, by email, sorted. They hold nothing back: each
// joins their group once they have an account. Only a person the root's
// spec lists counts, whom the console named, so nothing else written to the
// status leaves the cluster. A nil root, and one of a definition that does
// not say, has none.
func pendingMembers(u *unstructured.Unstructured) []string {
	if u == nil {
		return nil
	}
	list, _, err := unstructured.NestedStringSlice(u.Object, "status", PendingMembersField)
	if err != nil || len(list) == 0 {
		return nil
	}
	m, _, err := rootMembers(u)
	if err != nil {
		return nil
	}
	known := delegation.SortOwners(slices.Concat(m.Owners, m.Editors, m.Viewers))
	var pending []string
	for _, p := range delegation.SortOwners(list) {
		if _, ok := slices.BinarySearch(known, p); ok {
			pending = append(pending, p)
		}
	}
	return pending
}

// rootState is the state, reason and message of a claimed placement, from
// its root: READY once KRO made everything the root holds, and
// PENDING_BROKER with ROOT_NOT_READY until then. A nil root is one the
// broker does not see yet. detail is what KRO itself says of a root it
// could not apply, such as for a namespace of the root's name that another
// made. It quotes the cluster, so it is for the broker's log and status
// alone, and never for a report.
func rootState(u *unstructured.Unstructured) (s consolev1.Placement_State, r consolev1.Placement_Reason, msg, detail string) {
	notReady := func(msg, detail string) (consolev1.Placement_State, consolev1.Placement_Reason, string, string) {
		return consolev1.Placement_STATE_PENDING_BROKER, consolev1.Placement_REASON_ROOT_NOT_READY, msg, detail
	}
	if u == nil {
		return notReady(wordsRootUnseen, "")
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
		return notReady(wordsRootStale, "")
	case state == kroActive && ready != nil && ready["status"] == "True":
		return consolev1.Placement_STATE_READY, consolev1.Placement_REASON_UNSPECIFIED, "", ""
	case state == "":
		return notReady(wordsRootUntouched, "")
	case failing != nil:
		detail := fmt.Sprintf("KRO reports the %s %s %s: %v %v", RootKind, u.GetName(), state, failing["type"], failing["reason"])
		if m, _ := failing["message"].(string); m != "" {
			detail += ": " + m
		}
		return notReady(wordsRootFailing, detail)
	case state == kroError:
		return notReady(wordsRootFailing, fmt.Sprintf("KRO reports the %s %s %s", RootKind, u.GetName(), state))
	}
	return notReady(wordsRootMaking, "")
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
