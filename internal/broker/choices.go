// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
)

// The marks of a project's namespace that say what its owners enabled.
const (
	// ProjectLabel is the label of a project's namespace, with the project's
	// ID, the name of the namespace, as the value.
	ProjectLabel = "holos.run/project"
	// EnabledCapabilitiesAnnotation lists the capabilities that the project's
	// owners enabled in the console, joined with commas. The Holos API and
	// the admission rules of the capabilities read it. KRO writes it from
	// the root of a project of the console, and the broker on the namespace
	// of a project claimed in git. The distro's guard lets nobody else.
	EnabledCapabilitiesAnnotation = "holos.run/enabled-capabilities"
	// EnabledCapabilitiesRevisionAnnotation is the counter of the owner
	// change that the annotation above and ApprovedHostsAnnotation came from,
	// on the namespace of a project claimed in git, which has no root to hold
	// it.
	EnabledCapabilitiesRevisionAnnotation = "console.holos.run/enabled-capabilities-revision"
)

// gitOwnerChange acts on an owner change of a project the broker holds no claim
// of. When the project is claimed in git, it writes what the change stops, what it
// enables, the hosts, the paths and the callers it approves and the model shares it sets
// to the annotations of the project's namespace, and nothing else: git says who the
// project's people are and what it is called, whatever the change says of them. Git sets its limits too, so the broker takes
// no raise. Of any other project it does nothing.
//
// The change names the person who made the last choice. The broker takes a new
// choice only from a person that git names as an owner, in the file that the
// platform team's package mounts, so the console's word is not enough. A stop of
// the platform team is the one that needs only the console's: the console knows
// who the platform team is, and git does not.
func (h *Handlers) gitOwnerChange(ctx context.Context, c delegation.Claims) error {
	project := c.Project
	owners, ok, err := h.gitOwners(project)
	if err != nil {
		return fmt.Errorf("read whether project %s is claimed in git: %w", project, err)
	}
	if !ok {
		h.Log.Infof("Not applying owner change %d of project %s: the broker holds no claim of it on the cluster, and git claims none that it reports", c.OwnersGeneration, project)
		return nil
	}
	namespaces := h.Dynamic.Resource(namespaceResource)
	ns, err := namespaces.Get(ctx, project, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		// The console signs the change again within minutes.
		h.Log.Infof("Not yet applying owner change %d of project %s: the namespace that git claims does not exist", c.OwnersGeneration, project)
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the namespace %s: %w", project, err)
	}
	if ns.GetLabels()[ProjectLabel] != project || ns.GetLabels()[RootNamespaceLabel] != "" {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsGitNamespace,
			fmt.Sprintf("the namespace %s has the labels %s=%q and %s=%q", project,
				ProjectLabel, ns.GetLabels()[ProjectLabel], RootNamespaceLabel, ns.GetLabels()[RootNamespaceLabel]))
	}

	rev := h.revision(ns, EnabledCapabilitiesRevisionAnnotation)
	if held := max(rev, h.revision(ns, StopsRevisionAnnotation)); c.OwnersGeneration < held {
		return h.refuseRecord(c, delegationv1.Answer_REASON_COUNTER_STALE, wordsStale,
			fmt.Sprintf("the namespace holds the choices of owner change %d, and the record is %d", held, c.OwnersGeneration))
	}
	// The stops come first: nothing else of the change holds one back, and the
	// platform team stops a project that git gives to others.
	ns, stopped, err := h.takeGitStops(ctx, c, ns, owners)
	if err != nil {
		return err
	}

	enabled := splitList(ns.GetAnnotations()[EnabledCapabilitiesAnnotation])
	open := splitList(ns.GetAnnotations()[ApprovedHostsAnnotation])
	hosts := h.hostApprovals(c, open)
	shares := h.modelShares(c, splitShares(ns.GetAnnotations()[ModelSharesAnnotation]))
	paths := h.pathApprovals(c, splitList(ns.GetAnnotations()[ApprovedPathsAnnotation]))
	access := h.accessApprovals(c, splitList(ns.GetAnnotations()[ApprovedAccessAnnotation]))
	owner := slices.Contains(owners, strings.ToLower(c.Email))
	// same is whether the change was applied already. A person who is an owner
	// no more made it while they were one, so it stands, and the lists of the
	// platform team can close a host or a path of it. It opens none then, and sets no
	// share.
	same := c.OwnersGeneration == rev && slices.Equal(enabled, c.EnabledCapabilities)
	if same && !owner {
		hosts.want = slices.DeleteFunc(hosts.want, func(k string) bool { return !slices.Contains(open, k) })
		shares.want = shares.before
		paths.want = slices.DeleteFunc(slices.Clone(paths.want), func(k string) bool { return !slices.Contains(paths.before, k) })
		access.want = slices.DeleteFunc(slices.Clone(access.want), func(k string) bool { return !slices.Contains(access.before, k) })
	}
	switch {
	case same && slices.Equal(open, hosts.want) && slices.Equal(shares.before, shares.want) && slices.Equal(paths.before, paths.want) && slices.Equal(access.before, access.want):
		h.recordHosts(c, hosts, open, open)
		h.recordShares(c, shares)
		h.recordPaths(c, paths)
		if access, err = h.readAccess(ctx, project, access); err != nil {
			return err
		}
		h.recordAccess(c, access)
		return h.applied(c, wordsChoicesHeld, stopped, enabled, hosts, open, limitRaises{}, nil, shares, paths, access)
	case !same && !owner:
		return h.refuseRest(c, stopped, delegationv1.Answer_REASON_NOT_AN_OWNER, wordsNotGitOwner,
			fmt.Sprintf("%s is not among the owners that git gives the project", c.Email))
	}

	annotations := map[string]any{
		EnabledCapabilitiesAnnotation:         textOrNull(strings.Join(c.EnabledCapabilities, ",")),
		EnabledCapabilitiesRevisionAnnotation: strconv.FormatInt(c.OwnersGeneration, 10),
	}
	openNow := open
	if !slices.Equal(open, hosts.want) {
		openNow = hosts.want
		annotations[ApprovedHostsAnnotation] = textOrNull(strings.Join(hosts.want, ","))
	}
	if !slices.Equal(shares.before, shares.want) {
		shares.held = shares.want
		annotations[ModelSharesAnnotation] = textOrNull(strings.Join(shares.want, ","))
	}
	if !slices.Equal(paths.before, paths.want) {
		paths.held = paths.want
		annotations[ApprovedPathsAnnotation] = textOrNull(strings.Join(paths.want, ","))
	}
	if !slices.Equal(access.before, access.want) {
		access.kept = access.want
		annotations[ApprovedAccessAnnotation] = textOrNull(strings.Join(access.want, ","))
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"uid":             ns.GetUID(),
		"resourceVersion": ns.GetResourceVersion(),
		"annotations":     annotations,
	}})
	if err != nil {
		return err
	}
	_, err = namespaces.Patch(ctx, project, types.MergePatchType, patch, metav1.PatchOptions{FieldManager: Name})
	switch {
	case err == nil:
	case refusedByCluster(err):
		return h.refuseRest(c, stopped, delegationv1.Answer_REASON_ADMISSION_REFUSED, wordsOwnersRefused, err.Error())
	default:
		return fmt.Errorf("annotate the namespace %s: %w", project, err)
	}
	h.Log.Infof("Applied owner change %d by %s to the namespace of project %s, which git claims: enabled capabilities %q", c.OwnersGeneration, c.Email, project, c.EnabledCapabilities)
	h.recordHosts(c, hosts, open, openNow)
	h.recordShares(c, shares)
	h.recordPaths(c, paths)
	if access, err = h.readAccess(ctx, project, access); err != nil {
		return err
	}
	h.recordAccess(c, access)
	return h.applied(c, wordsChoicesHeld, stopped, c.EnabledCapabilities, hosts, openNow, limitRaises{}, nil, shares, paths, access)
}

// gitOwners returns the owners of a project claimed in git, in lower case, and
// whether git claims it and the broker reports that.
func (h *Handlers) gitOwners(project string) (owners []string, ok bool, err error) {
	if h.GitProjects == nil {
		return nil, false, nil
	}
	r, err := h.GitProjects()
	if err != nil {
		return nil, false, err
	}
	for _, p := range r.GetProjects() {
		if p.GetProjectId() == project {
			return p.GetOwners(), true, nil
		}
	}
	return nil, false, nil
}

// splitList returns the entries of an annotation that joins them with commas,
// sorted.
func splitList(v string) []string {
	if v == "" {
		return nil
	}
	list := strings.Split(v, ",")
	slices.Sort(list)
	return slices.Compact(list)
}
