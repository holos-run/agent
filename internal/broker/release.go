// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// The spec fields of a root that the broker writes when it releases the
// project, and clears when the project is claimed again before the delete
// time: when, by whom, and when the broker deletes the root. The distro's
// root definition reads releasedAt, and renders no access while it is set.
const (
	ReleasedAtField = "releasedAt"
	ReleasedByField = "releasedBy"
	DeleteAtField   = "deleteAt"
)

// The access a root's namespace gives, which the broker cuts itself at a
// release, by the names the distro's root definition gives them, for a
// root of name %s: the RoleBindings in the namespace of the owner and
// editor groups, and of the three groups to the Holos API's roles, where
// the cluster has them; and the writes impersonator's identity ClusterRole
// of the project. KRO would
// remove them only in a prune pass that runs when every apply of the root
// succeeds, which is not a thing to rest a security property on.
const (
	OwnerBindingFormat          = "%s-owners"
	EditorBindingFormat         = "%s-editors"
	OwnerHolosAPIBindingFormat  = "%s-owners-holos-api"
	EditorHolosAPIBindingFormat = "%s-editors-holos-api"
	ViewerHolosAPIBindingFormat = "%s-viewers-holos-api"
	WritesIdentityFormat        = "project-root-%s-writes-identity"
)

// SitesSecretFormat is the Secret of the certificate of a project's static
// sites, for a root of name %s. The distro's root definition makes the
// Certificate, in the ingress gateway's namespace, and cert-manager makes the
// Secret from it. cert-manager keeps the Secret, which holds the private key,
// when KRO deletes the Certificate, so the broker deletes it once the
// project is gone.
const SitesSecretFormat = "sites-project-%s-tls"

// The labels the distro's root definition puts on a root's namespace:
// RootLabel holds the root's name, and ReleasedLabel is "true" while the
// root holds releasedAt. An admission policy of the distro refuses every
// write of a person in a namespace whose ReleasedLabel is "true".
const (
	RootLabel     = "console.holos.run/project-root"
	ReleasedLabel = "console.holos.run/released"
)

// The project agent an earlier broker wrote for a claim: the distro's
// HolosAgent, one per namespace and named holos-agent. No claim gets one any
// more. The broker deletes the one a project still has when it releases the
// project.
const (
	AgentGroup    = "console.holos.run"
	AgentVersion  = "v1alpha1"
	AgentKind     = "HolosAgent"
	AgentResource = "holosagents"
	AgentName     = "holos-agent"
)

// AgentResourceVersion is the HolosAgent's resource.
var AgentResourceVersion = schema.GroupVersionResource{Group: AgentGroup, Version: AgentVersion, Resource: AgentResource}

// The ClusterRoles the platform binds to its own accounts in a root's
// namespace, the writes impersonator's and the broker's, which no person
// may bind: RBAC lets them grant only what they hold.
var platformRoles = map[string]bool{"delegated-writes-contracts": true, "holos-broker-seed": true}

// The intervals of the holds.
const (
	// DefaultLockWait is how long a release waits for KRO to mark the
	// namespace as released before it fails, and is tried again.
	DefaultLockWait = 5 * time.Second
	lockPoll        = 500 * time.Millisecond
	// DefaultHoldInterval is how often the broker looks at the projects it
	// released: it cuts their access again, deletes a root whose hold
	// ended, and reports a namespace that is gone.
	DefaultHoldInterval = 30 * time.Second
	// DeletedKept is how long the broker keeps a placement it deleted, a
	// tombstone, past delegation.Tombstone: a claim signed before the
	// release has long expired by then.
	DeletedKept = 24 * time.Hour
)

var (
	namespaceResource     = schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}
	roleBindingResource   = schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}
	secretResource        = schema.GroupVersionResource{Version: "v1", Resource: "secrets"}
	clusterRoleResource   = schema.GroupVersionResource{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}
	releaseTimeFormat     = time.RFC3339
	releaseTimeResolution = time.Second
)

// HoldsRoot reports whether the placement is a release whose root the
// broker still holds: it made the root for a claim, released it, and has
// not seen its namespace gone.
func (p Placement) HoldsRoot() bool {
	return p.Purpose == delegation.PurposeRelease && p.Root && p.DeletedAt.IsZero()
}

// release acts on a release: it stamps the root with the release and its
// delete time, cuts access, and reports RELEASED with the delete time.
// Only a root the broker made for a claim it acted on is released: a
// release of a project it refused, or holds no claim of, touches no root
// and is reported DELETED, since the broker holds nothing of it.
func (h *Handlers) release(ctx context.Context, project string, rr *consolev1.ReleaseRecord) error {
	c, err := h.verify(rr.GetRecord(), delegation.PurposeRelease)
	if err != nil {
		return h.drop(rr.GetRecord(), delegation.PurposeRelease, err, "the release of project "+project)
	}
	if c.Project != project {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsOtherKey,
			fmt.Sprintf("the release is for project %s, and sits at the key of project %s", c.Project, project))
	}
	if id := h.clusterID(); id != "" && c.Placement != id {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsOtherPlacement,
			fmt.Sprintf("the release is for placement %s, and this cluster is %s", c.Placement, id))
	}

	held, _, err := h.Store.Get(ctx, project)
	if err != nil {
		return err
	}
	apply, err := c.CheckPlacementChange(held.Generation, held.Purpose)
	switch {
	case errors.Is(err, delegation.ErrCounterStale):
		return h.refuseRecord(c, delegationv1.Answer_REASON_COUNTER_STALE, wordsStale, err.Error())
	case err != nil:
		return err
	case !apply:
		// The release the broker acted on, read again or signed again.
		return h.holdRelease(ctx, project, held)
	}

	now := h.now().UTC().Truncate(releaseTimeResolution)
	p := Placement{
		Placement:  c.Placement,
		Generation: c.PlacementGeneration,
		Purpose:    delegation.PurposeRelease,
		Person:     held.Person,
		ReleasedBy: strings.ToLower(c.Email),
	}
	switch {
	case held.Live():
		policy, err := h.claimPolicy(ctx)
		if err != nil {
			return err
		}
		p.Root, p.ReleasedAt, p.DeleteAt = true, now, now.Add(policy.Hold)
		h.Log.Infof("Releasing project %s for %s: the broker deletes its root at %s", project, p.ReleasedBy, p.DeleteAt.Format(releaseTimeFormat))
	case held.HoldsRoot():
		// A newer release of a project released already keeps the first
		// release's hold.
		p.Root, p.ReleasedAt, p.ReleasedBy, p.DeleteAt = true, held.ReleasedAt, held.ReleasedBy, held.DeleteAt
	default:
		p.DeletedAt = held.DeletedAt
		if p.DeletedAt.IsZero() {
			p.DeletedAt = now
		}
		h.Log.Infof("Released project %s, of which the broker holds no root on the cluster", project)
	}
	if err := h.Store.Put(ctx, project, p); err != nil {
		return err
	}
	return h.holdRelease(ctx, project, p)
}

// holdRelease takes every step of a release that is not done yet, each
// one again if it was undone: it stamps the root, cuts access, reports
// RELEASED, deletes the root once the hold ended, and, once the namespace is
// gone, deletes the Secret of the sites' certificate and reports DELETED. It
// does nothing for a placement that is not a release.
func (h *Handlers) holdRelease(ctx context.Context, project string, p Placement) error {
	if p.Purpose != delegation.PurposeRelease {
		return nil
	}
	if !p.HoldsRoot() {
		return h.report(project, p, consolev1.Placement_STATE_DELETED, consolev1.Placement_REASON_RELEASED_BY_USER,
			wordsDeleted, p.DeletedAt, nil)
	}
	roots := h.Dynamic.Resource(RootResourceVersion)
	root, err := roots.Get(ctx, project, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return h.whenGone(ctx, project, p)
	}
	if err != nil {
		return fmt.Errorf("read the root of project %s: %w", project, err)
	}
	if root.GetDeletionTimestamp() == nil {
		if err := h.stamp(ctx, root, p); err != nil {
			return err
		}
	}
	if err := h.cutAccess(ctx, project); err != nil {
		return err
	}
	if root.GetDeletionTimestamp() == nil {
		if err := h.cutGranted(ctx, project); err != nil {
			// The root's deletion ends all access, so nothing here holds
			// it back once the hold ended.
			if h.now().Before(p.DeleteAt) {
				return err
			}
			h.Log.Warnf("Deleting the root of project %s with access people granted there not cut: %v", project, err)
		}
	}
	if err := h.report(project, p, consolev1.Placement_STATE_RELEASED, consolev1.Placement_REASON_RELEASED_BY_USER,
		wordsReleased, p.DeleteAt, nil); err != nil {
		return err
	}
	if h.now().Before(p.DeleteAt) {
		return nil
	}
	if root.GetDeletionTimestamp() == nil {
		uid := root.GetUID()
		err := roots.Delete(ctx, project, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
		switch {
		case err == nil:
			h.Log.Infof("Deleted the root of project %s: its hold ended at %s", project, p.DeleteAt.Format(releaseTimeFormat))
		case apierrors.IsNotFound(err):
		default:
			return fmt.Errorf("delete the root of project %s at the end of its hold: %w", project, err)
		}
	}
	return h.whenGone(ctx, project, p)
}

// whenGone deletes the Secret of the sites' certificate and reports DELETED
// once the namespace of a released project's root is gone, and holds the
// placement as deleted. A project whose Secret it could not delete is not
// deleted yet: the holds try again.
func (h *Handlers) whenGone(ctx context.Context, project string, p Placement) error {
	_, err := h.Dynamic.Resource(namespaceResource).Get(ctx, project, metav1.GetOptions{})
	switch {
	case err == nil:
		// KRO deletes it; the holds look again.
		return nil
	case !apierrors.IsNotFound(err):
		return fmt.Errorf("read the namespace %s: %w", project, err)
	}
	// A claim since p was read makes the project again, with a certificate
	// of its own.
	cur, ok, err := h.Store.Get(ctx, project)
	if err != nil {
		return err
	}
	if !ok || !cur.HoldsRoot() || cur.Generation != p.Generation {
		return nil
	}
	if err := h.deleteSitesSecret(ctx, project); err != nil {
		return err
	}
	deleted := h.now().UTC().Truncate(releaseTimeResolution)
	var changed *Placement
	err = h.Store.Update(ctx, project, func(cur *Placement, ok bool) bool {
		if !ok || !cur.HoldsRoot() || cur.Generation != p.Generation {
			return false
		}
		cur.DeletedAt = deleted
		cp := *cur
		changed = &cp
		return true
	})
	if err != nil || changed == nil {
		return err
	}
	h.Log.Infof("The namespace of project %s is gone", project)
	return h.holdRelease(ctx, project, *changed)
}

// deleteSitesSecret deletes, as the broker itself, the Secret of the
// certificate of a project's static sites, on a cluster that has them. KRO
// deletes the Certificate before the root's namespace, so call it only once
// that namespace or the root is gone: cert-manager makes the Secret of a
// Certificate that still exists again. One that is gone already counts as
// deleted. The broker may delete the Secret and not read it.
func (h *Handlers) deleteSitesSecret(ctx context.Context, project string) error {
	if h.SitesNamespace == "" {
		return nil
	}
	name := fmt.Sprintf(SitesSecretFormat, project)
	err := h.Dynamic.Resource(secretResource).Namespace(h.SitesNamespace).Delete(ctx, name, metav1.DeleteOptions{})
	switch {
	case err == nil:
		h.Log.Infof("Deleted the Secret %s/%s, of the certificate of project %s, which is gone", h.SitesNamespace, name, project)
	case apierrors.IsNotFound(err):
	default:
		return fmt.Errorf("delete the Secret %s/%s, of the certificate of project %s, which is gone: %w", h.SitesNamespace, name, project, err)
	}
	return nil
}

// stamp writes the release on the root, as the broker itself, when the
// root does not hold it already.
func (h *Handlers) stamp(ctx context.Context, root *unstructured.Unstructured, p Placement) error {
	want := map[string]any{
		ReleasedAtField: p.ReleasedAt.UTC().Format(releaseTimeFormat),
		DeleteAtField:   p.DeleteAt.UTC().Format(releaseTimeFormat),
		ReleasedByField: nil,
	}
	if p.ReleasedBy != "" {
		want[ReleasedByField] = p.ReleasedBy
	}
	spec, _, _ := unstructured.NestedMap(root.Object, "spec")
	same := true
	for k, v := range want {
		got, ok := spec[k]
		if (v == nil && ok) || (v != nil && got != v) {
			same = false
		}
	}
	if same {
		return nil
	}
	return h.patchRelease(ctx, root, want)
}

// unstamp clears the release from a root, as the broker itself, for a
// claim of the project before the delete time.
func (h *Handlers) unstamp(ctx context.Context, root *unstructured.Unstructured) error {
	return h.patchRelease(ctx, root, map[string]any{ReleasedAtField: nil, ReleasedByField: nil, DeleteAtField: nil})
}

func (h *Handlers) patchRelease(ctx context.Context, root *unstructured.Unstructured, fields map[string]any) error {
	patch, err := json.Marshal(map[string]any{
		// The resourceVersion makes the patch fail, and the loop or the
		// holds try again, if the root changed since the broker read it.
		"metadata": map[string]any{"resourceVersion": root.GetResourceVersion()},
		"spec":     fields,
	})
	if err != nil {
		return err
	}
	if _, err := h.Dynamic.Resource(RootResourceVersion).Patch(ctx, root.GetName(), types.MergePatchType, patch, metav1.PatchOptions{FieldManager: Name}); err != nil {
		return fmt.Errorf("write the release of the root of project %s: %w", root.GetName(), err)
	}
	return nil
}

// cutAccess deletes, as the broker itself, what gives people access to a
// released project's namespace: the RoleBindings of its owners, editors and
// viewers, the writes
// impersonator's identity grant of the project, and the project agent's
// HolosAgent, which KRO's deletion of the agent's workload stops. Each one
// that is gone already counts as deleted.
func (h *Handlers) cutAccess(ctx context.Context, project string) error {
	for _, o := range []struct {
		what      string
		resource  schema.GroupVersionResource
		namespace string
		name      string
	}{
		{"the owners' RoleBinding", roleBindingResource, project, fmt.Sprintf(OwnerBindingFormat, project)},
		{"the editors' RoleBinding", roleBindingResource, project, fmt.Sprintf(EditorBindingFormat, project)},
		{"the owners' RoleBinding of the Holos API", roleBindingResource, project, fmt.Sprintf(OwnerHolosAPIBindingFormat, project)},
		{"the editors' RoleBinding of the Holos API", roleBindingResource, project, fmt.Sprintf(EditorHolosAPIBindingFormat, project)},
		{"the viewers' RoleBinding of the Holos API", roleBindingResource, project, fmt.Sprintf(ViewerHolosAPIBindingFormat, project)},
		{"the writes impersonator's identity grant", clusterRoleResource, "", fmt.Sprintf(WritesIdentityFormat, project)},
		{"the project agent", AgentResourceVersion, project, AgentName},
	} {
		var err error
		if o.namespace == "" {
			err = h.Dynamic.Resource(o.resource).Delete(ctx, o.name, metav1.DeleteOptions{})
		} else {
			err = h.Dynamic.Resource(o.resource).Namespace(o.namespace).Delete(ctx, o.name, metav1.DeleteOptions{})
		}
		switch {
		case err == nil:
			h.Log.Infof("Released project %s: deleted %s, %s %s", project, o.what, o.resource.Resource, o.name)
		case apierrors.IsNotFound(err):
		default:
			return fmt.Errorf("release project %s: delete %s, %s %s: %w", project, o.what, o.resource.Resource, o.name, err)
		}
	}
	return nil
}

// cutGranted deletes, as the broker itself, the RoleBindings that people
// made by hand in a released project's namespace, before or after the
// claim. It waits until the namespace is marked as released, so that nobody
// can make one again after it looked. A claim again does not bring them
// back, so each one is logged in full. It touches no namespace but the
// root's own.
func (h *Handlers) cutGranted(ctx context.Context, project string) error {
	if ours, err := h.waitLocked(ctx, project); err != nil || !ours {
		return err
	}
	bindings := h.Dynamic.Resource(roleBindingResource).Namespace(project)
	list, err := bindings.List(ctx, metav1.ListOptions{})
	if err != nil {
		return fmt.Errorf("release project %s: list the RoleBindings of its namespace: %w", project, err)
	}
	for i := range list.Items {
		var rb rbacv1.RoleBinding
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(list.Items[i].Object, &rb); err != nil {
			return fmt.Errorf("release project %s: read RoleBinding %s: %w", project, list.Items[i].GetName(), err)
		}
		if !grantsPeople(&rb) {
			continue
		}
		err := bindings.Delete(ctx, rb.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &rb.UID}})
		switch {
		case err == nil:
			subjects := make([]string, 0, len(rb.Subjects))
			for _, s := range rb.Subjects {
				name := s.Name
				if s.Namespace != "" {
					name = s.Namespace + "/" + name
				}
				subjects = append(subjects, s.Kind+" "+name)
			}
			h.Log.Infof("Released project %s: deleted RoleBinding %s, made by hand, of %s %s to %s", project, rb.Name, rb.RoleRef.Kind, rb.RoleRef.Name, strings.Join(subjects, ", "))
		case apierrors.IsNotFound(err):
		default:
			return fmt.Errorf("release project %s: delete RoleBinding %s, made by hand: %w", project, rb.Name, err)
		}
	}
	return nil
}

// grantsPeople reports whether a RoleBinding of a released project's
// namespace gives access to anyone but the namespace's own ServiceAccounts,
// which its workloads run as, and the platform's own accounts. A
// ServiceAccount of another namespace counts as a person's, since a person
// may hold its token. A RoleBinding of a workload and a person both counts
// too: the broker may not write one without the person, as RBAC would ask
// it to hold the role.
func grantsPeople(rb *rbacv1.RoleBinding) bool {
	if rb.RoleRef.Kind == "ClusterRole" && platformRoles[rb.RoleRef.Name] {
		return false
	}
	for _, s := range rb.Subjects {
		switch {
		case s.Kind == rbacv1.ServiceAccountKind && (s.Namespace == rb.Namespace || s.Namespace == ""):
		case s.Kind == rbacv1.GroupKind && s.Name == "system:serviceaccounts:"+rb.Namespace:
		case s.Kind == rbacv1.UserKind && strings.HasPrefix(s.Name, "system:serviceaccount:"+rb.Namespace+":"):
		default:
			return true
		}
	}
	return false
}

// waitLocked waits until KRO marked a released root's namespace as
// released. It returns false, and waits for nothing, when there is no
// namespace or it is not the root's.
func (h *Handlers) waitLocked(ctx context.Context, project string) (bool, error) {
	var waited time.Duration
	for {
		ns, err := h.Dynamic.Resource(namespaceResource).Get(ctx, project, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			return false, nil
		case err != nil:
			return false, fmt.Errorf("read the namespace %s: %w", project, err)
		case ns.GetLabels()[RootLabel] != project:
			return false, nil
		}
		locked := ns.GetLabels()[ReleasedLabel] == "true"
		if locked && waited == 0 {
			return true, nil
		}
		if !locked && waited >= positive(h.LockWait, DefaultLockWait) {
			return false, fmt.Errorf("release project %s: its namespace is not marked %s=true after %s, which KRO does from the root", project, ReleasedLabel, waited)
		}
		// Once it is marked, one more turn lets the API server's admission
		// see the label too.
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(lockPoll):
		}
		if locked {
			return true, nil
		}
		waited += lockPoll
	}
}

// revive clears the release of a project the broker released and has not
// deleted, for a claim of it: KRO renders the owners' access again. A
// project agent the release deleted does not come back. It returns
// false when the root is gone, so the claim makes it again.
func (h *Handlers) revive(ctx context.Context, project string) (bool, error) {
	root, err := h.Dynamic.Resource(RootResourceVersion).Get(ctx, project, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("read the root of project %s: %w", project, err)
	case root.GetDeletionTimestamp() != nil:
		// Its hold ended and KRO deletes it: the claim makes the root
		// again once it is gone.
		return false, fmt.Errorf("the root of project %s is being deleted at the end of its hold; the claim makes it again once it is gone", project)
	}
	if err := h.unstamp(ctx, root); err != nil {
		return false, err
	}
	h.Log.Infof("Claimed project %s again before its hold ended: cleared the release from its root", project)
	return true, nil
}

// runHolds looks at the projects the broker released every interval
// until ctx ends.
func (h *Handlers) runHolds(ctx context.Context) {
	t := time.NewTicker(positive(h.HoldInterval, DefaultHoldInterval))
	defer t.Stop()
	for {
		h.HoldAll(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// HoldAll takes the next steps of every release the broker holds, in the
// order of the projects' names, and forgets a deleted placement once
// DeletedKept passed.
func (h *Handlers) HoldAll(ctx context.Context) {
	all, err := h.Store.All(ctx)
	if err != nil {
		h.Log.Warnf("Not looking at the released projects: %v", err)
		return
	}
	projects := make([]string, 0, len(all))
	for project := range all {
		projects = append(projects, project)
	}
	sort.Strings(projects)
	now := h.now()
	for _, project := range projects {
		if ctx.Err() != nil {
			return
		}
		p := all[project]
		switch {
		case p.HoldsRoot():
			if err := h.holdRelease(ctx, project, p); err != nil {
				h.Log.Warnf("Could not hold the release of project %s: %v", project, err)
			}
		case p.Purpose == delegation.PurposeRelease && !p.DeletedAt.IsZero() && now.Sub(p.DeletedAt) > DeletedKept:
			if err := h.Store.Delete(ctx, project, p.Generation); err != nil {
				h.Log.Warnf("Could not forget the deleted placement of project %s: %v", project, err)
			}
		}
	}
}
