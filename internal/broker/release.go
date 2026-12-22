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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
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

// The intervals of the holds.
const (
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
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH,
			fmt.Sprintf("the release is for project %s, and sits at the key of project %s", c.Project, project))
	}
	if id := h.clusterID(); id != "" && c.Placement != id {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH,
			fmt.Sprintf("the release is for placement %s, and this cluster is %s", c.Placement, id))
	}

	held, _, err := h.Store.Get(ctx, project)
	if err != nil {
		return err
	}
	apply, err := c.CheckPlacementChange(held.Generation, held.Purpose)
	switch {
	case errors.Is(err, delegation.ErrCounterStale):
		return h.refuseRecord(c, delegationv1.Answer_REASON_COUNTER_STALE, err.Error())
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
// RELEASED, deletes the root once the hold ended, and reports DELETED
// once the namespace is gone. It does nothing for a placement that is
// not a release.
func (h *Handlers) holdRelease(ctx context.Context, project string, p Placement) error {
	if p.Purpose != delegation.PurposeRelease {
		return nil
	}
	if !p.HoldsRoot() {
		return h.report(project, p, consolev1.Placement_STATE_DELETED, consolev1.Placement_REASON_RELEASED_BY_USER,
			fmt.Sprintf("the project is released, and the broker holds no namespace of it on the cluster since %s", p.DeletedAt.Format(releaseTimeFormat)), p.DeletedAt, nil)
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
	if err := h.report(project, p, consolev1.Placement_STATE_RELEASED, consolev1.Placement_REASON_RELEASED_BY_USER,
		fmt.Sprintf("everyone's access to namespace %s is cut, its workloads keep running, and the broker deletes it at %s unless the project is claimed again first",
			project, p.DeleteAt.Format(releaseTimeFormat)), p.DeleteAt, nil); err != nil {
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

// whenGone reports DELETED once the namespace of a released project's
// root is gone, and holds the placement as deleted.
func (h *Handlers) whenGone(ctx context.Context, project string, p Placement) error {
	_, err := h.Dynamic.Resource(namespaceResource).Get(ctx, project, metav1.GetOptions{})
	switch {
	case err == nil:
		// KRO deletes it; the holds look again.
		return nil
	case !apierrors.IsNotFound(err):
		return fmt.Errorf("read the namespace %s: %w", project, err)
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

// revive clears the release of a project the broker released and has not
// deleted, for a claim of it: KRO renders the owners' access again, and
// the broker seeds a fresh agent once the console asks for it. It returns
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
