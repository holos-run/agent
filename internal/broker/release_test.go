// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// TestReleaseAgainstAPIServer runs a release, a claim again before the
// hold ends, a second release, the end of its hold and the namespace's
// end against a real kube-apiserver; and a release of a project whose
// claim the broker refused, which touches no root.
func TestReleaseAgainstAPIServer(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("no kube-apiserver: set KUBEBUILDER_ASSETS, as CI does with setup-envtest")
	}
	w := newWorld(t)
	ctx := t.Context()
	w.setPolicy(map[string]any{"allowedDomains": []any{"example.com"}, "hold": "1h"})
	w.grantReleaseRights()
	const project = "released"
	if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: project}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	// The seeding role, a ClusterRole each root binds to the broker in its
	// namespace, which a release must not take from the broker.
	if _, err := w.adminCS.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "holos-broker-seed"}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"rolebindings"}, Verbs: []string{"list", "delete"}},
		{APIGroups: []string{AgentGroup}, Resources: []string{AgentResource}, ResourceNames: []string{AgentName}, Verbs: []string{"delete"}},
	}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	now := &clock{t: time.Now().UTC().Truncate(time.Second)}
	h, sub := w.handlers(true)
	h.Now = now.Now
	h.SitesNamespace = sitesNS
	w.makeSitesSecrets(project, "other")

	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	w.makeGranted(project)
	w.makeAccess(project)

	// A namespace KRO has not marked as released holds the report back:
	// nothing says RELEASED while people could still grant themselves
	// access. The platform's own access is cut already.
	h.LockWait = time.Millisecond
	w.mark(project, map[string]string{RootLabel: project, ReleasedLabel: "false"})
	if err := h.HandlePlacement(ctx, w.releaseRecord(project, "bob@example.com", 2)); err == nil || !strings.Contains(err.Error(), "is not marked") {
		t.Fatalf("a release in a namespace not marked: %v, want it to fail", err)
	}
	w.wantAccessCut(project)
	if r := sub.reports(t); r[len(r)-1].GetState() == consolev1.Placement_STATE_RELEASED {
		t.Fatal("RELEASED reported before the namespace was marked")
	}
	w.mark(project, map[string]string{ReleasedLabel: "true"})

	// The release stamps the root, cuts access and reports RELEASED with
	// the end of the hold.
	release := w.releaseRecord(project, "bob@example.com", 2)
	if err := h.HandlePlacement(ctx, release); err != nil {
		t.Fatal(err)
	}
	deleteAt := now.Now().Add(time.Hour)
	w.wantStamp(project, now.Now(), "bob@example.com", deleteAt)
	w.wantAccessCut(project)
	w.wantGrantedCut(project)
	r := wantReports(t, sub, project, 2, consolev1.Placement_STATE_RELEASED, consolev1.Placement_REASON_RELEASED_BY_USER)
	if !r.GetPurgeTime().AsTime().Equal(deleteAt) {
		t.Fatalf("RELEASED with purge time %v, want %v", r.GetPurgeTime().AsTime(), deleteAt)
	}
	if p, _, _ := h.Store.Get(ctx, project); p.Live() || !p.HoldsRoot() {
		t.Fatalf("the store holds %+v, want a release of the root", p)
	}

	// The same release again reports nothing new, and the claim it
	// replaced is refused as stale.
	n := len(sub.reports(t))
	if err := h.HandlePlacement(ctx, release); err != nil {
		t.Fatal(err)
	}
	if len(sub.reports(t)) != n {
		t.Fatal("a replayed release was reported again")
	}
	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	if a := sub.answers(t); len(a) == 0 || a[len(a)-1].GetReason() != delegationv1.Answer_REASON_COUNTER_STALE {
		t.Fatalf("answers %v, want the old claim refused COUNTER_STALE", a)
	}

	// A claim before the hold ends clears the release from the root, and
	// makes no root.
	before := len(w.backend.requests())
	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 3, nil)); err != nil {
		t.Fatal(err)
	}
	if len(w.backend.requests()) != before {
		t.Fatal("the claim again made the root again")
	}
	spec, _, _ := unstructured.NestedMap(w.root(project).Object, "spec")
	for _, f := range []string{ReleasedAtField, ReleasedByField, DeleteAtField} {
		if _, ok := spec[f]; ok {
			t.Fatalf("the root claimed again still holds %s: %v", f, spec)
		}
	}
	wantReports(t, sub, project, 3, consolev1.Placement_STATE_PENDING_BROKER, consolev1.Placement_REASON_ROOT_NOT_READY)
	if p, _, _ := h.Store.Get(ctx, project); !p.Live() || p.Generation != 3 {
		t.Fatalf("the store holds %+v, want the live claim 3", p)
	}

	// Released again; the hold ends, and the broker deletes the root.
	if w.agentExists(project) {
		t.Fatal("a claim after a release brought the project agent back")
	}
	w.makeAccess(project)
	now.Add(time.Minute)
	if err := h.HandlePlacement(ctx, w.releaseRecord(project, "ann@example.com", 4)); err != nil {
		t.Fatal(err)
	}
	w.wantAccessCut(project)
	now.Add(time.Hour + time.Second)
	h.HoldAll(ctx)
	if w.rootExists(project) {
		t.Fatal("the root outlived its hold")
	}
	// The namespace is still there: nothing is reported DELETED.
	if r := sub.reports(t); r[len(r)-1].GetState() == consolev1.Placement_STATE_DELETED {
		t.Fatal("DELETED reported while the namespace exists")
	}
	if !w.sitesSecretExists(project) {
		t.Fatal("the certificate's Secret was deleted while the namespace exists")
	}
	w.removeNamespace(project)

	// A project whose certificate's Secret the broker may not delete is not
	// deleted yet.
	h.HoldAll(ctx)
	if r := sub.reports(t); r[len(r)-1].GetState() == consolev1.Placement_STATE_DELETED {
		t.Fatal("DELETED reported while the certificate's Secret is there")
	}
	w.grantSitesSecrets()
	h.HoldAll(ctx)
	if w.sitesSecretExists(project) {
		t.Fatal("the certificate's Secret outlived the project")
	}
	if !w.sitesSecretExists("other") {
		t.Fatal("the Secret of another project's certificate was deleted")
	}
	r = wantReports(t, sub, project, 4, consolev1.Placement_STATE_DELETED, consolev1.Placement_REASON_RELEASED_BY_USER)
	if !r.GetPurgeTime().AsTime().Equal(now.Now()) {
		t.Fatalf("DELETED with purge time %v, want %v", r.GetPurgeTime().AsTime(), now.Now())
	}

	// The tombstone keeps the counter, so no older claim makes the root
	// again.
	if p, ok, _ := h.Store.Get(ctx, project); !ok || p.Generation != 4 || !p.DeletedAt.Equal(now.Now()) || p.HoldsRoot() {
		t.Fatalf("the store holds %+v, %v, want the deleted release 4", p, ok)
	}
	now.Add(DeletedKept + time.Minute)
	h.HoldAll(ctx)
	if _, ok, _ := h.Store.Get(ctx, project); ok {
		t.Fatal("the deleted placement was kept past DeletedKept")
	}

	t.Run("a claim right after the root is gone deletes the old certificate's Secret", func(t *testing.T) {
		const project = "again"
		h, _ := w.handlers(true)
		h.SitesNamespace = sitesNS
		w.makeSitesSecrets(project)
		if err := h.Store.Put(ctx, project, Placement{Placement: testPlacement, Generation: 2, Purpose: delegation.PurposeRelease, Root: true, ReleasedAt: time.Now(), DeleteAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
		if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 3, nil)); err != nil {
			t.Fatal(err)
		}
		if !w.rootExists(project) {
			t.Fatal("the claim made no root")
		}
		if w.sitesSecretExists(project) {
			t.Fatal("the new project got the old one's certificate")
		}
	})

	t.Run("a cluster without static sites deletes no Secret", func(t *testing.T) {
		h, _ := w.handlers(true)
		if err := h.deleteSitesSecret(ctx, "other"); err != nil {
			t.Fatal(err)
		}
		if !w.sitesSecretExists("other") {
			t.Fatal("the broker deleted a Secret with no namespace set")
		}
	})

	t.Run("a namespace that is not the root's keeps its RoleBindings", func(t *testing.T) {
		if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "foreign"}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		w.makeGranted("foreign")
		if err := h.cutGranted(ctx, "foreign"); err != nil {
			t.Fatal(err)
		}
		for name := range granted("foreign") {
			if _, err := w.adminCS.RbacV1().RoleBindings("foreign").Get(ctx, name, metav1.GetOptions{}); err != nil {
				t.Errorf("the RoleBinding %s of a namespace that is not the root's: %v", name, err)
			}
		}
	})

	t.Run("a release of a refused claim touches no root", func(t *testing.T) {
		h, sub := w.handlers(true)
		if err := h.HandlePlacement(ctx, w.claimRecord("taken", "eve@example.org", 1, nil)); err != nil {
			t.Fatal(err)
		}
		wantReports(t, sub, "taken", 1, consolev1.Placement_STATE_REFUSED, consolev1.Placement_REASON_POLICY_DOMAIN)
		w.createRoot("taken", "carol@example.com")
		if err := h.HandlePlacement(ctx, w.releaseRecord("taken", "eve@example.org", 2)); err != nil {
			t.Fatal(err)
		}
		wantReports(t, sub, "taken", 2, consolev1.Placement_STATE_DELETED, consolev1.Placement_REASON_RELEASED_BY_USER)
		spec, _, _ := unstructured.NestedMap(w.root("taken").Object, "spec")
		if _, ok := spec[ReleasedAtField]; ok {
			t.Fatal("the release of a refused claim stamped another's root")
		}
	})
}

// grantReleaseRights gives the broker the rights the distro gives it for
// releases across the cluster: delete on ClusterRoles, which admission
// holds to the writes identity grants, and get on namespaces.
func (w *world) grantReleaseRights() {
	w.clusterRole("project-root-broker-release", rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser},
		rbacv1.PolicyRule{APIGroups: []string{"rbac.authorization.k8s.io"}, Resources: []string{"clusterroles"}, Verbs: []string{"delete"}},
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"namespaces"}, Verbs: []string{"get"}})
}

// sitesNS is the ingress gateway's namespace, which holds the Secrets of the
// certificates of the projects' static sites.
const sitesNS = "ingress"

// makeSitesSecrets makes the Secret that cert-manager makes for the
// certificate of each project's static sites.
func (w *world) makeSitesSecrets(projects ...string) {
	t, ctx := w.t, w.t.Context()
	t.Helper()
	if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: sitesNS}}, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	for _, project := range projects {
		if _, err := w.adminCS.CoreV1().Secrets(sitesNS).Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "sites-project-" + project + "-tls"}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
}

// grantSitesSecrets lets the broker delete Secrets in the ingress gateway's
// namespace, and not read them, as the distro does.
func (w *world) grantSitesSecrets() {
	t, ctx := w.t, w.t.Context()
	t.Helper()
	rbac := w.adminCS.RbacV1()
	const name = "holos-broker-sites"
	if _, err := rbac.Roles(sitesNS).Create(ctx, &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"delete"}},
	}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := rbac.RoleBindings(sitesNS).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the right to delete the certificates' Secrets", func() bool {
		return apierrors.IsNotFound(w.dyn.Resource(secretResource).Namespace(sitesNS).Delete(ctx, "none", metav1.DeleteOptions{}))
	})
}

func (w *world) sitesSecretExists(project string) bool {
	w.t.Helper()
	_, err := w.adminCS.CoreV1().Secrets(sitesNS).Get(w.t.Context(), "sites-project-"+project+"-tls", metav1.GetOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		w.t.Fatal(err)
	}
	return err == nil
}

// accessBindings are the RoleBindings that give a project's people access
// to its namespace, by role group.
func accessBindings(project string) map[string]string {
	return map[string]string{
		project + "-owners":            "owner",
		project + "-editors":           "editor",
		project + "-owners-holos-api":  "owner",
		project + "-editors-holos-api": "editor",
		project + "-viewers-holos-api": "viewer",
	}
}

// makeAccess makes what KRO renders for the people of a root: their
// RoleBindings, the writes identity grant, and a project agent.
func (w *world) makeAccess(project string) {
	t, ctx := w.t, w.t.Context()
	t.Helper()
	rbac := w.adminCS.RbacV1()
	for name, role := range accessBindings(project) {
		if _, err := rbac.RoleBindings(project).Create(ctx, &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "admin"},
			Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "Group", Name: "/projects/" + project + "/roles/" + role}},
		}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := rbac.ClusterRoles().Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "project-root-" + project + "-writes-identity"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	agent := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": AgentGroup + "/" + AgentVersion, "kind": AgentKind,
		"metadata": map[string]any{"name": AgentName, "namespace": project},
		"spec":     map[string]any{},
	}}
	if _, err := w.adminDyn.Resource(AgentResourceVersion).Namespace(project).Create(ctx, agent, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

// wantAccessCut checks that everyone's RoleBindings, the writes identity
// grant and the project agent are gone.
func (w *world) wantAccessCut(project string) {
	t, ctx := w.t, w.t.Context()
	t.Helper()
	for name := range accessBindings(project) {
		if _, err := w.adminCS.RbacV1().RoleBindings(project).Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("the RoleBinding %s: %v, want NotFound", name, err)
		}
	}
	if _, err := w.adminCS.RbacV1().ClusterRoles().Get(ctx, "project-root-"+project+"-writes-identity", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("the writes identity grant: %v, want NotFound", err)
	}
	if w.agentExists(project) {
		t.Fatal("the project agent outlived the release")
	}
}

// mark sets labels of a namespace, as KRO does from the root.
func (w *world) mark(name string, labels map[string]string) {
	w.t.Helper()
	b, err := json.Marshal(map[string]any{"metadata": map[string]any{"labels": labels}})
	if err != nil {
		w.t.Fatal(err)
	}
	if _, err := w.adminCS.CoreV1().Namespaces().Patch(w.t.Context(), name, types.MergePatchType, b, metav1.PatchOptions{}); err != nil {
		w.t.Fatal(err)
	}
}

// granted are RoleBindings of a project's namespace beside the ones that
// give its roles access, by name, and whether a release deletes each.
func granted(project string) map[string]struct {
	role     string
	subjects []rbacv1.Subject
	cut      bool
} {
	user := func(name string) rbacv1.Subject {
		return rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "User", Name: name}
	}
	group := func(name string) rbacv1.Subject {
		return rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "Group", Name: name}
	}
	account := func(ns, name string) rbacv1.Subject {
		return rbacv1.Subject{Kind: "ServiceAccount", Namespace: ns, Name: name}
	}
	type binding = struct {
		role     string
		subjects []rbacv1.Subject
		cut      bool
	}
	return map[string]binding{
		"by-hand":                     {"admin", []rbacv1.Subject{user("oidc:joe@example.com")}, true},
		"by-hand-group":               {"view", []rbacv1.Subject{group("oidc:/projects/other/roles/owner")}, true},
		"everyone":                    {"view", []rbacv1.Subject{group("system:serviceaccounts")}, true},
		"other-project":               {"edit", []rbacv1.Subject{account("other", "ci")}, true},
		"workload-and-human":          {"view", []rbacv1.Subject{account(project, "web"), user("oidc:joe@example.com")}, true},
		"workload":                    {"view", []rbacv1.Subject{account(project, "web")}, false},
		"workloads":                   {"view", []rbacv1.Subject{group("system:serviceaccounts:" + project)}, false},
		"workload-as-user":            {"view", []rbacv1.Subject{user("system:serviceaccount:" + project + ":web")}, false},
		"nobody":                      {"view", nil, false},
		project + "-delegated-writes": {"delegated-writes-contracts", []rbacv1.Subject{account("authenticator", "delegated-writes")}, false},
		project + "-seed":             {"holos-broker-seed", []rbacv1.Subject{user(brokerUser)}, false},
	}
}

func (w *world) makeGranted(project string) {
	w.t.Helper()
	for name, b := range granted(project) {
		if _, err := w.adminCS.RbacV1().RoleBindings(project).Create(w.t.Context(), &rbacv1.RoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: b.role},
			Subjects:   b.subjects,
		}, metav1.CreateOptions{}); err != nil {
			w.t.Fatal(err)
		}
	}
}

// wantGrantedCut checks that a release deleted the RoleBindings that give
// people access and left the ones of the namespace's workloads and of the
// platform.
func (w *world) wantGrantedCut(project string) {
	w.t.Helper()
	for name, b := range granted(project) {
		_, err := w.adminCS.RbacV1().RoleBindings(project).Get(w.t.Context(), name, metav1.GetOptions{})
		if b.cut && !apierrors.IsNotFound(err) || !b.cut && err != nil {
			w.t.Errorf("the RoleBinding %s after a release: %v, want deleted %v", name, err, b.cut)
		}
	}
}

// wantStamp checks the release on the root.
func (w *world) wantStamp(project string, at time.Time, by string, deleteAt time.Time) {
	w.t.Helper()
	spec, _, _ := unstructured.NestedMap(w.root(project).Object, "spec")
	want := map[string]any{
		ReleasedAtField: at.UTC().Format(time.RFC3339),
		ReleasedByField: by,
		DeleteAtField:   deleteAt.UTC().Format(time.RFC3339),
	}
	for k, v := range want {
		if spec[k] != v {
			w.t.Fatalf("the root's %s is %v, want %v", k, spec[k], v)
		}
	}
}

// removeNamespace deletes a namespace and finalizes it, as the namespace
// controller would once it emptied it; envtest runs no controllers.
func (w *world) removeNamespace(name string) {
	t, ctx := w.t, w.t.Context()
	t.Helper()
	ns := w.adminCS.CoreV1().Namespaces()
	if err := ns.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	got, err := ns.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got.Spec.Finalizers = nil
	if _, err := ns.Finalize(ctx, got, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the namespace gone", func() bool {
		_, err := ns.Get(ctx, name, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
}

// releaseRecord is the placement record of a release of project by email,
// as the console writes it.
func (w *world) releaseRecord(project, email string, gen int64) Record {
	t := w.t
	t.Helper()
	c := delegation.Claims{
		Issuer: testIssuer, Audience: testAudience, Subject: "user_release", Email: email, EmailVerified: true,
		Purpose:             delegation.PurposeRelease,
		ObjectRef:           delegation.ObjectRef{Project: project, Placement: testPlacement},
		PlacementGeneration: gen,
	}
	c.SetRequestID(newRequestID(t))
	c.SetIssueTime(time.Now())
	b, err := protojson.Marshal(&consolev1.PlacementRecord{Record: &consolev1.PlacementRecord_Release{Release: &consolev1.ReleaseRecord{
		Record: sign(t, c, w.key),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return Record{Key: PlacementPrefix + project, Value: b, Revision: 1}
}
