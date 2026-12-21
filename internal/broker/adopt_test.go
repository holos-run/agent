// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"
	"os"
	"strings"
	"testing"

	jose "github.com/go-jose/go-jose/v4"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// TestAdoptionAgainstAPIServer runs claims that may adopt a namespace
// against a real kube-apiserver, with the broker's rights and an admission
// policy that refuses the label on a reserved name, as the distro's does.
func TestAdoptionAgainstAPIServer(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("no kube-apiserver: set KUBEBUILDER_ASSETS, as CI does with setup-envtest")
	}
	w := newWorld(t)
	ctx := t.Context()
	w.setPolicy(map[string]any{"allowedDomains": []any{"example.com"}})
	w.grantAdoptionRights()
	w.reserveName("platform-dns")
	const ann = "ann@example.com"

	namespace := func(t *testing.T, name string, meta metav1.ObjectMeta) *corev1.Namespace {
		t.Helper()
		meta.Name = name
		ns, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: meta}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return ns
	}
	marker := func(t *testing.T, project, value string) {
		t.Helper()
		if _, err := w.adminCS.CoreV1().ConfigMaps(project).Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: delegation.AdoptionConfigMap},
			Data:       map[string]string{delegation.AdoptionPlacementKey: value},
		}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	get := func(t *testing.T, name string) *corev1.Namespace {
		t.Helper()
		ns, err := w.adminCS.CoreV1().Namespaces().Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return ns
	}
	claim := func(t *testing.T, h *Handlers, project string, gen int64) {
		t.Helper()
		if err := h.HandlePlacement(ctx, w.adoptRecord(project, ann, gen)); err != nil {
			t.Fatal(err)
		}
	}
	// unchanged checks that a refused adoption changed nothing on the
	// cluster, and that the broker holds no claim of the project.
	unchanged := func(t *testing.T, h *Handlers, before *corev1.Namespace) {
		t.Helper()
		if after := get(t, before.Name); after.ResourceVersion != before.ResourceVersion {
			t.Fatalf("the refusal changed the namespace: %+v", after.ObjectMeta)
		}
		if w.rootExists(before.Name) {
			t.Fatal("the refused claim made a root")
		}
		if p, ok, err := h.Store.Get(ctx, before.Name); err != nil || ok {
			t.Fatalf("the store holds the refused claim: %+v, %v", p, err)
		}
	}

	t.Run("no namespace of the name", func(t *testing.T) {
		h, sub := w.handlers(true)
		claim(t, h, "fresh", 1)
		if !w.rootExists("fresh") {
			t.Fatal("the claim made no root")
		}
		wantReports(t, sub, "fresh", 1, consolev1.Placement_STATE_PENDING_BROKER, consolev1.Placement_REASON_ROOT_NOT_READY)
	})

	t.Run("proof missing, then made", func(t *testing.T) {
		h, sub := w.handlers(true)
		before := namespace(t, "checkout", metav1.ObjectMeta{Labels: map[string]string{"team": "pay"}})
		claim(t, h, "checkout", 1)
		r := wantReports(t, sub, "checkout", 1, consolev1.Placement_STATE_REFUSED, consolev1.Placement_REASON_ADOPTION_PROOF_MISSING)
		if cmd := delegation.AdoptionCommand("checkout", testPlacement); !strings.Contains(r.GetMessage(), cmd) {
			t.Fatalf("the message %q does not give the command %q", r.GetMessage(), cmd)
		}
		unchanged(t, h, before)

		marker(t, "checkout", delegation.AdoptionPlacement("checkout", testPlacement))
		claim(t, h, "checkout", 2)
		ns := get(t, "checkout")
		if ns.Labels[AdoptLabel] != "checkout" || ns.Labels["team"] != "pay" || ns.UID != before.UID {
			t.Fatalf("the adopted namespace is %+v", ns.ObjectMeta)
		}
		if !w.rootExists("checkout") {
			t.Fatal("the adoption made no root")
		}
		if p, ok, err := h.Store.Get(ctx, "checkout"); err != nil || !ok || !p.Live() || p.Generation != 2 {
			t.Fatalf("the store holds %+v, %v, %v", p, ok, err)
		}
	})

	t.Run("a marker of another placement", func(t *testing.T) {
		h, sub := w.handlers(true)
		before := namespace(t, "ledger", metav1.ObjectMeta{})
		marker(t, "ledger", delegation.AdoptionPlacement("ledger", "prod-west"))
		claim(t, h, "ledger", 1)
		wantReports(t, sub, "ledger", 1, consolev1.Placement_STATE_REFUSED, consolev1.Placement_REASON_ADOPTION_PROOF_MISSING)
		unchanged(t, h, before)
	})

	for _, tt := range []struct {
		name, project string
		meta          metav1.ObjectMeta
		want          string
	}{
		{"tracked by Argo CD", "tracked", metav1.ObjectMeta{Annotations: map[string]string{argocdTracking: "x:/Namespace:x/tracked"}}, "Argo CD tracks it"},
		{"owned by a KRO instance", "owned", metav1.ObjectMeta{Labels: map[string]string{kroApplySet: "applyset-x"}}, "another KRO instance owns it"},
		{"reserved by admission", "platform-dns", metav1.ObjectMeta{}, "a reserved name"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h, sub := w.handlers(true)
			before := namespace(t, tt.project, tt.meta)
			// Even with the marker in place.
			marker(t, tt.project, delegation.AdoptionPlacement(tt.project, testPlacement))
			claim(t, h, tt.project, 1)
			r := wantReports(t, sub, tt.project, 1, consolev1.Placement_STATE_REFUSED, consolev1.Placement_REASON_NAMESPACE_NOT_ADOPTABLE)
			if !strings.Contains(r.GetMessage(), tt.want) {
				t.Fatalf("the message is %q, want %q in it", r.GetMessage(), tt.want)
			}
			unchanged(t, h, before)
		})
	}

	t.Run("the cluster refuses the root", func(t *testing.T) {
		h, sub := w.handlers(true)
		namespace(t, "taken", metav1.ObjectMeta{})
		marker(t, "taken", delegation.AdoptionPlacement("taken", testPlacement))
		w.createRoot("taken", "bob@example.com")
		claim(t, h, "taken", 1)
		wantReports(t, sub, "taken", 1, consolev1.Placement_STATE_REFUSED, consolev1.Placement_REASON_NAME_RESERVED)
		if v, ok := get(t, "taken").Labels[AdoptLabel]; ok {
			t.Fatalf("the namespace keeps the label %q after the refusal", v)
		}
	})

	t.Run("a namespace its root made", func(t *testing.T) {
		h, _ := w.handlers(true)
		before := namespace(t, "again", metav1.ObjectMeta{Labels: map[string]string{RootNamespaceLabel: "again", kroApplySet: "applyset-y"}})
		w.createRoot("again", ann)
		claim(t, h, "again", 3)
		if after := get(t, "again"); after.ResourceVersion != before.ResourceVersion {
			t.Fatalf("the broker changed the namespace of a root: %+v", after.ObjectMeta)
		}
		if p, _, _ := h.Store.Get(ctx, "again"); !p.Live() {
			t.Fatalf("the store holds %+v, want a live claim", p)
		}
	})

	t.Run("a plain claim adopts nothing", func(t *testing.T) {
		h, _ := w.handlers(true)
		before := namespace(t, "plain", metav1.ObjectMeta{})
		marker(t, "plain", delegation.AdoptionPlacement("plain", testPlacement))
		if err := h.HandlePlacement(ctx, w.claimRecord("plain", ann, 1, nil)); err != nil {
			t.Fatal(err)
		}
		if after := get(t, "plain"); after.ResourceVersion != before.ResourceVersion {
			t.Fatalf("a plain claim changed the namespace: %+v", after.ObjectMeta)
		}
	})

	t.Run("a namespace that changed since it was read", func(t *testing.T) {
		h, _ := w.handlers(true)
		namespace(t, "moved", metav1.ObjectMeta{})
		u, err := h.Dynamic.Resource(namespaceResource).Get(ctx, "moved", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.adminCS.CoreV1().Namespaces().Patch(ctx, "moved", types.MergePatchType, []byte(`{"metadata":{"labels":{"a":"b"}}}`), metav1.PatchOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := h.markNamespace(ctx, u, true, false); !apierrors.IsConflict(err) {
			t.Fatalf("mark a namespace that changed: %v, want a conflict", err)
		}
	})
}

// adoptRecord is the placement record of a claim an owner confirmed, which
// may adopt the project's namespace.
func (w *world) adoptRecord(project, email string, gen int64) Record {
	return w.claimRecord(project, email, gen, func(c *delegation.Claims) jose.JSONWebKey {
		c.Adopt = true
		return w.key
	})
}

// grantAdoptionRights gives the broker the rights the distro gives it for
// adoption: get and patch on namespaces, which admission holds to the one
// label, and get on the marker ConfigMap by its name.
func (w *world) grantAdoptionRights() {
	w.clusterRole("holos-broker-adopt", rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser},
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"namespaces"}, Verbs: []string{"get", "patch"}},
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{delegation.AdoptionConfigMap}, Verbs: []string{"get"}})
}

// reserveName refuses the broker's label on a namespace of name, as the
// distro's holos-broker-namespace-label does for the platform's names.
func (w *world) reserveName(name string) {
	t, ctx := w.t, w.t.Context()
	adm := w.adminCS.AdmissionregistrationV1()
	if _, err := adm.ValidatingAdmissionPolicies().Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "namespace-label"},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			MatchConstraints: &admissionregistrationv1.MatchResources{ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
				RuleWithOperations: admissionregistrationv1.RuleWithOperations{
					Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Update},
					Rule:       admissionregistrationv1.Rule{APIGroups: []string{""}, APIVersions: []string{"*"}, Resources: []string{"namespaces"}},
				},
			}}},
			Validations: []admissionregistrationv1.Validation{{
				Expression: fmt.Sprintf("!(request.name in ['%s', 'reserved-probe']) || !('%s' in object.metadata.?labels.orValue({}))", name, AdoptLabel),
				Message:    "a reserved name",
				Reason:     ptr(metav1.StatusReasonForbidden),
			}},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := adm.ValidatingAdmissionPolicyBindings().Create(ctx, &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "namespace-label"},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{
			PolicyName:        "namespace-label",
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "reserved-probe"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the label policy loaded", func() bool {
		_, err := w.adminCS.CoreV1().Namespaces().Patch(ctx, "reserved-probe", types.MergePatchType,
			[]byte(`{"metadata":{"labels":{"`+AdoptLabel+`":"reserved-probe"}}}`), metav1.PatchOptions{DryRun: []string{metav1.DryRunAll}})
		return apierrors.IsForbidden(err)
	})
}
