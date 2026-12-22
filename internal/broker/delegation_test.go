// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// clock is a time the test moves.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// widgets is a kind a delegation record may ask for in these tests, for the
// broker of this release makes none.
var widgets = schema.GroupVersionResource{Group: "example.com", Version: "v1", Resource: "widgets"}

const widgetKind = "Widget"

// TestClaimMakesNoAgent runs a claim and a newer claim against a real
// kube-apiserver. Each makes a root and reports the placement READY with no
// wait for a project agent, and none is made, also when an older console
// asks for one.
func TestClaimMakesNoAgent(t *testing.T) {
	w := newWorld(t)
	ctx := t.Context()
	w.setPolicy(map[string]any{"allowedDomains": []any{"example.com"}, "hold": "720h"})
	const project = "agentless"
	w.namespace(project)
	h, sub := w.handlers(true)

	ready := func(generation int64) {
		t.Helper()
		if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", generation, nil)); err != nil {
			t.Fatal(err)
		}
		w.setRootStatus(project, "ACTIVE", map[string]any{"type": "Ready", "status": "True"})
		h.rootChanged(ctx, w.root(project))
		if r := wantReports(t, sub, project, generation, consolev1.Placement_STATE_READY, consolev1.Placement_REASON_UNSPECIFIED); r.GetMessage() != "" {
			t.Fatalf("a ready placement is reported with %q", r.GetMessage())
		}
	}
	refused := func() {
		t.Helper()
		before := len(w.backend.requests())
		if err := h.HandleDelegation(ctx, w.objectRecord(project, "ann@example.com", AgentResourceVersion.GroupVersion(), AgentKind, AgentName)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		if len(a) == 0 || a[len(a)-1].GetState() != delegationv1.Answer_STATE_REFUSED ||
			a[len(a)-1].GetReason() != delegationv1.Answer_REASON_OBJECT_MISMATCH || a[len(a)-1].GetMessage() != wordsOtherKind {
			t.Fatalf("answers %v, want the HolosAgent refused last", a)
		}
		if n := len(w.backend.requests()); n != before {
			t.Fatalf("the Backend got %d requests for a HolosAgent", n-before)
		}
		if w.agentExists(project) {
			t.Fatal("the project has an agent")
		}
	}

	ready(1)
	if got := w.backend.requests(); len(got) != 1 {
		t.Fatalf("the Backend got %+v, want the root alone", got)
	}
	refused()

	ready(2)
	refused()
}

// TestDelegationWritesAContract checks the path of a delegation record for a
// kind the broker makes: the object waits for the root, then it is written
// as the person, through the Backend.
func TestDelegationWritesAContract(t *testing.T) {
	w := newWorld(t)
	ctx := t.Context()
	w.setPolicy(map[string]any{"allowedDomains": []any{"example.com"}, "hold": "720h"})
	const project = "contracts"
	w.namespace(project)
	w.nsRole(project, "widget-owner", rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "Group", Name: "/projects/" + project + "/roles/owner"},
		rbacv1.PolicyRule{APIGroups: []string{widgets.Group}, Resources: []string{widgets.Resource}, Verbs: []string{"get", "create", "patch"}})
	h, sub := w.handlers(true)
	h.Contracts = []schema.GroupKind{{Group: widgets.Group, Kind: widgetKind}}
	widget := func(project string) Record {
		return w.objectRecord(project, "ann@example.com", widgets.GroupVersion(), widgetKind, "one")
	}

	if err := h.HandleDelegation(ctx, widget("unclaimed")); err == nil {
		t.Fatal("a record for a project the broker holds no claim of was not retried")
	}
	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	if err := h.HandleDelegation(ctx, widget(project)); err == nil || !strings.Contains(err.Error(), "waits for its root") {
		t.Fatalf("HandleDelegation before the root is ready = %v, want a wait", err)
	}
	w.setRootStatus(project, "ACTIVE", map[string]any{"type": "Ready", "status": "True"})
	before := len(w.backend.requests())
	if err := h.HandleDelegation(ctx, widget(project)); err != nil {
		t.Fatal(err)
	}
	if reqs := w.backend.requests(); len(reqs) != before+1 || reqs[len(reqs)-1].Method != "PATCH" {
		t.Fatalf("Backend requests %v, want one PATCH", reqs[before:])
	}
	if _, err := w.adminDyn.Resource(widgets).Namespace(project).Get(ctx, "one", metav1.GetOptions{}); err != nil {
		t.Fatalf("the object was not written: %v", err)
	}
	if a := sub.answers(t); len(a) == 0 || a[len(a)-1].GetState() != delegationv1.Answer_STATE_APPLIED {
		t.Fatalf("answers %v, want APPLIED last", a)
	}
}

// objectRecord is the delegation record of one object of project, as the
// console writes it for the person of email.
func (w *world) objectRecord(project, email string, gv schema.GroupVersion, kind, name string) Record {
	t := w.t
	t.Helper()
	c := delegation.Claims{
		Issuer: testIssuer, Audience: testAudience, Subject: "user_" + strings.Split(email, "@")[0], Email: email, EmailVerified: true,
		Groups:    []string{"/projects/" + project + "/roles/owner"},
		Purpose:   delegation.PurposeContractWrite,
		ObjectRef: delegation.ObjectRef{Project: project, Placement: testPlacement, APIGroup: gv.Group, Kind: kind, Name: name},
	}
	c.SetRequestID(newRequestID(t))
	c.SetIssueTime(time.Now())
	st, err := structpb.NewStruct(map[string]any{
		"apiVersion": gv.String(), "kind": kind,
		"metadata": map[string]any{"name": name, "namespace": project},
		"spec":     map[string]any{},
	})
	if err != nil {
		t.Fatal(err)
	}
	key, err := c.Key()
	if err != nil {
		t.Fatal(err)
	}
	b, err := protojson.Marshal(&delegationv1.Envelope{Record: sign(t, c, w.key), Instance: st})
	if err != nil {
		t.Fatal(err)
	}
	return Record{Key: key, Value: b, Revision: 1}
}

// namespace makes the namespace KRO makes from a root.
func (w *world) namespace(name string) {
	w.t.Helper()
	if _, err := w.adminCS.CoreV1().Namespaces().Create(w.t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}, metav1.CreateOptions{}); err != nil {
		w.t.Fatal(err)
	}
}

func (w *world) agentExists(project string) bool {
	_, err := w.adminDyn.Resource(AgentResourceVersion).Namespace(project).Get(w.t.Context(), AgentName, metav1.GetOptions{})
	return err == nil
}

// nsRole makes a Role in namespace with rules, bound to subject.
func (w *world) nsRole(namespace, name string, subject rbacv1.Subject, rules ...rbacv1.PolicyRule) {
	t, ctx := w.t, w.t.Context()
	rbac := w.adminCS.RbacV1()
	if _, err := rbac.Roles(namespace).Create(ctx, &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: rules}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := rbac.RoleBindings(namespace).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
		Subjects:   []rbacv1.Subject{subject},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func widgetCRD() *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: widgets.Resource + "." + widgets.Group},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: widgets.Group,
			Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Kind: widgetKind, ListKind: widgetKind + "List", Plural: widgets.Resource, Singular: "widget"},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name: widgets.Version, Served: true, Storage: true, Schema: openSchema(),
			}},
		},
	}
}

func agentCRD() *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: AgentResource + "." + AgentGroup},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: AgentGroup,
			Scope: apiextensionsv1.NamespaceScoped,
			Names: apiextensionsv1.CustomResourceDefinitionNames{Kind: AgentKind, ListKind: AgentKind + "List", Plural: AgentResource, Singular: "holosagent"},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{
				Name: AgentVersion, Served: true, Storage: true, Schema: openSchema(),
			}},
		},
	}
}
