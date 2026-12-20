// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/enroll"
	"github.com/holos-run/agent/internal/status"
)

// fakeMinter mints numbered tokens, or refuses with err.
type fakeMinter struct {
	mu    sync.Mutex
	now   func() time.Time
	err   error
	calls []string
}

func (m *fakeMinter) MintSeedToken(_ context.Context, project, placement string) (SeedToken, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, project+"/"+placement)
	if m.err != nil {
		return SeedToken{}, m.err
	}
	n := len(m.calls)
	return SeedToken{ID: fmt.Sprintf("token-%d", n), JWT: fmt.Sprintf("jwt-%d", n), Expires: m.now().Add(10 * time.Minute)}, nil
}

func (m *fakeMinter) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.calls)
}

func (m *fakeMinter) refuse(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.err = err
}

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

// TestSeedingAgainstAPIServer runs the writing of a claim's HolosAgent and
// the seeding of its Secret against a real kube-apiserver: the agent is
// written as the person, through the fake Backend, once the root is
// ready; a token is minted and written once and not again while it
// lives; another after it expires; none once the agent enrolled; and a
// refusal of the console is reported with the placement.
func TestSeedingAgainstAPIServer(t *testing.T) {
	w := newWorld(t)
	ctx := t.Context()
	w.setPolicy(map[string]any{"allowedDomains": []any{"example.com"}, "hold": "720h"})
	const project = "seeded"

	// The person's rights in the namespace KRO makes, and the broker's
	// seeding rights there, as the root composition renders them.
	if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: project}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	w.nsRole(project, "agent-owner", rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "Group", Name: "/projects/" + project + "/roles/owner"},
		rbacv1.PolicyRule{APIGroups: []string{AgentGroup}, Resources: []string{AgentResource}, Verbs: []string{"get", "create", "patch"}})
	w.nsRole(project, "holos-broker-seed", rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser},
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{enroll.SecretName}, Verbs: []string{"create", "patch"}},
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"configmaps"}, ResourceNames: []string{status.ConfigMapName}, Verbs: []string{"get"}})

	now := &clock{t: time.Now()}
	minter := &fakeMinter{now: now.Now}
	h, sub := w.handlers(true)
	h.Now = now.Now
	h.Seed = &Seeding{Minter: minter, Client: w.cs}

	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	agent := w.agentRecord(project, "ann@example.com", nil)

	// The root is not ready: the agent waits, and nothing is written.
	if err := h.HandleDelegation(ctx, agent); err == nil || !strings.Contains(err.Error(), "waits for its root") {
		t.Fatalf("HandleDelegation before the root is ready = %v, want a wait", err)
	}
	if w.agentExists(project) {
		t.Fatal("the agent was written before the root was ready")
	}

	w.setRootStatus(project, "ACTIVE", map[string]any{"type": "Ready", "status": "True"})
	before := len(w.backend.requests())
	if err := h.HandleDelegation(ctx, agent); err != nil {
		t.Fatal(err)
	}
	reqs := w.backend.requests()
	if len(reqs) != before+1 || reqs[len(reqs)-1].Method != "PATCH" {
		t.Fatalf("Backend requests %v, want one PATCH", reqs[before:])
	}
	if !w.agentExists(project) {
		t.Fatal("the agent was not written")
	}
	if a := sub.answers(t); len(a) == 0 || a[len(a)-1].GetState() != delegationv1.Answer_STATE_APPLIED {
		t.Fatalf("answers %v, want APPLIED last", a)
	}
	if p, _, _ := h.Store.Get(ctx, project); !p.Agent.Written {
		t.Fatalf("the store holds %+v, want the agent written", p.Agent)
	}
	// Signed again, the record is answered and not written again.
	if err := h.HandleDelegation(ctx, w.agentRecord(project, "ann@example.com", nil)); err != nil {
		t.Fatal(err)
	}
	if n := len(w.backend.requests()); n != before+1 {
		t.Fatal("a replay wrote the agent again")
	}

	// A token is minted and written once, and not again while it lives.
	h.SeedAll(ctx)
	h.SeedAll(ctx)
	if n := minter.count(); n != 1 {
		t.Fatalf("minted %d tokens, want 1", n)
	}
	w.wantSecret(project, "token-1", "jwt-1")

	// After it expires, and the backoff, another.
	now.Add(10*time.Minute + DefaultSeedBackoff + time.Second)
	h.SeedAll(ctx)
	if n := minter.count(); n != 2 {
		t.Fatalf("minted %d tokens after the first expired, want 2", n)
	}
	w.wantSecret(project, "token-2", "jwt-2")

	// A refusal of the console is reported with the ready placement.
	minter.refuse(fmt.Errorf("%w: the placement has an ACTIVE token an owner created", ErrSeedRefused))
	now.Add(time.Hour)
	h.SeedAll(ctx)
	r := sub.reports(t)
	if len(r) == 0 || r[len(r)-1].GetState() != consolev1.Placement_STATE_READY || !strings.Contains(r[len(r)-1].GetMessage(), "an owner created") {
		t.Fatalf("reports %v, want READY naming the refusal last", r)
	}
	// It is asked again after the backoff, not before.
	n := minter.count()
	h.SeedAll(ctx)
	if minter.count() != n {
		t.Fatal("asked again before the backoff")
	}

	// Once the agent reports Enrolled, the broker seeds no more, and the
	// message is cleared.
	minter.refuse(nil)
	w.agentStatus(project, status.True)
	now.Add(2 * time.Hour)
	h.SeedAll(ctx)
	h.SeedAll(ctx)
	if minter.count() != n {
		t.Fatal("seeded an agent that enrolled")
	}
	if p, _, _ := h.Store.Get(ctx, project); !p.Agent.Enrolled || p.Agent.Message != "" {
		t.Fatalf("the store holds %+v, want enrolled with no message", p.Agent)
	}
	if r := sub.reports(t); r[len(r)-1].GetMessage() != "" {
		t.Fatalf("the last report says %q, want nothing", r[len(r)-1].GetMessage())
	}

	// A claim again with a higher counter starts the seeding afresh. Its
	// record is signed now, so the broker reads the time again.
	h.Now = nil
	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 2, nil)); err != nil {
		t.Fatal(err)
	}
	if p, _, _ := h.Store.Get(ctx, project); p.Agent != (AgentSeed{}) {
		r := sub.reports(t)
		t.Fatalf("a new claim holds seeding %+v; last report %v", p.Agent, r[len(r)-1])
	}
}

// TestDelegationRefusals checks that the broker refuses a delegation
// record for any object but the project agent, and one for a project it
// does not hold a live claim of.
func TestDelegationRefusals(t *testing.T) {
	w := newWorld(t)
	ctx := t.Context()
	h, sub := w.handlers(true)

	if err := h.HandleDelegation(ctx, w.agentRecord("unclaimed", "ann@example.com", nil)); err == nil {
		t.Fatal("an agent of a project the broker holds no claim of was not retried")
	}
	other := w.agentRecord("unclaimed", "ann@example.com", func(c *delegation.Claims, inst map[string]any) {
		c.APIGroup, c.Kind, c.Name = "example.com", "Widget", "evil"
		inst["apiVersion"], inst["kind"] = "example.com/v1", "Widget"
		inst["metadata"].(map[string]any)["name"] = "evil"
	})
	if err := h.HandleDelegation(ctx, other); err != nil {
		t.Fatal(err)
	}
	a := sub.answers(t)
	if len(a) != 1 || a[0].GetState() != delegationv1.Answer_STATE_REFUSED || a[0].GetReason() != delegationv1.Answer_REASON_OBJECT_MISMATCH {
		t.Fatalf("answers %v, want one refused with OBJECT_MISMATCH", a)
	}
}

// agentRecord is the delegation record of the project agent of project,
// as the console writes it with a claim, with mutate, if not nil,
// changing the record and the instance.
func (w *world) agentRecord(project, email string, mutate func(*delegation.Claims, map[string]any)) Record {
	t := w.t
	t.Helper()
	c := delegation.Claims{
		Issuer: testIssuer, Audience: testAudience, Subject: "user_" + strings.Split(email, "@")[0], Email: email, EmailVerified: true,
		Groups:    []string{"/projects/" + project + "/roles/owner"},
		Purpose:   delegation.PurposeContractWrite,
		ObjectRef: delegation.ObjectRef{Project: project, Placement: testPlacement, APIGroup: AgentGroup, Kind: AgentKind, Name: AgentName},
	}
	c.SetRequestID(newRequestID(t))
	c.SetIssueTime(time.Now())
	inst := map[string]any{
		"apiVersion": AgentGroup + "/" + AgentVersion, "kind": AgentKind,
		"metadata": map[string]any{"name": AgentName, "namespace": project},
		"spec":     map[string]any{},
	}
	if mutate != nil {
		mutate(&c, inst)
	}
	st, err := structpb.NewStruct(inst)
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

// wantSecret checks the provisioning Secret of project.
func (w *world) wantSecret(project, id, jwt string) {
	w.t.Helper()
	s, err := w.adminCS.CoreV1().Secrets(project).Get(w.t.Context(), enroll.SecretName, metav1.GetOptions{})
	if err != nil {
		w.t.Fatal(err)
	}
	if string(s.Data[enroll.TokenIDKey]) != id || string(s.Data[enroll.TokenKey]) != jwt {
		w.t.Fatalf("the Secret holds %s/%s, want %s/%s", s.Data[enroll.TokenIDKey], s.Data[enroll.TokenKey], id, jwt)
	}
}

// agentStatus writes the agent's status ConfigMap with Enrolled as st.
func (w *world) agentStatus(project string, st status.ConditionStatus) {
	w.t.Helper()
	b, _ := json.Marshal(status.Status{Conditions: []status.Condition{{Type: status.Enrolled, Status: st, Reason: "Test"}}})
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: status.ConfigMapName, Namespace: project}, Data: map[string]string{status.Key: string(b)}}
	_, err := w.adminCS.CoreV1().ConfigMaps(project).Create(w.t.Context(), cm, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		_, err = w.adminCS.CoreV1().ConfigMaps(project).Update(w.t.Context(), cm, metav1.UpdateOptions{})
	}
	if err != nil {
		w.t.Fatal(err)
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
