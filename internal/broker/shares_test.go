// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
)

func shares(t *testing.T, entries ...string) []delegation.ModelShare {
	t.Helper()
	var out []delegation.ModelShare
	for _, e := range entries {
		s, err := delegation.ParseModelShare(e)
		if err != nil {
			t.Fatal(err)
		}
		s.Setter = "user_1"
		out = append(out, s)
	}
	return delegation.SortModelShares(out)
}

// answeredShares returns what an answer says of the shares: the ones the cluster
// holds, and the others with their reasons.
func answeredShares(a *delegationv1.Answer) (held, refused []string) {
	text := func(m *delegationv1.ModelShare) string {
		return delegation.ModelShare{Kind: m.GetKind(), Name: m.GetName(), Amount: m.GetAmount()}.String() + m.GetSetter()
	}
	for _, m := range a.GetModelShares() {
		held = append(held, text(m))
	}
	for _, r := range a.GetRefusedModelShares() {
		refused = append(refused, text(r.GetShare())+" "+strings.TrimPrefix(r.GetReason().String(), "REASON_"))
	}
	return held, refused
}

// shareEvents returns each line as its event, its app, the amounts and who set it.
func shareEvents(lines []map[string]any) []string {
	var out []string
	for _, m := range lines {
		s := fmt.Sprintf("%s %s/%s", strings.TrimPrefix(m["event.name"].(string), "model_share."), m["client.service.kind"], m["client.service.name"])
		for _, k := range []string{"holos.model_share.from", "holos.model_share.to", "holos.approver"} {
			if v, ok := m[k]; ok {
				s += fmt.Sprintf(" %s=%s", map[string]string{"holos.model_share.from": "from", "holos.model_share.to": "to", "holos.approver": "by"}[k], v)
			}
		}
		out = append(out, s)
	}
	return out
}

const (
	shareAgent = "Agent/answers/2.50"
	// shareWeb sorts before shareWebAPI by the app, and after it as a whole entry.
	shareWeb    = "Workload/web/1.00"
	shareWebAPI = "Workload/web-api/40000.00"
	shareJob    = "CronJob/nightly/1.00"
)

// testRootShares is a part of TestHandlersAgainstAPIServer: the shares of the model
// budget that the owners of a project of the console set.
func (w *world) testRootShares(t *testing.T) {
	ctx := t.Context()
	h, sub := w.handlers(true)
	lines := hostLog(h)
	h.ShareKinds = []string{"Agent", "Workload"}
	const project = "shared-budget"
	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	apply := func(gen int64, viewers, set, want, wantRefused, wantEvents []string) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Owners: []string{"ann@example.com"}, Viewers: viewers, ModelShares: shares(t, set...),
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		last := a[len(a)-1]
		held, refused := answeredShares(last)
		if last.GetState() != delegationv1.Answer_STATE_APPLIED || !slices.Equal(held, want) || !slices.Equal(refused, wantRefused) {
			t.Fatalf("answer %v, want it applied with %q and %q refused", last, want, wantRefused)
		}
		u := w.root(project)
		got, err := rootShares(u)
		m, rev, _ := rootMembers(u)
		if err != nil || rev != gen || !slices.Equal(got, want) || !slices.Equal(m.Viewers, viewers) {
			t.Fatalf("the root holds %q and viewers %q at %d (%v), want %q and %q at %d", got, m.Viewers, rev, err, want, viewers, gen)
		}
		if got := shareEvents(lines(t)); !slices.Equal(got, wantEvents) {
			t.Fatalf("the log has %q, want %q", got, wantEvents)
		}
	}
	list := func(s ...string) []string { return s }

	apply(1, nil, nil, nil, nil, nil)
	apply(2, nil, list(shareAgent, shareJob), list(shareAgent), list(shareJob+" KIND"),
		list("set Agent/answers to=2.50 by=user_1", "refused CronJob/nightly to=1.00 by=user_1"))
	// Signed again, it writes nothing, and the log does not repeat the refusal.
	before := w.root(project).GetResourceVersion()
	apply(2, nil, list(shareAgent, shareJob), list(shareAgent), list(shareJob+" KIND"), nil)
	if after := w.root(project).GetResourceVersion(); after != before {
		t.Fatalf("a record that is signed again wrote the root: %s, was %s", after, before)
	}
	apply(3, nil, list("Agent/answers/3.00", shareWeb, shareWebAPI), list("Agent/answers/3.00", shareWeb, shareWebAPI), nil,
		list("set Agent/answers from=2.50 to=3.00 by=user_1", "set Workload/web to=1.00 by=user_1", "set Workload/web-api to=40000.00 by=user_1"))
	// The ones that are gone from the list are taken back.
	apply(4, nil, list(shareWeb), list(shareWeb), nil, list("removed Agent/answers from=3.00", "removed Workload/web-api from=40000.00"))

	// Where the gateway knows no name, the console sends no share, and the ones that
	// the cluster holds stay.
	h.ShareKinds = nil
	bob := list("bob@example.com")
	apply(5, bob, nil, list(shareWeb), nil, nil)
	apply(6, bob, list(shareAgent), list(shareWeb), list(shareAgent+" KIND"), list("refused Agent/answers to=2.50 by=user_1"))
	h.ShareKinds = []string{"Agent", "Workload"}
	apply(7, bob, nil, nil, nil, list("removed Workload/web from=1.00"))

	// A root definition from before the field holds back no member, and the next
	// signing after the distribution's update fills the shares in.
	schema := ownersOnlySchema()
	props := schema.OpenAPIV3Schema.Properties["spec"].Properties
	props[ViewersField], props[EnabledCapabilitiesField], props[ApprovedHostsField] = props[OwnersField], props[OwnersField], props[OwnersField]
	props[DisplayNameField], props[DescriptionField] = apiextensionsv1.JSONSchemaProps{Type: "string"}, apiextensionsv1.JSONSchemaProps{Type: "string"}
	w.setRootSchema(schema)
	w.rootFieldServed(t, project, ModelSharesField, false)
	apply(8, nil, list(shareAgent), nil, list(shareAgent+" NOT_TAKEN"), list("refused Agent/answers to=2.50 by=user_1"))
	w.setRootSchema(openSchema())
	w.rootFieldServed(t, project, ModelSharesField, true)
	apply(8, nil, list(shareAgent), list(shareAgent), nil, list("set Agent/answers to=2.50 by=user_1"))
}

// testGitShares is a part of TestHandlersAgainstAPIServer: the shares that the owners of
// a project claimed in git set. testGitChoices gave the broker its rights on namespaces.
func (w *world) testGitShares(t *testing.T) {
	ctx := t.Context()
	const project = "git-shared"
	if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: project, Labels: map[string]string{ProjectLabel: project}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "projects.json")
	owner := func(email string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(`{"projects": [{"id": "git-shared", "owners": ["`+email+`"]}]}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	owner("ann@example.com")
	h, sub := w.handlers(true)
	lines := hostLog(h)
	h.GitProjects, h.ShareKinds = GitProjectsFile(file), []string{"Agent", "Workload"}
	version := ""
	send := func(gen int64, set []string, state delegationv1.Answer_State, want string, wantRefused, wantEvents []string, writes bool) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Subject: "user_1", Email: "ann@example.com", EmailVerified: true, Owners: []string{"ann@example.com"},
			ModelShares: shares(t, set...),
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		last := a[len(a)-1]
		held, refused := answeredShares(last)
		ns, err := w.adminCS.CoreV1().Namespaces().Get(ctx, project, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		got := ns.Annotations[ModelSharesAnnotation]
		if last.GetState() != state || got != want || !slices.Equal(refused, wantRefused) {
			t.Fatalf("answer %v and annotation %q, want %v with %q and %q refused", last, got, state, want, wantRefused)
		}
		if state == delegationv1.Answer_STATE_APPLIED && strings.Join(held, ",") != want {
			t.Fatalf("the answer has %q, want %q", held, want)
		}
		if got := shareEvents(lines(t)); !slices.Equal(got, wantEvents) {
			t.Fatalf("the log has %q, want %q", got, wantEvents)
		}
		if (ns.ResourceVersion != version) != writes {
			t.Fatalf("the namespace changed: %t, want %t", !writes, writes)
		}
		version = ns.ResourceVersion
	}
	const applied, refused = delegationv1.Answer_STATE_APPLIED, delegationv1.Answer_STATE_REFUSED
	all := shareAgent + "," + shareWeb + "," + shareWebAPI
	send(1, []string{shareAgent, shareWeb, shareWebAPI, shareJob}, applied, all, []string{shareJob + " KIND"}, []string{
		"set Agent/answers to=2.50 by=user_1", "refused CronJob/nightly to=1.00 by=user_1", "set Workload/web to=1.00 by=user_1", "set Workload/web-api to=40000.00 by=user_1",
	}, true)
	send(1, []string{shareAgent, shareWeb, shareWebAPI, shareJob}, applied, all, []string{shareJob + " KIND"}, nil, false)

	// Git takes the owner away. What they set stays, and they set nothing new.
	owner("zoe@example.com")
	send(1, []string{shareAgent, shareWeb, shareWebAPI, shareJob}, applied, all, []string{shareJob + " KIND"}, nil, false)
	send(2, []string{shareAgent}, refused, all, nil, nil, false)
	owner("ann@example.com")
	send(2, nil, applied, "", nil, []string{"removed Agent/answers from=2.50", "removed Workload/web from=1.00", "removed Workload/web-api from=40000.00"}, true)
}
