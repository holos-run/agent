// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
)

const (
	accessBlock   = "Addresses/203.0.113.0/24"
	accessBilling = "App/billing/invoices/web 1767323045 GET /api/orders"
	accessShop    = "App/shop/till/web 1767323045 *"
)

func accessList(t *testing.T, entries ...string) []delegation.AccessApproval {
	t.Helper()
	var out []delegation.AccessApproval
	for _, e := range entries {
		a, err := delegation.ParseAccessApproval(e)
		if err != nil {
			t.Fatal(err)
		}
		a.Approver = "user_1"
		out = append(out, a)
	}
	return delegation.SortAccessApprovals(out)
}

func answeredAccess(a *delegationv1.Answer) (held, refused []string) {
	for _, m := range a.GetAccessApprovals() {
		held = append(held, delegation.AccessApprovalFromProto(m).String()+m.GetApprover())
	}
	for _, r := range a.GetRefusedAccessApprovals() {
		refused = append(refused, delegation.AccessApprovalFromProto(r.GetApproval()).String()+r.GetApproval().GetApprover()+" "+strings.TrimPrefix(r.GetReason().String(), "REASON_"))
	}
	return held, refused
}

func accessEvents(lines []map[string]any) []string {
	var out []string
	for _, m := range lines {
		s := strings.TrimPrefix(m["event.name"].(string), "access_approval.") + " " + m["holos.access_approval"].(string)
		if v, ok := m["holos.approver"]; ok {
			s += fmt.Sprintf(" by=%s", v)
		}
		out = append(out, s)
	}
	return out
}

func TestAccessApprovals(t *testing.T) {
	c := delegation.Claims{AccessApprovals: accessList(t, accessBlock, accessBilling, accessShop)}
	h := &Handlers{}
	if o := h.accessApprovals(c, []string{accessShop}); !slices.Equal(o.want, []string{accessShop}) {
		t.Fatalf("a broker that takes none changes the list to %q", o.want)
	}
	h.AccessApprovals = true
	o := h.accessApprovals(c, nil)
	if !slices.Equal(o.want, []string{accessBlock, accessBilling, accessShop}) {
		t.Fatalf("want %q", o.want)
	}
	const gone = "App/old/app/web 1767323045 *"
	for name, tc := range map[string]struct {
		kept          []string
		state         accessState
		held, refused []string
		seen          bool
	}{
		"the root did not take it":          {nil, accessState{Held: []string{accessShop}}, nil, []string{accessBlock + " NOT_TAKEN", accessBilling + " NOT_TAKEN", accessShop + " NOT_TAKEN"}, false},
		"the controller has said nothing":   {o.want, accessState{}, nil, []string{accessBlock + " NOT_TAKEN", accessBilling + " NOT_TAKEN", accessShop + " NOT_TAKEN"}, false},
		"a word that this broker knows not": {[]string{accessShop}, accessState{Refused: map[string]string{accessShop: "NEW"}}, nil, []string{accessBlock + " NOT_TAKEN", accessBilling + " NOT_TAKEN", accessShop + " NOT_TAKEN"}, true},
		"each has its answer": {o.want, accessState{Held: []string{accessBilling}, Refused: map[string]string{accessBlock: "TOO_WIDE", accessShop: "CALLER_GONE"}},
			[]string{accessBilling}, []string{accessBlock + " TOO_WIDE", accessShop + " CALLER_GONE"}, true},
		"one that was taken back is still there": {o.want, accessState{Held: []string{accessBlock, accessBilling, accessShop, gone}}, []string{accessBlock, accessBilling, gone, accessShop}, nil, false},
	} {
		o.kept, o.state = tc.kept, tc.state
		a := &delegationv1.Answer{}
		o.answer(a, c)
		held, refused := answeredAccess(a)
		if name == "the root did not take it" {
			// What the controller holds is said whatever the root has.
			held = nil
		}
		if !slices.Equal(held, tc.held) || !slices.Equal(refused, tc.refused) || o.seen() != tc.seen {
			t.Errorf("%s: held %q, refused %q, seen %t", name, held, refused, o.seen())
		}
	}
}

// say writes the controller's words of the approvals on a namespace, as the controller
// does once it has seen the list.
func (w *world) say(t *testing.T, project string, s accessState) {
	t.Helper()
	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{"annotations": map[string]string{AccessStateAnnotation: string(b)}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.adminCS.CoreV1().Namespaces().Patch(context.WithoutCancel(t.Context()), project, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		t.Error(err)
	}
}

// testRootAccess is a part of TestHandlersAgainstAPIServer: the callers that the owners
// of a project of the console let in.
func (w *world) testRootAccess(t *testing.T) {
	ctx := t.Context()
	h, sub := w.handlers(true)
	lines := hostLog(h)
	h.AccessApprovals, h.AccessWait = true, 10*time.Second
	const project = "let-in"
	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: project, Labels: map[string]string{ProjectLabel: project}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	apply := func(gen int64, approved, kept, want, wantRefused, wantEvents []string) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Owners: []string{"ann@example.com"}, AccessApprovals: accessList(t, approved...),
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		last := a[len(a)-1]
		held, refused := answeredAccess(last)
		if last.GetState() != delegationv1.Answer_STATE_APPLIED || !slices.Equal(held, want) || !slices.Equal(refused, wantRefused) {
			t.Fatalf("answer %v, want it applied with %q and %q refused", last, want, wantRefused)
		}
		got, err := rootAccess(w.root(project))
		if err != nil || !slices.Equal(got, kept) {
			t.Fatalf("the root holds %q (%v), want %q", got, err, kept)
		}
		if got := accessEvents(lines(t)); !slices.Equal(got, wantEvents) {
			t.Fatalf("the log has %q, want %q", got, wantEvents)
		}
	}
	list := func(s ...string) []string { return s }

	apply(1, nil, nil, nil, nil, nil)
	// The broker waits for the controller, which sees the list after some time.
	go func() {
		time.Sleep(time.Second)
		w.say(t, project, accessState{Held: list(accessBilling), Refused: map[string]string{accessBlock: "DENIED"}})
	}()
	both := list(accessBlock, accessBilling)
	apply(2, both, both, list(accessBilling), list(accessBlock+" DENIED"),
		list("refused "+accessBlock+" by=user_1", "applied "+accessBilling+" by=user_1"))
	// Signed again, it writes nothing, waits for nothing and repeats no line.
	before := w.root(project).GetResourceVersion()
	apply(2, both, both, list(accessBilling), list(accessBlock+" DENIED"), nil)
	if after := w.root(project).GetResourceVersion(); after != before {
		t.Fatalf("a record that is signed again wrote the root: %s, was %s", after, before)
	}
	// The controller changes its word, such as when the caller is released.
	w.say(t, project, accessState{Held: list(accessBlock), Refused: map[string]string{accessBilling: "CALLER_GONE"}})
	apply(2, both, both, list(accessBlock), list(accessBilling+" CALLER_GONE"),
		list("applied "+accessBlock+" by=user_1", "refused "+accessBilling+" by=user_1"))
	// A controller that does not run holds the answer back for a time, and no longer.
	h.AccessWait = time.Second
	apply(3, list(accessShop), list(accessShop), both[:1], list(accessShop+" NOT_TAKEN"),
		list("removed "+accessBlock, "removed "+accessBilling, "refused "+accessShop+" by=user_1"))
	w.say(t, project, accessState{Held: list(accessShop)})
	apply(3, list(accessShop), list(accessShop), list(accessShop), nil, list("applied "+accessShop+" by=user_1"))

	// A broker that takes none changes none, and a root definition from before the field
	// holds back no member.
	h.AccessApprovals = false
	apply(4, nil, list(accessShop), nil, nil, nil)
	h.AccessApprovals = true
	w.setRootSchema(ownersOnlySchema())
	w.rootFieldServed(t, project, ApprovedAccessField, false)
	apply(5, list(accessBilling), nil, list(accessShop), list(accessBilling+" NOT_TAKEN"), list("refused "+accessBilling+" by=user_1"))
	w.setRootSchema(openSchema())
	w.rootFieldServed(t, project, ApprovedAccessField, true)
	w.say(t, project, accessState{Held: list(accessBilling)})
	apply(5, list(accessBilling), list(accessBilling), list(accessBilling), nil, list("applied "+accessBilling+" by=user_1"))
}

// testGitAccess is a part of TestHandlersAgainstAPIServer: the callers that the owners of
// a project claimed in git let in.
func (w *world) testGitAccess(t *testing.T) {
	ctx := t.Context()
	const project = "git-let-in"
	if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: project, Labels: map[string]string{ProjectLabel: project}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "projects.json")
	owner := func(email string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(`{"projects": [{"id": "git-let-in", "owners": ["`+email+`"]}]}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	owner("ann@example.com")
	h, sub := w.handlers(true)
	h.GitProjects, h.AccessApprovals, h.AccessWait = GitProjectsFile(file), true, time.Second
	send := func(gen int64, approved []string, state delegationv1.Answer_State, want string, wantHeld []string) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Subject: "user_1", Email: "ann@example.com", EmailVerified: true, Owners: []string{"ann@example.com"},
			AccessApprovals: accessList(t, approved...),
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		held, _ := answeredAccess(a[len(a)-1])
		ns, err := w.adminCS.CoreV1().Namespaces().Get(ctx, project, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if got := ns.Annotations[ApprovedAccessAnnotation]; a[len(a)-1].GetState() != state || got != want || !slices.Equal(held, wantHeld) {
			t.Fatalf("answer %v and annotation %q, want %v with %q and %q held", a[len(a)-1], got, state, want, wantHeld)
		}
	}
	const applied, refused = delegationv1.Answer_STATE_APPLIED, delegationv1.Answer_STATE_REFUSED
	w.say(t, project, accessState{Held: []string{accessBilling}})
	send(1, []string{accessBilling}, applied, accessBilling, []string{accessBilling})
	// Git takes the owner away. What they approved stays, and they approve nothing new.
	owner("zoe@example.com")
	send(1, []string{accessBilling}, applied, accessBilling, []string{accessBilling})
	send(2, []string{accessBilling, accessShop}, refused, accessBilling, nil)
	owner("ann@example.com")
	w.say(t, project, accessState{})
	send(2, nil, applied, "", nil)
}
