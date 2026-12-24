// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// testRootChoices is a part of TestHandlersAgainstAPIServer: a project of the
// console, whose root holds the capabilities its owners enabled.
func (w *world) testRootChoices(t *testing.T) {
	ctx := t.Context()
	h, sub := w.handlers(true)
	const project = "choosing"
	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	// apply sends the owner change, and checks that it applied and that the
	// answer and the root have the capabilities want.
	apply := func(gen int64, viewers, enabled, want []string) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen, DisplayName: "Choosing",
			Owners: []string{"ann@example.com"}, Viewers: viewers, EnabledCapabilities: enabled,
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		last := a[len(a)-1]
		if last.GetState() != delegationv1.Answer_STATE_APPLIED || !slices.Equal(last.GetEnabledCapabilities(), want) {
			t.Fatalf("answer %v, want it applied with %q", last, want)
		}
		u := w.root(project)
		got, err := rootCapabilities(u)
		m, rev, _ := rootMembers(u)
		if err != nil || rev != gen || !slices.Equal(got, want) || !slices.Equal(m.Viewers, viewers) {
			t.Fatalf("the root holds %q and viewers %q at %d (%v), want %q and %q at %d", got, m.Viewers, rev, err, want, viewers, gen)
		}
	}
	two := []string{"cache", "database"}
	apply(1, nil, nil, nil)
	apply(2, nil, two, two)
	// A replay changes nothing and answers with the same list.
	apply(2, nil, two, two)
	// The list is whole, so the one that is gone from it is off, and an empty
	// one turns off all.
	apply(3, nil, two[:1], two[:1])
	apply(4, nil, nil, nil)
	if spec, _, _ := unstructured.NestedMap(w.root(project).Object, "spec"); spec[EnabledCapabilitiesField] != nil {
		t.Fatalf("the root keeps %v", spec[EnabledCapabilitiesField])
	}

	// A root definition from before the field holds back no member, and the
	// answer does not say that the cluster has what it has not. The next
	// signing after the distribution's update fills it in.
	schema := ownersOnlySchema()
	props := schema.OpenAPIV3Schema.Properties["spec"].Properties
	props[ViewersField], props[DisplayNameField] = props[OwnersField], apiextensionsv1.JSONSchemaProps{Type: "string"}
	w.setRootSchema(schema)
	w.rootFieldServed(t, project, EnabledCapabilitiesField, false)
	bob := []string{"bob@example.com"}
	apply(5, bob, two, nil)
	apply(5, bob, two, nil)
	if name, _, _ := rootDetails(w.root(project)); name != "Choosing" {
		t.Fatalf("the root has the name %q: the refused list held it back", name)
	}
	w.setRootSchema(openSchema())
	w.rootFieldServed(t, project, EnabledCapabilitiesField, true)
	apply(5, bob, two, two)
}

// rootFieldServed waits until the root definition has the list field, or has it
// no more.
func (w *world) rootFieldServed(t *testing.T, project, field string, want bool) {
	t.Helper()
	eventually(t, "the root definition is served", func() bool {
		u := w.root(project)
		_ = unstructured.SetNestedStringSlice(u.Object, []string{"x"}, "spec", field)
		_, err := w.adminDyn.Resource(RootResourceVersion).Update(t.Context(), u, metav1.UpdateOptions{DryRun: []string{metav1.DryRunAll}, FieldValidation: metav1.FieldValidationStrict})
		return (err == nil) == want
	})
}

// testGitChoices is a part of TestHandlersAgainstAPIServer: a project the
// platform team claimed in git, which has no root.
func (w *world) testGitChoices(t *testing.T) {
	ctx := t.Context()
	w.clusterRole("broker-namespaces", rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser},
		rbacv1.PolicyRule{APIGroups: []string{""}, Resources: []string{"namespaces"}, Verbs: []string{"get", "patch"}})
	namespace := func(name string, labels map[string]string) {
		t.Helper()
		if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	namespace("in-git", map[string]string{ProjectLabel: "in-git"})
	namespace("other-label", map[string]string{ProjectLabel: "in-git"})
	namespace("unlisted", map[string]string{ProjectLabel: "unlisted"})
	file := filepath.Join(t.TempDir(), "projects.json")
	write := func(content string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(`{"projects": [
		{"id": "in-git", "owners": ["Ann@example.com"], "editors": ["ed@example.com"]},
		{"id": "other-label", "owners": ["ann@example.com"]},
		{"id": "no-namespace", "owners": ["ann@example.com"]}
	]}`)

	h, sub := w.handlers(true)
	h.GitProjects = GitProjectsFile(file)
	// send sends the change and returns the answer, nil for none. The members
	// that the change lists are never what the broker goes by.
	send := func(project, email string, gen int64, enabled ...string) *delegationv1.Answer {
		t.Helper()
		n := len(sub.answers(t))
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Subject: "user_1", Email: email, EmailVerified: true,
			Owners: []string{email}, EnabledCapabilities: enabled,
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		if a := sub.answers(t); len(a) > n {
			return a[len(a)-1]
		}
		return nil
	}
	check := func(want, rev string) {
		t.Helper()
		ns, err := w.adminCS.CoreV1().Namespaces().Get(ctx, "in-git", metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		got, ok := ns.Annotations[EnabledCapabilitiesAnnotation]
		if got != want || ok != (want != "") || ns.Annotations[EnabledCapabilitiesRevisionAnnotation] != rev {
			t.Fatalf("the namespace has the annotations %v, want %q at %q", ns.Annotations, want, rev)
		}
	}
	refused := func(a *delegationv1.Answer, reason delegationv1.Answer_Reason) {
		t.Helper()
		if a.GetState() != delegationv1.Answer_STATE_REFUSED || a.GetReason() != reason || len(a.GetEnabledCapabilities()) != 0 {
			t.Fatalf("answer %v, want it refused with %v", a, reason)
		}
	}
	applied := func(a *delegationv1.Answer, want ...string) {
		t.Helper()
		if a.GetState() != delegationv1.Answer_STATE_APPLIED || !slices.Equal(a.GetEnabledCapabilities(), want) {
			t.Fatalf("answer %v, want it applied with %q", a, want)
		}
	}

	// Git says who the owners are, and not the record.
	refused(send("in-git", "ed@example.com", 5, "database"), delegationv1.Answer_REASON_NOT_AN_OWNER)
	refused(send("in-git", "eve@example.com", 5, "database"), delegationv1.Answer_REASON_NOT_AN_OWNER)
	check("", "")
	applied(send("in-git", "ann@example.com", 5, "cache", "database"), "cache", "database")
	check("cache,database", "5")
	refused(send("in-git", "ann@example.com", 4), delegationv1.Answer_REASON_COUNTER_STALE)
	check("cache,database", "5")
	applied(send("in-git", "ann@example.com", 6, "database"), "database")
	check("database", "6")

	refused(send("other-label", "ann@example.com", 1, "database"), delegationv1.Answer_REASON_OBJECT_MISMATCH)
	if a := send("no-namespace", "ann@example.com", 1, "database"); a != nil {
		t.Fatalf("a project with no namespace yet was answered %v", a)
	}
	if a := send("unlisted", "ann@example.com", 1, "database"); a != nil {
		t.Fatalf("a project that git does not claim was answered %v", a)
	}

	// A person who is an owner no more keeps the choice they made, signed
	// again, and makes no new one.
	write(`{"projects": [{"id": "in-git", "owners": ["zoe@example.com"]}]}`)
	applied(send("in-git", "ann@example.com", 6, "database"), "database")
	refused(send("in-git", "ann@example.com", 7), delegationv1.Answer_REASON_NOT_AN_OWNER)
	check("database", "6")
	// Turning off the last one keeps the counter, so that no older record
	// brings it back.
	applied(send("in-git", "zoe@example.com", 8))
	check("", "8")

	// Projects that are withheld from the console are none to the broker.
	write(`{"withheld": true, "projects": [{"id": "in-git", "owners": ["zoe@example.com"]}]}`)
	if a := send("in-git", "zoe@example.com", 9, "database"); a != nil {
		t.Fatalf("a withheld project was answered %v", a)
	}
	check("", "8")

	// A file it cannot read is an error, which the loop tries again.
	write("{")
	if err := h.HandleOwners(ctx, w.ownersRecord("in-git", 10, []string{"zoe@example.com"})); err == nil {
		t.Fatal("no error while the projects cannot be read")
	}
}

func TestGitProjectsFile(t *testing.T) {
	if r, err := GitProjectsFile("")(); err != nil || len(r.GetProjects()) != 0 {
		t.Fatalf("no file gave %v, %v", r, err)
	}
	if _, err := GitProjectsFile(filepath.Join(t.TempDir(), "none"))(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a missing file gave %v", err)
	}
}

// TestCatalogNamesGitProjects checks that a project claimed in git that a
// capability lists is named, and not only counted.
func TestCatalogNamesGitProjects(t *testing.T) {
	git := &consolev1.GitProjectsReport{Projects: []*consolev1.GitProjectsReport_ReportedProject{{ProjectId: "in-git"}}}
	for _, tc := range []struct {
		name string
		read func() (*consolev1.GitProjectsReport, error)
		want []string
	}{
		{"no source", nil, nil},
		{"claimed", func() (*consolev1.GitProjectsReport, error) { return git, nil }, []string{"in-git"}},
		{"withheld", func() (*consolev1.GitProjectsReport, error) {
			return &consolev1.GitProjectsReport{Withheld: true}, nil
		}, nil},
		{"unreadable", func() (*consolev1.GitProjectsReport, error) { return nil, errors.New("no") }, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &Catalog{GitProjects: tc.read}
			known, err := c.known(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			u := capability("database", map[string]any{"access": "Open", "enabledByDefault": false, "enabledProjects": []any{"in-git", "other"}})
			r := reportedCapability(u, func(id string) bool { return known[id] })
			if !slices.Equal(r.GetEnabledProjects(), tc.want) || r.GetUnknownEnabledProjectCount() != int32(2-len(tc.want)) {
				t.Fatalf("reported %q and %d others", r.GetEnabledProjects(), r.GetUnknownEnabledProjectCount())
			}
		})
	}
}
