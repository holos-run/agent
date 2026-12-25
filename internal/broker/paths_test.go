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

const testPathLists = `{
  "kinds": ["Workload"],
  "issuers": [{"url": "https://ci.example.com"}],
  "allow": [{"project": "shop"}],
  "deny": [{"path": "/admin/*", "reason": "for people"}, {"project": "till", "way": "github"}, {"name": "old", "path": "/x"}]
}`

func pathList(t *testing.T, entries ...string) []delegation.PathApproval {
	t.Helper()
	var out []delegation.PathApproval
	for _, e := range entries {
		a, err := delegation.ParsePathApproval(e)
		if err != nil {
			t.Fatal(err)
		}
		a.Approver = "user_1"
		out = append(out, a)
	}
	return delegation.SortPathApprovals(out)
}

// answeredPaths returns what an answer says of the approvals: the ones the cluster
// holds, and the others with their reasons.
func answeredPaths(a *delegationv1.Answer) (held, refused []string) {
	for _, m := range a.GetPathApprovals() {
		held = append(held, delegation.PathApprovalFromProto(m).String()+m.GetApprover())
	}
	for _, r := range a.GetRefusedPathApprovals() {
		refused = append(refused, delegation.PathApprovalFromProto(r.GetApproval()).String()+r.GetApproval().GetApprover()+" "+strings.TrimPrefix(r.GetReason().String(), "REASON_"))
	}
	return held, refused
}

// pathEvents returns each line as its event, the approval and who made it.
func pathEvents(lines []map[string]any) []string {
	var out []string
	for _, m := range lines {
		s := strings.TrimPrefix(m["event.name"].(string), "path_approval.") + " " + m["holos.path_approval"].(string)
		if v, ok := m["holos.approver"]; ok {
			s += fmt.Sprintf(" by=%s", v)
		}
		out = append(out, s)
	}
	return out
}

const (
	pathHook  = "Workload/web/hooks/github github hook/secret"
	pathJob   = "Workload/web/jobs/nightly cluster-token"
	pathCI    = "Workload/web/ci token https://ci.example.com repo:example/app:* exact"
	pathOther = "Workload/web/ci token https://other.example.com exact"
	pathAdmin = "Workload/web/admin/x cluster-token"
	pathPod   = "Pod/web/hooks/github github hook/secret"
)

func TestPathLists(t *testing.T) {
	l, err := parsePathLists([]byte(testPathLists))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ project, approval, want string }{
		{"shop", pathHook, "UNSPECIFIED"},
		{"shop", pathJob, "UNSPECIFIED"},
		{"shop", pathCI, "UNSPECIFIED"},
		{"shop", pathOther, "ISSUER"},
		{"shop", pathAdmin, "DENIED"},
		{"shop", pathPod, "KIND"},
		{"till", pathHook, "DENIED"},
		{"till", pathJob, "UNSPECIFIED"},
		{"shop", "Workload/old/x cluster-token", "DENIED"},
		{"shop", "Workload/old/x/ cluster-token", "DENIED"},
		{"shop", "Workload/old/xy cluster-token", "UNSPECIFIED"},
		{"shop", "Workload/new/x cluster-token", "UNSPECIFIED"},
	} {
		if got := l.refusal(tc.project, pathList(t, tc.approval)[0]).String(); got != "REASON_"+tc.want {
			t.Errorf("%s in %s: %s, want %s", tc.approval, tc.project, got, tc.want)
		}
	}
	for _, bad := range []string{`{}`, `{"kinds": []}`, `x`, `{"kinds": ["Workload"], "deny": [{"pth": "/a"}]}`, `{"kinds": ["Workload"], "deny": [{"path": "a"}]}`, `{"kinds": ["Workload"], "deny": [{"path": "/*/a"}]}`} {
		if _, err := parsePathLists([]byte(bad)); err == nil {
			t.Errorf("%s: no error", bad)
		}
	}
}

// pathsFile is a file of the lists that a test can take away.
func pathsFile(t *testing.T) (file string, there func(bool)) {
	file = filepath.Join(t.TempDir(), "paths.json")
	return file, func(is bool) {
		t.Helper()
		err := os.Remove(file)
		if is {
			err = os.WriteFile(file, []byte(testPathLists), 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

// testRootPaths is a part of TestHandlersAgainstAPIServer: the paths that the owners of
// a project of the console opened to programs.
func (w *world) testRootPaths(t *testing.T) {
	ctx := t.Context()
	h, sub := w.handlers(true)
	lines := hostLog(h)
	file, there := pathsFile(t)
	there(true)
	h.PathLists = PathListsFile(file)
	const project = "opened"
	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	apply := func(gen int64, viewers, approved, want, wantRefused, wantEvents []string) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Owners: []string{"ann@example.com"}, Viewers: viewers, PathApprovals: pathList(t, approved...),
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		last := a[len(a)-1]
		held, refused := answeredPaths(last)
		if last.GetState() != delegationv1.Answer_STATE_APPLIED || !slices.Equal(held, want) || !slices.Equal(refused, wantRefused) {
			t.Fatalf("answer %v, want it applied with %q and %q refused", last, want, wantRefused)
		}
		u := w.root(project)
		got, err := rootPaths(u)
		m, rev, _ := rootMembers(u)
		if err != nil || rev != gen || !slices.Equal(got, want) || !slices.Equal(m.Viewers, viewers) {
			t.Fatalf("the root holds %q and viewers %q at %d (%v), want %q and %q at %d", got, m.Viewers, rev, err, want, viewers, gen)
		}
		if got := pathEvents(lines(t)); !slices.Equal(got, wantEvents) {
			t.Fatalf("the log has %q, want %q", got, wantEvents)
		}
	}
	list := func(s ...string) []string { return s }

	apply(1, nil, nil, nil, nil, nil)
	apply(2, nil, list(pathHook, pathCI, pathAdmin, pathOther), list(pathCI, pathHook), list(pathAdmin+" DENIED", pathOther+" ISSUER"),
		list("refused "+pathAdmin+" by=user_1", "applied "+pathCI+" by=user_1", "refused "+pathOther+" by=user_1", "applied "+pathHook+" by=user_1"))
	// Signed again, it writes nothing, and the log does not repeat the refusals.
	before := w.root(project).GetResourceVersion()
	apply(2, nil, list(pathHook, pathCI, pathAdmin, pathOther), list(pathCI, pathHook), list(pathAdmin+" DENIED", pathOther+" ISSUER"), nil)
	if after := w.root(project).GetResourceVersion(); after != before {
		t.Fatalf("a record that is signed again wrote the root: %s, was %s", after, before)
	}
	// Without the lists the broker opens nothing, and still takes one back.
	there(false)
	apply(3, nil, list(pathHook, pathJob), list(pathHook), list(pathJob+" NOT_TAKEN"), list("removed "+pathCI, "refused "+pathJob+" by=user_1"))
	there(true)
	apply(3, nil, list(pathHook, pathJob), list(pathHook, pathJob), nil, list("applied "+pathJob+" by=user_1"))
	// Where it has none, the console sends none, and the ones that are open stay.
	h.PathLists = nil
	bob := list("bob@example.com")
	apply(4, bob, nil, list(pathHook, pathJob), nil, nil)
	h.PathLists = PathListsFile(file)
	apply(5, bob, nil, nil, nil, list("removed "+pathHook, "removed "+pathJob))

	// A root definition from before the field holds back no member, and the next
	// signing after the distribution's update fills the paths in.
	schema := ownersOnlySchema()
	props := schema.OpenAPIV3Schema.Properties["spec"].Properties
	for _, f := range []string{ViewersField, EnabledCapabilitiesField, ApprovedHostsField, ModelSharesField} {
		props[f] = props[OwnersField]
	}
	props[DisplayNameField], props[DescriptionField] = apiextensionsv1.JSONSchemaProps{Type: "string"}, apiextensionsv1.JSONSchemaProps{Type: "string"}
	w.setRootSchema(schema)
	w.rootFieldServed(t, project, ApprovedPathsField, false)
	apply(6, nil, list(pathHook), nil, list(pathHook+" NOT_TAKEN"), list("refused "+pathHook+" by=user_1"))
	w.setRootSchema(openSchema())
	w.rootFieldServed(t, project, ApprovedPathsField, true)
	apply(6, nil, list(pathHook), list(pathHook), nil, list("applied "+pathHook+" by=user_1"))
}

// testGitPaths is a part of TestHandlersAgainstAPIServer: the paths that the owners of a
// project claimed in git opened. testGitChoices gave the broker its rights on namespaces.
func (w *world) testGitPaths(t *testing.T) {
	ctx := t.Context()
	const project = "git-opened"
	if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: project, Labels: map[string]string{ProjectLabel: project}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "projects.json")
	owner := func(email string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(`{"projects": [{"id": "git-opened", "owners": ["`+email+`"]}]}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	owner("ann@example.com")
	h, sub := w.handlers(true)
	lines := hostLog(h)
	lists, there := pathsFile(t)
	there(true)
	h.GitProjects, h.PathLists = GitProjectsFile(file), PathListsFile(lists)
	version := ""
	send := func(gen int64, approved []string, state delegationv1.Answer_State, want string, wantRefused, wantEvents []string, writes bool) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Subject: "user_1", Email: "ann@example.com", EmailVerified: true, Owners: []string{"ann@example.com"},
			PathApprovals: pathList(t, approved...),
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		last := a[len(a)-1]
		held, refused := answeredPaths(last)
		ns, err := w.adminCS.CoreV1().Namespaces().Get(ctx, project, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		got := ns.Annotations[ApprovedPathsAnnotation]
		if last.GetState() != state || got != want || !slices.Equal(refused, wantRefused) {
			t.Fatalf("answer %v and annotation %q, want %v with %q and %q refused", last, got, state, want, wantRefused)
		}
		if state == delegationv1.Answer_STATE_APPLIED && strings.Join(held, ",") != want {
			t.Fatalf("the answer has %q, want %q", held, want)
		}
		if got := pathEvents(lines(t)); !slices.Equal(got, wantEvents) {
			t.Fatalf("the log has %q, want %q", got, wantEvents)
		}
		if (ns.ResourceVersion != version) != writes {
			t.Fatalf("the namespace changed: %t, want %t", !writes, writes)
		}
		version = ns.ResourceVersion
	}
	const applied, refused = delegationv1.Answer_STATE_APPLIED, delegationv1.Answer_STATE_REFUSED
	both := pathCI + "," + pathHook
	asked, denied := []string{pathHook, pathCI, pathAdmin}, []string{pathAdmin + " DENIED"}
	send(1, asked, applied, both, denied, []string{"refused " + pathAdmin + " by=user_1", "applied " + pathCI + " by=user_1", "applied " + pathHook + " by=user_1"}, true)
	send(1, asked, applied, both, denied, nil, false)

	// Git takes the owner away. What they opened stays, and they open nothing new.
	owner("zoe@example.com")
	send(1, asked, applied, both, denied, nil, false)
	send(2, []string{pathJob}, refused, both, nil, nil, false)
	// A path that the platform team denies now closes all the same.
	if err := os.WriteFile(lists, []byte(strings.Replace(testPathLists, "/admin/*", "/hooks/*", 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	send(1, []string{pathHook, pathCI}, applied, pathCI, []string{pathHook + " DENIED"}, []string{"removed " + pathHook, "refused " + pathHook + " by=user_1"}, true)
	owner("ann@example.com")
	send(2, nil, applied, "", nil, []string{"removed " + pathCI}, true)
}
