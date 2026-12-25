// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sirupsen/logrus"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// testHostLists is the file the distribution's package renders.
const testHostLists = `{
	"kinds": ["EgressPolicy", "Pod", "Workload"],
	"inCluster": "^(.*[.]svc|.*[.]cluster[.]local)$",
	"modelProviders": "^(api[.]models[.]example)$",
	"denied": "^([-*a-z0-9_.]*[.]files[.]example[.]net)$",
	"projects": {"hosted": "^(own[.]example[.]com)$", "git-hosted": "^()$"}
}`

func approvals(t *testing.T, keys ...string) []delegation.HostApproval {
	t.Helper()
	var out []delegation.HostApproval
	for _, k := range keys {
		a, err := delegation.ParseHostApproval(k)
		if err != nil {
			t.Fatal(err)
		}
		a.Approver = "user_1"
		out = append(out, a)
	}
	return delegation.SortHostApprovals(out)
}

// answered returns what an answer says of the hosts: the ones the cluster holds,
// and the others with their reasons.
func answered(a *delegationv1.Answer) (held, refused []string) {
	key := func(m *delegationv1.HostApproval) string {
		return delegation.HostApproval{Kind: m.GetKind(), Name: m.GetName(), Host: m.GetHost()}.String()
	}
	for _, m := range a.GetHostApprovals() {
		held = append(held, key(m))
	}
	for _, r := range a.GetRefusedHostApprovals() {
		refused = append(refused, key(r.GetApproval())+" "+strings.TrimPrefix(r.GetReason().String(), "REASON_"))
	}
	return held, refused
}

func TestHostListsRefusal(t *testing.T) {
	l, err := parseHostLists([]byte(testHostLists))
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{
		"EgressPolicy/pay/api.example.com":            "UNSPECIFIED",
		"Pod/web/api.example.com":                     "UNSPECIFIED",
		"ModelConfig/m/api.example.com":               "KIND",
		"EgressPolicy/pay/db.other.svc":               "IN_CLUSTER",
		"EgressPolicy/pay/x.pod.cluster.local":        "IN_CLUSTER",
		"EgressPolicy/pay/api.models.example":         "MODEL_PROVIDER",
		"EgressPolicy/pay/a.files.example.net":        "DENIED",
		"EgressPolicy/pay/own.example.com":            "DENIED",
		"EgressPolicy/pay/a.files.example.net.evil.x": "UNSPECIFIED",
	} {
		if got := strings.TrimPrefix(l.refusal("hosted", approvals(t, key)[0]).String(), "REASON_"); got != want {
			t.Errorf("%s: %s, want %s", key, got, want)
		}
	}
	if got := l.refusal("other", approvals(t, "EgressPolicy/pay/own.example.com")[0]); got != 0 {
		t.Errorf("a host denied to one project is refused to another: %v", got)
	}
}

func TestHostListsFile(t *testing.T) {
	if HostListsFile("") != nil {
		t.Fatal("no file gave a reader")
	}
	if _, err := HostListsFile(filepath.Join(t.TempDir(), "none"))(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a missing file gave %v", err)
	}
	// A list that is left out or matches a part of a name is an error, and
	// never a list that denies nothing.
	for name, edit := range map[string][2]string{
		"no kinds":       {`"kinds"`, `"kind"`},
		"no denied":      {`"denied"`, `"deny"`},
		"part of a name": {`net)$"`, `net)"`},
		"no pattern":     {`"^()$"`, `"^(()$"`},
		"a project's":    {`"^()$"`, `""`},
		"not JSON":       {`{`, `[`},
	} {
		if _, err := parseHostLists([]byte(strings.Replace(testHostLists, edit[0], edit[1], 1))); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// TestLargestHostAnswer checks that the largest answer passes the outbound
// rule, within its cost limit.
func TestLargestHostAnswer(t *testing.T) {
	a := answerTo(delegation.Claims{ObjectRef: delegation.ObjectRef{Project: "hosted"}}, delegationv1.Answer_STATE_APPLIED, 0, wordsOwnersHeld)
	a.RequestId = newRequestID(t)
	for i := range 200 {
		a.EnabledCapabilities = append(a.EnabledCapabilities, fmt.Sprintf("%s-%03d", strings.Repeat("c", 59), i))
	}
	for i := range delegation.MaxHostApprovals {
		// An answer has at most the approvals of the change and as many that
		// the cluster holds.
		size := delegation.MaxHostApprovalsSize/delegation.MaxHostApprovals - 30
		p := &delegationv1.HostApproval{Kind: "EgressPolicy", Name: fmt.Sprintf("p%03d", i), Host: strings.Repeat("a.", size/2) + "com"}
		a.HostApprovals = append(a.HostApprovals, p)
		a.RefusedHostApprovals = append(a.RefusedHostApprovals, &delegationv1.Answer_RefusedHostApproval{Approval: p, Reason: delegationv1.Answer_RefusedHostApproval_REASON_DENIED})
	}
	for i := range delegation.MaxModelShares {
		s := &delegationv1.ModelShare{Kind: strings.Repeat("K", 63), Name: fmt.Sprintf("%s-%03d", strings.Repeat("s", 249), i), Amount: "40000.00"}
		a.ModelShares = append(a.ModelShares, s)
		a.RefusedModelShares = append(a.RefusedModelShares, &delegationv1.Answer_RefusedModelShare{Share: s, Reason: delegationv1.Answer_RefusedModelShare_REASON_KIND})
	}
	for i := range delegation.MaxPathApprovals {
		// The approvals together have a size of their own, which many subjects reach.
		p := &delegationv1.PathApproval{Kind: "Workload", Name: "web", Path: fmt.Sprintf("/ci/%03d", i), Way: "token", Issuer: "https://ci.example.com"}
		for j := range delegation.MaxPathSubjects {
			p.Subjects = append(p.Subjects, fmt.Sprintf("repo:a/%d:*", j))
		}
		a.PathApprovals = append(a.PathApprovals, p)
		a.RefusedPathApprovals = append(a.RefusedPathApprovals, &delegationv1.Answer_RefusedPathApproval{Approval: p, Reason: delegationv1.Answer_RefusedPathApproval_REASON_DENIED})
	}
	for i := range delegation.MaxAccessApprovals {
		p := &delegationv1.AccessApproval{Project: "billing", ServiceAccount: "invoices", Service: fmt.Sprintf("web%03d", i), Methods: delegation.AccessMethods, ApproveTime: timestamppb.Now()}
		for j := range delegation.MaxAccessPaths {
			p.Paths = append(p.Paths, fmt.Sprintf("/api/%d/*", j))
		}
		a.AccessApprovals = append(a.AccessApprovals, p)
		a.RefusedAccessApprovals = append(a.RefusedAccessApprovals, &delegationv1.Answer_RefusedAccessApproval{Approval: p, Reason: delegationv1.Answer_RefusedAccessApproval_REASON_CALLER_GONE})
	}
	gate := newGate(t, "")
	if err := (&Reporter{Submitter: &lockedSubmitter{}, Gate: gate}).Answer(a); err != nil {
		t.Fatal(err)
	}
	if gate.Denied() != 0 {
		t.Fatal("the outbound allowlist denied the largest answer")
	}
}

// hostLog is the log of a handler, one map for each line.
func hostLog(h *Handlers) func(t *testing.T) []map[string]any {
	var buf bytes.Buffer
	log := logrus.New()
	log.SetOutput(&buf)
	log.SetFormatter(&logrus.JSONFormatter{})
	h.Log = logrus.NewEntry(log)
	return func(t *testing.T) []map[string]any {
		t.Helper()
		var out []map[string]any
		for line := range strings.Lines(buf.String()) {
			var m map[string]any
			if err := json.Unmarshal([]byte(line), &m); err != nil {
				t.Fatal(err)
			}
			if m["event.name"] != nil {
				if strings.Contains(line, "@") {
					t.Fatalf("the line has an email: %s", line)
				}
				out = append(out, m)
			}
		}
		buf.Reset()
		return out
	}
}

// events returns each line as its event, its host and its approver.
func events(lines []map[string]any) []string {
	var out []string
	for _, m := range lines {
		s := fmt.Sprint(strings.TrimPrefix(m["event.name"].(string), "host_approval."), " ", m["server.address"])
		if v, ok := m["holos.approver"]; ok {
			s += fmt.Sprint(" ", v)
		}
		out = append(out, s)
	}
	return out
}

const (
	hostAPI    = "EgressPolicy/pay/api.example.com"
	hostPod    = "Pod/web/www.example.com"
	hostDenied = "EgressPolicy/pay/a.files.example.net"
)

// testRootHosts is a part of TestHandlersAgainstAPIServer: the hosts that the
// owners of a project of the console approve.
func (w *world) testRootHosts(t *testing.T) {
	ctx := t.Context()
	h, sub := w.handlers(true)
	lines := hostLog(h)
	file := filepath.Join(t.TempDir(), "hosts.json")
	write := func(content string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(testHostLists)
	h.HostLists = HostListsFile(file)
	const project = "hosted"
	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	apply := func(gen int64, viewers, approved, want, wantRefused, wantEvents []string) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Owners: []string{"ann@example.com"}, Viewers: viewers, HostApprovals: approvals(t, approved...),
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		last := a[len(a)-1]
		held, refused := answered(last)
		if last.GetState() != delegationv1.Answer_STATE_APPLIED || !slices.Equal(held, want) || !slices.Equal(refused, wantRefused) {
			t.Fatalf("answer %v, want it applied with %q and %q refused", last, want, wantRefused)
		}
		u := w.root(project)
		got, err := rootHosts(u)
		m, rev, _ := rootMembers(u)
		if err != nil || rev != gen || !slices.Equal(got, want) || !slices.Equal(m.Viewers, viewers) {
			t.Fatalf("the root holds %q and viewers %q at %d (%v), want %q and %q at %d", got, m.Viewers, rev, err, want, viewers, gen)
		}
		if got := events(lines(t)); !slices.Equal(got, wantEvents) {
			t.Fatalf("the log has %q, want %q", got, wantEvents)
		}
	}
	list := func(s ...string) []string { return s }

	apply(1, nil, nil, nil, nil, nil)
	apply(2, nil, list(hostAPI, hostDenied), list(hostAPI), list(hostDenied+" DENIED"),
		list("refused a.files.example.net user_1", "applied api.example.com user_1"))
	// Signed again, it changes nothing, and the log does not repeat the
	// refusal.
	apply(2, nil, list(hostAPI, hostDenied), list(hostAPI), list(hostDenied+" DENIED"), nil)
	apply(3, nil, list(hostAPI, hostPod), list(hostAPI, hostPod), nil, list("applied www.example.com user_1"))
	// The one that is gone from the list is taken back.
	apply(4, nil, list(hostPod), list(hostPod), nil, list("removed api.example.com"))

	// The platform team denies a host that is open, and the next signing of the
	// same change takes it back. When they deny it no more, it comes back.
	write(strings.Replace(testHostLists, `"^(own`, `"^(www[.]example[.]com|own`, 1))
	apply(4, nil, list(hostPod), nil, list(hostPod+" DENIED"), list("removed www.example.com", "refused www.example.com user_1"))
	write(testHostLists)
	apply(4, nil, list(hostPod), list(hostPod), nil, list("applied www.example.com user_1"))

	// While the lists cannot be read, nothing new is taken, what is open stays,
	// one can be taken back, and the members change.
	write("{")
	bob := list("bob@example.com")
	apply(5, bob, list(hostAPI, hostPod), list(hostPod), list(hostAPI+" NOT_TAKEN"), list("refused api.example.com user_1"))
	apply(6, bob, nil, nil, nil, list("removed www.example.com"))
	write(testHostLists)

	// A root definition from before the field holds back no member.
	schema := ownersOnlySchema()
	props := schema.OpenAPIV3Schema.Properties["spec"].Properties
	props[ViewersField], props[EnabledCapabilitiesField] = props[OwnersField], props[OwnersField]
	props[DisplayNameField], props[DescriptionField] = apiextensionsv1.JSONSchemaProps{Type: "string"}, apiextensionsv1.JSONSchemaProps{Type: "string"}
	w.setRootSchema(schema)
	w.rootFieldServed(t, project, ApprovedHostsField, false)
	apply(7, nil, list(hostAPI), nil, list(hostAPI+" NOT_TAKEN"), list("refused api.example.com user_1"))
	w.setRootSchema(openSchema())
	w.rootFieldServed(t, project, ApprovedHostsField, true)
	apply(7, nil, list(hostAPI), list(hostAPI), nil, list("applied api.example.com user_1"))

	// A broker with no lists takes no new one.
	h.HostLists = nil
	apply(8, nil, list(hostAPI, hostPod), list(hostAPI), list(hostPod+" NOT_TAKEN"), list("refused www.example.com user_1"))
}

// testGitHosts is a part of TestHandlersAgainstAPIServer: the hosts that the
// owners of a project claimed in git approve. testGitChoices gave the broker its
// rights on namespaces.
func (w *world) testGitHosts(t *testing.T) {
	ctx := t.Context()
	const project = "git-hosted"
	if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: project, Labels: map[string]string{ProjectLabel: project}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	write := func(name, content string) string {
		t.Helper()
		f := filepath.Join(dir, name)
		if err := os.WriteFile(f, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		return f
	}
	h, sub := w.handlers(true)
	lines := hostLog(h)
	h.GitProjects = GitProjectsFile(write("projects.json", `{"projects": [{"id": "git-hosted", "owners": ["ann@example.com"]}]}`))
	h.HostLists = HostListsFile(write("hosts.json", testHostLists))
	send := func(gen int64, approved []string, state delegationv1.Answer_State, want string, wantRefused, wantEvents []string) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Subject: "user_1", Email: "ann@example.com", EmailVerified: true, Owners: []string{"ann@example.com"},
			EnabledCapabilities: []string{"database"}, HostApprovals: approvals(t, approved...),
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		last := a[len(a)-1]
		held, refused := answered(last)
		ns, err := w.adminCS.CoreV1().Namespaces().Get(ctx, project, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		got := ns.Annotations[ApprovedHostsAnnotation]
		if last.GetState() != state || got != want || !slices.Equal(refused, wantRefused) {
			t.Fatalf("answer %v and annotation %q, want %v with %q and %q refused", last, got, state, want, wantRefused)
		}
		if state == delegationv1.Answer_STATE_APPLIED && strings.Join(held, ",") != want {
			t.Fatalf("the answer has %q, want %q", held, want)
		}
		if got := events(lines(t)); !slices.Equal(got, wantEvents) {
			t.Fatalf("the log has %q, want %q", got, wantEvents)
		}
	}
	const applied, refused = delegationv1.Answer_STATE_APPLIED, delegationv1.Answer_STATE_REFUSED
	both := hostAPI + "," + hostPod
	send(1, []string{hostAPI, hostPod, hostDenied}, applied, both, []string{hostDenied + " DENIED"},
		[]string{"refused a.files.example.net user_1", "applied api.example.com user_1", "applied www.example.com user_1"})
	send(1, []string{hostAPI, hostPod, hostDenied}, applied, both, []string{hostDenied + " DENIED"}, nil)

	// Git takes the owner away. What they approved stays, the platform team can
	// still close a host of it, and it opens none.
	write("projects.json", `{"projects": [{"id": "git-hosted", "owners": ["zoe@example.com"]}]}`)
	write("hosts.json", strings.Replace(testHostLists, `"^()$"`, `"^(www[.]example[.]com)$"`, 1))
	send(1, []string{hostAPI, hostPod}, applied, hostAPI, []string{hostPod + " DENIED"},
		[]string{"removed www.example.com", "refused www.example.com user_1"})
	write("hosts.json", testHostLists)
	send(1, []string{hostAPI, hostPod}, applied, hostAPI, []string{hostPod + " NOT_TAKEN"}, []string{"refused www.example.com user_1"})
	send(2, []string{hostAPI, hostPod}, refused, hostAPI, nil, nil)
	write("projects.json", `{"projects": [{"id": "git-hosted", "owners": ["ann@example.com"]}]}`)
	send(2, nil, applied, "", nil, []string{"removed api.example.com"})
}
