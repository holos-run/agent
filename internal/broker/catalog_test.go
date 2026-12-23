// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/status"
)

func capability(name string, spec map[string]any, conds ...any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "api.holos.run/v1alpha1", "kind": "Capability",
		"metadata": map[string]any{"name": name, "namespace": DefaultHolosAPINamespace},
		"spec":     spec,
	}}
	if len(conds) > 0 {
		u.Object["status"] = map[string]any{"conditions": conds, "notReadyProjects": []any{"claimed-in-git"}}
	}
	return u
}

func condition(kind, value, reason, message string) any {
	return map[string]any{"type": kind, "status": value, "reason": reason, "message": message}
}

// snapshots records the sets the Catalog sends, from several goroutines.
type snapshots struct {
	mu  sync.Mutex
	got []submitted
	err error
}

func (s *snapshots) Submit(subject, id string, payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.got = append(s.got, submitted{subject, id, payload})
	return nil
}

// sets returns the whole sets sent, in order, and fails for a message that
// is not one of a set as the contract says.
func (s *snapshots) sets(t *testing.T) [][]*consolev1.CapabilityReport {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	var sets [][]*consolev1.CapabilityReport
	for _, g := range s.got {
		var r consolev1.CapabilityReport
		if err := protojson.Unmarshal(g.payload, &r); err != nil {
			t.Fatal(err)
		}
		if g.subject != delegation.CapabilitiesSubject || r.GetReportTime() == nil || r.GetSetNumber() < 1 {
			t.Fatalf("submitted %s %v", g.subject, &r)
		}
		if n := len(sets); n > 0 && sets[n-1][0].GetSetNumber() == r.GetSetNumber() {
			if f := sets[n-1][0]; f.GetSetSize() != r.GetSetSize() || f.GetCatalog() != r.GetCatalog() || !proto.Equal(f.GetConnector(), r.GetConnector()) {
				t.Fatalf("%v contradicts %v of its set", &r, f)
			}
			sets[n-1] = append(sets[n-1], &r)
			continue
		} else if n > 0 && sets[n-1][0].GetSetNumber() > r.GetSetNumber() {
			t.Fatalf("set %d after %d", r.GetSetNumber(), sets[n-1][0].GetSetNumber())
		}
		sets = append(sets, []*consolev1.CapabilityReport{&r})
	}
	return sets
}

// TestReportedCapability: what the broker says of an object, and what it
// never says.
func TestReportedCapability(t *testing.T) {
	manages := func(id string) bool { return slices.Contains([]string{"alpha", "beta"}, id) }
	full := map[string]any{
		"displayName": "Static sites", "description": "Publish files.", "category": "publishing", "contact": "the platform team",
		"access": "Limited", "projects": []any{"beta", "claimed-in-git", "alpha"},
		"enabledByDefault": false, "enabledProjects": []any{"alpha", "mistyped"},
		"instructions": "---\nname: x\n---\nthe customer's own systems",
		"resources":    []any{map[string]any{"group": "example.com", "resource": "things"}},
	}
	for _, tc := range []struct {
		name string
		u    *unstructured.Unstructured
		want *consolev1.CapabilityReport_ReportedCapability
	}{
		{
			"every field",
			capability("static-sites", full,
				condition("ZoneReady", "True", "Other", ""),
				condition("Ready", "False", "ImageUnavailable", "host secret.example.com of claimed-in-git"),
				condition("Enforced", "True", "HeldByServer", "")),
			&consolev1.CapabilityReport_ReportedCapability{
				CapabilityId: "static-sites", DisplayName: "Static sites", Description: "Publish files.", Category: "publishing", Contact: "the platform team",
				Access: consolev1.Capability_ACCESS_LIMITED, UseMethod: consolev1.Capability_USE_METHOD_KUBECTL,
				ReadyReason: "ImageUnavailable", Enforced: true, EnforcedReason: "HeldByServer",
				AvailableProjects: []string{"alpha", "beta"}, UnknownAvailableProjectCount: 1,
				EnabledProjects: []string{"alpha"}, UnknownEnabledProjectCount: 1,
			},
		},
		{
			"an open one with no status, whose lists are not read",
			capability("db", map[string]any{"access": "Open", "projects": []any{"alpha"}, "enabledProjects": []any{"alpha"}}),
			&consolev1.CapabilityReport_ReportedCapability{
				CapabilityId: "db", Access: consolev1.Capability_ACCESS_OPEN, EnabledByDefault: true,
				UseMethod: consolev1.Capability_USE_METHOD_CONNECTOR, ReadyReason: "NotReported", EnforcedReason: "NotReported",
			},
		},
		{
			"an access the broker does not know, a long text and a reason that is a sentence",
			capability("db", map[string]any{"access": "Everyone", "category": strings.Repeat("é", 64)}, condition("Ready", "True", "it reaches db.internal", "")),
			&consolev1.CapabilityReport_ReportedCapability{
				CapabilityId: "db", Category: strings.Repeat("é", 63), EnabledByDefault: true, Ready: true,
				UseMethod: consolev1.Capability_USE_METHOD_CONNECTOR, ReadyReason: "NotReported", EnforcedReason: "NotReported",
			},
		},
		{
			"withdrawn, with fields of the wrong type",
			capability("db", map[string]any{"access": "Withdrawn", "enabledByDefault": "yes", "instructions": int64(1)}),
			&consolev1.CapabilityReport_ReportedCapability{
				CapabilityId: "db", Access: consolev1.Capability_ACCESS_WITHDRAWN,
				UseMethod: consolev1.Capability_USE_METHOD_KUBECTL, ReadyReason: "NotReported", EnforcedReason: "NotReported",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := reportedCapability(tc.u, manages)
			if !proto.Equal(got, tc.want) {
				t.Errorf("got  %v\nwant %v", got, tc.want)
			}
			if s := protojson.Format(got); strings.Contains(s, "claimed-in-git") || strings.Contains(s, "secret.example.com") || strings.Contains(s, "own systems") {
				t.Errorf("the report holds what must stay on the cluster: %s", s)
			}
		})
	}
}

// TestCatalogSet: the size of a set, its order, and what does not fit.
func TestCatalogSet(t *testing.T) {
	c := &Catalog{Log: quietLog()}
	none := func(string) bool { return false }
	if set := c.set(nil, none); len(set) != 1 || set[0].GetCatalog() != consolev1.CapabilityReport_CATALOG_EMPTY || set[0].GetSetSize() != 0 || set[0].GetCapability() != nil {
		t.Errorf("no object: %v", set)
	}
	objects := []unstructured.Unstructured{*capability("9-bad", nil), *capability("a.b", nil)}
	for i := range MaxCapabilities + 5 {
		objects = append(objects, *capability(fmt.Sprintf("c-%03d", MaxCapabilities+4-i), nil))
	}
	set := c.set(objects, none)
	if len(set) != MaxCapabilities || set[0].GetSetSize() != MaxCapabilities || set[0].GetCapability().GetCapabilityId() != "c-000" || set[199].GetCapability().GetCapabilityId() != "c-199" {
		t.Errorf("%d messages, first %v", len(set), set[0])
	}
}

// TestSetNumbers: a number follows the clock and always grows.
func TestSetNumbers(t *testing.T) {
	now := reportTime
	c := &Catalog{Log: quietLog(), File: filepath.Join(t.TempDir(), "catalog.json"), Now: func() time.Time { return now }}
	next := func(want int64, what string) {
		t.Helper()
		n, err := c.nextNumber()
		if err != nil || n != want {
			t.Errorf("%s: %d, %v; want %d", what, n, err, want)
		}
	}
	at := now.Unix()
	next(at, "the first")
	next(at+1, "another in the same second")
	now = now.Add(-time.Hour)
	next(at+2, "the clock went back")
	now = now.Add(time.Hour - 24*time.Hour + 2*time.Second)
	next(now.Unix(), "the number after would be past what the console takes")
	now = now.Add(48 * time.Hour)
	next(now.Unix(), "later")
	if err := os.WriteFile(c.File, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	next(now.Unix(), "a file that does not read")
	now = now.Add(-365 * 24 * time.Hour)
	next(now.Unix(), "after a clock that was a year ahead")
	c.File = filepath.Join(t.TempDir(), "none", "catalog.json")
	if _, err := c.nextNumber(); err == nil {
		t.Error("numbered a set whose number it could not keep")
	}
}

// TestReportCapabilities: the IDs come from the number of the set, and a set
// the publishRule denies in part is not sent at all.
func TestReportCapabilities(t *testing.T) {
	sub, cond := &snapshots{}, &conditions{}
	r := &Reporter{Submitter: &fakeSubmitter{}, Snapshots: sub, Gate: newGate(t, `message.capability.capability_id != "b"`), Conditions: cond}
	c := &Catalog{Log: quietLog(), File: filepath.Join(t.TempDir(), "catalog.json"), Reporter: r, Now: func() time.Time { return reportTime }}
	none := func(string) bool { return false }
	a, b := *capability("a", nil), *capability("b", nil)
	for range 2 {
		if err := c.send(c.set([]unstructured.Unstructured{a}, none)); err != nil {
			t.Fatal(err)
		}
	}
	if len(sub.got) != 2 || sub.got[0].id == sub.got[1].id || !strings.HasSuffix(sub.got[0].id, "/a") {
		t.Fatalf("submitted %v", sub.got)
	}
	if err := c.send(c.set([]unstructured.Unstructured{a, b}, none)); err == nil {
		t.Error("a set that is denied in part is no error")
	}
	if len(sub.got) != 2 || r.Gate.Denied() != 1 || cond.last().Type != Publishing || cond.last().Reason != status.PublishDenied {
		t.Errorf("submitted %d, denied %d, condition %+v", len(sub.got), r.Gate.Denied(), cond.last())
	}
}

// TestCapabilityRuleTakesTheLargest: the rule's cost stays within the limit
// for a capability with every list full.
func TestCapabilityRuleTakesTheLargest(t *testing.T) {
	var ids []string
	for i := range 1000 {
		ids = append(ids, fmt.Sprintf("p%062d", i))
	}
	m := proto.Clone(Samples()[3].Message).(*consolev1.CapabilityReport)
	m.Capability.Description = strings.Repeat("é", 1024)
	m.Capability.AvailableProjects, m.Capability.EnabledProjects = ids, ids
	g := newGate(t, "")
	if err := g.Check(delegation.CapabilitiesSubject, m); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*consolev1.CapabilityReport){
		"a sentence as a reason":  func(m *consolev1.CapabilityReport) { m.Capability.ReadyReason = "no route to db.internal" },
		"a long description":      func(m *consolev1.CapabilityReport) { m.Capability.Description += "x" },
		"text among the projects": func(m *consolev1.CapabilityReport) { m.Capability.EnabledProjects = []string{"a b"} },
		"an address with a query": func(m *consolev1.CapabilityReport) { m.Connector.Uri += "?token=x" },
	} {
		bad := proto.Clone(m).(*consolev1.CapabilityReport)
		change(bad)
		if g.Check(delegation.CapabilitiesSubject, bad) == nil {
			t.Errorf("allowed %s", name)
		}
	}
}

func TestNewConnector(t *testing.T) {
	if c, err := NewConnector("", true); c != nil || err != nil {
		t.Errorf("no address: %v, %v", c, err)
	}
	if c, err := NewConnector("https://holos-api.dev-east.example.com:8443/mcp", true); err != nil || !c.GetCloudReachable() {
		t.Errorf("%v, %v", c, err)
	}
	for _, bad := range []string{
		"http://a.example.com/mcp", "https://A.example.com", "https://user@a.example.com", "https://a.example.com/?q", "https://a.example.com/$(id)",
		"https://192.0.2.1/mcp", "https://-a.example.com", "https://a..example.com", "https://a.example.com:0", "https://a.example.com:65536",
		"https://a.example.com/" + strings.Repeat("a", 512),
	} {
		if _, err := NewConnector(bad, false); err == nil {
			t.Errorf("took %s", bad)
		}
	}
}

// TestCatalogAgainstAPIServer runs the Catalog against a real API server, as
// an account with the rights the distro renders: a cluster without the kind,
// the kind as it appears, no right to it, and each change after.
func TestCatalogAgainstAPIServer(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("no kube-apiserver: set KUBEBUILDER_ASSETS, as CI does with setup-envtest")
	}
	ctx := t.Context()
	env := &envtest.Environment{}
	admin, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	user, err := env.AddUser(envtest.User{Name: brokerUser}, nil)
	if err != nil {
		t.Fatal(err)
	}
	adminCS, adminDyn := kubernetes.NewForConfigOrDie(admin), dynamic.NewForConfigOrDie(admin)
	for _, ns := range []string{DefaultHolosAPINamespace, "other"} {
		if _, err := adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	sub, cond := &snapshots{}, &conditions{}
	store := &PlacementStore{Changed: make(chan struct{}, 1)}
	connector, err := NewConnector("https://holos-api.example.com/mcp", true)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "catalog.json")
	c := &Catalog{
		Dynamic: dynamic.NewForConfigOrDie(user.Config()), Discovery: kubernetes.NewForConfigOrDie(user.Config()).Discovery(),
		Namespace: DefaultHolosAPINamespace, Connector: connector, Store: store, File: file, Conditions: cond, Log: quietLog(),
		Reporter: &Reporter{Snapshots: sub, Gate: newGate(t, ""), Conditions: cond},
		Poll:     200 * time.Millisecond, Settle: 50 * time.Millisecond, Spacing: 50 * time.Millisecond,
	}
	go c.Run(ctx)
	latest := func() []*consolev1.CapabilityReport {
		if s := sub.sets(t); len(s) > 0 {
			return s[len(s)-1]
		}
		return nil
	}
	catalog := func(want consolev1.CapabilityReport_Catalog, size int) func() bool {
		return func() bool {
			s := latest()
			return len(s) > 0 && s[0].GetCatalog() == want && int(s[0].GetSetSize()) == size && len(s) == max(size, 1)
		}
	}

	eventually(t, "a cluster with no Holos API", catalog(consolev1.CapabilityReport_CATALOG_NO_HOLOS_API, 0))
	eventually(t, "the condition NoHolosAPI", func() bool { return cond.last().Reason == NoHolosAPI && cond.last().Status == status.True })
	if latest()[0].GetConnector().GetUri() != connector.GetUri() {
		t.Errorf("no connector in %v", latest())
	}

	if _, err := envtest.InstallCRDs(admin, envtest.CRDInstallOptions{CRDs: []*apiextensionsv1.CustomResourceDefinition{{
		ObjectMeta: metav1.ObjectMeta{Name: "capabilities.api.holos.run"},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: CapabilityResource.Group, Scope: apiextensionsv1.NamespaceScoped,
			Names:    apiextensionsv1.CustomResourceDefinitionNames{Kind: "Capability", ListKind: "CapabilityList", Plural: "capabilities", Singular: "capability"},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{Name: CapabilityResource.Version, Served: true, Storage: true, Schema: openSchema()}},
		},
	}}}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the condition with no right to the kind", func() bool {
		return cond.last().Reason == CapabilitiesUnreadable && strings.Contains(cond.last().Message, "forbidden")
	})
	if n := len(sub.sets(t)); n != 1 {
		t.Errorf("%d sets while the broker cannot read, want the first alone", n)
	}

	if _, err := adminCS.RbacV1().Roles(DefaultHolosAPINamespace).Create(ctx, &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: "broker"}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{CapabilityResource.Group}, Resources: []string{CapabilityResource.Resource}, Verbs: []string{"get", "list", "watch"}},
	}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := adminCS.RbacV1().RoleBindings(DefaultHolosAPINamespace).Create(ctx, &rbacv1.RoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "broker"},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: "broker"},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "an empty catalog", catalog(consolev1.CapabilityReport_CATALOG_EMPTY, 0))

	objects := adminDyn.Resource(CapabilityResource)
	other := capability("elsewhere", map[string]any{"access": "Open"})
	other.SetNamespace("other")
	if _, err := objects.Namespace("other").Create(ctx, other, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, u := range []*unstructured.Unstructured{
		capability("static-sites", map[string]any{"access": "Limited", "projects": []any{"alpha"}}),
		capability("database", map[string]any{"access": "Open"}),
	} {
		if _, err := objects.Namespace(DefaultHolosAPINamespace).Create(ctx, u, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "a set of two", catalog(consolev1.CapabilityReport_CATALOG_SERVED, 2))
	sites := func() *consolev1.CapabilityReport_ReportedCapability {
		s := latest()
		return s[len(s)-1].GetCapability()
	}
	if r := sites(); r.GetCapabilityId() != "static-sites" || r.GetUnknownAvailableProjectCount() != 1 || len(r.GetAvailableProjects()) != 0 {
		t.Errorf("static sites before the claim: %v", r)
	}

	// A claim and a release of the project the list names.
	for _, purpose := range []delegation.Purpose{delegation.PurposeClaim, delegation.PurposeRelease} {
		if err := store.Put(ctx, "alpha", Placement{Placement: "dev-east", Generation: 1, Purpose: purpose}); err != nil {
			t.Fatal(err)
		}
		want := purpose == delegation.PurposeClaim
		eventually(t, "the project after "+string(purpose), func() bool { return slices.Contains(sites().GetAvailableProjects(), "alpha") == want })
	}

	// Nothing changed: nothing is sent.
	time.Sleep(500 * time.Millisecond)
	n := len(sub.sets(t))
	time.Sleep(time.Second)
	if got := len(sub.sets(t)); got != n {
		t.Errorf("%d more sets with no change", got-n)
	}

	if err := objects.Namespace(DefaultHolosAPINamespace).Delete(ctx, "database", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "a set of one", catalog(consolev1.CapabilityReport_CATALOG_SERVED, 1))
	if c := cond.last(); c.Type != Reported || c.Reason != CatalogReported || c.Status != status.True {
		t.Errorf("condition %+v", c)
	}
	var f catalogFile
	if b, err := os.ReadFile(file); err != nil || json.Unmarshal(b, &f) != nil || f.SetNumber != latest()[0].GetSetNumber() {
		t.Errorf("kept %v, %v; want the last set's number", f, err)
	}
}

// TestCatalogSendsAgain: the same set goes out again after the interval,
// and after a failure.
func TestCatalogSendsAgain(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("no kube-apiserver: set KUBEBUILDER_ASSETS, as CI does with setup-envtest")
	}
	env := &envtest.Environment{}
	admin, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	sub, cond := &snapshots{err: os.ErrPermission}, &conditions{}
	c := &Catalog{
		Dynamic: dynamic.NewForConfigOrDie(admin), Discovery: kubernetes.NewForConfigOrDie(admin).Discovery(), Namespace: DefaultHolosAPINamespace,
		File: filepath.Join(t.TempDir(), "catalog.json"), Conditions: cond, Log: quietLog(),
		Reporter: &Reporter{Snapshots: sub, Gate: newGate(t, ""), Conditions: cond},
		Poll:     50 * time.Millisecond, Interval: 300 * time.Millisecond,
	}
	go c.Run(t.Context())
	eventually(t, "the condition of a set not sent", func() bool { return cond.last().Reason == CapabilitiesNotSent })
	sub.mu.Lock()
	sub.err = nil
	sub.mu.Unlock()
	eventually(t, "three equal sets", func() bool { return len(sub.sets(t)) >= 3 })
}

// TestCatalogNotSent: while the allowlist denies the set or the uplink is
// down nothing goes out, and the condition says so at each poll.
func TestCatalogNotSent(t *testing.T) {
	for name, tc := range map[string]struct {
		rule string
		down bool
		want string
	}{
		"denied":      {rule: "false", want: "publishRule"},
		"uplink down": {down: true, want: "uplink is down"},
	} {
		t.Run(name, func(t *testing.T) {
			sub, cond := &snapshots{}, &conditions{}
			down := make(chan bool, 1)
			down <- tc.down
			isDown := func() bool { v := <-down; down <- v; return v }
			c := &Catalog{
				Discovery: noAPI{}, File: filepath.Join(t.TempDir(), "catalog.json"), Conditions: cond, Log: quietLog(), UplinkDown: isDown,
				Reporter: &Reporter{Snapshots: sub, Gate: newGate(t, tc.rule), Conditions: cond}, Poll: 20 * time.Millisecond,
			}
			go c.Run(t.Context())
			time.Sleep(300 * time.Millisecond)
			if l := cond.last(); l.Type != Reported || l.Status != status.False || l.Reason != CapabilitiesNotSent || !strings.Contains(l.Message, tc.want) {
				t.Errorf("condition %+v", l)
			}
			if n := len(sub.sets(t)); n != 0 {
				t.Errorf("sent %d sets", n)
			}
			if tc.down {
				<-down
				down <- false
				eventually(t, "the set once the uplink is back", func() bool { return len(sub.sets(t)) == 1 && cond.last().Reason == NoHolosAPI })
			}
		})
	}
}

// noAPI is the discovery of a cluster without the Capability kind.
type noAPI struct{ discovery.DiscoveryInterface }

func (noAPI) ServerResourcesForGroupVersion(string) (*metav1.APIResourceList, error) {
	return nil, apierrors.NewNotFound(schema.GroupResource{}, "")
}
