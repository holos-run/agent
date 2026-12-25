// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/time/rate"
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
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/holos-run/api/catalog"
	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/status"
)

// usage returns the reports of the counts that were sent, in order, and fails
// for one that breaks a rule of the contract.
func (s *snapshots) usage(t *testing.T) []*consolev1.CapabilityUsageReport {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := map[string]bool{}
	var out []*consolev1.CapabilityUsageReport
	for _, g := range s.got {
		var r consolev1.CapabilityUsageReport
		if err := protojson.Unmarshal(g.payload, &r); err != nil {
			t.Fatal(err)
		}
		if g.subject != delegation.CapabilityUsageSubject || ids[g.id] {
			t.Fatalf("submitted %s %s", g.subject, g.id)
		}
		ids[g.id] = true
		if err := catalog.CheckUsageReport(&r); err != nil {
			t.Fatal(err)
		}
		if len(g.payload) > catalog.MaxUsageBytes {
			t.Fatalf("a report of %d bytes", len(g.payload))
		}
		out = append(out, &r)
	}
	return out
}

var (
	sitesOffered  = OfferedKind{"static-sites", sitesKind.Group, "sites"}
	vaultsOffered = OfferedKind{"vaults", sitesKind.Group, "vaults"}
)

// said returns what a report says of a project, as "<capability>=<count>", with
// "?" for a kind that was not counted, or "no data" when it is not there.
func said(r *consolev1.CapabilityUsageReport, project string) string {
	for _, p := range r.GetProjects() {
		if p.GetProjectId() != project {
			continue
		}
		var out []string
		for i, k := range r.GetKinds() {
			n := "0"
			for _, c := range p.GetCounts() {
				if int(c.GetKindNumber()) == i+1 {
					n = fmt.Sprint(c.GetCount())
				}
			}
			if slices.Contains(p.GetNotCountedKindNumbers(), int32(i+1)) {
				n = "?"
			}
			out = append(out, k.GetCapabilityId()+"="+n)
		}
		for _, k := range r.GetNotCounted() {
			out = append(out, k.GetCapabilityId()+"=?")
		}
		return strings.Join(out, " ")
	}
	return "no data"
}

// accepts records what each request to the API server says it takes.
type accepts struct {
	http.RoundTripper
	mu  sync.Mutex
	got map[string]string
}

func (a *accepts) RoundTrip(r *http.Request) (*http.Response, error) {
	a.mu.Lock()
	a.got[r.Method+" "+r.URL.Path] = r.Header.Get("Accept")
	a.mu.Unlock()
	return a.RoundTripper.RoundTrip(r)
}

// TestUsageAgainstAPIServer runs Usage against a real API server, as an account
// that may list one kind and no more: the numbers reach the console, a kind it
// may not list is not a zero, and nothing of an object leaves the cluster.
func TestUsageAgainstAPIServer(t *testing.T) {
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
	adminCS, sites := kubernetes.NewForConfigOrDie(admin), dynamic.NewForConfigOrDie(admin).Resource(sitesKind)
	var crds []*apiextensionsv1.CustomResourceDefinition
	for kind, resource := range map[string]string{"Site": "sites", "Vault": "vaults"} {
		crds = append(crds, &apiextensionsv1.CustomResourceDefinition{
			ObjectMeta: metav1.ObjectMeta{Name: resource + "." + sitesKind.Group},
			Spec: apiextensionsv1.CustomResourceDefinitionSpec{
				Group: sitesKind.Group, Scope: apiextensionsv1.NamespaceScoped,
				Names:    apiextensionsv1.CustomResourceDefinitionNames{Kind: kind, ListKind: kind + "List", Plural: resource, Singular: strings.ToLower(kind)},
				Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{Name: sitesKind.Version, Served: true, Storage: true, Schema: openSchema()}},
			},
		})
	}
	if _, err := envtest.InstallCRDs(admin, envtest.CRDInstallOptions{CRDs: crds}); err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{"alpha", "from-git", "elsewhere"} {
		if _, err := adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"one", "two"} {
		for _, ns := range []string{"alpha", "elsewhere"} {
			if _, err := sites.Namespace(ns).Create(ctx, site(ns, name), metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
	}
	// List alone, with no watch and no get.
	if _, err := adminCS.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: "sites"}, Rules: []rbacv1.PolicyRule{
		{APIGroups: []string{sitesKind.Group}, Resources: []string{"sites"}, Verbs: []string{"list"}},
	}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := adminCS.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: "sites"},
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "sites"},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser}},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	store := &PlacementStore{}
	if err := store.Put(ctx, "alpha", Placement{Placement: "dev-east", Generation: 1, Purpose: delegation.PurposeClaim}); err != nil {
		t.Fatal(err)
	}
	seen := &accepts{got: map[string]string{}}
	cfg := rest.CopyConfig(user.Config())
	cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper { seen.RoundTripper = rt; return seen })
	sub, cond := &snapshots{}, &conditions{}
	s := &Usage{
		Metadata: metadata.NewForConfigOrDie(cfg), Discovery: kubernetes.NewForConfigOrDie(user.Config()).Discovery(),
		Store: store, File: filepath.Join(t.TempDir(), "usage.json"), Conditions: cond, Log: quietLog(),
		GitProjects: func() (*consolev1.GitProjectsReport, error) {
			return &consolev1.GitProjectsReport{Projects: []*consolev1.GitProjectsReport_ReportedProject{{ProjectId: "from-git"}}}, nil
		},
		Reporter: &Reporter{Snapshots: sub, Gate: newGate(t, ""), Conditions: cond},
		Poll:     50 * time.Millisecond, Interval: 100 * time.Millisecond,
	}
	go s.Run(ctx)
	latest := func() *consolev1.CapabilityUsageReport {
		all := sub.usage(t)
		if len(all) == 0 {
			return nil
		}
		return all[len(all)-1]
	}
	time.Sleep(200 * time.Millisecond)
	if latest() != nil {
		t.Error("a report before the capabilities are read")
	}

	s.Offer([]OfferedKind{sitesOffered, vaultsOffered, {"zoo", "zoo.example.com", "animals"}})
	eventually(t, "the counts", func() bool {
		return said(latest(), "alpha") == "static-sites=2 vaults=? zoo=?" && said(latest(), "from-git") == "static-sites=0 vaults=? zoo=?"
	})
	eventually(t, "the condition", func() bool {
		c := cond.last()
		return c.Reason == UsageNotCounted && c.Status == status.False && strings.Contains(c.Message, "vaults.api.example.com, animals.zoo.example.com")
	})
	if said(latest(), "elsewhere") != "no data" {
		t.Error("counted a namespace that is no project's")
	}

	// The highest count of the day stays.
	if err := sites.Namespace("alpha").Delete(ctx, "one", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	n := len(sub.usage(t))
	eventually(t, "more reports", func() bool { return len(sub.usage(t)) > n+3 })
	if got := said(latest(), "alpha"); got != "static-sites=2 vaults=? zoo=?" {
		t.Errorf("after a delete: %s", got)
	}
	s.Offer([]OfferedKind{sitesOffered})
	eventually(t, "the condition with no such kind", func() bool { return cond.last().Reason == UsageSent && cond.last().Status == status.True })

	path := "GET /apis/api.example.com/v1/sites"
	seen.mu.Lock()
	defer seen.mu.Unlock()
	if a := seen.got[path]; !strings.HasPrefix(a, "application/vnd.kubernetes.protobuf;as=PartialObjectMetadataList;") {
		t.Errorf("%s asks for %q first, not the metadata alone", path, a)
	}
	b, err := os.ReadFile(s.File)
	if err != nil {
		t.Fatal(err)
	}
	sub.mu.Lock()
	defer sub.mu.Unlock()
	for _, g := range append(sub.got, submitted{payload: b}) {
		for _, no := range []string{"keep-", "elsewhere", "eve@", `"one"`, `"two"`} {
			if strings.Contains(string(g.payload), no) {
				t.Fatalf("%q left the cluster: %s", no, g.payload)
			}
		}
	}
}

// fakeCluster is an API server's lists of metadata, and what it serves. It has
// the kinds that objects names, each with a number of objects in a namespace.
type fakeCluster struct {
	discovery.DiscoveryInterface
	metadata.Getter
	objects map[schema.GroupResource]map[string]int32
	// refuse is the kind it does not let anyone list.
	refuse schema.GroupResource
	// during runs in each list.
	during func()
	kind   schema.GroupResource
}

func (f fakeCluster) ServerGroups() (*metav1.APIGroupList, error) {
	// A discovery client that keeps no group at all answers with none.
	groups := map[string]bool{"apps": true}
	for k := range f.objects {
		groups[k.Group] = true
	}
	out := &metav1.APIGroupList{}
	for g := range groups {
		v := metav1.GroupVersionForDiscovery{GroupVersion: g + "/v1", Version: "v1"}
		out.Groups = append(out.Groups, metav1.APIGroup{Name: g, PreferredVersion: v, Versions: []metav1.GroupVersionForDiscovery{v}})
	}
	return out, nil
}

func (f fakeCluster) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	out := &metav1.APIResourceList{GroupVersion: gv}
	for k := range f.objects {
		if k.Group+"/v1" == gv {
			out.APIResources = append(out.APIResources, metav1.APIResource{Name: k.Resource, Namespaced: true})
		}
	}
	return out, nil
}

func (f fakeCluster) Resource(gvr schema.GroupVersionResource) metadata.Getter {
	f.kind = gvr.GroupResource()
	return f
}

func (f fakeCluster) List(context.Context, metav1.ListOptions) (*metav1.PartialObjectMetadataList, error) {
	if f.during != nil {
		f.during()
	}
	if f.kind == f.refuse {
		return nil, apierrors.NewForbidden(f.kind, "", errors.New("no right"))
	}
	out := &metav1.PartialObjectMetadataList{}
	for ns, n := range f.objects[f.kind] {
		for range n {
			out.Items = append(out.Items, metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{Namespace: ns}})
		}
	}
	return out, nil
}

// usageWorld is a Usage of a fake cluster, with a clock that a test moves.
type usageWorld struct {
	*Usage
	api  *fakeCluster
	sub  *snapshots
	cond *conditions
	at   time.Time
	git  *consolev1.GitProjectsReport
	// gitErr is why the file of git's projects cannot be read.
	gitErr error
}

func newUsageWorld(t *testing.T, publishRule string) *usageWorld {
	w := &usageWorld{
		api: &fakeCluster{objects: map[schema.GroupResource]map[string]int32{}}, sub: &snapshots{}, cond: &conditions{},
		at: time.Date(2026, 1, 31, 23, 59, 0, 0, time.UTC), git: &consolev1.GitProjectsReport{},
	}
	w.Usage = &Usage{
		Metadata: w.api, Discovery: w.api, Store: &PlacementStore{}, File: filepath.Join(t.TempDir(), "usage.json"), Conditions: w.cond, Log: quietLog(),
		GitProjects: func() (*consolev1.GitProjectsReport, error) { return w.git, w.gitErr },
		Reporter:    &Reporter{Snapshots: w.sub, Gate: newGate(t, publishRule), Conditions: w.cond},
		Now:         func() time.Time { return w.at },
	}
	w.load()
	w.bytes = rate.NewLimiter(rate.Inf, 0)
	return w
}

func (k OfferedKind) groupResource() schema.GroupResource {
	return schema.GroupResource{Group: k.Group, Resource: k.Resource}
}

// has gives each project n objects of each of the kinds, and a namespace that
// is no project's too.
func (w *usageWorld) has(t *testing.T, n int32, kinds ...OfferedKind) {
	t.Helper()
	projects, err := w.projects(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range kinds {
		in := map[string]int32{"elsewhere": 9}
		for _, p := range projects {
			in[p.id] = n
		}
		w.api.objects[k.groupResource()] = in
	}
}

// counted counts the kinds when each project has n objects of each.
func (w *usageWorld) counted(t *testing.T, n int32, kinds ...OfferedKind) {
	t.Helper()
	w.has(t, n, kinds...)
	uncounted, failure, err := w.count(t.Context(), kinds)
	if err == nil {
		err = w.keep()
	}
	if err != nil || failure != nil || len(uncounted) != 0 {
		t.Fatalf("not counted %v: %v, %v", uncounted, failure, err)
	}
}

// day returns what the messages of a day say of a project.
func (w *usageWorld) day(t *testing.T, day, project string) string {
	t.Helper()
	d := w.days[day]
	if d == nil {
		return "no day"
	}
	all, err := d.reports(day, w.at, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range all {
		if s := said(r, project); s != "no data" {
			return s
		}
	}
	return "no data"
}

// TestUsageDays: the days are UTC's, the broker keeps seven of them through a
// restart, and a released project is counted until its namespace is gone.
func TestUsageDays(t *testing.T) {
	w := newUsageWorld(t, "")
	ctx := context.Background()
	put := func(p Placement) {
		t.Helper()
		if err := w.Store.Put(ctx, "alpha", p); err != nil {
			t.Fatal(err)
		}
	}
	want := func(day, project, what string) {
		t.Helper()
		if got := w.day(t, day, project); got != what {
			t.Errorf("%s of %s: %s, want %s", day, project, got, what)
		}
	}
	put(Placement{Generation: 1, Purpose: delegation.PurposeClaim})
	w.git.Projects = []*consolev1.GitProjectsReport_ReportedProject{{ProjectId: "alpha"}, {ProjectId: "from-git"}}
	// 15:59 in California is the last minute of the day in UTC.
	w.at = w.at.In(time.FixedZone("PST", -8*3600))
	w.counted(t, 3, sitesOffered)
	w.at = w.at.Add(2 * time.Minute)
	w.counted(t, 1, sitesOffered)
	want("2026-01-31", "alpha", "static-sites=3")
	want("2026-02-01", "alpha", "static-sites=1")
	if n := len(w.days["2026-01-31"].Projects); n != 2 {
		t.Errorf("%d projects, and the one that both claim is the console's", n)
	}

	// Another broker process, on the same volume.
	next := newUsageWorld(t, "")
	next.File, next.Store, next.git, next.at = w.File, w.Store, w.git, w.at
	next.load()
	if all, err := next.days["2026-01-31"].reports("2026-01-31", next.at, next.gitRead); err != nil || len(all) != 1 || said(all[0], "from-git") != "no data" {
		t.Errorf("git's projects before the broker read whether it may name them: %v, %v", all, err)
	}
	w = next
	want("2026-01-31", "alpha", "static-sites=3")
	w.counted(t, 0, sitesOffered)
	want("2026-02-01", "alpha", "static-sites=1")

	// A project that goes, and a capability that comes, later that day: what was
	// not counted for a project is no zero.
	put(Placement{Generation: 2, Purpose: delegation.PurposeRelease, Root: true})
	w.at = w.at.AddDate(0, 0, 1)
	w.counted(t, 2, sitesOffered)
	want("2026-02-02", "alpha", "static-sites=2")
	put(Placement{Generation: 2, Purpose: delegation.PurposeRelease, Root: true, DeletedAt: w.at})
	w.git.Projects = w.git.Projects[1:]
	w.counted(t, 5, sitesOffered, vaultsOffered)
	want("2026-02-02", "alpha", "static-sites=2 vaults=?")
	want("2026-02-02", "from-git", "static-sites=5 vaults=5")

	// The platform team withholds git's projects.
	w.git = &consolev1.GitProjectsReport{Withheld: true}
	w.counted(t, 5, sitesOffered)
	want("2026-02-02", "from-git", "no data")
	want("2026-01-31", "from-git", "no data")
	want("2026-01-31", "alpha", "static-sites=3")

	w.at = time.Date(2026, 2, 6, 12, 0, 0, 0, time.UTC)
	w.counted(t, 1, sitesOffered)
	want("2026-01-31", "alpha", "static-sites=3")
	w.at = w.at.AddDate(0, 0, 1)
	w.counted(t, 1, sitesOffered)
	want("2026-01-31", "alpha", "no day")
	// The clock was ahead.
	w.at = time.Date(2026, 2, 5, 0, 0, 0, 0, time.UTC)
	w.counted(t, 1, sitesOffered)
	want("2026-02-07", "alpha", "no day")

	// A round that begins before midnight and ends after it is of neither day.
	put(Placement{Generation: 3, Purpose: delegation.PurposeClaim})
	w.counted(t, 1, sitesOffered)
	w.at = time.Date(2026, 2, 5, 23, 59, 59, 0, time.UTC)
	w.api.during = func() { w.at = w.at.Add(time.Second) }
	w.counted(t, 8, sitesOffered)
	want("2026-02-05", "alpha", "static-sites=1")
	want("2026-02-06", "alpha", "no day")
	w.api.during = nil

	// A file that is no such file starts again.
	for _, broken := range []string{"{", `{"2026-02-05": null}`, `{"2026-02-05": {"kinds": {"x": true}, "projects": {}}}`, `{"2026-02-05": {"kinds": {}, "projects": {"x": {}}}}`} {
		if err := os.WriteFile(w.File, []byte(broken), 0o600); err != nil {
			t.Fatal(err)
		}
		if w.load(); len(w.days) != 0 {
			t.Errorf("%s: %v", broken, w.days)
		}
	}
}

// TestUsageReports: a day of many projects is many messages, each within the
// limit and each whole in itself, and the base rule takes them.
func TestUsageReports(t *testing.T) {
	w := newUsageWorld(t, "")
	for i := range MaxGitProjects {
		w.git.Projects = append(w.git.Projects, &consolev1.GitProjectsReport_ReportedProject{ProjectId: fmt.Sprintf("p%d", i)})
	}
	var kinds []OfferedKind
	for i := range 20 {
		kinds = append(kinds, OfferedKind{fmt.Sprintf("capability-%02d", i), "api.example.com", "things"})
	}
	w.counted(t, 7, kinds...)
	if err := w.send(t.Context(), w.at); err != nil {
		t.Fatal(err)
	}
	projects := map[string]int{}
	all := w.sub.usage(t)
	for _, r := range all {
		if len(r.GetKinds()) != len(kinds) {
			t.Errorf("a message with %d kinds", len(r.GetKinds()))
		}
		for _, p := range r.GetProjects() {
			projects[p.GetProjectId()] += len(p.GetCounts())
		}
	}
	t.Logf("%d messages", len(all))
	if len(all) < 2 || len(projects) != MaxGitProjects || projects["p1999"] != len(kinds) {
		t.Errorf("%d messages of %d projects", len(all), len(projects))
	}

	// The most kinds, each with a count.
	w = newUsageWorld(t, "")
	w.git.Projects = []*consolev1.GitProjectsReport_ReportedProject{{ProjectId: "a"}, {ProjectId: "b"}, {ProjectId: "c"}}
	kinds = nil
	for i := range catalog.MaxUsageKinds {
		kinds = append(kinds, OfferedKind{"c", "g.x", fmt.Sprintf("r%d", i)})
	}
	w.counted(t, 1, kinds...)
	if err := w.send(t.Context(), w.at); err != nil {
		t.Errorf("the most kinds: %v", err)
	}
	w.sub.usage(t)
	more := OfferedKind{"d", "g.x", "more"}
	w.has(t, 1, more)
	uncounted, err, _ := w.count(t.Context(), append(kinds, more))
	if !slices.Equal(uncounted, []string{"more.g.x"}) || err == nil || len(w.days["2026-01-31"].Kinds) != catalog.MaxUsageKinds {
		t.Errorf("one kind more: %d not counted, %v", len(uncounted), err)
	}
}

func TestCapabilityUsageRule(t *testing.T) {
	g := newGate(t, "")
	for name, change := range map[string]func(*consolev1.CapabilityUsageReport){
		"text as a day":            func(r *consolev1.CapabilityUsageReport) { r.Day = "today" },
		"text as a kind":           func(r *consolev1.CapabilityUsageReport) { r.Kinds[0].Resource = "a b" },
		"text as a kind not there": func(r *consolev1.CapabilityUsageReport) { r.NotCounted[0].Group = "no route" },
		"text as a project":        func(r *consolev1.CapabilityUsageReport) { r.Projects[0].ProjectId = "a b" },
	} {
		bad := proto.Clone(Samples()[6].Message).(*consolev1.CapabilityUsageReport)
		if err := catalog.CheckUsageReport(bad); err != nil {
			t.Fatal(err)
		}
		change(bad)
		if g.Check(delegation.CapabilityUsageSubject, bad) == nil {
			t.Errorf("allowed %s", name)
		}
	}
}

// TestUsageRounds: the broker sends at its start and each hour, tries again some
// minutes after a failure, sends nothing while the uplink is down, and says each
// in its condition.
func TestUsageRounds(t *testing.T) {
	setup := func(t *testing.T, rule string) (*usageWorld, func(after time.Duration, sent int, reason status.Reason)) {
		w := newUsageWorld(t, rule)
		w.at = time.Date(2026, 1, 31, 8, 0, 0, 0, time.UTC)
		w.git.Projects = []*consolev1.GitProjectsReport_ReportedProject{{ProjectId: "alpha"}}
		w.has(t, 1, sitesOffered)
		return w, func(after time.Duration, sent int, reason status.Reason) {
			t.Helper()
			w.at = w.at.Add(after)
			w.round(t.Context(), []OfferedKind{sitesOffered})
			if n := len(w.sub.usage(t)); n != sent || w.cond.last().Reason != reason {
				t.Errorf("at %s: %d reports and %v, want %d and %s", w.at.Format(time.TimeOnly), n, w.cond.last(), sent, reason)
			}
		}
	}
	t.Run("each hour", func(t *testing.T) {
		w, round := setup(t, "")
		round(0, 1, UsageSent)
		w.has(t, 4, sitesOffered)
		round(time.Minute, 1, UsageSent)
		w.has(t, 2, sitesOffered)
		round(58*time.Minute, 1, UsageSent)
		round(time.Minute, 2, UsageSent)
		all := w.sub.usage(t)
		if said(all[0], "alpha") != "static-sites=1" || said(all[1], "alpha") != "static-sites=4" {
			t.Errorf("sent %v", all)
		}
		// This day first, then the one before it.
		round(16*time.Hour, 4, UsageSent)
		if all = w.sub.usage(t); all[2].GetDay() != "2026-02-01" || all[3].GetDay() != "2026-01-31" {
			t.Errorf("sent %v", all[2:])
		}
	})
	t.Run("a full spool", func(t *testing.T) {
		w, round := setup(t, "")
		w.sub.err = errors.New("full")
		round(0, 0, UsageNotSent)
		w.sub.err = nil
		round(4*time.Minute, 0, UsageNotSent)
		if !strings.Contains(w.cond.last().Message, "full") {
			t.Errorf("the condition %v", w.cond.last())
		}
		round(time.Minute, 1, UsageSent)
	})
	t.Run("the uplink is down", func(t *testing.T) {
		w, round := setup(t, "")
		down := true
		w.UplinkDown = func() bool { return down }
		round(0, 0, UsageNotSent)
		if _, err := os.Stat(w.File); err != nil {
			t.Errorf("it keeps no counts: %v", err)
		}
		down = false
		round(time.Minute, 1, UsageSent)
	})
	t.Run("denied", func(t *testing.T) {
		w, round := setup(t, `subject != "holos.console.broker.usage"`)
		round(0, 0, UsageNotSent)
		round(time.Minute, 0, UsageNotSent)
		if n := w.Reporter.Gate.Denied(); n != 1 {
			t.Errorf("denied %d times in a minute", n)
		}
		round(time.Hour, 0, UsageNotSent)
		if n := w.Reporter.Gate.Denied(); n != 2 {
			t.Errorf("denied %d times in an hour", n)
		}
	})
	t.Run("no right to list", func(t *testing.T) {
		w, round := setup(t, "")
		w.api.refuse = sitesOffered.groupResource()
		round(0, 1, UsageNotCounted)
		if got := said(w.sub.usage(t)[0], "alpha"); got != "static-sites=?" {
			t.Errorf("sent %s", got)
		}
		w.api.refuse = schema.GroupResource{}
		round(time.Hour, 2, UsageSent)
		if got := said(w.sub.usage(t)[1], "alpha"); got != "static-sites=1" {
			t.Errorf("sent %s", got)
		}
	})
	t.Run("a volume that cannot be written", func(t *testing.T) {
		w, round := setup(t, "")
		w.File = filepath.Join(t.TempDir(), "none", "usage.json")
		round(0, 1, UsageNotKept)
	})
	t.Run("git's projects cannot be read", func(t *testing.T) {
		w, round := setup(t, "")
		round(0, 1, UsageSent)
		w.gitErr = errors.New("no file")
		round(time.Hour, 2, UsageSent)
		if got := said(w.sub.usage(t)[1], "alpha"); got != "static-sites=1" {
			t.Errorf("sent %s", got)
		}
	})
}

func TestOfferedKinds(t *testing.T) {
	kind := func(group, resource string) any { return map[string]any{"group": group, "resource": resource} }
	got := offeredKinds([]unstructured.Unstructured{
		*capability("static-sites", map[string]any{"resources": []any{kind("api.example.com", "sites"), kind("api.example.com", "sites")}}),
		*capability("bad", map[string]any{"resources": []any{kind("", "secrets"), kind("rbac.authorization.k8s.io", "roles"), kind("api.example.com", "a/b"), "x"}}),
		*capability("Not-An-ID", map[string]any{"resources": []any{kind("api.example.com", "sites")}}),
		*capability("none", map[string]any{}),
		*capability("caches", map[string]any{"resources": []any{kind("b.example.com", "z"), kind("a.example.com", "z")}}),
	})
	want := []OfferedKind{{"caches", "a.example.com", "z"}, {"caches", "b.example.com", "z"}, sitesOffered}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if got := offeredKinds(nil); got == nil {
		t.Error("no capabilities are nil, which is not read yet")
	}
}

// marked is a cluster whose policies the platform wrote but for the last one of each
// namespace.
type marked struct{ fakeCluster }

func (m marked) Resource(gvr schema.GroupVersionResource) metadata.Getter {
	m.kind = gvr.GroupResource()
	return m
}

func (m marked) List(context.Context, metav1.ListOptions) (*metav1.PartialObjectMetadataList, error) {
	out := &metav1.PartialObjectMetadataList{}
	for _, ns := range []string{"acme", "acme-pay"} {
		for _, o := range []metav1.ObjectMeta{
			{Labels: map[string]string{"kro.run/owned": "true"}},
			{Labels: map[string]string{"app.kubernetes.io/managed-by": "capabilities-access"}},
			{Labels: map[string]string{"app.kubernetes.io/managed-by": "capabilities-access-waypoint"}},
			{Annotations: map[string]string{"argocd.argoproj.io/tracking-id": "project-" + ns + ":security.istio.io/AuthorizationPolicy:" + ns + "/signin"}},
			{Annotations: map[string]string{"argocd.argoproj.io/tracking-id": "repo-acme:x"}},
		} {
			o.Namespace = ns
			out.Items = append(out.Items, metav1.PartialObjectMetadata{ObjectMeta: o})
		}
	}
	return out, nil
}

// TestUsageLeavesThePlatformsPolicies counts the policies that a project's owners wrote,
// and not those of the platform in the same project.
func TestUsageLeavesThePlatformsPolicies(t *testing.T) {
	other := schema.GroupResource{Group: "example.com", Resource: "things"}
	m := marked{fakeCluster{objects: map[schema.GroupResource]map[string]int32{authorizationPolicies: {}, other: {}}}}
	for gr, want := range map[schema.GroupResource]int32{authorizationPolicies: 1, other: 5} {
		got, err := (&Usage{Metadata: m}).list(t.Context(), m, gr)
		if err != nil {
			t.Fatal(err)
		}
		if got["acme"] != want || got["acme-pay"] != want {
			t.Errorf("%s: %v, want %d in each", gr, got, want)
		}
	}
}
