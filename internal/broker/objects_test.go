// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/holos-run/api/catalog"
	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/status"
)

// reports returns the reports of what the projects made that were sent, in
// order, and fails for one that breaks a rule of the contract.
func (s *snapshots) reports(t *testing.T) []*consolev1.ProjectObjectsReport {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	last := map[string]int64{}
	var out []*consolev1.ProjectObjectsReport
	for _, g := range s.got {
		var r consolev1.ProjectObjectsReport
		if err := protojson.Unmarshal(g.payload, &r); err != nil {
			t.Fatal(err)
		}
		if g.subject != delegation.ProjectObjectsSubject || g.id != fmt.Sprintf("objects/%s/%d", r.GetProjectId(), r.GetReportNumber()) || r.GetReportTime() == nil {
			t.Fatalf("submitted %s %s %v", g.subject, g.id, &r)
		}
		if len(g.payload) > catalog.MaxReportBytes {
			t.Fatalf("a report of %d bytes", len(g.payload))
		}
		if r.GetReportNumber() <= last[r.GetProjectId()] {
			t.Fatalf("the report %d of %s after %d", r.GetReportNumber(), r.GetProjectId(), last[r.GetProjectId()])
		}
		last[r.GetProjectId()] = r.GetReportNumber()
		for _, l := range r.GetLists() {
			if err := catalog.CheckReportedList(l); err != nil {
				t.Fatal(err)
			}
		}
		out = append(out, &r)
	}
	return out
}

var sitesKind = schema.GroupVersionResource{Group: "api.example.com", Version: "v1", Resource: "sites"}

// siteSet is a set whose capability lists sites, with a form that changes who
// may open one.
func siteSet(resources ...string) []*consolev1.CapabilityReport {
	r := &consolev1.CapabilityReport_ReportedCapability{CapabilityId: "static-sites"}
	for _, res := range resources {
		r.Lists = append(r.Lists, &consolev1.Capability_ObjectList{Group: sitesKind.Group, Resource: res, Columns: []*consolev1.Capability_ObjectList_Column{
			{Label: "Site", Path: "metadata.name", LinkPath: "status.uri", Format: consolev1.Capability_ObjectList_FORMAT_TEXT},
			{Label: "Shared with", Path: "spec.viewers", Format: consolev1.Capability_ObjectList_FORMAT_COUNT},
			{Label: "Files", Path: "status.files", Format: consolev1.Capability_ObjectList_FORMAT_COUNT},
		}})
	}
	r.Forms = []*consolev1.Capability_Form{
		{FormId: "share", Group: sitesKind.Group, Resource: "sites", Action: consolev1.Capability_Form_ACTION_CHANGE, Fields: []*consolev1.Capability_Form_Field{{Path: "spec.viewers"}}},
		{FormId: "make", Group: sitesKind.Group, Resource: "sites", Action: consolev1.Capability_Form_ACTION_CREATE, Fields: []*consolev1.Capability_Form_Field{{Path: "metadata.name"}, {Path: "spec.password"}}},
	}
	return []*consolev1.CapabilityReport{{Capability: r}}
}

func site(namespace, name string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "api.example.com/v1", "kind": "Site",
		"metadata": map[string]any{
			"name": name, "namespace": namespace,
			"annotations": map[string]any{"note": "keep-annotation"}, "labels": map[string]any{"note": "keep-label"},
		},
		"spec":   map[string]any{"viewers": []any{"eve@example.org"}, "password": "keep-password", "note": map[string]any{"viewers": "keep-note"}},
		"status": map[string]any{"uri": "https://" + name + ".example.com/", "files": []any{map[string]any{"path": "keep-file"}, map[string]any{"path": "keep-file"}}, "message": "keep-message"},
	}}
}

// TestObjectsAgainstAPIServer runs Objects against a real API server, as an
// account with no right but the one a capability's package brings: what each
// project made reaches the console, as it changes, and nothing else of the
// cluster does.
func TestObjectsAgainstAPIServer(t *testing.T) {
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
		if _, err := sites.Namespace(ns).Create(ctx, site(ns, "site-of-"+ns), metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	allow := func(name, group, resource string) {
		t.Helper()
		if _, err := adminCS.RbacV1().ClusterRoles().Create(ctx, &rbacv1.ClusterRole{ObjectMeta: metav1.ObjectMeta{Name: name}, Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{group}, Resources: []string{resource}, Verbs: []string{"get", "list", "watch"}},
		}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := adminCS.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: name},
			RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: name},
			Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: brokerUser}},
		}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	sub, cond := &snapshots{}, &conditions{}
	store := &PlacementStore{}
	place := func(purpose delegation.Purpose) {
		t.Helper()
		if err := store.Put(ctx, "alpha", Placement{Placement: "dev-east", Generation: 1, Purpose: purpose}); err != nil {
			t.Fatal(err)
		}
	}
	place(delegation.PurposeClaim)
	o := &Objects{
		Dynamic: dynamic.NewForConfigOrDie(user.Config()), Discovery: kubernetes.NewForConfigOrDie(user.Config()).Discovery(),
		Store: store, File: filepath.Join(t.TempDir(), "objects.json"), Conditions: cond, Log: quietLog(),
		GitProjects: func() (*consolev1.GitProjectsReport, error) {
			return &consolev1.GitProjectsReport{Projects: []*consolev1.GitProjectsReport_ReportedProject{{ProjectId: "from-git"}, {ProjectId: "alpha"}}}, nil
		},
		Reporter: &Reporter{Objects: sub, Gate: newGate(t, ""), Conditions: cond},
		Tick:     50 * time.Millisecond,
		Limits:   func() (*Limits, error) { return parseLimits([]byte(testLimits)) },
	}
	go o.Run(ctx)
	latest := func(project string) *consolev1.ProjectObjectsReport {
		all := sub.reports(t)
		for _, r := range slices.Backward(all) {
			if r.GetProjectId() == project {
				return r
			}
		}
		return nil
	}

	time.Sleep(200 * time.Millisecond)
	if n := len(sub.reports(t)); n != 0 {
		t.Errorf("%d reports before the capabilities are read", n)
	}

	// With no right the kind is not readable, which is not an empty list.
	o.Offer(siteSet("sites", "vaults", "unknown"))
	eventually(t, "a report with no right", func() bool { return latest("alpha") != nil && latest("from-git") != nil })
	for _, l := range latest("alpha").GetLists() {
		if !l.GetUnreadable() {
			t.Errorf("readable with no right: %v", l)
		}
	}
	eventually(t, "the condition", func() bool {
		c := cond.last()
		return c.Reason == ProjectObjectsUnreadable && c.Status == status.False && strings.Contains(c.Message, "sites.api.example.com")
	})

	allow("sites", sitesKind.Group, "sites")
	eventually(t, "the sites once the broker may read them", func() bool {
		// The Catalog offers a set at each poll.
		o.Offer(siteSet("sites", "vaults", "unknown"))
		return len(latest("alpha").GetLists()[0].GetObjects()) == 1 && len(latest("from-git").GetLists()[0].GetObjects()) == 1
	})
	want := &consolev1.ProjectObjectsReport{
		ProjectId: "alpha", Source: consolev1.ProjectObjectsReport_SOURCE_CONSOLE,
		Lists: []*consolev1.ProjectObjectsReport_ReportedList{
			{CapabilityId: "static-sites", Group: sitesKind.Group, Resource: "sites", ObjectCount: 1, Objects: []*consolev1.ProjectObjectsReport_ReportedObject{{
				ObjectId: "site-of-alpha", Fields: []*consolev1.ProjectObject_Field{
					{Path: "spec.viewers", Value: &consolev1.ProjectObject_Field_ListValue{ListValue: &consolev1.ProjectObject_TextList{Entries: []string{"eve@example.org"}}}},
					{Path: "status.files", Value: &consolev1.ProjectObject_Field_EntryCount{EntryCount: 2}},
					{Path: "status.uri", Value: &consolev1.ProjectObject_Field_StringValue{StringValue: "https://site-of-alpha.example.com/"}},
				},
			}}},
			{CapabilityId: "static-sites", Group: sitesKind.Group, Resource: "unknown", Unreadable: true},
			{CapabilityId: "static-sites", Group: sitesKind.Group, Resource: "vaults", Unreadable: true},
		},
	}
	got := proto.Clone(latest("alpha")).(*consolev1.ProjectObjectsReport)
	got.ReportNumber, got.ReportTime = 0, nil
	u, err := sites.Namespace("alpha").Get(ctx, "site-of-alpha", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want.Lists[0].Objects[0].ObjectUid = string(u.GetUID())
	if !proto.Equal(got, want) {
		t.Errorf("got  %v\nwant %v", got, want)
	}
	if s := latest("from-git").GetSource(); s != consolev1.ProjectObjectsReport_SOURCE_GIT {
		t.Errorf("the source of a project claimed in git is %s", s)
	}

	// A person takes a viewer away.
	u, err = sites.Namespace("alpha").Get(ctx, "site-of-alpha", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	unstructured.RemoveNestedField(u.Object, "spec", "viewers")
	if _, err := sites.Namespace("alpha").Update(ctx, u, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the change", func() bool { return len(latest("alpha").GetLists()[0].GetObjects()[0].GetFields()) == 2 })

	// A change of what no list names, or in another namespace, sends nothing.
	n := len(sub.reports(t))
	if u, err = sites.Namespace("alpha").Get(ctx, "site-of-alpha", metav1.GetOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedField(u.Object, "keep-password-2", "spec", "password"); err != nil {
		t.Fatal(err)
	}
	if _, err := sites.Namespace("alpha").Update(ctx, u, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := sites.Namespace("elsewhere").Delete(ctx, "site-of-elsewhere", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Second)
	if now := len(sub.reports(t)); now != n {
		t.Errorf("%d reports of a change that no list names", now-n)
	}

	if err := sites.Namespace("alpha").Delete(ctx, "site-of-alpha", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the delete", func() bool { l := latest("alpha").GetLists()[0]; return l.GetObjectCount() == 0 && !l.GetUnreadable() })

	allow("quotas", "", "resourcequotas")
	testLimitsRead(t, adminCS, func() { o.Offer(siteSet("sites", "vaults")) }, latest)

	allow("vaults", sitesKind.Group, "vaults")
	eventually(t, "the other kind", func() bool {
		o.Offer(siteSet("sites", "vaults"))
		return cond.last().Status == status.True && len(latest("alpha").GetLists()) == 2
	})

	// A released project is reported no more, and here it is git's again.
	place(delegation.PurposeRelease)
	o.Offer(siteSet("sites", "vaults"))
	eventually(t, "the project that git claims", func() bool { return latest("alpha").GetSource() == consolev1.ProjectObjectsReport_SOURCE_GIT })

	sub.mu.Lock()
	defer sub.mu.Unlock()
	for _, g := range sub.got {
		for _, no := range []string{"keep-", "elsewhere", "resourceVersion", "managedFields"} {
			if strings.Contains(string(g.payload), no) {
				t.Fatalf("%q left the cluster: %s", no, g.payload)
			}
		}
	}
	if o.number == 0 || lastNumber(o.File, "", quietLog()) != o.number {
		t.Errorf("kept the number %d of %d", lastNumber(o.File, "", quietLog()), o.number)
	}
}

// TestKeep: the broker drops what no list names as it reads an object.
func TestKeep(t *testing.T) {
	m := keep(site("alpha", "docs"), []catalog.NamedPath{{Path: "status.uri"}, {Path: "spec.viewers", CountOnly: true}}).(*madeObject)
	if s := fmt.Sprintf("%+v %v", m.ObjectMeta, m.fields); strings.Contains(s, "keep-") || strings.Contains(s, "eve@") || len(m.fields) != 2 {
		t.Errorf("kept %s", s)
	}
	if k, err := cache.MetaNamespaceKeyFunc(m); err != nil || k != "alpha/docs" {
		t.Errorf("the key %s, %v", k, err)
	}
	if d := (cache.DeletedFinalStateUnknown{Key: "a"}); keep(d, nil) != any(d) {
		t.Error("changed a tombstone")
	}
}

func TestFieldOf(t *testing.T) {
	long := strings.Repeat("é", catalog.MaxText)
	var many []any
	for range catalog.MaxEntries + 1 {
		many = append(many, "a")
	}
	object := map[string]any{"spec": map[string]any{
		"text": "a", "empty": "", "long": long + "x", "whole": int64(3), "part": 1.5, "huge": 1e20, "yes": true, "no": false, "null": nil,
		"object": map[string]any{"password": "p"}, "objects": []any{map[string]any{"password": "p"}, "a"}, "none": []any{},
		"mixed": []any{"a", int64(2), 2.5, true}, "many": many, "longs": []any{long + "x", "b"}, "broken": "\xff",
	}}
	str := func(s string) *consolev1.ProjectObject_Field {
		return &consolev1.ProjectObject_Field{Value: &consolev1.ProjectObject_Field_StringValue{StringValue: s}}
	}
	list := func(cut bool, s ...string) *consolev1.ProjectObject_Field {
		return &consolev1.ProjectObject_Field{Truncated: cut, Value: &consolev1.ProjectObject_Field_ListValue{ListValue: &consolev1.ProjectObject_TextList{Entries: s}}}
	}
	cut := str(long)
	cut.Truncated = true
	for path, want := range map[string]*consolev1.ProjectObject_Field{
		"text": str("a"), "empty": nil, "long": cut, "part": str("1.5"), "huge": str("100000000000000000000"),
		"whole": {Value: &consolev1.ProjectObject_Field_IntegerValue{IntegerValue: 3}},
		"yes":   {Value: &consolev1.ProjectObject_Field_BoolValue{BoolValue: true}},
		"no":    {Value: &consolev1.ProjectObject_Field_BoolValue{}},
		"null":  nil, "object": nil, "objects": nil, "none": nil, "missing": nil, "text.deeper": nil, "broken": nil,
		"mixed": list(false, "a", "2", "2.5", "true"), "longs": list(true, long, "b"),
		"many": list(true, slices.Repeat([]string{"a"}, catalog.MaxEntries)...),
	} {
		if want != nil {
			want.Path = "spec." + path
		}
		if got := fieldOf(object, catalog.NamedPath{Path: "spec." + path}); !proto.Equal(got, want) {
			t.Errorf("%s: got %.200v, want %.200v", path, got, want)
		}
	}
	for path, want := range map[string]int32{"objects": 2, "many": catalog.MaxEntries + 1, "none": 0, "text": 0, "object": 0, "missing": 0} {
		got := fieldOf(object, catalog.NamedPath{Path: "spec." + path, CountOnly: true})
		if got.GetEntryCount() != want || (got == nil) != (want == 0) {
			t.Errorf("the count of %s: %v, want %d", path, got, want)
		}
	}
}

// objectsWorld is an Objects whose loop the test runs by hand.
type objectsWorld struct {
	*Objects
	sub  *snapshots
	cond *conditions
	at   time.Time
}

func newObjectsWorld(t *testing.T, publishRule string) *objectsWorld {
	t.Helper()
	w := &objectsWorld{sub: &snapshots{}, cond: &conditions{}, at: reportTime}
	w.Objects = &Objects{
		File: filepath.Join(t.TempDir(), "objects.json"), Conditions: w.cond, Log: quietLog(), Now: func() time.Time { return w.at },
		Reporter: &Reporter{Objects: w.sub, Gate: newGate(t, publishRule)},
		kinds:    map[schema.GroupResource]*madeKind{}, projects: map[string]*madeProject{}, bytes: newObjectsBytes(),
	}
	w.lists, _ = listsOf(siteSet("sites"))
	w.kinds[sitesKind.GroupResource()] = &madeKind{
		objects: cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{byNamespace: cache.MetaNamespaceIndexFunc}),
		synced:  func() bool { return true },
	}
	return w
}

// add adds an object with a text of size bytes that was made at the time.
func (w *objectsWorld) add(t *testing.T, project, name string, size int, made time.Time) {
	t.Helper()
	p := catalog.NamedPath{Path: "status.uri"}
	m := &madeObject{ObjectMeta: metav1.ObjectMeta{Namespace: project, Name: name, CreationTimestamp: metav1.NewTime(made)}, fields: map[catalog.NamedPath]*consolev1.ProjectObject_Field{
		p: {Path: p.Path, Value: &consolev1.ProjectObject_Field_StringValue{StringValue: strings.Repeat("x", size)}},
	}}
	if err := w.kinds[sitesKind.GroupResource()].objects.Add(m); err != nil {
		t.Fatal(err)
	}
	if o := w.projects[project]; o != nil {
		o.dirty = true
	}
}

func (w *objectsWorld) project(id string) {
	w.projects[id] = &madeProject{source: consolev1.ProjectObjectsReport_SOURCE_CONSOLE, dirty: true, number: w.number, turns: newObjectsTurns()}
}

// TestObjectsLimits: a report is cut to its limits, the oldest first, and the
// base rule takes the largest.
func TestObjectsLimits(t *testing.T) {
	w := newObjectsWorld(t, "")
	w.project("many")
	w.project("large")
	w.project("dense")
	for i := range catalog.MaxObjects + 100 {
		// The names go down as the objects get newer.
		w.add(t, "many", fmt.Sprintf("site-%03d", 999-i), 1, reportTime.Add(time.Duration(i)*time.Minute))
		w.add(t, "large", fmt.Sprintf("site-%03d", 999-i), catalog.MaxText, reportTime.Add(time.Duration(i)*time.Minute))
		w.add(t, "dense", strings.Repeat("a", 240)+fmt.Sprintf("%03d", i), 200, reportTime)
	}
	w.report(t.Context())
	w.outcome()
	got := w.sub.reports(t)
	if len(got) != 3 {
		t.Fatalf("%d reports, %+v", len(got), w.cond.last())
	}
	for _, r := range got {
		l := r.GetLists()[0]
		b, err := protojson.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s: %d objects, %d bytes", r.GetProjectId(), len(l.GetObjects()), len(b))
		if l.GetObjectCount() != catalog.MaxObjects+100 || !slices.IsSortedFunc(l.GetObjects(), func(a, b *consolev1.ProjectObjectsReport_ReportedObject) int {
			return strings.Compare(a.GetObjectId(), b.GetObjectId())
		}) {
			t.Errorf("%s: a count of %d", r.GetProjectId(), l.GetObjectCount())
		}
		switch r.GetProjectId() {
		case "many":
			if len(l.GetObjects()) != catalog.MaxObjects || l.GetObjects()[0].GetObjectId() != "site-400" || l.GetObjects()[catalog.MaxObjects-1].GetObjectId() != "site-899" {
				t.Errorf("%d objects from %s", len(l.GetObjects()), l.GetObjects()[0].GetObjectId())
			}
		default:
			if len(b) < catalog.MaxReportBytes*9/10 {
				t.Errorf("%s: %d bytes try no limit", r.GetProjectId(), len(b))
			}
		}
	}

	// Of two lists the largest gives way.
	other := *w
	w.lists = append(w.lists, madeList{capability: "z", kind: schema.GroupResource{Group: "z", Resource: "z"}, paths: w.lists[0].paths})
	w.kinds[w.lists[1].kind] = &madeKind{objects: cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{byNamespace: cache.MetaNamespaceIndexFunc})}
	if err := w.kinds[w.lists[1].kind].objects.Add(&madeObject{ObjectMeta: metav1.ObjectMeta{Namespace: "large", Name: "first"}}); err != nil {
		t.Fatal(err)
	}
	r, _, err := w.reportOf(t.Context(), "large", &madeProject{source: consolev1.ProjectObjectsReport_SOURCE_GIT})
	if err != nil || len(r.GetLists()[1].GetObjects()) != 1 || len(r.GetLists()[0].GetObjects()) == 0 {
		t.Errorf("the small list lost its object: %v, %v", r.GetLists()[1], err)
	}

	// Lists alone that do not fit are an error, and no part is sent.
	for i := range 3000 {
		other.lists = append(other.lists, madeList{capability: fmt.Sprintf("c-%d", i), kind: schema.GroupResource{Group: "z", Resource: "none"}})
	}
	if _, _, err := other.reportOf(t.Context(), "many", &madeProject{source: consolev1.ProjectObjectsReport_SOURCE_GIT}); err == nil {
		t.Error("a report of 3000 lists is no error")
	}
}

// TestObjectsPace: when a report goes out, and when it waits.
func TestObjectsPace(t *testing.T) {
	w := newObjectsWorld(t, "")
	w.number = reportTime.Unix() + 5
	w.project("alpha")
	sent := func(want int, what string) {
		t.Helper()
		w.report(t.Context())
		w.outcome()
		if got := len(w.sub.reports(t)); got != want {
			t.Fatalf("%s: %d reports, want %d; %+v", what, got, want, w.cond.last())
		}
	}
	down := true
	w.UplinkDown = func() bool { return down }
	sent(0, "the uplink is down")
	if c := w.cond.last(); c.Status != status.False || c.Reason != ProjectObjectsNotSent {
		t.Errorf("condition %+v", c)
	}
	down = false
	sent(1, "the first, with no object")
	if n := w.sub.reports(t)[0].GetReportNumber(); n != reportTime.Unix()+6 {
		t.Errorf("the number %d is not the one after the last", n)
	}
	if c := w.cond.last(); c.Status != status.True || c.Reason != ProjectObjectsSent {
		t.Errorf("condition %+v", c)
	}
	w.touch()
	sent(1, "nothing changed")
	w.at = w.at.Add(DefaultCatalogInterval)
	sent(2, "an hour later")
	w.at = w.at.Add(DefaultCatalogInterval)
	sent(3, "another hour later")

	// A project that changes without end.
	w.at = w.at.Add(time.Minute)
	for i := range 3 * objectsBurst {
		w.add(t, "alpha", fmt.Sprintf("s%d", i), 1, w.at)
		w.report(t.Context())
	}
	sent(3+objectsBurst, "a burst")
	w.at = w.at.Add(objectsSpacing)
	sent(4+objectsBurst, "one more after the spacing")
	if l := w.sub.reports(t)[3+objectsBurst].GetLists()[0]; l.GetObjectCount() != 3*objectsBurst {
		t.Errorf("the last report has %d objects", l.GetObjectCount())
	}

	// A spool that is full.
	w.at = w.at.Add(time.Hour / 2)
	w.sub.err = errors.New("full")
	w.add(t, "alpha", "more", 1, w.at)
	sent(4+objectsBurst, "a full spool")
	if c := w.cond.last(); c.Reason != ProjectObjectsNotSent || !strings.Contains(c.Message, "full") {
		t.Errorf("condition %+v", c)
	}
	w.sub.err = nil
	sent(4+objectsBurst, "at once after a full spool")
	w.at = w.at.Add(objectsRetry)
	sent(5+objectsBurst, "after the wait")

	// Many large projects do not go out at once.
	w = newObjectsWorld(t, "")
	for i := range 20 {
		id := fmt.Sprintf("p%d", i)
		w.project(id)
		for j := range 300 {
			w.add(t, id, fmt.Sprintf("s%d", j), catalog.MaxText, w.at)
		}
	}
	w.report(t.Context())
	first := len(w.sub.reports(t))
	if first < 2 || first > 4 {
		t.Errorf("%d reports of the largest size at once", first)
	}
	for range 60 {
		w.at = w.at.Add(time.Second)
		w.report(t.Context())
	}
	if n := len(w.sub.reports(t)); n != 20 {
		t.Errorf("%d of 20 reports after a minute", n)
	}
}

// TestObjectsDenied: a report that the platform's rule denies is not sent and
// not tried again until it changes.
func TestObjectsDenied(t *testing.T) {
	w := newObjectsWorld(t, `subject != "holos.console.broker.objects"`)
	w.project("alpha")
	for range 3 {
		w.report(t.Context())
	}
	w.outcome()
	if n := len(w.sub.reports(t)); n != 0 || w.Reporter.Gate.Denied() != 1 {
		t.Errorf("sent %d and denied %d", n, w.Reporter.Gate.Denied())
	}
	if c := w.cond.last(); c.Reason != ProjectObjectsNotSent || !strings.Contains(c.Message, "publishRule") {
		t.Errorf("condition %+v", c)
	}
}

// TestProjectObjectsRule: the rule's cost stays within the limit for the
// report with the most work, and it holds each part to its form.
func TestProjectObjectsRule(t *testing.T) {
	g := newGate(t, "")
	r := &consolev1.ProjectObjectsReport{ProjectId: "p", Source: 1, ReportNumber: math.MaxInt64}
	size := 0
	// The shortest entries are the most of them.
	for size < catalog.MaxReportBytes {
		l := &consolev1.ProjectObjectsReport_ReportedList{CapabilityId: "c", Group: "g", Resource: fmt.Sprintf("r%d", len(r.Lists))}
		for i := range catalog.MaxObjects {
			o := &consolev1.ProjectObjectsReport_ReportedObject{ObjectId: fmt.Sprintf("o%d", i)}
			for j := range 3 {
				o.Fields = append(o.Fields, &consolev1.ProjectObject_Field{Path: fmt.Sprintf("spec.%d", j), Value: &consolev1.ProjectObject_Field_BoolValue{}})
			}
			o.Fields = append(o.Fields, &consolev1.ProjectObject_Field{Path: "spec.l", Value: &consolev1.ProjectObject_Field_ListValue{ListValue: &consolev1.ProjectObject_TextList{Entries: []string{"", "", "", ""}}}})
			l.Objects = append(l.Objects, o)
		}
		r.Lists = append(r.Lists, l)
		b, err := protojson.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		size = len(b)
	}
	if err := g.Check(delegation.ProjectObjectsSubject, r); err != nil {
		t.Fatalf("%d bytes: %v", size, err)
	}
	for name, change := range map[string]func(*consolev1.ProjectObjectsReport, *consolev1.ProjectObject_Field){
		"a project with a space": func(r *consolev1.ProjectObjectsReport, _ *consolev1.ProjectObject_Field) { r.ProjectId = "a b" },
		"a path to the data":     func(_ *consolev1.ProjectObjectsReport, f *consolev1.ProjectObject_Field) { f.Path = "data.password" },
		"a long text": func(_ *consolev1.ProjectObjectsReport, f *consolev1.ProjectObject_Field) {
			f.Value = &consolev1.ProjectObject_Field_StringValue{StringValue: strings.Repeat("x", catalog.MaxText+1)}
		},
		"a long entry": func(_ *consolev1.ProjectObjectsReport, f *consolev1.ProjectObject_Field) {
			f.Value = &consolev1.ProjectObject_Field_ListValue{ListValue: &consolev1.ProjectObject_TextList{Entries: []string{strings.Repeat("x", catalog.MaxText+1)}}}
		},
		"text as the name of an object": func(r *consolev1.ProjectObjectsReport, _ *consolev1.ProjectObject_Field) {
			r.Lists[0].Objects[0].ObjectId = "no route"
		},
	} {
		bad := proto.Clone(Samples()[5].Message).(*consolev1.ProjectObjectsReport)
		change(bad, bad.Lists[0].Objects[0].Fields[0])
		if g.Check(delegation.ProjectObjectsSubject, bad) == nil {
			t.Errorf("allowed %s", name)
		}
	}
}
