// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/holos-run/api/delegation"
	apiv1 "github.com/holos-run/api/gen/holos/api/v1"
	"github.com/holos-run/api/gen/holos/api/v1/apiv1connect"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

func (f *fakeSites) DeleteStaticSite(_ context.Context, r *connect.Request[apiv1.DeleteStaticSiteRequest]) (*connect.Response[emptypb.Empty], error) {
	what := "delete " + r.Msg.GetName()
	if r.Msg.GetEtag() == "" {
		what += " with no etag"
	}
	_, err := f.call(r.Header(), what)
	if f.deleting != nil {
		f.deleting()
	}
	return connect.NewResponse(&emptypb.Empty{}), err
}

func namespacedCRD(group, version, kind, resource string) *apiextensionsv1.CustomResourceDefinition {
	return &apiextensionsv1.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: resource + "." + group},
		Spec: apiextensionsv1.CustomResourceDefinitionSpec{
			Group: group, Scope: apiextensionsv1.NamespaceScoped,
			Names:    apiextensionsv1.CustomResourceDefinitionNames{Kind: kind, ListKind: kind + "List", Plural: resource, Singular: strings.ToLower(kind)},
			Versions: []apiextensionsv1.CustomResourceDefinitionVersion{{Name: version, Served: true, Storage: true, Schema: openSchema()}},
		},
	}
}

func application(namespace, name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "argoproj.io/v1alpha1", "kind": "Application",
		"metadata": map[string]any{"namespace": namespace, "name": name}, "spec": spec,
	}}
}

// TestDeletes deletes objects on a real kube-apiserver, as the person, through a
// fake Backend.
func TestDeletes(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("no kube-apiserver: set KUBEBUILDER_ASSETS, as CI does with setup-envtest")
	}
	w := newWorld(t)
	ctx := t.Context()
	siteKind := schema.GroupVersionResource{Group: "api.holos.run", Version: "v1alpha1", Resource: "staticsites"}
	if _, err := envtest.InstallCRDs(w.admin, envtest.CRDInstallOptions{CRDs: []*apiextensionsv1.CustomResourceDefinition{
		namespacedCRD(siteKind.Group, siteKind.Version, "StaticSite", siteKind.Resource),
		namespacedCRD(ApplicationResource.Group, ApplicationResource.Version, "Application", ApplicationResource.Resource),
		namespacedCRD("example.com", "v1", "Gadget", "gadgets"),
	}}); err != nil {
		t.Fatal(err)
	}
	const project = "in-git"
	w.namespace(project)
	w.namespace(DefaultArgoCDNamespace)
	for role, verbs := range map[string][]string{"owner": {"delete"}, "editor": {"delete"}, "viewer": {"get"}} {
		w.nsRole(project, "widget-"+role, rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "Group", Name: "/projects/" + project + "/roles/" + role},
			rbacv1.PolicyRule{APIGroups: []string{widgets.Group}, Resources: []string{widgets.Resource}, Verbs: verbs})
	}
	h, sub := w.handlers(true)
	dir := t.TempDir()
	write := func(name, text string) string {
		t.Helper()
		file := filepath.Join(dir, name)
		if err := os.WriteFile(file, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		return file
	}
	h.GitProjects = GitProjectsFile(write("projects.json", `{"projects":[{"id":"in-git","owners":["gina@example.com"],"editors":["gil@example.com"],"viewers":["guy@example.com"]}]}`))

	sites := &fakeSites{}
	mux := http.NewServeMux()
	mux.Handle(apiv1connect.NewStaticSiteServiceHandler(sites))
	api := httptest.NewTLSServer(mux)
	t.Cleanup(api.Close)
	backend := httptest.NewTLSServer(w.backend)
	t.Cleanup(backend.Close)
	list := func(group, resource string) any {
		return map[string]any{"group": group, "resource": resource, "columns": []any{map[string]any{"label": "Name", "path": "metadata.name"}}}
	}
	offered := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{CapabilityResource: "CapabilityList"},
		capability("things", map[string]any{"displayName": "Things", "access": "Open", "lists": []any{
			list(widgets.Group, widgets.Resource), list(siteKind.Group, siteKind.Resource), list("example.com", "gadgets"),
		}}))
	h.Forms = NewForms(backend.URL, api.URL, backend.Client(), w.adminCS.Discovery(), &Catalog{Dynamic: offered, Namespace: DefaultHolosAPINamespace, Log: h.Log})
	h.Forms.MemberWait = 0
	h.Forms.Objects = w.adminDyn
	h.Forms.Deletable = DeletableKindsFile(write("deletes.json",
		`{"kinds":[{"group":"example.com","resource":"widgets"},{"group":"api.holos.run","resource":"staticsites"},{"group":"example.com","resource":"extras","ownerOnly":true}]}`))

	add := func(t *testing.T, gvr schema.GroupVersionResource, kind, name string, change func(*unstructured.Unstructured)) *unstructured.Unstructured {
		t.Helper()
		u := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"name": name, "namespace": project}}}
		u.SetGroupVersionKind(gvr.GroupVersion().WithKind(kind))
		if change != nil {
			change(u)
		}
		u, err := w.adminDyn.Resource(gvr).Namespace(project).Create(ctx, u, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	widget := func(t *testing.T, name string, change func(*unstructured.Unstructured)) *unstructured.Unstructured {
		t.Helper()
		return add(t, widgets, widgetKind, name, change)
	}
	there := func(t *testing.T, name string) bool {
		t.Helper()
		all, err := w.adminDyn.Resource(widgets).Namespace(project).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(all.Items, func(u unstructured.Unstructured) bool { return u.GetName() == name })
	}
	// record is a person's deletion, as the console writes it.
	record := func(t *testing.T, email string, role delegation.Role, gvr schema.GroupVersionResource, name string, uid types.UID, mutate func(*delegation.Claims, *consolev1.FormChangeRecord)) Record {
		t.Helper()
		c := delegation.Claims{
			Issuer: testIssuer, Audience: testAudience, Subject: "user_" + strings.Split(email, "@")[0], Email: email, EmailVerified: true,
			Groups:    []string{delegation.ProjectGroup(project, role)},
			Purpose:   delegation.PurposeObjectDelete,
			ObjectRef: delegation.ObjectRef{Project: project, Placement: testPlacement, APIGroup: gvr.Group, Kind: gvr.Resource, Name: name},
		}
		c.SetRequestID(newRequestID(t))
		c.SetIssueTime(time.Now())
		rec := &consolev1.FormChangeRecord{Deletion: &consolev1.ObjectDeletion{CapabilityId: "things", Group: gvr.Group, Resource: gvr.Resource, ObjectId: name, ObjectUid: string(uid)}}
		if mutate != nil {
			mutate(&c, rec)
		}
		key, err := delegation.ObjectDeletionKey(c.ObjectRef)
		if err != nil {
			t.Fatal(err)
		}
		rec.Record = sign(t, c, w.key)
		b, err := protojson.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		return Record{Key: key, Value: b, Revision: 1}
	}
	send := func(t *testing.T, r Record) *delegationv1.Answer {
		t.Helper()
		n := len(sub.answers(t))
		if err := h.HandleForm(ctx, r); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		if len(a) != n+1 || a[n].GetPurpose() != delegationv1.Purpose_PURPOSE_OBJECT_DELETE {
			t.Fatalf("answers %v, want one more than %d", a, n)
		}
		return a[n]
	}
	deleted := func(t *testing.T, r Record) {
		t.Helper()
		if a := send(t, r); a.GetState() != delegationv1.Answer_STATE_APPLIED || a.GetMessage() != wordsObjectDeleted {
			t.Fatalf("answer %v, want the object deleted", a)
		}
	}
	refused := func(t *testing.T, r Record, want delegationv1.Answer_Reason) {
		t.Helper()
		if a := send(t, r); a.GetState() != delegationv1.Answer_STATE_REFUSED || a.GetReason() != want {
			t.Fatalf("answer %v, want it refused with %s", a, want)
		}
	}

	t.Run("an owner and an editor delete one object", func(t *testing.T) {
		widget(t, "stays", nil)
		for email, role := range map[string]delegation.Role{"gina@example.com": delegation.RoleOwner, "gil@example.com": delegation.RoleEditor} {
			u := widget(t, "goes", nil)
			r := record(t, email, role, widgets, "goes", u.GetUID(), nil)
			deleted(t, r)
			reqs := w.backend.requests()
			if last := reqs[len(reqs)-1]; last.Method != http.MethodDelete || unverifiedClaims(t, last.Record).Email != email {
				t.Errorf("the last request at the Backend is %+v, want a delete with the person's record", last)
			}
			// The bucket is read again at each start of the broker.
			deleted(t, r)
			if there(t, "goes") || !there(t, "stays") {
				t.Fatal("the wrong object is gone")
			}
		}
	})
	t.Run("an object that is gone, is going or is a newer one", func(t *testing.T) {
		old := widget(t, "again", nil)
		if err := w.adminDyn.Resource(widgets).Namespace(project).Delete(ctx, "again", metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		n := len(w.backend.requests())
		deleted(t, record(t, "gina@example.com", delegation.RoleOwner, widgets, "again", old.GetUID(), nil))
		widget(t, "again", nil)
		deleted(t, record(t, "gina@example.com", delegation.RoleOwner, widgets, "again", old.GetUID(), nil))
		if !there(t, "again") {
			t.Error("a newer object of the name is gone")
		}
		slow := widget(t, "slow", func(u *unstructured.Unstructured) { u.SetFinalizers([]string{"example.com/data"}) })
		deleted(t, record(t, "gina@example.com", delegation.RoleOwner, widgets, "slow", slow.GetUID(), nil))
		deleted(t, record(t, "gil@example.com", delegation.RoleEditor, widgets, "slow", slow.GetUID(), nil))
		if got := len(w.backend.requests()); got != n+1 {
			t.Errorf("%d requests at the Backend, want the one delete", got-n)
		}
	})
	t.Run("an object that something makes again", func(t *testing.T) {
		before := len(w.backend.requests())
		for ns, a := range map[string]*unstructured.Unstructured{
			project:                application(project, "app", map[string]any{"source": map[string]any{"repoURL": "https://me:secret@git.example.com/my-org/app"}}),
			DefaultArgoCDNamespace: application(DefaultArgoCDNamespace, "platform", map[string]any{"sources": []any{map[string]any{"repoURL": "https://git.example.com/my-org/platform"}}}),
		} {
			if _, err := w.adminDyn.Resource(ApplicationResource).Namespace(ns).Create(ctx, a, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		tracked := func(id string) func(*unstructured.Unstructured) {
			return func(u *unstructured.Unstructured) { u.SetAnnotations(map[string]string{argocdTracking: id}) }
		}
		yes := true
		for name, change := range map[string]func(*unstructured.Unstructured){
			"by-app":      tracked("in-git_app:example.com/Widget:in-git/by-app"),
			"by-platform": tracked("platform:example.com/Widget:in-git/by-platform"),
			"by-kro": func(u *unstructured.Unstructured) {
				u.SetLabels(map[string]string{kroInstanceKind: "Database", kroInstanceName: "orders"})
			},
			"by-owner": func(u *unstructured.Unstructured) {
				u.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "example.com/v1", Kind: "Preview", Name: "pr-1", UID: "1", Controller: &yes}})
			},
		} {
			u := widget(t, name, change)
			refused(t, record(t, "gina@example.com", delegation.RoleOwner, widgets, name, u.GetUID(), nil), delegationv1.Answer_REASON_OBJECT_HELD)
		}
		if n := len(w.backend.requests()); n != before {
			t.Errorf("%d requests at the Backend", n-before)
		}
		// Neither a copy of an object, nor one whose Application is gone, comes
		// back.
		for name, id := range map[string]string{"copy": "in-git_app:example.com/Widget:in-git/by-app", "orphan": "in-git_gone:example.com/Widget:in-git/orphan"} {
			u := widget(t, name, tracked(id))
			deleted(t, record(t, "gina@example.com", delegation.RoleOwner, widgets, name, u.GetUID(), nil))
			if there(t, name) {
				t.Errorf("the %s is there", name)
			}
		}
	})
	t.Run("a static site goes through the Holos API", func(t *testing.T) {
		docs := add(t, siteKind, "StaticSite", "docs", func(u *unstructured.Unstructured) { u.SetFinalizers([]string{"api.holos.run/static-site"}) })
		del := func() Record {
			return record(t, "gil@example.com", delegation.RoleEditor, siteKind, "docs", docs.GetUID(), nil)
		}
		deleted(t, del())
		if want := []string{"delete projects/in-git/staticSites/docs"}; !slices.Equal(sites.got, want) {
			t.Errorf("the Holos API got %q, want %q", sites.got, want)
		}
		sites.err = apiError(connect.CodePermissionDenied, "WRITE_REFUSED")
		refused(t, del(), delegationv1.Answer_REASON_FORBIDDEN)
		sites.err = apiError(connect.CodeAborted, "ETAG_MISMATCH")
		if err := h.HandleForm(ctx, del()); err == nil {
			t.Error("a deletion was given up after a change of the site")
		}
		// It goes on after the request ends.
		sites.err = apiError(connect.CodeDeadlineExceeded, "")
		sites.deleting = func() {
			_ = w.adminDyn.Resource(siteKind).Namespace(project).Delete(ctx, "docs", metav1.DeleteOptions{})
		}
		deleted(t, del())
		sites.err, sites.deleting = nil, nil
	})
	t.Run("what the broker refuses", func(t *testing.T) {
		u := widget(t, "kept", nil)
		before := len(w.backend.requests())
		del := func(email string, role delegation.Role, gvr schema.GroupVersionResource, change func(*delegation.Claims, *consolev1.FormChangeRecord)) Record {
			return record(t, email, role, gvr, "kept", u.GetUID(), change)
		}
		refused(t, del("guy@example.com", delegation.RoleEditor, widgets, nil), delegationv1.Answer_REASON_NOT_A_MEMBER)
		refused(t, del("gil@example.com", delegation.RoleOwner, widgets, nil), delegationv1.Answer_REASON_NOT_A_MEMBER)
		refused(t, del("mallory@example.com", delegation.RoleOwner, widgets, nil), delegationv1.Answer_REASON_NOT_A_MEMBER)
		// The capability lists gadgets, and the package lets nobody delete one.
		refused(t, del("gina@example.com", delegation.RoleOwner, schema.GroupVersionResource{Group: "example.com", Resource: "gadgets"}, nil), delegationv1.Answer_REASON_FORM_NOT_OFFERED)
		// The package lets the broker delete an extra, and no list has one.
		refused(t, del("gina@example.com", delegation.RoleOwner, schema.GroupVersionResource{Group: "example.com", Resource: "extras"}, nil), delegationv1.Answer_REASON_FORM_NOT_OFFERED)
		refused(t, del("gina@example.com", delegation.RoleOwner, widgets, func(_ *delegation.Claims, r *consolev1.FormChangeRecord) { r.Deletion.CapabilityId = "other" }), delegationv1.Answer_REASON_FORM_NOT_OFFERED)
		refused(t, del("gina@example.com", delegation.RoleOwner, widgets, func(_ *delegation.Claims, r *consolev1.FormChangeRecord) { r.Deletion.ObjectUid = "" }), delegationv1.Answer_REASON_FORM_NOT_OFFERED)
		refused(t, del("gina@example.com", delegation.RoleOwner, widgets, func(_ *delegation.Claims, r *consolev1.FormChangeRecord) { r.Deletion.ObjectId = "stays" }), delegationv1.Answer_REASON_OBJECT_MISMATCH)
		moved := del("gina@example.com", delegation.RoleOwner, widgets, nil)
		moved.Key += "0"
		refused(t, moved, delegationv1.Answer_REASON_OBJECT_MISMATCH)
		// The record of a form's change deletes nothing.
		refused(t, del("gina@example.com", delegation.RoleOwner, widgets, func(c *delegation.Claims, _ *consolev1.FormChangeRecord) { c.Purpose = delegation.PurposeFormWrite }), delegationv1.Answer_REASON_PURPOSE_MISMATCH)
		n := len(sub.answers(t))
		if err := h.HandleForm(ctx, del("gina@example.com", delegation.RoleOwner, widgets, func(_ *delegation.Claims, r *consolev1.FormChangeRecord) { r.Change = &consolev1.FormChange{} })); err != nil || len(sub.answers(t)) != n {
			t.Errorf("a change and a deletion in one: %v", err)
		}
		if n := len(w.backend.requests()); n != before {
			t.Errorf("%d refused deletions reached the Backend", n-before)
		}
		h.Forms.Deletable = nil
		refused(t, del("gina@example.com", delegation.RoleOwner, widgets, nil), delegationv1.Answer_REASON_FORM_NOT_OFFERED)
		if !there(t, "kept") {
			t.Error("a refused deletion deleted the object")
		}
	})
}

func TestParseDeletableKinds(t *testing.T) {
	got, err := parseDeletableKinds([]byte(`{"kinds":[{"group":"b.example.com","resource":"sites"},{"group":"a.example.com","resource":"apps","ownerOnly":true}]}`))
	if err != nil || len(got) != 2 || got[0].GetGroup() != "a.example.com" || !got[0].GetOwnerOnly() || got[1].GetOwnerOnly() {
		t.Errorf("got %v, %v", got, err)
	}
	for _, bad := range []string{``, `{"kinds":[{"resource":"pods"}]}`, `{"kinds":[{"group":"a.example.com","resource":"*"}]}`, `{"kinds":[{"group":"a.b","resource":"c"},{"group":"a.b","resource":"c"}]}`} {
		if _, err := parseDeletableKinds([]byte(bad)); err == nil {
			t.Errorf("took %s", bad)
		}
	}
	if DeletableKindsFile("") != nil {
		t.Error("a broker with no file deletes objects")
	}
}

// TestObjectHolders: a report says what makes an object again, that the cluster
// deletes one, and that the project is production.
func TestObjectHolders(t *testing.T) {
	w := newObjectsWorld(t, "")
	w.project("alpha")
	ns := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "alpha", "labels": map[string]any{productionLabel: "true"}}}}
	client := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme(), ns,
		application("alpha", "app", map[string]any{"source": map[string]any{"repoURL": "https://me:secret@git.example.com/my-org/app?x=y"}}))
	w.Dynamic = client
	w.marks(t.Context())
	for name, change := range map[string]func(*unstructured.Unstructured){
		"a-free": func(*unstructured.Unstructured) {},
		"b-git": func(u *unstructured.Unstructured) {
			u.SetAnnotations(map[string]string{argocdTracking: "alpha_app:api.example.com/Site:alpha/b-git"})
		},
		"c-orphan": func(u *unstructured.Unstructured) {
			u.SetAnnotations(map[string]string{argocdTracking: "alpha_gone:api.example.com/Site:alpha/c-orphan"})
		},
		"d-kro": func(u *unstructured.Unstructured) {
			u.SetLabels(map[string]string{kroInstanceKind: "Database", kroInstanceName: "orders"})
		},
		"e-going": func(u *unstructured.Unstructured) { u.SetDeletionTimestamp(&metav1.Time{Time: reportTime}) },
	} {
		u := site("alpha", name)
		u.SetUID("5f0c7a44-6d9c-4f0b-9b1f-0d3b5d6b7a10")
		change(u)
		if err := w.kinds[sitesKind.GroupResource()].objects.Add(keep(u, nil)); err != nil {
			t.Fatal(err)
		}
	}
	w.report(t.Context())
	got := w.sub.reports(t)
	if len(got) != 1 || !got[0].GetProduction() {
		t.Fatalf("reports %v, want one of a production project", got)
	}
	git := &consolev1.ProjectObject_Holder{Holder: &consolev1.ProjectObject_Holder_Git{Git: &consolev1.ProjectObject_Holder_GitSource{Application: "app", Repository: "https://git.example.com/my-org/app"}}}
	kro := &consolev1.ProjectObject_Holder{Holder: &consolev1.ProjectObject_Holder_Object{Object: &consolev1.ProjectObject_Holder_OwnerObject{Kind: "Database", ObjectId: "orders"}}}
	for i, want := range []*consolev1.ProjectObject_Holder{nil, git, nil, kro, nil} {
		o := got[0].GetLists()[0].GetObjects()[i]
		if !proto.Equal(o.GetHolder(), want) || o.GetObjectUid() == "" || o.GetDeleting() != (o.GetObjectId() == "e-going") {
			t.Errorf("reported %v, want the holder %v", o, want)
		}
	}
	// The mark goes, and so does the word of it.
	ns.SetLabels(nil)
	if _, err := client.Resource(namespaceResource).Update(t.Context(), ns, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	w.marks(t.Context())
	w.at = w.at.Add(time.Minute)
	w.report(t.Context())
	if got := w.sub.reports(t); len(got) != 2 || got[1].GetProduction() {
		t.Errorf("reports %v, want a second one of no production project", got)
	}
}
