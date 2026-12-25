// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	jose "github.com/go-jose/go-jose/v4"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/encoding/protojson"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/holos-run/api/delegation"
	apiv1 "github.com/holos-run/api/gen/holos/api/v1"
	"github.com/holos-run/api/gen/holos/api/v1/apiv1connect"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// fakeSites is the Holos API, which shares a site or answers with err.
type fakeSites struct {
	apiv1connect.UnimplementedStaticSiteServiceHandler
	mu  sync.Mutex
	got []string
	err error
	// deleting is called for each deletion.
	deleting func()
}

func (f *fakeSites) call(h http.Header, what string) (*connect.Response[apiv1.StaticSite], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !strings.HasPrefix(h.Get("Authorization"), "Bearer ey") {
		return nil, connect.NewError(connect.CodeUnauthenticated, errors.New("no record"))
	}
	f.got = append(f.got, what)
	return connect.NewResponse(&apiv1.StaticSite{}), f.err
}

func (f *fakeSites) AddStaticSiteViewer(_ context.Context, r *connect.Request[apiv1.AddStaticSiteViewerRequest]) (*connect.Response[apiv1.StaticSite], error) {
	return f.call(r.Header(), "add "+r.Msg.GetViewer()+" to "+r.Msg.GetName())
}

func (f *fakeSites) RemoveStaticSiteViewer(_ context.Context, r *connect.Request[apiv1.RemoveStaticSiteViewerRequest]) (*connect.Response[apiv1.StaticSite], error) {
	return f.call(r.Header(), "remove "+r.Msg.GetViewer()+" from "+r.Msg.GetName())
}

// noKeys is a key set that was not fetched.
type noKeys struct{}

func (noKeys) Key(string) []jose.JSONWebKey { return nil }

func apiError(code connect.Code, reason string) error {
	err := connect.NewError(code, errors.New("no"))
	if reason != "" {
		d, _ := connect.NewErrorDetail(&errdetails.ErrorInfo{Reason: reason, Domain: "api.holos.run"})
		err.AddDetail(d)
	}
	return err
}

// formCapability is a Capability with forms of the widgets and of the sites.
func formCapability() *unstructured.Unstructured {
	field := func(label, input, path string, more ...any) any {
		m := map[string]any{"label": label, "input": input, "path": path}
		for i := 0; i < len(more); i += 2 {
			m[more[i].(string)] = more[i+1]
		}
		return m
	}
	form := func(name, group, resource, action string, fields ...any) any {
		return map[string]any{"name": name, "title": name, "group": group, "resource": resource, "action": action, "fields": fields}
	}
	return capability("things", map[string]any{"displayName": "Things", "access": "Open", "forms": []any{
		form("make", widgets.Group, widgets.Resource, "Create",
			field("Name", "Text", "metadata.name"),
			field("Size", "Number", "spec.size"),
			field("Public", "YesNo", "spec.access.public"),
			field("People", "EmailList", "spec.people")),
		form("edit", widgets.Group, widgets.Resource, "Change",
			field("Size", "Number", "spec.size"),
			field("People", "EmailList", "spec.people")),
		form("share", "api.holos.run", "staticsites", "Change", field("People", "EmailList", "spec.viewers")),
		form("rename", "api.holos.run", "staticsites", "Change", field("Title", "Text", "spec.title")),
	}})
}

// formRecord is a person's change, as the console writes it.
func (w *world) formRecord(project, email string, role delegation.Role, group, resource string, change *consolev1.FormChange, mutate func(*delegation.Claims)) Record {
	t := w.t
	t.Helper()
	change.CapabilityId = "things"
	c := delegation.Claims{
		Issuer: testIssuer, Audience: testAudience, Subject: "user_" + strings.Split(email, "@")[0], Email: email, EmailVerified: true,
		Groups:    []string{delegation.ProjectGroup(project, role)},
		Purpose:   delegation.PurposeFormWrite,
		ObjectRef: delegation.ObjectRef{Project: project, Placement: testPlacement, APIGroup: group, Kind: resource, Name: change.GetObjectId()},
	}
	c.SetRequestID(newRequestID(t))
	c.SetIssueTime(time.Now())
	if mutate != nil {
		mutate(&c)
	}
	key, err := delegation.FormChangeKey(c.ObjectRef, change)
	if err != nil {
		t.Fatal(err)
	}
	b, err := protojson.Marshal(&consolev1.FormChangeRecord{Record: sign(t, c, w.key), Change: change})
	if err != nil {
		t.Fatal(err)
	}
	return Record{Key: key, Value: b, Revision: 1}
}

func number(path string, n int64) *consolev1.FormChange_Value {
	return &consolev1.FormChange_Value{Path: path, Value: &consolev1.FormChange_Value_IntegerValue{IntegerValue: n}}
}

func addTo(form, object, path, email string) *consolev1.FormChange {
	return &consolev1.FormChange{FormId: form, ObjectId: object, EntryChange: &consolev1.FormChange_AddEntry{AddEntry: &consolev1.FormChange_Entry{Path: path, Email: email}}}
}

func removeFrom(form, object, path, email string) *consolev1.FormChange {
	return &consolev1.FormChange{FormId: form, ObjectId: object, EntryChange: &consolev1.FormChange_RemoveEntry{RemoveEntry: &consolev1.FormChange_Entry{Path: path, Email: email}}}
}

// TestForms makes the changes of forms on a real kube-apiserver, as the person,
// through a fake Backend.
func TestForms(t *testing.T) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("no kube-apiserver: set KUBEBUILDER_ASSETS, as CI does with setup-envtest")
	}
	w := newWorld(t)
	ctx := t.Context()
	w.setPolicy(map[string]any{"allowedDomains": []any{"example.com"}, "hold": "720h"})
	const project, inGit = "forms", "in-git"
	for _, p := range []string{project, inGit} {
		w.namespace(p)
		for _, role := range []string{"owner", "editor"} {
			w.nsRole(p, "widget-"+role, rbacv1.Subject{APIGroup: rbacv1.GroupName, Kind: "Group", Name: "/projects/" + p + "/roles/" + role},
				rbacv1.PolicyRule{APIGroups: []string{widgets.Group}, Resources: []string{widgets.Resource}, Verbs: []string{"get", "create", "patch"}})
		}
	}
	h, sub := w.handlers(true)
	file := filepath.Join(t.TempDir(), "projects.json")
	if err := os.WriteFile(file, []byte(`{"projects":[{"id":"in-git","owners":["gina@example.com"],"editors":["Gil@example.com"],"viewers":["guy@example.com"]}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	h.GitProjects = GitProjectsFile(file)

	sites := &fakeSites{}
	mux := http.NewServeMux()
	mux.Handle(apiv1connect.NewStaticSiteServiceHandler(sites))
	api := httptest.NewTLSServer(mux)
	t.Cleanup(api.Close)
	backend := httptest.NewTLSServer(w.backend)
	t.Cleanup(backend.Close)
	offered := dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{CapabilityResource: "CapabilityList"}, formCapability())
	h.Forms = NewForms(backend.URL, api.URL+"/", backend.Client(), w.adminCS.Discovery(),
		&Catalog{Dynamic: offered, Namespace: DefaultHolosAPINamespace, Log: h.Log})
	if h.Forms.MemberWait <= 0 {
		t.Error("a change does not wait for the owner change that lets the person make it")
	}
	h.Forms.MemberWait = 0

	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	members := func(gen int64, m delegation.Members) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.membersRecord(project, gen, m, w.key)); err != nil {
			t.Fatal(err)
		}
		w.setRootStatus(project, "ACTIVE", map[string]any{"type": "Ready", "status": "True"})
	}

	// send hands a change to the handler and returns the answer.
	send := func(t *testing.T, r Record) *delegationv1.Answer {
		t.Helper()
		n := len(sub.answers(t))
		if err := h.HandleForm(ctx, r); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		if len(a) != n+1 {
			t.Fatalf("%d answers, want one more than %d", len(a), n)
		}
		return a[n]
	}
	widget := func(email string, role delegation.Role, change *consolev1.FormChange) Record {
		return w.formRecord(project, email, role, widgets.Group, widgets.Resource, change, nil)
	}
	site := func(email string, role delegation.Role, change *consolev1.FormChange) Record {
		return w.formRecord(project, email, role, "api.holos.run", "staticsites", change, nil)
	}
	saved := func(t *testing.T, r Record) {
		t.Helper()
		if a := send(t, r); a.GetState() != delegationv1.Answer_STATE_APPLIED || a.GetMessage() != wordsFormSaved || a.GetPurpose() != delegationv1.Purpose_PURPOSE_FORM_WRITE {
			t.Fatalf("answer %v, want the change saved", a)
		}
	}
	refused := func(t *testing.T, r Record, want delegationv1.Answer_Reason) {
		t.Helper()
		if a := send(t, r); a.GetState() != delegationv1.Answer_STATE_REFUSED || a.GetReason() != want {
			t.Fatalf("answer %v, want it refused with %s", a, want)
		}
	}
	held := func(t *testing.T, project, name string) *unstructured.Unstructured {
		t.Helper()
		u, err := w.adminDyn.Resource(widgets).Namespace(project).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return u
	}
	people := func(t *testing.T, name string) []string {
		t.Helper()
		list, _, err := unstructured.NestedStringSlice(held(t, project, name).Object, "spec", "people")
		if err != nil {
			t.Fatal(err)
		}
		return list
	}
	make1 := func(name string) *consolev1.FormChange {
		return &consolev1.FormChange{FormId: "make", ObjectId: name, Values: []*consolev1.FormChange_Value{
			number("spec.size", 3),
			{Path: "spec.access.public", Value: &consolev1.FormChange_Value_BoolValue{BoolValue: true}},
			{Path: "spec.people", Value: &consolev1.FormChange_Value_EmailListValue{EmailListValue: &consolev1.FormChange_EmailList{Emails: []string{"one@example.com"}}}},
		}}
	}

	if err := h.HandleForm(ctx, widget("ann@example.com", delegation.RoleOwner, make1("one"))); err == nil {
		t.Fatal("a change was made or dropped before the root was ready")
	}
	members(2, delegation.Members{Owners: []string{"ann@example.com"}, Editors: []string{"ed@example.com", "eve@example.com"}, Viewers: []string{"vic@example.com"}})

	t.Run("an editor makes an object", func(t *testing.T) {
		r := widget("ed@example.com", delegation.RoleEditor, make1("one"))
		saved(t, r)
		u := held(t, project, "one")
		size, _, _ := unstructured.NestedInt64(u.Object, "spec", "size")
		public, _, _ := unstructured.NestedBool(u.Object, "spec", "access", "public")
		if size != 3 || !public || !slices.Equal(people(t, "one"), []string{"one@example.com"}) {
			t.Errorf("made %v", u.Object["spec"])
		}
		reqs := w.backend.requests()
		if last := reqs[len(reqs)-1]; last.Method != http.MethodPost || unverifiedClaims(t, last.Record).Email != "ed@example.com" {
			t.Errorf("the last request at the Backend is %+v, want a create with the editor's record", last)
		}
		// The bucket is read again at each start of the broker.
		saved(t, r)
		refused(t, widget("ed@example.com", delegation.RoleEditor, make1("one")), delegationv1.Answer_REASON_OBJECT_EXISTS)
	})
	t.Run("a change sets what the form names alone", func(t *testing.T) {
		saved(t, widget("ann@example.com", delegation.RoleOwner, &consolev1.FormChange{FormId: "edit", ObjectId: "one", Values: []*consolev1.FormChange_Value{number("spec.size", 7)}}))
		u := held(t, project, "one")
		size, _, _ := unstructured.NestedInt64(u.Object, "spec", "size")
		public, _, _ := unstructured.NestedBool(u.Object, "spec", "access", "public")
		if size != 7 || !public || len(people(t, "one")) != 1 {
			t.Errorf("the object is %v", u.Object["spec"])
		}
	})
	t.Run("two people share at the same time", func(t *testing.T) {
		var wg sync.WaitGroup
		for i := range 8 {
			email := []string{"ed@example.com", "eve@example.com"}[i%2]
			r := widget(email, delegation.RoleEditor, addTo("edit", "one", "spec.people", fmt.Sprintf("p%d@example.com", i)))
			wg.Go(func() {
				// The loop tries a conflict again, as this does.
				for range 20 {
					if err := h.HandleForm(ctx, r); err == nil {
						return
					}
				}
				t.Error("a change did not end")
			})
		}
		wg.Wait()
		if got := people(t, "one"); len(got) != 9 {
			t.Errorf("the list is %q, want all 9", got)
		}
		saved(t, widget("ed@example.com", delegation.RoleEditor, addTo("edit", "one", "spec.people", "p1@example.com")))
		saved(t, widget("ed@example.com", delegation.RoleEditor, removeFrom("edit", "one", "spec.people", "p1@example.com")))
		saved(t, widget("ed@example.com", delegation.RoleEditor, removeFrom("edit", "one", "spec.people", "p1@example.com")))
		if got := people(t, "one"); len(got) != 8 || slices.Contains(got, "p1@example.com") {
			t.Errorf("the list is %q, want p1 removed alone", got)
		}
	})
	t.Run("a site is shared through the Holos API", func(t *testing.T) {
		saved(t, site("ed@example.com", delegation.RoleEditor, addTo("share", "docs", "spec.viewers", "sam@example.org")))
		saved(t, site("ed@example.com", delegation.RoleEditor, removeFrom("share", "docs", "spec.viewers", "sam@example.org")))
		if want := []string{"add sam@example.org to projects/forms/staticSites/docs", "remove sam@example.org from projects/forms/staticSites/docs"}; !slices.Equal(sites.got, want) {
			t.Errorf("the Holos API got %q, want %q", sites.got, want)
		}
		for _, tc := range []struct {
			err  error
			want delegationv1.Answer_Reason
		}{
			{apiError(connect.CodeFailedPrecondition, "CAPABILITY_NOT_OFFERED"), delegationv1.Answer_REASON_CAPABILITY_NOT_USABLE},
			{apiError(connect.CodeFailedPrecondition, "TOO_MANY_VIEWERS"), delegationv1.Answer_REASON_LIST_FULL},
			{apiError(connect.CodeNotFound, "NOT_FOUND"), delegationv1.Answer_REASON_OBJECT_NOT_FOUND},
			{apiError(connect.CodeInvalidArgument, "INVALID_ARGUMENT"), delegationv1.Answer_REASON_INVALID_INSTANCE},
			{apiError(connect.CodePermissionDenied, "WRITE_REFUSED"), delegationv1.Answer_REASON_FORBIDDEN},
			{apiError(connect.CodeUnauthenticated, "ISSUER_UNTRUSTED"), delegationv1.Answer_REASON_FORBIDDEN},
			{apiError(connect.CodeUnimplemented, ""), delegationv1.Answer_REASON_FORBIDDEN},
		} {
			sites.err = tc.err
			refused(t, site("ed@example.com", delegation.RoleEditor, addTo("share", "docs", "spec.viewers", "sam@example.org")), tc.want)
		}
		sites.err = apiError(connect.CodeUnavailable, "")
		if err := h.HandleForm(ctx, site("ed@example.com", delegation.RoleEditor, addTo("share", "docs", "spec.viewers", "sam@example.org"))); err == nil {
			t.Error("a change was given up while the Holos API is away")
		}
		sites.err = nil
	})
	t.Run("a change that ended is not made again", func(t *testing.T) {
		h.FormLog = FormLog{File: filepath.Join(t.TempDir(), "form-changes.json")}
		restart := func() { h.FormLog = FormLog{File: h.FormLog.File} }
		add := widget("ed@example.com", delegation.RoleEditor, addTo("edit", "one", "spec.people", "late@example.com"))
		saved(t, add)
		saved(t, widget("eve@example.com", delegation.RoleEditor, removeFrom("edit", "one", "spec.people", "late@example.com")))
		restart()
		saved(t, add)
		if slices.Contains(people(t, "one"), "late@example.com") {
			t.Error("a record that was read again added a person whom somebody removed")
		}
		// Its answer may have got lost, and the record expired since.
		h.Now = func() time.Time { return time.Now().Add(time.Hour) }
		saved(t, add)
		h.Now = nil
		// Nor is one that the person was told was refused.
		share := site("ed@example.com", delegation.RoleEditor, addTo("share", "docs", "spec.viewers", "late@example.org"))
		sites.err = apiError(connect.CodeFailedPrecondition, "TOO_MANY_VIEWERS")
		refused(t, share, delegationv1.Answer_REASON_LIST_FULL)
		sites.err = nil
		restart()
		refused(t, share, delegationv1.Answer_REASON_LIST_FULL)
	})
	t.Run("the broker does not have the owner change yet", func(t *testing.T) {
		h.Forms.MemberWait = time.Minute
		defer func() { h.Forms.MemberWait = 0 }()
		if err := h.HandleForm(ctx, widget("new@example.com", delegation.RoleEditor, addTo("edit", "one", "spec.people", "n@example.com"))); err == nil {
			t.Error("a change was given up before the owner change that lets the person make it could come")
		}
	})
	t.Run("the broker does not have the console's key yet", func(t *testing.T) {
		keys := h.Keys
		defer func() { h.Keys = keys }()
		r := widget("ed@example.com", delegation.RoleEditor, addTo("edit", "one", "spec.people", "key@example.com"))
		h.Keys = noKeys{}
		if err := h.HandleForm(ctx, r); err == nil {
			t.Error("a record was given up before the broker had the key")
		}
		old := w.formRecord(project, "ed@example.com", delegation.RoleEditor, widgets.Group, widgets.Resource, addTo("edit", "one", "spec.people", "key@example.com"),
			func(c *delegation.Claims) { c.SetIssueTime(time.Now().Add(-time.Hour)) })
		refused(t, old, delegationv1.Answer_REASON_BAD_SIGNATURE)
		h.Keys = keys
		saved(t, r)
	})
	t.Run("what the broker refuses", func(t *testing.T) {
		before, asked := len(w.backend.requests()), len(sites.got)
		add := func() *consolev1.FormChange { return addTo("edit", "one", "spec.people", "x@example.com") }
		refused(t, widget("vic@example.com", delegation.RoleEditor, add()), delegationv1.Answer_REASON_NOT_A_MEMBER)
		refused(t, widget("ed@example.com", delegation.RoleOwner, add()), delegationv1.Answer_REASON_NOT_A_MEMBER)
		refused(t, widget("mallory@example.com", delegation.RoleOwner, add()), delegationv1.Answer_REASON_NOT_A_MEMBER)
		refused(t, widget("ed@example.com", delegation.RoleEditor, addTo("nothing", "one", "spec.people", "x@example.com")), delegationv1.Answer_REASON_FORM_NOT_OFFERED)
		refused(t, widget("ed@example.com", delegation.RoleEditor, addTo("edit", "one", "spec.admins", "x@example.com")), delegationv1.Answer_REASON_FORM_NOT_OFFERED)
		refused(t, site("ed@example.com", delegation.RoleEditor, &consolev1.FormChange{FormId: "rename", ObjectId: "docs", Values: []*consolev1.FormChange_Value{
			{Path: "spec.title", Value: &consolev1.FormChange_Value_StringValue{StringValue: "x"}}}}), delegationv1.Answer_REASON_FORM_NOT_OFFERED)
		// The record names a kind that the form does not change.
		refused(t, w.formRecord(project, "ed@example.com", delegation.RoleEditor, "rbac.authorization.k8s.io", "rolebindings", add(), nil), delegationv1.Answer_REASON_OBJECT_MISMATCH)
		refused(t, w.formRecord("unclaimed", "ed@example.com", delegation.RoleEditor, widgets.Group, widgets.Resource, add(), nil), delegationv1.Answer_REASON_FORBIDDEN)
		refused(t, w.formRecord(project, "ed@example.com", delegation.RoleEditor, widgets.Group, widgets.Resource, add(), func(c *delegation.Claims) { c.SetIssueTime(time.Now().Add(-time.Hour)) }), delegationv1.Answer_REASON_RECORD_EXPIRED)
		moved := widget("ed@example.com", delegation.RoleEditor, add())
		moved.Key = widget("ed@example.com", delegation.RoleEditor, addTo("edit", "two", "spec.people", "x@example.com")).Key
		refused(t, moved, delegationv1.Answer_REASON_OBJECT_MISMATCH)
		if len(w.backend.requests()) != before || len(sites.got) != asked {
			t.Error("a refused change reached the Backend or the Holos API")
		}
		refused(t, widget("ed@example.com", delegation.RoleEditor, addTo("edit", "none", "spec.people", "x@example.com")), delegationv1.Answer_REASON_OBJECT_NOT_FOUND)
	})
	t.Run("a removed editor is cut off", func(t *testing.T) {
		members(3, delegation.Members{Owners: []string{"ann@example.com"}, Editors: []string{"eve@example.com"}})
		refused(t, widget("ed@example.com", delegation.RoleEditor, addTo("edit", "one", "spec.people", "x@example.com")), delegationv1.Answer_REASON_NOT_A_MEMBER)
		saved(t, widget("eve@example.com", delegation.RoleEditor, addTo("edit", "one", "spec.people", "x@example.com")))
	})
	t.Run("a project claimed in git", func(t *testing.T) {
		git := func(email string, role delegation.Role, name string) Record {
			return w.formRecord(inGit, email, role, widgets.Group, widgets.Resource, make1(name), nil)
		}
		saved(t, git("gil@example.com", delegation.RoleEditor, "git"))
		held(t, inGit, "git")
		refused(t, git("guy@example.com", delegation.RoleEditor, "other"), delegationv1.Answer_REASON_NOT_A_MEMBER)
	})
	t.Run("a broker with no Backend for forms", func(t *testing.T) {
		h.Forms = nil
		refused(t, widget("eve@example.com", delegation.RoleEditor, addTo("edit", "one", "spec.people", "y@example.com")), delegationv1.Answer_REASON_FORM_NOT_OFFERED)
	})
}
