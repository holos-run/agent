// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/protobuf/encoding/protojson"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"

	"github.com/holos-run/api/catalog"
	"github.com/holos-run/api/delegation"
	apiv1 "github.com/holos-run/api/gen/holos/api/v1"
	"github.com/holos-run/api/gen/holos/api/v1/apiv1connect"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// RequestIDAnnotation is on an object that a form made, with the ID of the
// request. A change that is read again after the broker restarted finds the
// object it made by it.
const RequestIDAnnotation = "console.holos.run/request-id"

// The one list that the Holos API changes for a form. Its admission rule lets
// nobody else write its kinds.
const (
	staticSitesResource = "staticsites"
	siteViewersPath     = "spec.viewers"
)

// Forms makes the change that a person filled in in a form of the console, as
// that person: it presents the person's delegation record, and holds no right
// of its own to change anything.
type Forms struct {
	// Discovery says which version of a kind the cluster serves.
	Discovery discovery.DiscoveryInterface
	// Capability returns the forms of one of the cluster's capabilities.
	Capability func(ctx context.Context, name string) ([]*consolev1.Capability_Form, error)
	// Lists returns the lists of one of them, which say what a person may
	// delete.
	Lists func(ctx context.Context, name string) ([]*consolev1.Capability_ObjectList, error)
	// Deletable returns the kinds whose objects a person may delete, as
	// DeletableKindsFile does. Nil is none.
	Deletable func() ([]*consolev1.ClaimPolicy_DeletableKind, error)
	// Objects is the broker's own client, which reads an object before the
	// person deletes it, and the Application that holds it.
	Objects dynamic.Interface
	// ArgoCDNamespace is where Argo CD's own Applications are;
	// DefaultArgoCDNamespace if empty.
	ArgoCDNamespace string
	// Kubernetes returns a client of the API server that acts as the person
	// the record names, through the authenticator's Backend for forms.
	Kubernetes func(record string) (dynamic.Interface, error)
	// Sites is the Holos API, which shares a static site.
	Sites apiv1connect.StaticSiteServiceClient
	// MemberWait is how long after its issue a change waits for the claim or the
	// owner change that lets the person make it, which the broker reads beside
	// it, before it is refused.
	MemberWait time.Duration
}

// errNotYet marks a refusal that a claim or an owner change, on its way to the
// broker, can lift.
var errNotYet = errors.New("the broker may not have the person's access yet")

// NewForms returns Forms that writes through the Backend at the base URL
// backend, and that shares static sites through the Holos API at the base URL
// holosAPI. hc trusts the certificates of both. The forms are those of the
// Capability objects that c reads.
func NewForms(backend, holosAPI string, hc *http.Client, d discovery.DiscoveryInterface, c *Catalog) *Forms {
	return &Forms{
		MemberWait: 30 * time.Second,
		Discovery:  d,
		Capability: c.formsOf,
		Lists:      c.listsOf,
		Objects:    c.Dynamic,
		Kubernetes: func(record string) (dynamic.Interface, error) {
			// The record is the only credential, and a redirect to another host
			// would carry it there.
			as := &http.Client{Timeout: hc.Timeout, Transport: bearer{record, hc.Transport}, CheckRedirect: noRedirect}
			return dynamic.NewForConfigAndClient(&rest.Config{Host: backend, UserAgent: Name}, as)
		},
		Sites: apiv1connect.NewStaticSiteServiceClient(&http.Client{Timeout: hc.Timeout, Transport: hc.Transport, CheckRedirect: noRedirect}, strings.TrimRight(holosAPI, "/")),
	}
}

func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// bearer presents a token with each request.
type bearer struct {
	token string
	next  http.RoundTripper
}

func (b bearer) RoundTrip(req *http.Request) (*http.Response, error) {
	r := req.Clone(req.Context())
	r.Header.Set("Authorization", "Bearer "+b.token)
	next := b.next
	if next == nil {
		next = http.DefaultTransport
	}
	return next.RoundTrip(r)
}

// formsOf returns the forms of the cluster's Capability name, none when the
// cluster has no such capability.
func (c *Catalog) formsOf(ctx context.Context, name string) ([]*consolev1.Capability_Form, error) {
	_, forms, err := c.viewsOf(ctx, name)
	return forms, err
}

// viewsOf returns the lists and the forms of the cluster's Capability name.
func (c *Catalog) viewsOf(ctx context.Context, name string) ([]*consolev1.Capability_ObjectList, []*consolev1.Capability_Form, error) {
	u, err := c.Dynamic.Resource(CapabilityResource).Namespace(c.Namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read the Capability %s: %w", name, err)
	}
	// Not the Catalog that reports: views keeps what it withheld.
	lists, forms := (&Catalog{Log: c.Log}).views(u)
	return lists, forms, nil
}

// formRefusal is why a form's change is refused: the words for the console,
// and the detail for the log.
type formRefusal struct {
	reason delegationv1.Answer_Reason
	words  string
	detail string
}

func (r *formRefusal) Error() string { return r.detail }

// HandleForm makes the change that a person filled in in a form of the console,
// or deletes the object that they chose there, as that person. The broker checks for itself that the project is on the
// cluster, that the person is an owner or an editor of it here, and that the
// cluster's own Capability has the form and the form allows the change. So the
// console can ask for no more than a form of the platform team offers.
//
// It answers each change once it knows how it ended, and keeps that, so a record
// that it reads again changes nothing again. A failure that may pass is tried
// again until the record expires. One failure can hide that the change was made,
// such as a lost response, and the change is then made twice: for the life of a
// record at most, it can undo what somebody did in between.
func (h *Handlers) HandleForm(ctx context.Context, r Record) error {
	var rec consolev1.FormChangeRecord
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(r.Value, &rec); err != nil {
		h.Log.WithField("key", r.Key).Warnf("Dropped the change of a form at %s, which is not a FormChangeRecord: %v", r.Key, err)
		return nil
	}
	change, deletion := rec.GetChange(), rec.GetDeletion()
	purpose, what := delegation.PurposeFormWrite, "the change of a form"
	if deletion != nil {
		purpose, what = delegation.PurposeObjectDelete, "the deletion of an object"
	}
	if change != nil && deletion != nil {
		h.Log.WithField("key", r.Key).Warnf("Dropped the record at %s, which has both a change and a deletion", r.Key)
		return nil
	}
	c, err := h.verify(rec.GetRecord(), purpose)
	// The console signs this record once, and the broker may not have its key
	// yet: it fetches the keys at most once a minute, and a fetch can fail.
	if errors.Is(err, delegation.ErrBadSignature) && unverifiedLive(rec.GetRecord(), h.now()) {
		return fmt.Errorf("%s at %s: %w", what, r.Key, err)
	}
	if errors.Is(err, delegation.ErrExpired) {
		// Its answer may be the one that got lost. The log has only the IDs of
		// records that verified.
		if id := unverifiedRequestID(rec.GetRecord()); id != "" {
			if e, ok, _ := h.FormLog.get(id); ok {
				return h.Reporter.Answer(&delegationv1.Answer{RequestId: id, State: e.State, Reason: e.Reason, Message: e.Words,
					Purpose: purpose.Proto()})
			}
		}
	}
	if err != nil {
		return h.drop(rec.GetRecord(), purpose, err, what+" at "+r.Key)
	}
	if e, ok, err := h.FormLog.get(c.RequestID); err != nil {
		return err
	} else if ok {
		return h.answer(c, e.State, e.Reason, e.Words)
	}
	// end keeps how the change ended and answers it.
	end := func(state delegationv1.Answer_State, reason delegationv1.Answer_Reason, words string) error {
		e := formEnd{State: state, Reason: reason, Words: words, Expires: h.now().Add(formLogKeptFor)}
		if err := h.FormLog.put(c.RequestID, e, h.now()); err != nil {
			h.Log.Warnf("Could not keep how the change %s ended, which a restart in the next minutes makes again: %v", c.RequestID, err)
		}
		return h.answer(c, state, reason, words)
	}
	key, err := delegation.FormChangeKey(c.ObjectRef, change)
	if deletion != nil {
		key, err = delegation.ObjectDeletionKey(c.ObjectRef)
	}
	if err != nil || key != r.Key {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsOtherKey,
			fmt.Sprintf("the record names %s %s/%s, and sits at the key %s", c.Kind, c.Project, c.Name, r.Key))
	}
	if id := h.clusterID(); id != "" && c.Placement != id {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsOtherPlacement,
			fmt.Sprintf("the record is for placement %s, and this cluster is %s", c.Placement, id))
	}
	if h.Forms == nil {
		return h.refuseRecord(c, delegationv1.Answer_REASON_FORM_NOT_OFFERED, wordsFormNotOffered,
			"the broker's package gives it no Backend for forms")
	}
	err = h.checkMember(ctx, c)
	switch {
	case err != nil:
	case deletion != nil:
		err = h.Forms.remove(ctx, rec.GetRecord(), c, deletion)
	default:
		err = h.Forms.apply(ctx, rec.GetRecord(), c, change)
	}
	var ref *formRefusal
	switch {
	case errors.Is(err, errNotYet) && h.now().Sub(c.IssueTime()) < h.Forms.MemberWait:
		return fmt.Errorf("%s: %s %s of project %s: %w", what, c.Kind, c.Name, c.Project, err)
	case errors.As(err, &ref):
		h.Log.Warnf("Refused the %s record %s of project %s: %s: %s", c.Purpose, c.RequestID, c.Project, ref.reason, ref.detail)
		return end(delegationv1.Answer_STATE_REFUSED, ref.reason, ref.words)
	case err != nil:
		return fmt.Errorf("%s: %s %s of project %s: %w", what, c.Kind, c.Name, c.Project, err)
	}
	if deletion != nil {
		h.Log.Infof("Deleted %s %s of project %s as %s, of the capability %s", c.Kind, c.Name, c.Project, c.Email, deletion.GetCapabilityId())
		return end(delegationv1.Answer_STATE_APPLIED, 0, wordsObjectDeleted)
	}
	h.Log.Infof("Changed %s %s of project %s as %s, by the form %s of the capability %s", c.Kind, c.Name, c.Project, c.Email, change.GetFormId(), change.GetCapabilityId())
	return end(delegationv1.Answer_STATE_APPLIED, 0, wordsFormSaved)
}

// unverifiedLive reports whether a record that does not verify may still be one
// that the console signed: it says that it expires, and within the life of a
// record.
func unverifiedLive(record string, now time.Time) bool {
	var c struct {
		Expires int64 `json:"exp"`
	}
	if !unverifiedPayload(record, &c) {
		return false
	}
	left := time.Unix(c.Expires, 0).Sub(now)
	return left > 0 && left <= delegation.Lifetime+time.Minute
}

// checkMember returns nil when the project is on the cluster and the cluster
// has the person in the role that the record's group gives them.
func (h *Handlers) checkMember(ctx context.Context, c delegation.Claims) error {
	m, err := h.membersOf(ctx, c.Project)
	if err != nil {
		return err
	}
	allowed := slices.Clone(m.Owners)
	if c.Groups[0] == delegation.ProjectGroup(c.Project, delegation.RoleEditor) {
		allowed = append(allowed, m.Editors...)
	}
	if !slices.ContainsFunc(allowed, func(e string) bool { return strings.EqualFold(e, c.Email) }) {
		return errors.Join(errNotYet, &formRefusal{delegationv1.Answer_REASON_NOT_A_MEMBER, wordsNotAMember,
			fmt.Sprintf("the cluster does not have %s in the group %s", c.Email, c.Groups[0])})
	}
	return nil
}

// membersOf returns the people of a project as the cluster has them: from the
// root of a project that was claimed through the console, and from the file that
// the platform team's package mounts of one claimed in git.
func (h *Handlers) membersOf(ctx context.Context, project string) (delegation.Members, error) {
	held, ok, err := h.Store.Get(ctx, project)
	if err != nil {
		return delegation.Members{}, err
	}
	if ok && held.Live() {
		root, err := h.Dynamic.Resource(RootResourceVersion).Get(ctx, project, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return delegation.Members{}, fmt.Errorf("read the root of project %s: %w", project, err)
		}
		if err != nil {
			root = nil
		}
		if state, _, msg, detail := rootState(root); state != consolev1.Placement_STATE_READY {
			if detail != "" {
				msg = detail
			}
			return delegation.Members{}, fmt.Errorf("the root of project %s is not ready: %s", project, msg)
		}
		m, _, err := rootMembers(root)
		return m, err
	}
	if !ok && h.GitProjects != nil {
		r, err := h.GitProjects()
		if err != nil {
			return delegation.Members{}, fmt.Errorf("read whether project %s is claimed in git: %w", project, err)
		}
		for _, p := range r.GetProjects() {
			if p.GetProjectId() == project {
				return delegation.Members{Owners: p.GetOwners(), Editors: p.GetEditors(), Viewers: p.GetViewers()}, nil
			}
		}
	}
	return delegation.Members{}, errors.Join(errNotYet, &formRefusal{delegationv1.Answer_REASON_FORBIDDEN, wordsNoClaim,
		fmt.Sprintf("the broker holds no live claim of project %s on the cluster, and git claims none that it reports", project)})
}

// apply makes the change as the person the record names. The error is a
// *formRefusal when trying again does not help.
func (f *Forms) apply(ctx context.Context, record string, c delegation.Claims, change *consolev1.FormChange) error {
	notOffered := func(detail string) error {
		return &formRefusal{delegationv1.Answer_REASON_FORM_NOT_OFFERED, wordsFormNotOffered, detail}
	}
	forms, err := f.Capability(ctx, change.GetCapabilityId())
	if err != nil {
		return err
	}
	i := slices.IndexFunc(forms, func(d *consolev1.Capability_Form) bool { return d.GetFormId() == change.GetFormId() })
	if i < 0 {
		return notOffered(fmt.Sprintf("the cluster's capability %q has no form %q", change.GetCapabilityId(), change.GetFormId()))
	}
	form := forms[i]
	if err := catalog.CheckFormChange(form, change); err != nil {
		return notOffered(err.Error())
	}
	if form.GetGroup() != c.APIGroup || form.GetResource() != c.Kind || change.GetObjectId() != c.Name {
		return &formRefusal{delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsInstance,
			fmt.Sprintf("the form changes %s.%s %s, and the record names %s.%s %s", form.GetResource(), form.GetGroup(), change.GetObjectId(), c.Kind, c.APIGroup, c.Name)}
	}

	if form.GetGroup() == CapabilityResource.Group {
		if form.GetResource() != staticSitesResource || pathOf(change) != siteViewersPath {
			return notOffered(fmt.Sprintf("only the Holos API writes %s, and it takes no form for this field", form.GetResource()))
		}
		return f.shareSite(ctx, record, c, change)
	}
	gr := schema.GroupResource{Group: form.GetGroup(), Resource: form.GetResource()}
	version, err := servedVersion(f.Discovery, gr)
	if errors.Is(err, errNotServed) {
		return notOffered(fmt.Sprintf("the form names the kind %s: %v", gr, err))
	}
	if err != nil {
		return fmt.Errorf("find the kind %s: %w", gr, err)
	}
	client, err := f.Kubernetes(record)
	if err != nil {
		return err
	}
	objects := client.Resource(gr.WithVersion(version)).Namespace(c.Project)
	if form.GetAction() == consolev1.Capability_Form_ACTION_CREATE {
		return f.create(ctx, objects, c, change, gr.WithVersion(version))
	}
	return retry.RetryOnConflict(retry.DefaultBackoff, func() error { return patch(ctx, objects, c, change) })
}

// create makes the object of a form.
func (f *Forms) create(ctx context.Context, objects dynamic.ResourceInterface, c delegation.Claims, change *consolev1.FormChange, gvr schema.GroupVersionResource) error {
	kind, err := kindOf(f.Discovery, gvr)
	if err != nil {
		return err
	}
	u := &unstructured.Unstructured{Object: map[string]any{}}
	u.SetAPIVersion(gvr.GroupVersion().String())
	u.SetKind(kind)
	u.SetName(c.Name)
	u.SetNamespace(c.Project)
	u.SetAnnotations(map[string]string{RequestIDAnnotation: c.RequestID})
	for _, v := range change.GetValues() {
		if err := unstructured.SetNestedField(u.Object, valueOf(v), strings.Split(v.GetPath(), ".")...); err != nil {
			return invalid(err)
		}
	}
	_, err = objects.Create(ctx, u, metav1.CreateOptions{FieldManager: Name})
	if !apierrors.IsAlreadyExists(err) {
		return writeError(err)
	}
	// This change may have made it, before the broker restarted.
	if held, getErr := objects.Get(ctx, c.Name, metav1.GetOptions{}); getErr == nil && held.GetAnnotations()[RequestIDAnnotation] == c.RequestID {
		return nil
	}
	return &formRefusal{delegationv1.Answer_REASON_OBJECT_EXISTS, wordsObjectExists, err.Error()}
}

// patch changes the fields that the form names of an object that exists, and
// leaves every other. It names the version that it read, so a change that
// somebody made since then makes a conflict and is read, not lost.
func patch(ctx context.Context, objects dynamic.ResourceInterface, c delegation.Claims, change *consolev1.FormChange) error {
	u, err := objects.Get(ctx, c.Name, metav1.GetOptions{})
	if err != nil {
		return writeError(err)
	}
	p := map[string]any{"metadata": map[string]any{"uid": string(u.GetUID()), "resourceVersion": u.GetResourceVersion()}}
	add, remove := change.GetAddEntry(), change.GetRemoveEntry()
	if add != nil || remove != nil {
		path := strings.Split(pathOf(change), ".")
		list, _, err := unstructured.NestedStringSlice(u.Object, path...)
		if err != nil {
			return invalid(err)
		}
		n := len(list)
		if add != nil {
			if slices.ContainsFunc(list, func(e string) bool { return strings.EqualFold(e, add.GetEmail()) }) {
				return nil
			}
			if n >= catalog.MaxEmails {
				return &formRefusal{delegationv1.Answer_REASON_LIST_FULL, wordsListFull, fmt.Sprintf("the list has %d entries", n)}
			}
			list = append(list, add.GetEmail())
		} else if list = slices.DeleteFunc(list, func(e string) bool { return strings.EqualFold(e, remove.GetEmail()) }); len(list) == n {
			return nil
		}
		if err := unstructured.SetNestedStringSlice(p, list, path...); err != nil {
			return invalid(err)
		}
	}
	for _, v := range change.GetValues() {
		if err := unstructured.SetNestedField(p, valueOf(v), strings.Split(v.GetPath(), ".")...); err != nil {
			return invalid(err)
		}
	}
	b, err := json.Marshal(p)
	if err != nil {
		return err
	}
	_, err = objects.Patch(ctx, c.Name, types.MergePatchType, b, metav1.PatchOptions{FieldManager: Name})
	return writeError(err)
}

// valueOf returns a value of a form as an object holds it.
func valueOf(v *consolev1.FormChange_Value) any {
	switch v := v.GetValue().(type) {
	case *consolev1.FormChange_Value_StringValue:
		return v.StringValue
	case *consolev1.FormChange_Value_IntegerValue:
		return v.IntegerValue
	case *consolev1.FormChange_Value_BoolValue:
		return v.BoolValue
	case *consolev1.FormChange_Value_EmailListValue:
		list := make([]any, 0, len(v.EmailListValue.GetEmails()))
		for _, e := range v.EmailListValue.GetEmails() {
			list = append(list, e)
		}
		return list
	}
	return nil
}

// pathOf returns the list that a change adds an entry to or removes one from.
func pathOf(change *consolev1.FormChange) string {
	if e := change.GetAddEntry(); e != nil {
		return e.GetPath()
	}
	return change.GetRemoveEntry().GetPath()
}

func invalid(err error) error {
	return &formRefusal{delegationv1.Answer_REASON_INVALID_INSTANCE, wordsFormValue, err.Error()}
}

// writeError returns what an error of the API server means for a form. A
// conflict is returned as it is, to read the object again.
func writeError(err error) error {
	switch {
	case err == nil:
		return nil
	case apierrors.IsNotFound(err):
		return &formRefusal{delegationv1.Answer_REASON_OBJECT_NOT_FOUND, wordsObjectNotFound, err.Error()}
	case apierrors.IsInvalid(err), apierrors.IsBadRequest(err):
		return invalid(err)
	case apierrors.IsForbidden(err), apierrors.IsMethodNotSupported(err):
		return &formRefusal{delegationv1.Answer_REASON_ADMISSION_REFUSED, wordsFormRefused, err.Error()}
	}
	return err
}

// shareSite adds a viewer to a static site or removes one, through the Holos
// API. It checks what it checks for everybody, and writes as the person.
func (f *Forms) shareSite(ctx context.Context, record string, c delegation.Claims, change *consolev1.FormChange) error {
	name := "projects/" + c.Project + "/staticSites/" + c.Name
	var err error
	if e := change.GetAddEntry(); e != nil {
		req := connect.NewRequest(&apiv1.AddStaticSiteViewerRequest{Name: name, Viewer: e.GetEmail()})
		req.Header().Set("Authorization", "Bearer "+record)
		_, err = f.Sites.AddStaticSiteViewer(ctx, req)
	} else {
		req := connect.NewRequest(&apiv1.RemoveStaticSiteViewerRequest{Name: name, Viewer: change.GetRemoveEntry().GetEmail()})
		req.Header().Set("Authorization", "Bearer "+record)
		_, err = f.Sites.RemoveStaticSiteViewer(ctx, req)
	}
	return siteError(err)
}

// The reasons of the Holos API that a form tells apart.
const (
	apiCapabilityNotOffered = "CAPABILITY_NOT_OFFERED"
	apiTooManyViewers       = "TOO_MANY_VIEWERS"
	// The Holos API does not take the console's records, or not this
	// cluster's.
	apiIssuerUntrusted  = "ISSUER_UNTRUSTED"
	apiAudienceMismatch = "AUDIENCE_MISMATCH"
)

// siteError returns what an error of the Holos API means for a form.
func siteError(err error) error {
	if err == nil {
		return nil
	}
	refuse := func(reason delegationv1.Answer_Reason, words string) error {
		return &formRefusal{reason, words, "the Holos API: " + err.Error()}
	}
	switch reasonOf(err) {
	case apiCapabilityNotOffered:
		return refuse(delegationv1.Answer_REASON_CAPABILITY_NOT_USABLE, wordsNotUsable)
	case apiTooManyViewers:
		return refuse(delegationv1.Answer_REASON_LIST_FULL, wordsListFull)
	case apiIssuerUntrusted, apiAudienceMismatch:
		return refuse(delegationv1.Answer_REASON_FORBIDDEN, wordsFormRefused)
	}
	switch connect.CodeOf(err) {
	case connect.CodeNotFound:
		return refuse(delegationv1.Answer_REASON_OBJECT_NOT_FOUND, wordsObjectNotFound)
	case connect.CodeInvalidArgument:
		return refuse(delegationv1.Answer_REASON_INVALID_INSTANCE, wordsFormValue)
	case connect.CodePermissionDenied, connect.CodeFailedPrecondition, connect.CodeUnimplemented:
		return refuse(delegationv1.Answer_REASON_FORBIDDEN, wordsFormRefused)
	}
	return fmt.Errorf("the Holos API: %w", err)
}

// reasonOf returns the reason of an error of the Holos API, or "".
func reasonOf(err error) string {
	var ce *connect.Error
	if !errors.As(err, &ce) {
		return ""
	}
	for _, d := range ce.Details() {
		if v, err := d.Value(); err == nil {
			if info, ok := v.(*errdetails.ErrorInfo); ok && info.GetDomain() == CapabilityResource.Group {
				return info.GetReason()
			}
		}
	}
	return ""
}

// kindOf returns the kind of a resource that the cluster serves.
func kindOf(d discovery.DiscoveryInterface, gvr schema.GroupVersionResource) (string, error) {
	list, err := d.ServerResourcesForGroupVersion(gvr.GroupVersion().String())
	if err != nil {
		return "", fmt.Errorf("read what the cluster serves of %s: %w", gvr.GroupVersion(), err)
	}
	for _, r := range list.APIResources {
		if r.Name == gvr.Resource {
			return r.Kind, nil
		}
	}
	return "", fmt.Errorf("the cluster does not serve %s", gvr)
}
