// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"connectrpc.com/connect"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/holos-run/api/catalog"
	"github.com/holos-run/api/delegation"
	apiv1 "github.com/holos-run/api/gen/holos/api/v1"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// ApplicationResource is Argo CD's Application, which says the Git repository
// that an object comes from.
var ApplicationResource = schema.GroupVersionResource{Group: "argoproj.io", Version: "v1alpha1", Resource: "applications"}

const (
	// DefaultArgoCDNamespace is the namespace of Argo CD's own Applications.
	DefaultArgoCDNamespace = "argocd"
	// productionLabel is on the namespace of a project that only its Git
	// repository changes.
	productionLabel = "holos.run/production"
	// kroInstanceKind and kroInstanceName are on each object that KRO makes for
	// an instance, and name the instance. Such an object has no owner reference.
	kroInstanceKind = "kro.run/instance-kind"
	kroInstanceName = "kro.run/instance-name"
)

// DeletableKindsFile returns a function that reads the kinds whose objects the
// broker deletes for a person from the file source, or nil when source is empty:
// the broker then deletes none. The platform team's package grants the same
// kinds to the authenticator's Backend.
func DeletableKindsFile(source string) func() ([]*consolev1.ClaimPolicy_DeletableKind, error) {
	if source == "" {
		return nil
	}
	return func() ([]*consolev1.ClaimPolicy_DeletableKind, error) {
		b, err := os.ReadFile(source)
		if err != nil {
			return nil, err
		}
		kinds, err := parseDeletableKinds(b)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", source, err)
		}
		return kinds, nil
	}
}

func parseDeletableKinds(b []byte) ([]*consolev1.ClaimPolicy_DeletableKind, error) {
	var f struct {
		Kinds []struct {
			Group     string `json:"group"`
			Resource  string `json:"resource"`
			OwnerOnly bool   `json:"ownerOnly"`
		} `json:"kinds"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, err
	}
	out := make([]*consolev1.ClaimPolicy_DeletableKind, 0, len(f.Kinds))
	for _, k := range f.Kinds {
		out = append(out, &consolev1.ClaimPolicy_DeletableKind{Group: k.Group, Resource: k.Resource, OwnerOnly: k.OwnerOnly})
	}
	slices.SortFunc(out, func(a, b *consolev1.ClaimPolicy_DeletableKind) int {
		return cmp.Or(cmp.Compare(a.GetGroup(), b.GetGroup()), cmp.Compare(a.GetResource(), b.GetResource()))
	})
	return out, catalog.CheckDeletableKinds(out)
}

// madeBy is what makes an object again when it is deleted by itself: the Argo CD
// Application app, or the object kind name. The zero value is nothing.
type madeBy struct {
	app        string
	kind, name string
}

// madeByOf returns what makes u again.
func madeByOf(u *unstructured.Unstructured) madeBy {
	if o := metav1.GetControllerOfNoCopy(u); o != nil {
		return madeBy{kind: o.Kind, name: o.Name}
	}
	if l := u.GetLabels(); l[kroInstanceKind] != "" && l[kroInstanceName] != "" {
		return madeBy{kind: l[kroInstanceKind], name: l[kroInstanceName]}
	}
	// <application>:<group>/<kind>:<namespace>/<name>. A copy of an object has
	// the annotation of the first one, and Argo CD does not hold the copy.
	app, of, ok := strings.Cut(u.GetAnnotations()[argocdTracking], ":")
	gvk := u.GroupVersionKind()
	if ok && of == gvk.Group+"/"+gvk.Kind+":"+u.GetNamespace()+"/"+u.GetName() {
		return madeBy{app: app}
	}
	return madeBy{}
}

// applications reads the Git repositories of Argo CD's Applications.
type applications struct {
	dynamic   dynamic.Interface
	namespace string
}

// source returns what the report says of the Application that a tracking
// annotation names, `<name>` or `<namespace>_<name>`, or nil when there is none:
// nothing then makes the object again. When it cannot read the Application, it
// returns no repository, with the error.
func (a applications) source(ctx context.Context, app string) (*consolev1.ProjectObject_Holder_GitSource, error) {
	namespace, name, ok := strings.Cut(app, "_")
	if !ok {
		namespace, name = cmp.Or(a.namespace, DefaultArgoCDNamespace), app
	}
	out := &consolev1.ProjectObject_Holder_GitSource{Application: name}
	u, err := a.dynamic.Resource(ApplicationResource).Namespace(namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return out, fmt.Errorf("read the Application %s/%s: %w", namespace, name, err)
	}
	// An Application with several sources does not say which one has the object.
	url, _, _ := unstructured.NestedString(u.Object, "spec", "source", "repoURL")
	if sources, _, _ := unstructured.NestedSlice(u.Object, "spec", "sources"); len(sources) == 1 {
		if s, ok := sources[0].(map[string]any); ok {
			url, _ = s["repoURL"].(string)
		}
	}
	out.Repository = catalog.NormalRepository(url)
	return out, nil
}

// listsOf returns the lists of the cluster's Capability name, none when the
// cluster has no such capability.
func (c *Catalog) listsOf(ctx context.Context, name string) ([]*consolev1.Capability_ObjectList, error) {
	lists, _, err := c.viewsOf(ctx, name)
	return lists, err
}

// remove deletes the one object that a person chose, as that person. The object
// goes on being deleted after it returns, while its finalizers run. An object
// that is gone is deleted.
//
// The broker reads the object itself, and holds no right to delete one. It
// deletes the object by its UID, so never a newer one of its name.
func (f *Forms) remove(ctx context.Context, record string, c delegation.Claims, d *consolev1.ObjectDeletion) error {
	refuse := func(reason delegationv1.Answer_Reason, words, detail string) error {
		return &formRefusal{reason, words, detail}
	}
	if err := catalog.CheckObjectDeletion(d); err != nil {
		return refuse(delegationv1.Answer_REASON_FORM_NOT_OFFERED, wordsDeleteNotOffered, err.Error())
	}
	gr := schema.GroupResource{Group: d.GetGroup(), Resource: d.GetResource()}
	if gr.Group != c.APIGroup || gr.Resource != c.Kind || d.GetObjectId() != c.Name {
		return refuse(delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsInstance,
			fmt.Sprintf("the deletion is of %s %s, and the record names %s.%s %s", gr, d.GetObjectId(), c.Kind, c.APIGroup, c.Name))
	}
	var kinds []*consolev1.ClaimPolicy_DeletableKind
	if f.Deletable != nil {
		var err error
		if kinds, err = f.Deletable(); err != nil {
			return err
		}
	}
	if !slices.ContainsFunc(kinds, func(k *consolev1.ClaimPolicy_DeletableKind) bool {
		return k.GetGroup() == gr.Group && k.GetResource() == gr.Resource
	}) {
		return refuse(delegationv1.Answer_REASON_FORM_NOT_OFFERED, wordsDeleteNotOffered,
			fmt.Sprintf("the platform team's package does not let the broker delete %s", gr))
	}
	lists, err := f.Lists(ctx, d.GetCapabilityId())
	if err != nil {
		return err
	}
	if !slices.ContainsFunc(lists, func(l *consolev1.Capability_ObjectList) bool {
		return l.GetGroup() == gr.Group && l.GetResource() == gr.Resource
	}) {
		return refuse(delegationv1.Answer_REASON_FORM_NOT_OFFERED, wordsDeleteNotOffered,
			fmt.Sprintf("the cluster's capability %q has no list of %s", d.GetCapabilityId(), gr))
	}
	version, err := servedVersion(f.Discovery, gr)
	if errors.Is(err, errNotServed) {
		return refuse(delegationv1.Answer_REASON_FORM_NOT_OFFERED, wordsDeleteNotOffered, fmt.Sprintf("the kind %s: %v", gr, err))
	}
	if err != nil {
		return fmt.Errorf("find the kind %s: %w", gr, err)
	}
	gvr := gr.WithVersion(version)
	// there returns the object while the cluster has it and does not delete it.
	there := func() (*unstructured.Unstructured, error) {
		u, err := f.Objects.Resource(gvr).Namespace(c.Project).Get(ctx, c.Name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) || err == nil && (string(u.GetUID()) != d.GetObjectUid() || u.GetDeletionTimestamp() != nil) {
			return nil, nil
		}
		return u, err
	}
	u, err := there()
	if err != nil {
		return fmt.Errorf("read %s %s: %w", gr, c.Name, err)
	}
	if u == nil {
		return nil
	}
	held := madeByOf(u)
	if held.app != "" {
		source, err := applications{f.Objects, f.ArgoCDNamespace}.source(ctx, held.app)
		if source != nil {
			detail := fmt.Sprintf("the Application %s makes it from %q", held.app, source.GetRepository())
			if err != nil {
				detail += ": " + err.Error()
			}
			return refuse(delegationv1.Answer_REASON_OBJECT_HELD, wordsObjectInGit, detail)
		}
	}
	if held.kind != "" {
		return refuse(delegationv1.Answer_REASON_OBJECT_HELD, wordsObjectOwned, fmt.Sprintf("the %s %s made it", held.kind, held.name))
	}

	if gr.Group == CapabilityResource.Group {
		if gr.Resource != staticSitesResource {
			return refuse(delegationv1.Answer_REASON_FORM_NOT_OFFERED, wordsDeleteNotOffered,
				fmt.Sprintf("only the Holos API writes %s, and it takes no deletion of one from the console", gr.Resource))
		}
		req := connect.NewRequest(&apiv1.DeleteStaticSiteRequest{Name: "projects/" + c.Project + "/staticSites/" + c.Name, Etag: u.GetResourceVersion()})
		req.Header().Set("Authorization", "Bearer "+record)
		_, err := f.Sites.DeleteStaticSite(ctx, req)
		if err == nil || connect.CodeOf(err) == connect.CodeNotFound {
			return nil
		}
		// The Holos API takes minutes for a large site, and goes on after the
		// request ends.
		if u, readErr := there(); readErr == nil && u == nil {
			return nil
		}
		return siteError(err)
	}
	client, err := f.Kubernetes(record)
	if err != nil {
		return err
	}
	uid := u.GetUID()
	err = client.Resource(gvr).Namespace(c.Project).Delete(ctx, c.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid}})
	if apierrors.IsNotFound(err) {
		return nil
	}
	// A conflict is an object that somebody deleted and made again since. The
	// broker reads it again, and leaves the new one.
	return writeError(err)
}
