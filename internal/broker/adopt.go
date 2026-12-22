// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// The marks on a Namespace that decide whether the broker may adopt it.
const (
	// AdoptLabel is the one label the broker sets on a Namespace: a
	// namespace made by hand that it adopts carries it with its own name
	// as the value. The distro's guards let KRO take over a namespace,
	// and what is in it, only when it carries the label, let only the
	// broker set it, and refuse it on a namespace the platform keeps.
	AdoptLabel = "console.holos.run/adopt"
	// RootNamespaceLabel is the label of the Namespace a root made, with
	// the root's name as the value.
	RootNamespaceLabel = "console.holos.run/project-root"
	// argocdTracking is the annotation of an object Argo CD tracks, and
	// kroApplySet the label of one a KRO instance owns.
	argocdTracking = "argocd.argoproj.io/tracking-id"
	kroApplySet    = "applyset.kubernetes.io/part-of"
)

var configMapResource = schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}

// adopt marks the namespace of a claim's project for adoption, when a
// person made one of that name by hand and it proves that the placement's
// owners control it. It is called for a claim that carries the owners'
// word alone, before the project's root is made.
//
// It changes nothing when no namespace of the name exists, which the root
// then makes, or when a root made it already. Otherwise it returns a
// refusal, having changed nothing on the cluster, unless all of these
// hold:
//
//   - The namespace is not Argo CD's, not another KRO instance's and not
//     being deleted, and admission, which holds the platform's reserved
//     names, admits the label.
//   - It holds the marker, the ConfigMap delegation.AdoptionConfigMap that
//     names the placement, which only a person who may write in the
//     namespace can make.
//
// marked is whether the broker set the label now, which the caller takes
// away again when the cluster refuses the root.
func (h *Handlers) adopt(ctx context.Context, project, placement string) (marked bool, ref *Refusal, err error) {
	ns, err := h.Dynamic.Resource(namespaceResource).Get(ctx, project, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return false, nil, nil
	}
	if err != nil {
		return false, nil, fmt.Errorf("read the namespace %s: %w", project, err)
	}
	if ns.GetLabels()[RootNamespaceLabel] == project {
		return false, nil, nil
	}
	not := func(words, why string) (bool, *Refusal, error) {
		return false, &Refusal{consolev1.Placement_REASON_NAMESPACE_NOT_ADOPTABLE, words,
			fmt.Sprintf("namespace %s exists on the cluster, and the broker may not adopt it: %s", project, why)}, nil
	}
	switch {
	case ns.GetDeletionTimestamp() != nil:
		return not(wordsAdoptDeleting, "it is being deleted")
	case ns.GetAnnotations()[argocdTracking] != "":
		return not(wordsAdoptArgoCD, "Argo CD tracks it")
	case ns.GetLabels()[kroApplySet] != "", ns.GetLabels()[RootNamespaceLabel] != "":
		return not(wordsAdoptKRO, "another KRO instance owns it")
	}
	// Admission holds the reserved names, and what else the platform keeps:
	// a dry run asks it before the person is told to make the marker.
	if err := h.markNamespace(ctx, ns, true, true); err != nil {
		if refusedByAPI(err) {
			return not(wordsAdoptRefused, err.Error())
		}
		return false, nil, err
	}

	ref, err = h.adoptionProof(ctx, project, placement)
	if err != nil || ref != nil {
		return false, ref, err
	}
	if ns.GetLabels()[AdoptLabel] == project {
		return false, nil, nil
	}
	if err := h.markNamespace(ctx, ns, true, false); err != nil {
		if refusedByAPI(err) {
			return not(wordsAdoptRefused, err.Error())
		}
		return false, nil, err
	}
	h.Log.Infof("Marked the namespace %s for adoption: it holds the ConfigMap %s for placement %s", project, delegation.AdoptionConfigMap, placement)
	return true, nil, nil
}

// adoptionProof returns the refusal of a namespace whose marker is missing
// or names another placement, or nil when it names the placement.
func (h *Handlers) adoptionProof(ctx context.Context, project, placement string) (*Refusal, error) {
	missing := func(words, why string) (*Refusal, error) {
		return &Refusal{consolev1.Placement_REASON_ADOPTION_PROOF_MISSING, words,
			fmt.Sprintf("namespace %s exists on the cluster, and %s; its owner runs %s, then confirms the hand over again",
				project, why, delegation.AdoptionCommand(project, placement))}, nil
	}
	u, err := h.Dynamic.Resource(configMapResource).Namespace(project).Get(ctx, delegation.AdoptionConfigMap, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return missing(wordsAdoptNoProof, fmt.Sprintf("holds no ConfigMap %s", delegation.AdoptionConfigMap))
	}
	if err != nil {
		return nil, fmt.Errorf("read the ConfigMap %s of namespace %s: %w", delegation.AdoptionConfigMap, project, err)
	}
	got, _, err := unstructured.NestedString(u.Object, "data", delegation.AdoptionPlacementKey)
	if want := delegation.AdoptionPlacement(project, placement); err != nil || got != want {
		return missing(wordsAdoptOther, fmt.Sprintf("the key %s of its ConfigMap %s is %q, not %s", delegation.AdoptionPlacementKey, delegation.AdoptionConfigMap, got, want))
	}
	return nil, nil
}

// markNamespace sets AdoptLabel on the namespace as it was read, or takes
// it away. The patch fails when the namespace changed since, so the broker
// never marks another namespace of the name than the one it looked at.
func (h *Handlers) markNamespace(ctx context.Context, ns *unstructured.Unstructured, set, dryRun bool) error {
	var value any
	if set {
		value = ns.GetName()
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"uid":             ns.GetUID(),
		"resourceVersion": ns.GetResourceVersion(),
		"labels":          map[string]any{AdoptLabel: value},
	}})
	if err != nil {
		return err
	}
	opts := metav1.PatchOptions{FieldManager: Name}
	if dryRun {
		opts.DryRun = []string{metav1.DryRunAll}
	}
	if _, err := h.Dynamic.Resource(namespaceResource).Patch(ctx, ns.GetName(), types.MergePatchType, patch, opts); err != nil {
		return fmt.Errorf("label the namespace %s: %w", ns.GetName(), err)
	}
	return nil
}

// unmark takes AdoptLabel away again from a namespace whose root the
// cluster refused, so the refusal leaves the namespace as it was.
func (h *Handlers) unmark(ctx context.Context, project string) {
	ns, err := h.Dynamic.Resource(namespaceResource).Get(ctx, project, metav1.GetOptions{})
	if err == nil {
		err = h.markNamespace(ctx, ns, false, false)
	}
	if err != nil && !apierrors.IsNotFound(err) {
		h.Log.Warnf("Could not take the label %s off the namespace %s, whose root the cluster refused: %v", AdoptLabel, project, err)
	}
}

// refusedByAPI reports whether the API server refused a write for good, by
// authorization, admission or validation.
func refusedByAPI(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsBadRequest(err)
}
