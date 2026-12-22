// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// HandleDelegation acts on a delegation record for one object. It writes an
// object of the kinds in Contracts as the person the record names, through
// the writes Backend, once the project's root is ready, so the namespace and
// the person's rights in it exist. A record for any other object, or for a
// delete, is refused.
//
// The broker of this release writes no kind: the HolosAgent of a claimed
// project, which was the one, goes with the project agent. An older console
// that still asks for one is told so.
func (h *Handlers) HandleDelegation(ctx context.Context, r Record) error {
	var env delegationv1.Envelope
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(r.Value, &env); err != nil {
		h.Log.WithField("key", r.Key).Warnf("Dropped the delegation record at %s, which is not an Envelope: %v", r.Key, err)
		return nil
	}
	c, err := h.verify(env.GetRecord(), delegation.PurposeContractWrite, delegation.PurposeContractDelete)
	if err != nil {
		return h.drop(env.GetRecord(), delegation.PurposeContractWrite, err, "the delegation record at "+r.Key)
	}
	if key, err := c.Key(); err != nil || key != r.Key {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsOtherKey,
			fmt.Sprintf("the record names %s %s/%s, and sits at the key %s", c.Kind, c.Project, c.Name, r.Key))
	}
	if id := h.clusterID(); id != "" && c.Placement != id {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsOtherPlacement,
			fmt.Sprintf("the record is for placement %s, and this cluster is %s", c.Placement, id))
	}
	if c.Purpose != delegation.PurposeContractWrite || !slices.Contains(h.Contracts, schema.GroupKind{Group: c.APIGroup, Kind: c.Kind}) {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsOtherKind,
			fmt.Sprintf("the record asks for a %s of the %s %s, which the broker does not make", c.Purpose, c.Kind, c.Name))
	}
	instance := env.GetInstance().AsMap()
	if err := delegation.CheckEnvelope(c, instance); err != nil {
		return h.refuseRecord(c, delegation.Reason(err), wordsInstance, err.Error())
	}

	project, what := c.Project, "the "+c.Kind+" "+c.Name
	held, ok, err := h.Store.Get(ctx, project)
	if err != nil {
		return err
	}
	switch {
	case !ok:
		// The claim may be in the bucket and not read yet.
		return fmt.Errorf("%s of project %s: the broker holds no claim of the project yet", what, project)
	case held.Purpose == delegation.PurposeRelease:
		// A released project: a claim of it again, which the console
		// writes before it asks for an object, may not be read yet. The
		// record waits, and is dropped once it expires.
		return fmt.Errorf("%s of project %s: the broker holds a release of the project, and no claim of it yet", what, project)
	case !held.Live():
		return h.refuseRecord(c, delegationv1.Answer_REASON_FORBIDDEN, wordsNoClaim,
			fmt.Sprintf("the broker holds no live claim of project %s on the cluster: %s", project, held.Message))
	}
	root, err := h.Dynamic.Resource(RootResourceVersion).Get(ctx, project, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		root = nil
	case err != nil:
		return fmt.Errorf("read the root of project %s: %w", project, err)
	}
	if state, _, msg, detail := rootState(root); state != consolev1.Placement_STATE_READY {
		if detail != "" {
			msg = detail
		}
		// The loop tries again, and the console signs the record again
		// within minutes.
		return fmt.Errorf("%s of project %s waits for its root: %s", what, project, msg)
	}

	res := h.Backend.Present(ctx, env.GetRecord(), instance)
	switch res.GetState() {
	case delegationv1.Answer_STATE_APPLIED:
	case delegationv1.Answer_STATE_REFUSED:
		return h.refuseRecord(c, res.GetReason(), wordsObjectRefused, res.GetMessage())
	default:
		return fmt.Errorf("write %s of project %s: %s: %s", what, project, res.GetReason(), res.GetMessage())
	}
	h.Log.Infof("Wrote %s of project %s as %s: %s", what, project, c.Email, strings.TrimSpace(res.GetMessage()))
	return h.answer(c, delegationv1.Answer_STATE_APPLIED, 0, wordsObjectWritten)
}
