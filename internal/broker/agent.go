// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// The project agent the broker writes in each project it claims: the
// distro's HolosAgent, one per namespace and named holos-agent, which KRO
// expands into the agent's workload.
const (
	AgentGroup    = "console.holos.run"
	AgentVersion  = "v1alpha1"
	AgentKind     = "HolosAgent"
	AgentResource = "holosagents"
	AgentName     = "holos-agent"
)

// AgentResourceVersion is the HolosAgent's resource.
var AgentResourceVersion = schema.GroupVersionResource{Group: AgentGroup, Version: AgentVersion, Resource: AgentResource}

// HandleDelegation acts on a delegation record for one object. The broker
// writes one object this way: the HolosAgent of a project it claimed,
// which the console asks for with each claim, as the person who claimed.
// It writes it through the writes Backend once the project's root is
// ready, so the namespace and the person's rights in it exist, then seeds
// the agent's provisioning Secret. A record for any other object is
// refused.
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
	if c.Purpose != delegation.PurposeContractWrite || c.APIGroup != AgentGroup || c.Kind != AgentKind || c.Name != AgentName {
		return h.refuseRecord(c, delegationv1.Answer_REASON_OBJECT_MISMATCH, wordsAgentAlone,
			fmt.Sprintf("the broker writes only the project agent, the %s %s, and the record asks for a %s of the %s %s",
				AgentKind, AgentName, c.Purpose, c.Kind, c.Name))
	}
	instance := env.GetInstance().AsMap()
	if err := delegation.CheckEnvelope(c, instance); err != nil {
		return h.refuseRecord(c, delegation.Reason(err), wordsInstance, err.Error())
	}

	project := c.Project
	held, ok, err := h.Store.Get(ctx, project)
	if err != nil {
		return err
	}
	switch {
	case !ok:
		// The console asks for the agent after the claim, and the loop
		// acts on the claim first; a claim it has not read yet comes.
		return fmt.Errorf("the agent of project %s: the broker holds no claim of the project yet", project)
	case held.Purpose == delegation.PurposeRelease:
		// A released project: a claim of it again, which the console
		// writes before it asks for the agent, may not be read yet. The
		// record waits, and is dropped once it expires.
		return fmt.Errorf("the agent of project %s: the broker holds a release of the project, and no claim of it yet", project)
	case !held.Live():
		return h.refuseRecord(c, delegationv1.Answer_REASON_FORBIDDEN, wordsNoClaim,
			fmt.Sprintf("the broker holds no live claim of project %s on the cluster: %s", project, held.Message))
	case held.Agent.Written:
		return h.answer(c, delegationv1.Answer_STATE_APPLIED, 0, wordsAgentWritten)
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
		return fmt.Errorf("the agent of project %s waits for its root: %s", project, msg)
	}

	res := h.Backend.Present(ctx, env.GetRecord(), instance)
	switch res.GetState() {
	case delegationv1.Answer_STATE_APPLIED:
	case delegationv1.Answer_STATE_REFUSED:
		return h.refuseRecord(c, res.GetReason(), wordsAgentRefused, res.GetMessage())
	default:
		return fmt.Errorf("write the agent of project %s: %s: %s", project, res.GetReason(), res.GetMessage())
	}
	err = h.Store.Update(ctx, project, func(p *Placement, ok bool) bool {
		// Only the claim the agent was written for: a newer claim seeds
		// afresh.
		if !ok || !p.Live() || p.Generation != held.Generation || p.Agent.Written {
			return false
		}
		p.Agent.Written = true
		return true
	})
	if err != nil {
		return err
	}
	h.Log.Infof("Wrote the project agent of project %s as %s: %s", project, c.Email, strings.TrimSpace(res.GetMessage()))
	h.seedSoon()
	return h.answer(c, delegationv1.Answer_STATE_APPLIED, 0, wordsAgentWritten)
}
