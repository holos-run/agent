// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/sirupsen/logrus"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
)

// ModelSharesAnnotation lists the shares of the project's model budget that its
// owners set in the console, each for one app or agent, as
// delegation.ModelShare.String, joined with commas. The controller that writes the
// budgets of the model gateway reads it on the project's namespace. It is written as
// EnabledCapabilitiesAnnotation is, under the same counter.
const ModelSharesAnnotation = "holos.run/model-shares"

// modelShares are the shares of one owner change: the ones the cluster is to hold,
// each as delegation.ModelShare.String and in the order of the change, why it is not
// to hold the others, and what it held before and holds now.
type modelShares struct {
	want         []string
	reasons      map[string]delegationv1.Answer_RefusedModelShare_Reason
	before, held []string
}

// modelShares sorts the shares of the owner change c by whether the model gateway
// knows the names of their kind. held is what the cluster holds. It does not compare
// a share with the project's budget, which holds whatever the shares are.
//
// Where the gateway knows none, the broker leaves what the cluster holds as it is:
// the console sends no share then, which does not mean that an owner took them back.
func (h *Handlers) modelShares(c delegation.Claims, held []string) modelShares {
	out := modelShares{before: held, held: held, reasons: map[string]delegationv1.Answer_RefusedModelShare_Reason{}}
	for _, s := range c.ModelShares {
		if !slices.Contains(h.ShareKinds, s.Kind) {
			out.reasons[s.Key()] = delegationv1.Answer_RefusedModelShare_REASON_KIND
			continue
		}
		out.want = append(out.want, s.String())
	}
	if len(h.ShareKinds) == 0 {
		out.want = held
	}
	return out
}

// answer sets on a what the cluster holds of the shares of c, and each other one with
// its reason. An entry that is no share, which only somebody else can have written, is
// left out.
func (o modelShares) answer(a *delegationv1.Answer, c delegation.Claims) {
	for _, v := range o.held {
		if s, err := delegation.ParseModelShare(v); err == nil {
			a.ModelShares = append(a.ModelShares, s.Proto())
		}
	}
	for _, s := range c.ModelShares {
		if slices.Contains(o.held, s.String()) {
			continue
		}
		s.Setter = ""
		a.RefusedModelShares = append(a.RefusedModelShares, &delegationv1.Answer_RefusedModelShare{Share: s.Proto(), Reason: o.reason(s)})
	}
}

func (o modelShares) reason(s delegation.ModelShare) delegationv1.Answer_RefusedModelShare_Reason {
	if r, ok := o.reasons[s.Key()]; ok {
		return r
	}
	return delegationv1.Answer_RefusedModelShare_REASON_NOT_TAKEN
}

// recordShares writes a line to the log for each share that c set, changed, took back
// or did not get, with the fields that every record of the platform has: the project
// and the app. The console's record of a removal does not say who made it.
func (h *Handlers) recordShares(c delegation.Claims, o modelShares) {
	entry := func(s delegation.ModelShare) *logrus.Entry {
		return h.Log.WithFields(logrus.Fields{
			"service.name": Name, "holos.project": c.Project, "client.service.name": s.Name, "client.service.kind": s.Kind,
		})
	}
	amounts := func(list []string) map[string]string {
		out := map[string]string{}
		for _, v := range list {
			if s, err := delegation.ParseModelShare(v); err == nil {
				out[s.Key()] = s.Amount
			}
		}
		return out
	}
	before, after := amounts(o.before), amounts(o.held)
	for _, v := range o.before {
		if s, err := delegation.ParseModelShare(v); err == nil && after[s.Key()] == "" {
			entry(s).WithFields(logrus.Fields{"event.name": "model_share.removed", "holos.model_share.from": s.Amount}).Info("A share of the project's model budget is taken back")
		}
	}
	refused := map[string]string{}
	for _, s := range c.ModelShares {
		// The person's ID in the console, and never their email. It is not
		// user.id, which is Keycloak's.
		e := entry(s).WithFields(logrus.Fields{"holos.approver": s.Setter, "holos.model_share.to": s.Amount})
		if after[s.Key()] == s.Amount {
			if was := before[s.Key()]; was != s.Amount {
				if was != "" {
					e = e.WithField("holos.model_share.from", was)
				}
				e.WithField("event.name", "model_share.set").Info("An owner set a share of the project's model budget")
			}
			continue
		}
		said := s.Amount + " " + o.reason(s).String()
		refused[s.Key()] = said
		// The console signs the record again every few minutes.
		h.mu.Lock()
		again := h.refusedShares[c.Project][s.Key()] == said
		h.mu.Unlock()
		if !again {
			e.WithFields(logrus.Fields{"event.name": "model_share.refused", "reason": o.reason(s).String()}).Warn("A share of the project's model budget is refused")
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.refusedShares == nil {
		h.refusedShares = map[string]map[string]string{}
	}
	h.refusedShares[c.Project] = refused
}

// splitShares reads the annotation ModelSharesAnnotation, in its order, which is that of
// the apps and not of the whole entries.
func splitShares(v string) []string {
	if v == "" {
		return nil
	}
	return strings.Split(v, ",")
}

// rootShares returns the shares of the model budget that a root holds, as its project's
// owners set them.
func rootShares(u *unstructured.Unstructured) ([]string, error) {
	list, _, err := unstructured.NestedStringSlice(u.Object, "spec", ModelSharesField)
	if err != nil {
		return nil, fmt.Errorf("spec.%s of %s %s: %w", ModelSharesField, RootKind, u.GetName(), err)
	}
	return list, nil
}

// fillShares sets the shares of o on a root that holds the owner change c already and
// lists others, such as one whose definition had no field for them when the change
// applied. It returns o with what the root holds then, and the root as the cluster has
// it. A refusal by the cluster holds nothing back, and is logged alone.
func (h *Handlers) fillShares(ctx context.Context, c delegation.Claims, root *unstructured.Unstructured, o modelShares) (*unstructured.Unstructured, modelShares, error) {
	if slices.Equal(o.held, o.want) {
		return root, o, nil
	}
	patched, err := h.patchRoot(ctx, root, map[string]any{ModelSharesField: orNull(o.want)})
	if refusedByCluster(err) {
		h.Log.Warnf("The cluster refused the shares %q of the model budget that the owners of project %s set: %v", o.want, c.Project, err)
		return root, o, nil
	}
	if err != nil {
		return nil, o, fmt.Errorf("set the model shares of the root of project %s: %w", c.Project, err)
	}
	o.held = o.want
	return patched, o, nil
}
