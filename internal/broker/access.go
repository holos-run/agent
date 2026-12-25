// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
)

const (
	// ApprovedAccessAnnotation lists the apps of other projects and the blocks of
	// addresses that the project's owners let in, each as
	// delegation.AccessApproval.String, joined with commas. The controller that writes
	// the policies of the mesh reads it on the project's namespace. It is written as
	// EnabledCapabilitiesAnnotation is, under the same counter.
	ApprovedAccessAnnotation = "holos.run/approved-access"
	// AccessStateAnnotation is what that controller says of the approvals, on the same
	// namespace, as an accessState. The controller alone writes it.
	AccessStateAnnotation = "holos.run/access-state"

	// DefaultAccessWait is how long the broker waits for the controller to say what
	// came of a new approval, before it answers without that.
	DefaultAccessWait = 15 * time.Second
	accessPoll        = 500 * time.Millisecond
)

// accessState is what the controller says of the approvals of a project: those that
// have a policy, and why each other one has none, as the name of a
// delegationv1.Answer_RefusedAccessApproval_Reason without its prefix.
type accessState struct {
	Held    []string          `json:"held"`
	Refused map[string]string `json:"refused"`
}

// accessApprovals are the approvals of one owner change: the ones the cluster is to
// keep, each as delegation.AccessApproval.String and sorted, what it kept before and
// keeps now, and what the controller says of them.
type accessApprovals struct {
	want         []string
	before, kept []string
	state        accessState
}

// accessApprovals returns the approvals of the owner change c. kept is what the cluster
// keeps. The broker judges none of them: the controller compares each with the
// lists of the platform team at all times, and says what came of it. Where the
// cluster has no such controller, the broker leaves what the cluster keeps as it is:
// the console sends no approval then, which does not mean that an owner took one back.
func (h *Handlers) accessApprovals(c delegation.Claims, kept []string) accessApprovals {
	out := accessApprovals{before: kept, kept: kept}
	if !h.AccessApprovals {
		out.want = kept
		return out
	}
	for _, a := range c.AccessApprovals {
		out.want = append(out.want, a.String())
	}
	return out
}

// reason says why an approval lets nobody in, or REASON_UNSPECIFIED when it does.
func (o accessApprovals) reason(key string) delegationv1.Answer_RefusedAccessApproval_Reason {
	if slices.Contains(o.kept, key) {
		if slices.Contains(o.state.Held, key) {
			return delegationv1.Answer_RefusedAccessApproval_REASON_UNSPECIFIED
		}
		// 0, REASON_UNSPECIFIED, is that of a word this release does not know.
		if r := delegationv1.Answer_RefusedAccessApproval_Reason(delegationv1.Answer_RefusedAccessApproval_Reason_value["REASON_"+o.state.Refused[key]]); r != 0 {
			return r
		}
	}
	return delegationv1.Answer_RefusedAccessApproval_REASON_NOT_TAKEN
}

// answer sets on a which approvals of c hold on the cluster, and each other one with
// its reason.
func (o accessApprovals) answer(a *delegationv1.Answer, c delegation.Claims) {
	for _, p := range c.AccessApprovals {
		p.Approver = ""
		if r := o.reason(p.String()); r != delegationv1.Answer_RefusedAccessApproval_REASON_UNSPECIFIED {
			a.RefusedAccessApprovals = append(a.RefusedAccessApprovals, &delegationv1.Answer_RefusedAccessApproval{Approval: p.Proto(), Reason: r})
			continue
		}
		a.AccessApprovals = append(a.AccessApprovals, p.Proto())
	}
	// One that was taken back and that the controller did not close yet still lets
	// somebody in.
	for _, key := range o.state.Held {
		if slices.Contains(o.want, key) {
			continue
		}
		if p, err := delegation.ParseAccessApproval(key); err == nil && len(a.AccessApprovals) < delegation.MaxAccessApprovals {
			a.AccessApprovals = append(a.AccessApprovals, p.Proto())
		}
	}
	slices.SortFunc(a.AccessApprovals, func(x, y *delegationv1.AccessApproval) int {
		return strings.Compare(delegation.AccessApprovalFromProto(x).String(), delegation.AccessApprovalFromProto(y).String())
	})
}

// readAccess reads what the controller says of the approvals that the cluster keeps of
// the project. When the approvals changed, it waits until the controller has seen the
// change, and at most AccessWait. What it does not know then the console learns from
// the answer to the next signing.
func (h *Handlers) readAccess(ctx context.Context, project string, o accessApprovals) (accessApprovals, error) {
	if !h.AccessApprovals {
		return o, nil
	}
	wait := h.AccessWait
	if wait == 0 {
		wait = DefaultAccessWait
	}
	if slices.Equal(o.before, o.kept) {
		wait = 0
	}
	ctx, cancel := context.WithTimeout(ctx, wait+30*time.Second)
	defer cancel()
	for end := time.Now().Add(wait); ; {
		ns, err := h.Dynamic.Resource(namespaceResource).Get(ctx, project, metav1.GetOptions{})
		if err != nil && !apierrors.IsNotFound(err) {
			return o, fmt.Errorf("read what the cluster says of the access to project %s: %w", project, err)
		}
		o.state = accessState{}
		if err == nil {
			o.state = h.parseAccessState(ns)
		}
		if o.seen() || !time.Now().Before(end) {
			return o, nil
		}
		select {
		case <-ctx.Done():
			return o, ctx.Err()
		case <-time.After(accessPoll):
		}
	}
}

// seen reports whether the controller said something of each approval that the cluster
// keeps, and holds no other.
func (o accessApprovals) seen() bool {
	for _, k := range o.kept {
		if _, refused := o.state.Refused[k]; !refused && !slices.Contains(o.state.Held, k) {
			return false
		}
	}
	return !slices.ContainsFunc(o.state.Held, func(k string) bool { return !slices.Contains(o.kept, k) })
}

func (h *Handlers) parseAccessState(ns *unstructured.Unstructured) accessState {
	var s accessState
	v := ns.GetAnnotations()[AccessStateAnnotation]
	if v == "" {
		return s
	}
	if err := json.Unmarshal([]byte(v), &s); err != nil {
		h.Log.Warnf("The annotation %s of the namespace %s cannot be read, so the broker does not know what came of the approvals: %v", AccessStateAnnotation, ns.GetName(), err)
		return accessState{}
	}
	return s
}

// recordAccess writes a line to the log for each approval that c brought, took back or
// that lets nobody in, with the fields that every record of the platform has: the
// project, and the app that may call. The console's record of a removal does not say who
// made it.
func (h *Handlers) recordAccess(c delegation.Claims, o accessApprovals) {
	entry := func(a delegation.AccessApproval) *logrus.Entry {
		f := logrus.Fields{"service.name": Name, "holos.project": c.Project, "holos.access_approval": a.String()}
		if a.App() {
			f["client.service.namespace"], f["client.service.name"], f["destination.service.name"] = a.Project, a.ServiceAccount, a.Service
		}
		return h.Log.WithFields(f)
	}
	for _, key := range o.before {
		if a, err := delegation.ParseAccessApproval(key); err == nil && !slices.Contains(o.kept, key) {
			entry(a).WithField("event.name", "access_approval.removed").Info("The approval of a caller of the project is taken back")
		}
	}
	refused := map[string]string{}
	for _, a := range c.AccessApprovals {
		key := a.String()
		// The person's ID in the console, and never their email. It is not user.id,
		// which is Keycloak's.
		e := entry(a).WithField("holos.approver", a.Approver)
		r := o.reason(key)
		h.mu.Lock()
		was := h.refusedAccess[c.Project][key]
		h.mu.Unlock()
		if r == delegationv1.Answer_RefusedAccessApproval_REASON_UNSPECIFIED {
			if was != "" || !slices.Contains(o.before, key) {
				e.WithField("event.name", "access_approval.applied").Info("An owner's approval of a caller of the project holds")
			}
			continue
		}
		refused[key] = r.String()
		// The console signs the record again every few minutes.
		if was != r.String() {
			e.WithFields(logrus.Fields{"event.name": "access_approval.refused", "reason": r.String()}).Warn("An owner's approval of a caller of the project lets nobody in")
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.refusedAccess == nil {
		h.refusedAccess = map[string]map[string]string{}
	}
	h.refusedAccess[c.Project] = refused
}

// rootAccess returns the approvals of callers that a root lists, sorted.
func rootAccess(u *unstructured.Unstructured) ([]string, error) {
	list, _, err := unstructured.NestedStringSlice(u.Object, "spec", ApprovedAccessField)
	if err != nil {
		return nil, fmt.Errorf("spec.%s of %s %s: %w", ApprovedAccessField, RootKind, u.GetName(), err)
	}
	slices.Sort(list)
	return slices.Compact(list), nil
}

// fillAccess sets the approvals that o wants on a root that holds the owner change c
// already and lists others, as fillHosts does with the hosts.
func (h *Handlers) fillAccess(ctx context.Context, c delegation.Claims, root *unstructured.Unstructured, o accessApprovals) (*unstructured.Unstructured, accessApprovals, error) {
	if slices.Equal(o.kept, o.want) {
		return root, o, nil
	}
	patched, err := h.patchRoot(ctx, root, map[string]any{ApprovedAccessField: orNull(o.want)})
	if refusedByCluster(err) {
		h.Log.Warnf("The cluster refused the callers %q that the owners of project %s approved: %v", o.want, c.Project, err)
		return root, o, nil
	}
	if err != nil {
		return nil, o, fmt.Errorf("set the approved access of the root of project %s: %w", c.Project, err)
	}
	o.kept = o.want
	return patched, o, nil
}
