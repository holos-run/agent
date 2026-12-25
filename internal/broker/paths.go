// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/sirupsen/logrus"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
)

// ApprovedPathsAnnotation lists the paths of the project's apps that its owners
// opened to programs in the console, each as delegation.PathApproval.String, joined
// with commas. The controller that runs the apps reads it on the project's namespace.
// It is written as EnabledCapabilitiesAnnotation is, under the same counter.
const ApprovedPathsAnnotation = "holos.run/approved-paths"

// PathLists are what the platform team says in git of the paths that no owner can
// open. The controller that serves the paths reads the same file, and denies the same
// ones, so an approval that is there already opens nothing either.
type PathLists struct {
	// Kinds are the kinds of app that an owner can open a path of.
	Kinds []string `json:"kinds"`
	// Issuers are those whose tokens a path may take.
	Issuers []struct {
		URL string `json:"url"`
	} `json:"issuers"`
	// Deny are the paths that no owner can open. An empty field stands for any.
	Deny []struct {
		Project string `json:"project"`
		Name    string `json:"name"`
		// Path is a path, or the start of one and a *.
		Path string             `json:"path"`
		Way  delegation.PathWay `json:"way"`
	} `json:"deny"`
}

// PathListsFile returns a function that reads the lists from the file source, or nil
// when source is empty: the broker then takes no approval of a path.
func PathListsFile(source string) func() (*PathLists, error) {
	if source == "" {
		return nil
	}
	return func() (*PathLists, error) {
		b, err := os.ReadFile(source)
		if err != nil {
			return nil, err
		}
		l, err := parsePathLists(b)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", source, err)
		}
		return l, nil
	}
}

// parsePathLists reads the file the platform team's package renders. It ignores a
// field that it does not know, since the file has the controller's too, but none of an
// entry of deny, which would deny more or less than the team wrote.
func parsePathLists(b []byte) (*PathLists, error) {
	var l PathLists
	if err := json.Unmarshal(b, &l); err != nil {
		return nil, err
	}
	if len(l.Kinds) == 0 {
		return nil, errors.New("it has no kinds")
	}
	var f struct {
		Deny []map[string]any `json:"deny"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, err
	}
	for i, d := range f.Deny {
		for k := range d {
			if !slices.Contains([]string{"project", "name", "path", "way", "reason"}, k) {
				return nil, fmt.Errorf("deny has the field %s, which this release does not know", k)
			}
		}
		if p := l.Deny[i].Path; p != "" && !strings.HasPrefix(p, "/") || strings.Contains(strings.TrimSuffix(p, "*"), "*") {
			return nil, fmt.Errorf("deny has %q, which is no path, or the start of one and a *", p)
		}
	}
	return &l, nil
}

// refusal says why the cluster does not take an approval of the project, or
// REASON_UNSPECIFIED when it does.
func (l *PathLists) refusal(project string, a delegation.PathApproval) delegationv1.Answer_RefusedPathApproval_Reason {
	if !slices.Contains(l.Kinds, a.Kind) {
		return delegationv1.Answer_RefusedPathApproval_REASON_KIND
	}
	for _, d := range l.Deny {
		if d.Project != "" && d.Project != project || d.Name != "" && d.Name != a.Name || d.Way != "" && d.Way != a.Way {
			continue
		}
		start, isStart := strings.CutSuffix(d.Path, "*")
		if isStart && strings.HasPrefix(a.Path, start) || d.Path == "" ||
			!isStart && strings.TrimSuffix(d.Path, "/") == strings.TrimSuffix(a.Path, "/") {
			return delegationv1.Answer_RefusedPathApproval_REASON_DENIED
		}
	}
	if a.Issuer != "" {
		for _, i := range l.Issuers {
			if i.URL == a.Issuer {
				return delegationv1.Answer_RefusedPathApproval_REASON_UNSPECIFIED
			}
		}
		return delegationv1.Answer_RefusedPathApproval_REASON_ISSUER
	}
	return delegationv1.Answer_RefusedPathApproval_REASON_UNSPECIFIED
}

// pathApprovals are the approvals of one owner change: the ones the cluster is to
// hold, each as delegation.PathApproval.String and sorted, why it is not to hold the
// others, and what it held before and holds now.
type pathApprovals struct {
	want         []string
	reasons      map[string]delegationv1.Answer_RefusedPathApproval_Reason
	before, held []string
}

// pathApprovals sorts the approvals of the owner change c by the platform team's
// lists. held is what the cluster holds. While the broker cannot read the lists, it
// takes no approval that is not in held, and still takes back the ones that are gone
// from the change. Where it has none, it leaves what the cluster holds as it is: the
// console sends no approval then, which does not mean that an owner took one back.
func (h *Handlers) pathApprovals(c delegation.Claims, held []string) pathApprovals {
	out := pathApprovals{before: held, held: held, reasons: map[string]delegationv1.Answer_RefusedPathApproval_Reason{}}
	if h.PathLists == nil {
		out.want = held
		return out
	}
	if len(c.PathApprovals) == 0 {
		return out
	}
	lists, err := h.PathLists()
	if err != nil {
		h.Log.Warnf("Taking no new approval of a path for project %s: the broker cannot read the paths that the platform team denies: %v", c.Project, err)
	}
	for _, a := range c.PathApprovals {
		key := a.String()
		reason := delegationv1.Answer_RefusedPathApproval_REASON_UNSPECIFIED
		switch {
		case err == nil:
			reason = lists.refusal(c.Project, a)
		case !slices.Contains(held, key):
			reason = delegationv1.Answer_RefusedPathApproval_REASON_NOT_TAKEN
		}
		if reason != delegationv1.Answer_RefusedPathApproval_REASON_UNSPECIFIED {
			out.reasons[key] = reason
			continue
		}
		out.want = append(out.want, key)
	}
	return out
}

func (o pathApprovals) reason(key string) delegationv1.Answer_RefusedPathApproval_Reason {
	if r, ok := o.reasons[key]; ok {
		return r
	}
	return delegationv1.Answer_RefusedPathApproval_REASON_NOT_TAKEN
}

// answer sets on a what the cluster holds of the approvals of c, and each other one
// with its reason. An entry that is no approval, which only somebody else can have
// written, is left out.
func (o pathApprovals) answer(a *delegationv1.Answer, c delegation.Claims) {
	for _, key := range o.held {
		if p, err := delegation.ParsePathApproval(key); err == nil {
			a.PathApprovals = append(a.PathApprovals, p.Proto())
		}
	}
	for _, p := range c.PathApprovals {
		key := p.String()
		if slices.Contains(o.held, key) {
			continue
		}
		p.Approver = ""
		a.RefusedPathApprovals = append(a.RefusedPathApprovals, &delegationv1.Answer_RefusedPathApproval{Approval: p.Proto(), Reason: o.reason(key)})
	}
}

// recordPaths writes a line to the log for each approval that c opened, took back or
// did not get, with the fields that every record of the platform has: the project and
// the app. The console's record of a removal does not say who made it.
func (h *Handlers) recordPaths(c delegation.Claims, o pathApprovals) {
	entry := func(a delegation.PathApproval) *logrus.Entry {
		return h.Log.WithFields(logrus.Fields{
			"service.name": Name, "holos.project": c.Project, "client.service.name": a.Name, "client.service.kind": a.Kind,
			"url.path": a.Path, "holos.path_approval": a.String(),
		})
	}
	for _, key := range o.before {
		if a, err := delegation.ParsePathApproval(key); err == nil && !slices.Contains(o.held, key) {
			entry(a).WithField("event.name", "path_approval.removed").Info("The approval of a path for programs is taken back")
		}
	}
	refused := map[string]string{}
	for _, a := range c.PathApprovals {
		key := a.String()
		// The person's ID in the console, and never their email. It is not
		// user.id, which is Keycloak's.
		e := entry(a).WithField("holos.approver", a.Approver)
		if slices.Contains(o.held, key) {
			if !slices.Contains(o.before, key) {
				e.WithField("event.name", "path_approval.applied").Info("An owner's approval of a path for programs is applied")
			}
			continue
		}
		reason := o.reason(key).String()
		refused[key] = reason
		// The console signs the record again every few minutes.
		h.mu.Lock()
		again := h.refusedPaths[c.Project][key] == reason
		h.mu.Unlock()
		if !again {
			e.WithFields(logrus.Fields{"event.name": "path_approval.refused", "reason": reason}).Warn("An owner's approval of a path for programs is refused")
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.refusedPaths == nil {
		h.refusedPaths = map[string]map[string]string{}
	}
	h.refusedPaths[c.Project] = refused
}

// rootPaths returns the paths that a root lists as opened by the project's owners,
// sorted.
func rootPaths(u *unstructured.Unstructured) ([]string, error) {
	list, _, err := unstructured.NestedStringSlice(u.Object, "spec", ApprovedPathsField)
	if err != nil {
		return nil, fmt.Errorf("spec.%s of %s %s: %w", ApprovedPathsField, RootKind, u.GetName(), err)
	}
	slices.Sort(list)
	return slices.Compact(list), nil
}

// fillPaths sets the approvals that o wants on a root that holds the owner change c
// already and lists others, as fillHosts does with the hosts.
func (h *Handlers) fillPaths(ctx context.Context, c delegation.Claims, root *unstructured.Unstructured, o pathApprovals) (*unstructured.Unstructured, pathApprovals, error) {
	if slices.Equal(o.held, o.want) {
		return root, o, nil
	}
	patched, err := h.patchRoot(ctx, root, map[string]any{ApprovedPathsField: orNull(o.want)})
	if refusedByCluster(err) {
		h.Log.Warnf("The cluster refused the paths %q that the owners of project %s approved: %v", o.want, c.Project, err)
		return root, o, nil
	}
	if err != nil {
		return nil, o, fmt.Errorf("set the approved paths of the root of project %s: %w", c.Project, err)
	}
	o.held = o.want
	return patched, o, nil
}
