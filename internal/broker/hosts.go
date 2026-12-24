// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/sirupsen/logrus"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
)

// ApprovedHostsAnnotation lists the hosts outside the cluster that the
// project's owners approved in the console, each for one app or agent, as
// delegation.HostApproval.String, joined with commas. The platform's rules of
// outside hosts read it on the project's namespace. It is written as
// EnabledCapabilitiesAnnotation is, under the same counter.
const ApprovedHostsAnnotation = "holos.run/approved-hosts"

// HostLists are what the platform team says in git of the hosts that no owner
// can approve. Each pattern is a regular expression of a whole name, the same
// text as in the cluster's admission rule, so the two agree on each host.
type HostLists struct {
	// kinds are the kinds of object that an owner can approve a host for.
	kinds []string
	// inCluster matches names in the cluster, modelProviders the hosts of the
	// providers of models, denied the hosts denied to every project, and
	// projects those denied to one.
	inCluster, modelProviders, denied *regexp.Regexp
	projects                          map[string]*regexp.Regexp
}

// HostListsFile returns a function that reads the lists from the file source,
// or nil when source is empty: the broker then takes no approvals.
func HostListsFile(source string) func() (*HostLists, error) {
	if source == "" {
		return nil
	}
	return func() (*HostLists, error) {
		b, err := os.ReadFile(source)
		if err != nil {
			return nil, err
		}
		l, err := parseHostLists(b)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", source, err)
		}
		return l, nil
	}
}

// parseHostLists reads the file the platform team's package renders. A field
// this release does not know is ignored, and one it needs must be there: a list
// that is left out by mistake would deny nothing.
func parseHostLists(b []byte) (*HostLists, error) {
	var f struct {
		Kinds          []string          `json:"kinds"`
		InCluster      string            `json:"inCluster"`
		ModelProviders string            `json:"modelProviders"`
		Denied         string            `json:"denied"`
		Projects       map[string]string `json:"projects"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, err
	}
	if len(f.Kinds) == 0 {
		return nil, fmt.Errorf("it has no kinds")
	}
	l := &HostLists{kinds: f.Kinds, projects: map[string]*regexp.Regexp{}}
	compile := func(name, p string) (*regexp.Regexp, error) {
		// One that is not of a whole name would match a part of one, and an
		// empty one every name.
		if !strings.HasPrefix(p, "^(") || !strings.HasSuffix(p, ")$") {
			return nil, fmt.Errorf("the pattern %s is not one of a whole name, ^(...)$", name)
		}
		re, err := regexp.Compile(p)
		if err != nil {
			return nil, fmt.Errorf("the pattern %s: %w", name, err)
		}
		return re, nil
	}
	var err error
	for _, p := range []struct {
		name, pattern string
		into          **regexp.Regexp
	}{{"inCluster", f.InCluster, &l.inCluster}, {"modelProviders", f.ModelProviders, &l.modelProviders}, {"denied", f.Denied, &l.denied}} {
		if *p.into, err = compile(p.name, p.pattern); err != nil {
			return nil, err
		}
	}
	for project, p := range f.Projects {
		if l.projects[project], err = compile("projects."+project, p); err != nil {
			return nil, err
		}
	}
	return l, nil
}

// refusal says why the cluster does not take an approval of the project, or
// REASON_UNSPECIFIED when it does.
func (l *HostLists) refusal(project string, a delegation.HostApproval) delegationv1.Answer_RefusedHostApproval_Reason {
	own := l.projects[project]
	switch {
	case !slices.Contains(l.kinds, a.Kind):
		return delegationv1.Answer_RefusedHostApproval_REASON_KIND
	case l.inCluster.MatchString(a.Host):
		return delegationv1.Answer_RefusedHostApproval_REASON_IN_CLUSTER
	case l.modelProviders.MatchString(a.Host):
		return delegationv1.Answer_RefusedHostApproval_REASON_MODEL_PROVIDER
	case l.denied.MatchString(a.Host), own != nil && own.MatchString(a.Host):
		return delegationv1.Answer_RefusedHostApproval_REASON_DENIED
	}
	return delegationv1.Answer_RefusedHostApproval_REASON_UNSPECIFIED
}

// hostApprovals are the approvals of one owner change: the ones the cluster is
// to hold, and why it is not to hold the others.
type hostApprovals struct {
	want    []string
	reasons map[string]delegationv1.Answer_RefusedHostApproval_Reason
}

// hostApprovals sorts the approvals of the owner change c by the platform
// team's lists. While it cannot read them, it takes no approval that is not in
// held, what the cluster holds, and still takes back the ones that are gone from
// the change: neither who may use a project nor an open host waits for the
// file.
func (h *Handlers) hostApprovals(c delegation.Claims, held []string) hostApprovals {
	out := hostApprovals{reasons: map[string]delegationv1.Answer_RefusedHostApproval_Reason{}}
	if len(c.HostApprovals) == 0 {
		return out
	}
	var (
		lists *HostLists
		err   error
	)
	if h.HostLists != nil {
		if lists, err = h.HostLists(); err != nil {
			h.Log.Warnf("Taking no new approval of a host for project %s: the broker cannot read the hosts that the platform team denies: %v", c.Project, err)
		}
	}
	for _, a := range c.HostApprovals {
		key := a.String()
		reason := delegationv1.Answer_RefusedHostApproval_REASON_UNSPECIFIED
		switch {
		case lists != nil:
			reason = lists.refusal(c.Project, a)
		case !slices.Contains(held, key):
			reason = delegationv1.Answer_RefusedHostApproval_REASON_NOT_TAKEN
		}
		if reason != delegationv1.Answer_RefusedHostApproval_REASON_UNSPECIFIED {
			out.reasons[key] = reason
			continue
		}
		out.want = append(out.want, key)
	}
	return out
}

// answer sets on a what the cluster holds of the approvals of c, and each other
// one with its reason. An entry of held that is no approval, which only somebody
// else can have written, is left out.
func (o hostApprovals) answer(a *delegationv1.Answer, c delegation.Claims, held []string) {
	for _, key := range held {
		if p, err := delegation.ParseHostApproval(key); err == nil {
			a.HostApprovals = append(a.HostApprovals, p.Proto())
		}
	}
	for _, p := range c.HostApprovals {
		key := p.String()
		if slices.Contains(held, key) {
			continue
		}
		p.Approver = ""
		reason, ok := o.reasons[key]
		if !ok {
			reason = delegationv1.Answer_RefusedHostApproval_REASON_NOT_TAKEN
		}
		a.RefusedHostApprovals = append(a.RefusedHostApprovals, &delegationv1.Answer_RefusedHostApproval{Approval: p.Proto(), Reason: reason})
	}
}

// recordHosts writes a line to the log for each approval that c opened, took
// back or did not get, with the fields that every record of the platform has:
// the project and the app. The console's record of a removal does not say who
// made it.
func (h *Handlers) recordHosts(c delegation.Claims, o hostApprovals, before, after []string) {
	entry := func(key string) *logrus.Entry {
		e := h.Log.WithFields(logrus.Fields{"service.name": Name, "holos.project": c.Project})
		if a, err := delegation.ParseHostApproval(key); err == nil {
			e = e.WithFields(logrus.Fields{"client.service.name": a.Name, "client.service.kind": a.Kind, "server.address": a.Host})
		}
		return e
	}
	for _, key := range before {
		if !slices.Contains(after, key) {
			entry(key).WithField("event.name", "host_approval.removed").Info("The approval of a host outside the cluster is taken back")
		}
	}
	refused := map[string]string{}
	for _, a := range c.HostApprovals {
		key := a.String()
		// The person's ID in the console, and never their email. It is not
		// user.id, which is Keycloak's.
		e := entry(key).WithField("holos.approver", a.Approver)
		switch in := slices.Contains(after, key); {
		case in && !slices.Contains(before, key):
			e.WithField("event.name", "host_approval.applied").Info("An owner's approval of a host outside the cluster is applied")
		case !in:
			reason, ok := o.reasons[key]
			if !ok {
				reason = delegationv1.Answer_RefusedHostApproval_REASON_NOT_TAKEN
			}
			refused[key] = reason.String()
			// The console signs the record again every few minutes.
			if h.newRefusal(c.Project, key, reason.String()) {
				e.WithFields(logrus.Fields{"event.name": "host_approval.refused", "reason": reason.String()}).Warn("An owner's approval of a host outside the cluster is refused")
			}
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.refusedHosts == nil {
		h.refusedHosts = map[string]map[string]string{}
	}
	h.refusedHosts[c.Project] = refused
}

// newRefusal reports whether the log does not have the refusal yet.
func (h *Handlers) newRefusal(project, key, reason string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.refusedHosts[project][key] != reason
}
