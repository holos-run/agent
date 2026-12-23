// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// The ClaimPolicy kind, which the platform team commits to git: one per
// cluster, named ClaimPolicyName, in the broker's namespace.
var ClaimPolicyResource = schema.GroupVersionResource{Group: "console.holos.run", Version: "v1alpha1", Resource: "claimpolicies"}

// ClaimPolicyName is the name of the cluster's one ClaimPolicy.
const ClaimPolicyName = "default"

// DefaultHold is the hold of a policy that sets none.
const DefaultHold = 30 * 24 * time.Hour

// ClaimPolicy is who may claim a project on the cluster, and how many
// projects: the spec of the cluster's ClaimPolicy.
type ClaimPolicy struct {
	// AllowedDomains are the email domains whose addresses may claim, and
	// AllowedEmails the addresses, in lower case.
	AllowedDomains []string
	AllowedEmails  []string
	// MaxProjectsPerPerson and MaxProjects are the caps; 0 means none.
	MaxProjectsPerPerson int64
	MaxProjects          int64
	// Hold is how long a released project's namespace is kept, at least
	// delegation.MinHold.
	Hold time.Duration
	// Missing is true when the cluster has no ClaimPolicy, which allows
	// nobody.
	Missing bool
}

// ClaimPolicyFrom reads the spec of a ClaimPolicy. A nil object is a
// cluster with no policy, which allows nobody.
func ClaimPolicyFrom(u *unstructured.Unstructured) (ClaimPolicy, error) {
	if u == nil {
		return ClaimPolicy{Missing: true, Hold: DefaultHold}, nil
	}
	var p ClaimPolicy
	var err error
	if p.AllowedDomains, _, err = unstructured.NestedStringSlice(u.Object, "spec", "allowedDomains"); err != nil {
		return p, fmt.Errorf("spec.allowedDomains: %w", err)
	}
	if p.AllowedEmails, _, err = unstructured.NestedStringSlice(u.Object, "spec", "allowedEmails"); err != nil {
		return p, fmt.Errorf("spec.allowedEmails: %w", err)
	}
	if p.MaxProjectsPerPerson, _, err = unstructured.NestedInt64(u.Object, "spec", "maxProjectsPerPerson"); err != nil {
		return p, fmt.Errorf("spec.maxProjectsPerPerson: %w", err)
	}
	if p.MaxProjects, _, err = unstructured.NestedInt64(u.Object, "spec", "maxProjects"); err != nil {
		return p, fmt.Errorf("spec.maxProjects: %w", err)
	}
	p.Hold = DefaultHold
	hold, ok, err := unstructured.NestedString(u.Object, "spec", "hold")
	if err != nil {
		return p, fmt.Errorf("spec.hold: %w", err)
	}
	if ok && hold != "" {
		if p.Hold, err = time.ParseDuration(hold); err != nil {
			return p, fmt.Errorf("spec.hold: %w", err)
		}
	}
	// The contract reads a shorter hold as the shortest.
	p.Hold = max(p.Hold, delegation.MinHold)
	for i := range p.AllowedDomains {
		p.AllowedDomains[i] = strings.ToLower(p.AllowedDomains[i])
	}
	for i := range p.AllowedEmails {
		p.AllowedEmails[i] = strings.ToLower(p.AllowedEmails[i])
	}
	return p, nil
}

// Refusal is a claim the broker refused before it asked the cluster for the
// root: the reason and the words the console shows, and Detail, for the
// broker's log alone, which names the rule or quotes the cluster.
type Refusal struct {
	Reason  consolev1.Placement_Reason
	Message string
	Detail  string
}

// Check checks a claim by the person email of the project against the
// policy, given the live placements the broker holds by project, the
// claim's own project among them or not. It returns nil when the policy
// allows the claim.
func (p ClaimPolicy) Check(email, project string, held map[string]Placement) *Refusal {
	email = strings.ToLower(email)
	_, domain, _ := strings.Cut(email, "@")
	switch {
	case p.Missing:
		return &Refusal{consolev1.Placement_REASON_POLICY_ADDRESS, wordsPolicyMissing,
			fmt.Sprintf("the cluster has no ClaimPolicy %s in the broker's namespace, so nobody may claim a project on it; the platform team commits one", ClaimPolicyName)}
	case slices.Contains(p.AllowedEmails, email), slices.Contains(p.AllowedDomains, domain):
	case len(p.AllowedDomains) == 0:
		return &Refusal{consolev1.Placement_REASON_POLICY_ADDRESS, wordsPolicyAddress,
			fmt.Sprintf("the cluster's claim policy allows no email domain, and does not list %s among the addresses that may claim", email)}
	default:
		return &Refusal{consolev1.Placement_REASON_POLICY_DOMAIN, wordsPolicyDomain,
			fmt.Sprintf("the cluster's claim policy allows the email domains %s, and %s is not of one of them or listed itself", strings.Join(p.AllowedDomains, ", "), email)}
	}
	var mine, all int64
	for id, h := range held {
		if id == project || !h.Live() {
			continue
		}
		all++
		if h.Person == email {
			mine++
		}
	}
	switch {
	case p.MaxProjectsPerPerson > 0 && mine >= p.MaxProjectsPerPerson:
		return &Refusal{consolev1.Placement_REASON_POLICY_CAP_PER_PERSON, wordsPolicyCapPerson,
			fmt.Sprintf("the cluster's claim policy allows one person %d project(s), and %s holds %d", p.MaxProjectsPerPerson, email, mine)}
	case p.MaxProjects > 0 && all >= p.MaxProjects:
		return &Refusal{consolev1.Placement_REASON_POLICY_CAP_PER_CLUSTER, wordsPolicyCapCluster,
			fmt.Sprintf("the cluster's claim policy allows %d project(s) on the cluster, and it holds %d", p.MaxProjects, all)}
	}
	return nil
}

// Proto returns the policy as the console shows it.
func (p ClaimPolicy) Proto() *consolev1.ClaimPolicy {
	return &consolev1.ClaimPolicy{
		AllowedDomains:       slices.Clone(p.AllowedDomains),
		AllowedEmails:        slices.Clone(p.AllowedEmails),
		MaxProjectsPerPerson: int32(min(p.MaxProjectsPerPerson, 1<<31-1)),
		MaxProjects:          int32(min(p.MaxProjects, 1<<31-1)),
		HoldDuration:         durationpb.New(p.Hold),
		// What the broker gives people beside owners. The console signs a
		// project's editors and viewers for such a broker alone.
		ProjectRoles: []consolev1.ProjectRole{consolev1.ProjectRole_PROJECT_ROLE_EDITOR, consolev1.ProjectRole_PROJECT_ROLE_VIEWER},
		// The console signs a project's name and description for a broker
		// that says so alone, since an older one refuses the claims.
		ProjectDetails: true,
		// The same holds for the capabilities its owners enabled.
		ProjectCapabilities: true,
	}
}
