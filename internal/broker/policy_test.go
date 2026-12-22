// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// TestClaimPolicyCheck refuses a claim outside the policy with the reason
// of the rule it breaks, and a message that names the rule.
func TestClaimPolicyCheck(t *testing.T) {
	live := func(person string) Placement {
		return Placement{Placement: "dev-east", Generation: 1, Purpose: delegation.PurposeClaim, Person: person}
	}
	held := map[string]Placement{
		"one":      live("ann@example.com"),
		"two":      live("ann@example.com"),
		"three":    live("bob@example.com"),
		"refused":  {Placement: "dev-east", Generation: 1, Purpose: delegation.PurposeClaim, Person: "ann@example.com", Refused: consolev1.Placement_REASON_POLICY_DOMAIN},
		"released": {Placement: "dev-east", Generation: 2, Purpose: delegation.PurposeRelease, Person: "ann@example.com"},
	}
	for _, tc := range []struct {
		name    string
		policy  ClaimPolicy
		email   string
		project string
		want    consolev1.Placement_Reason
		words   string
	}{
		{name: "no policy", policy: ClaimPolicy{Missing: true}, email: "ann@example.com", want: consolev1.Placement_REASON_POLICY_ADDRESS, words: "no ClaimPolicy"},
		{name: "nobody listed", email: "ann@example.com", want: consolev1.Placement_REASON_POLICY_ADDRESS, words: "allows no email domain"},
		{name: "address listed", policy: ClaimPolicy{AllowedEmails: []string{"ann@example.com"}}, email: "ann@example.com"},
		{name: "address not listed", policy: ClaimPolicy{AllowedEmails: []string{"bob@example.com"}}, email: "ann@example.com", want: consolev1.Placement_REASON_POLICY_ADDRESS, words: "ann@example.com"},
		{name: "domain", policy: ClaimPolicy{AllowedDomains: []string{"example.com"}}, email: "ann@example.com"},
		{name: "address of another domain", policy: ClaimPolicy{AllowedDomains: []string{"example.com"}, AllowedEmails: []string{"eve@example.org"}}, email: "eve@example.org"},
		{name: "subdomain is not the domain", policy: ClaimPolicy{AllowedDomains: []string{"example.com"}}, email: "ann@eu.example.com", want: consolev1.Placement_REASON_POLICY_DOMAIN, words: "example.com"},
		{name: "upper case email", policy: ClaimPolicy{AllowedDomains: []string{"example.com"}}, email: "Ann@Example.com"},
		{name: "cap per person", policy: ClaimPolicy{AllowedDomains: []string{"example.com"}, MaxProjectsPerPerson: 2}, email: "ann@example.com", project: "four", want: consolev1.Placement_REASON_POLICY_CAP_PER_PERSON, words: "one person 2 project(s), and ann@example.com holds 2"},
		{name: "cap per person counts not the project itself", policy: ClaimPolicy{AllowedDomains: []string{"example.com"}, MaxProjectsPerPerson: 2}, email: "ann@example.com", project: "two"},
		{name: "cap per person below", policy: ClaimPolicy{AllowedDomains: []string{"example.com"}, MaxProjectsPerPerson: 2}, email: "bob@example.com", project: "four"},
		{name: "cap per cluster", policy: ClaimPolicy{AllowedDomains: []string{"example.com"}, MaxProjects: 3}, email: "bob@example.com", project: "four", want: consolev1.Placement_REASON_POLICY_CAP_PER_CLUSTER, words: "3 project(s) on the cluster, and it holds 3"},
		{name: "no caps", policy: ClaimPolicy{AllowedDomains: []string{"example.com"}}, email: "ann@example.com", project: "four"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			project := tc.project
			if project == "" {
				project = "checkout"
			}
			got := tc.policy.Check(tc.email, project, held)
			switch {
			case tc.want == consolev1.Placement_REASON_UNSPECIFIED && got != nil:
				t.Fatalf("refused %v: %s", got.Reason, got.Message)
			case tc.want == consolev1.Placement_REASON_UNSPECIFIED:
			case got == nil:
				t.Fatalf("allowed, want %v", tc.want)
			case got.Reason != tc.want || !strings.Contains(got.Detail, tc.words) || !slices.Contains(placementWords, got.Message):
				t.Fatalf("got %v %q %q, want %v naming %q", got.Reason, got.Message, got.Detail, tc.want, tc.words)
			}
		})
	}
}

// TestClaimPolicyFrom reads the spec of a ClaimPolicy, holding the hold to
// at least delegation.MinHold.
func TestClaimPolicyFrom(t *testing.T) {
	u := &unstructured.Unstructured{Object: map[string]any{
		"spec": map[string]any{
			"allowedDomains":       []any{"Example.com"},
			"allowedEmails":        []any{"eve@example.org"},
			"maxProjectsPerPerson": int64(2),
			"maxProjects":          int64(10),
			"hold":                 "10m",
		},
	}}
	p, err := ClaimPolicyFrom(u)
	if err != nil {
		t.Fatal(err)
	}
	if p.Missing || p.AllowedDomains[0] != "example.com" || p.AllowedEmails[0] != "eve@example.org" ||
		p.MaxProjectsPerPerson != 2 || p.MaxProjects != 10 || p.Hold != delegation.MinHold {
		t.Fatalf("got %+v", p)
	}
	m := p.Proto()
	if r := m.GetProjectRoles(); len(r) != 2 || r[0] != consolev1.ProjectRole_PROJECT_ROLE_EDITOR || r[1] != consolev1.ProjectRole_PROJECT_ROLE_VIEWER {
		t.Errorf("the policy reports the project roles %v, want editor and viewer", r)
	}
	if !m.GetProjectDetails() {
		t.Error("the policy does not say that the broker takes a project's name and description")
	}
	if m.GetHoldDuration().AsDuration() != time.Hour || m.GetMaxProjects() != 10 {
		t.Fatalf("proto %v", m)
	}

	none, err := ClaimPolicyFrom(nil)
	if err != nil || !none.Missing || none.Hold != DefaultHold {
		t.Fatalf("no policy: %+v, %v", none, err)
	}

	empty, err := ClaimPolicyFrom(&unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{}}})
	if err != nil || empty.Hold != DefaultHold {
		t.Fatalf("empty spec: %+v, %v", empty, err)
	}

	bad := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"hold": "a month"}}}
	if _, err := ClaimPolicyFrom(bad); err == nil {
		t.Fatal("read a hold that is not a duration")
	}
}
