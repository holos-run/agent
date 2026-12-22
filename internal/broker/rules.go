// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
)

// The rules of what the broker publishes, one for each message, with the
// fields named here and no other. Each string is a name or an ID of a fixed
// form, an email address or a domain, or, for a message, one of the
// sentences of words.go, so none can carry text of the cluster.
// docs/broker.md quotes them, and TestDocQuotesTheRules keeps the two the
// same.
var (
	// PlacementRule allows a PlacementReport.
	PlacementRule = `subject == "holos.console.broker.placement" &&
fields.all(f, f in [
  "placement", "placement_generation", "state", "reason", "message",
  "purge_time", "report_time", "pending_members"
]) &&
message.placement.matches("^projects/[a-z0-9-]{1,63}/placements/[a-z0-9-]{1,63}$") &&
message.pending_members.all(m, size(m) <= 254 && m.matches("^[^@[:space:][:cntrl:]]+@[^@[:space:][:cntrl:]]+$")) &&
message.message in [
` + quoteWords(placementWords) + `
]`

	// AnswerRule allows an Answer.
	AnswerRule = `subject == "holos.console.delegation.answer" &&
fields.all(f, f in [
  "request_id", "state", "reason", "message", "purpose", "object",
  "object.project", "object.placement", "object.api_group", "object.kind",
  "object.name", "owners_generation", "answer_time", "placement_generation"
]) &&
message.request_id.matches("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$") &&
message.object.project.matches("^[a-z0-9-]{0,63}$") &&
message.object.placement.matches("^[a-z0-9-]{0,63}$") &&
message.object.api_group.matches("^[a-z0-9.-]{0,253}$") &&
message.object.kind.matches("^[A-Za-z0-9]{0,63}$") &&
message.object.name.matches("^[a-z0-9.-]{0,253}$") &&
message.message in [
` + quoteWords(answerWords) + `
]`
)

// ClaimPolicyRule allows a ClaimPolicy, which the console needs to show who
// may claim, and to know which roles this broker gives people and whether it
// takes a project's name and description.
const ClaimPolicyRule = `subject == "holos.console.broker.claimpolicy" &&
fields.all(f, f in [
  "allowed_domains", "allowed_emails", "max_projects_per_person",
  "max_projects", "hold_duration", "report_time", "project_roles",
  "project_details"
]) &&
message.allowed_domains.all(d, d.matches("^[a-z0-9.-]{1,253}$")) &&
message.allowed_emails.all(m, size(m) <= 254 && m.matches("^[^@[:space:][:cntrl:]]+@[^@[:space:][:cntrl:]]+$"))`

// quoteWords returns the sentences as the entries of a CEL list, the empty
// one first, one on each line.
func quoteWords(words []string) string {
	lines := []string{`  ""`}
	for _, w := range words {
		lines = append(lines, "  "+strconv.Quote(w))
	}
	return strings.Join(lines, ",\n")
}

// Publisher returns the broker's part of the outbound allowlist.
func Publisher() allowlist.Publisher {
	return allowlist.Publisher{
		Name:     "holos_broker",
		Messages: []proto.Message{&consolev1.PlacementReport{}, &delegationv1.Answer{}, &consolev1.ClaimPolicy{}},
		Rules: []allowlist.Rule{
			{Name: "placement-report", Expression: PlacementRule},
			{Name: "answer", Expression: AnswerRule},
			{Name: "claim-policy", Expression: ClaimPolicyRule},
		},
	}
}

// Sample is a message as the broker sends it.
type Sample struct {
	Subject string
	Message proto.Message
}

// Samples returns one message of each type the broker sends, with made up
// names and each field set, to try a publishRule on.
func Samples() []Sample {
	at := timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	return []Sample{
		{delegation.PlacementReportSubject, &consolev1.PlacementReport{
			Placement:           "projects/my-project/placements/dev-east",
			PlacementGeneration: 2,
			State:               consolev1.Placement_STATE_RELEASED,
			Reason:              consolev1.Placement_REASON_RELEASED_BY_USER,
			Message:             wordsReleased,
			PurgeTime:           at,
			ReportTime:          at,
			PendingMembers:      []string{"ann@example.com"},
		}},
		{delegation.AnswerSubject, &delegationv1.Answer{
			RequestId: "0b6f1a52-5e1c-4c39-9d8e-0d4a8f3c2b71",
			State:     delegationv1.Answer_STATE_REFUSED,
			Reason:    delegationv1.Answer_REASON_ADMISSION_REFUSED,
			Message:   wordsObjectRefused,
			Purpose:   delegationv1.Purpose_PURPOSE_CONTRACT_WRITE,
			Object: &delegationv1.ObjectRef{
				Project: "my-project", Placement: "dev-east", ApiGroup: AgentGroup, Kind: AgentKind, Name: AgentName,
			},
			OwnersGeneration:    1,
			AnswerTime:          at,
			PlacementGeneration: 2,
		}},
		{delegation.ClaimPolicySubject, &consolev1.ClaimPolicy{
			AllowedDomains:       []string{"example.com"},
			AllowedEmails:        []string{"ann@example.org"},
			MaxProjectsPerPerson: 3,
			MaxProjects:          50,
			HoldDuration:         durationpb.New(DefaultHold),
			ReportTime:           at,
			ProjectRoles:         []consolev1.ProjectRole{consolev1.ProjectRole_PROJECT_ROLE_EDITOR, consolev1.ProjectRole_PROJECT_ROLE_VIEWER},
			ProjectDetails:       true,
		}},
	}
}
