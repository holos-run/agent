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
// sentences of words.go, so none can carry text of the cluster. The two
// exceptions are what the platform team wrote to describe a capability and a
// project claimed in git, which CapabilityRule and GitProjectsRule hold to
// their lengths, and the fields of the objects of a project that the platform
// team named, which ProjectObjectsRule holds to theirs.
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
  "object.name", "owners_generation", "answer_time", "placement_generation",
  "enabled_capabilities",
  "host_approvals", "host_approvals.kind", "host_approvals.name",
  "host_approvals.host",
  "refused_host_approvals", "refused_host_approvals.reason",
  "refused_host_approvals.approval", "refused_host_approvals.approval.kind",
  "refused_host_approvals.approval.name",
  "refused_host_approvals.approval.host",
  "limits", "limits.figure", "limits.value",
  "refused_limits", "refused_limits.limit", "refused_limits.limit.figure",
  "refused_limits.limit.value", "refused_limits.reason",
  "refused_limits.maximum",
  "stops", "stops.kind", "stops.name", "stops.authority", "stops.reason",
  "stops.person", "stops.stop_time", "stops_known",
  "refused_stops", "refused_stops.kind", "refused_stops.name",
  "refused_stops.authority", "refused_stops.lift", "refused_stops.reason",
  "model_shares", "model_shares.kind", "model_shares.name", "model_shares.amount",
  "refused_model_shares", "refused_model_shares.share",
  "refused_model_shares.share.kind", "refused_model_shares.share.name",
  "refused_model_shares.share.amount", "refused_model_shares.reason",
  "path_approvals", "path_approvals.kind", "path_approvals.name",
  "path_approvals.path", "path_approvals.way", "path_approvals.secret",
  "path_approvals.key", "path_approvals.issuer", "path_approvals.subjects",
  "refused_path_approvals", "refused_path_approvals.reason",
  "refused_path_approvals.approval", "refused_path_approvals.approval.kind",
  "refused_path_approvals.approval.name", "refused_path_approvals.approval.path",
  "refused_path_approvals.approval.way", "refused_path_approvals.approval.secret",
  "refused_path_approvals.approval.key", "refused_path_approvals.approval.issuer",
  "refused_path_approvals.approval.subjects",
  "access_approvals", "access_approvals.project", "access_approvals.service_account",
  "access_approvals.service", "access_approvals.methods", "access_approvals.paths",
  "access_approvals.approve_time", "access_approvals.addresses",
  "refused_access_approvals", "refused_access_approvals.reason",
  "refused_access_approvals.approval", "refused_access_approvals.approval.project",
  "refused_access_approvals.approval.service_account",
  "refused_access_approvals.approval.service",
  "refused_access_approvals.approval.methods",
  "refused_access_approvals.approval.paths",
  "refused_access_approvals.approval.approve_time",
  "refused_access_approvals.approval.addresses"
]) &&
message.stops.size() <= 102 &&
message.stops.all(s,
  s.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  s.name.matches("^[a-z0-9.-]{1,253}$") &&
  s.reason.size() <= 200 &&
  s.reason.matches("^[^[:cntrl:]]*$") &&
  s.person.matches("^[A-Za-z0-9_]{1,128}$")
) &&
message.refused_stops.size() <= 204 &&
message.refused_stops.all(s,
  s.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  s.name.matches("^[a-z0-9.-]{1,253}$")
) &&
message.model_shares.size() <= 50 &&
message.model_shares.all(s,
  s.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  s.name.matches("^[a-z0-9.-]{1,253}$") &&
  s.amount.matches("^[0-9]{1,5}[.][0-9]{2}$")
) &&
message.refused_model_shares.size() <= 50 &&
message.refused_model_shares.all(r,
  r.share.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  r.share.name.matches("^[a-z0-9.-]{1,253}$") &&
  r.share.amount.matches("^[0-9]{1,5}[.][0-9]{2}$")
) &&
message.path_approvals.size() <= 100 &&
message.path_approvals.all(a,
  a.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  a.name.matches("^[a-z0-9.-]{1,253}$") &&
  a.path.matches("^/[A-Za-z0-9._~/-]{1,199}$") &&
  a.way in ["github", "standard-webhooks", "token", "cluster-token"] &&
  a.secret.matches("^[a-z0-9.-]{0,253}$") &&
  a.key.matches("^[A-Za-z0-9._-]{0,253}$") &&
  a.issuer.matches("^(https://[A-Za-z0-9.:/_~-]{1,245})?$") &&
  a.subjects.size() <= 10 &&
  a.subjects.all(s, s.matches("^[A-Za-z0-9:/@._+=|~-]{1,252}[*]?$"))
) &&
message.refused_path_approvals.size() <= 100 &&
message.refused_path_approvals.all(a,
  a.approval.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  a.approval.name.matches("^[a-z0-9.-]{1,253}$") &&
  a.approval.path.matches("^/[A-Za-z0-9._~/-]{1,199}$") &&
  a.approval.way in ["github", "standard-webhooks", "token", "cluster-token"] &&
  a.approval.secret.matches("^[a-z0-9.-]{0,253}$") &&
  a.approval.key.matches("^[A-Za-z0-9._-]{0,253}$") &&
  a.approval.issuer.matches("^(https://[A-Za-z0-9.:/_~-]{1,245})?$") &&
  a.approval.subjects.size() <= 10 &&
  a.approval.subjects.all(s, s.matches("^[A-Za-z0-9:/@._+=|~-]{1,252}[*]?$"))
) &&
message.access_approvals.size() <= 100 &&
message.access_approvals.all(a,
  a.project.matches("^[a-z0-9-]{0,63}$") &&
  a.service_account.matches("^[a-z0-9.-]{0,253}$") &&
  a.service.matches("^[a-z0-9-]{0,63}$") &&
  a.methods.size() <= 7 &&
  a.methods.all(m, m in ["DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT"]) &&
  a.paths.size() <= 10 &&
  a.paths.all(p, p.matches("^/[A-Za-z0-9._~:@+=/-]{0,198}[*]?$")) &&
  a.addresses.matches("^([0-9a-f.:]{2,39}/[0-9]{1,3})?$")
) &&
message.refused_access_approvals.size() <= 100 &&
message.refused_access_approvals.all(a,
  a.approval.project.matches("^[a-z0-9-]{0,63}$") &&
  a.approval.service_account.matches("^[a-z0-9.-]{0,253}$") &&
  a.approval.service.matches("^[a-z0-9-]{0,63}$") &&
  a.approval.methods.size() <= 7 &&
  a.approval.methods.all(m, m in ["DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT"]) &&
  a.approval.paths.size() <= 10 &&
  a.approval.paths.all(p, p.matches("^/[A-Za-z0-9._~:@+=/-]{0,198}[*]?$")) &&
  a.approval.addresses.matches("^([0-9a-f.:]{2,39}/[0-9]{1,3})?$")
) &&
message.enabled_capabilities.size() <= 200 &&
message.enabled_capabilities.all(c, c.matches("^[a-z0-9-]{1,63}$")) &&
message.host_approvals.size() <= 100 &&
message.host_approvals.all(a,
  a.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  a.name.matches("^[A-Za-z0-9._-]{1,253}$") &&
  a.host.matches("^[a-z0-9.-]{1,253}$")
) &&
message.refused_host_approvals.size() <= 100 &&
message.refused_host_approvals.all(r,
  r.approval.kind.matches("^[A-Za-z0-9]{1,63}$") &&
  r.approval.name.matches("^[A-Za-z0-9._-]{1,253}$") &&
  r.approval.host.matches("^[a-z0-9.-]{1,253}$")
) &&
message.limits.size() <= 32 &&
message.limits.all(l,
  l.figure.matches("^[a-z0-9./-]{1,253}$") &&
  l.value.matches("^[0-9]{1,16}(m|Mi|Gi)?$")
) &&
message.refused_limits.size() <= 32 &&
message.refused_limits.all(r,
  r.limit.figure.matches("^[a-z0-9./-]{1,253}$") &&
  r.limit.value.matches("^[0-9]{1,16}(m|Mi|Gi)?$") &&
  r.maximum.matches("^([0-9]{1,16}(m|Mi|Gi)?)?$")
) &&
message.request_id.matches("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$") &&
message.object.project.matches("^[a-z0-9-]{0,63}$") &&
message.object.placement.matches("^[a-z0-9-]{0,63}$") &&
message.object.api_group.matches("^[a-z0-9.-]{0,253}$") &&
message.object.kind.matches("^[A-Za-z0-9-]{0,63}$") &&
message.object.name.matches("^[a-z0-9.-]{0,253}$") &&
message.message in [
` + quoteWords(answerWords) + `
]`
)

// ClaimPolicyRule allows a ClaimPolicy, which the console needs to show who
// may claim, and to know which roles this broker gives people and whether it
// takes a project's name and description, what its owners enabled, the changes
// of forms, the hosts that owners approved, the limits they raised, which kinds
// of object it deletes for a person, and which it takes a stop or a model share of.
const ClaimPolicyRule = `subject == "holos.console.broker.claimpolicy" &&
fields.all(f, f in [
  "allowed_domains", "allowed_emails", "max_projects_per_person",
  "max_projects", "hold_duration", "report_time", "project_roles",
  "project_details", "project_capabilities", "form_changes",
  "host_approvals", "project_limits",
  "object_deletes", "object_deletes.group", "object_deletes.resource",
  "object_deletes.owner_only", "stoppable_kinds",
  "model_share_kinds", "path_approvals", "access_approvals"
]) &&
message.stoppable_kinds.size() <= 20 &&
message.stoppable_kinds.all(k, k.matches("^[A-Za-z0-9]{1,63}$")) &&
message.model_share_kinds.size() <= 20 &&
message.model_share_kinds.all(k, k.matches("^[A-Za-z0-9]{1,63}$")) &&
message.object_deletes.size() <= 200 &&
message.object_deletes.all(k,
  k.group.matches("^[a-z0-9.-]{1,253}$") &&
  k.resource.matches("^[a-z0-9-]{1,63}$")
) &&
message.allowed_domains.all(d, d.matches("^[a-z0-9.-]{1,253}$")) &&
message.allowed_emails.all(m, size(m) <= 254 && m.matches("^[^@[:space:][:cntrl:]]+@[^@[:space:][:cntrl:]]+$"))`

// CapabilityRule allows a CapabilityReport. Its text is what the platform team
// wrote of a capability for the organization's people. The reason of a
// condition is one word, and there is no field for the condition's message,
// for the instructions, for a value of an object that its lists and forms name,
// or for an entry of a list that names no project of
// the console.
const CapabilityRule = `subject == "holos.console.broker.capabilities" &&
fields.all(f, f in [
  "set_number", "set_size", "catalog", "report_time",
  "connector", "connector.uri", "connector.cloud_reachable",
  "capability", "capability.capability_id", "capability.display_name",
  "capability.description", "capability.category", "capability.contact",
  "capability.access", "capability.enabled_by_default",
  "capability.use_method", "capability.ready", "capability.ready_reason",
  "capability.enforced", "capability.enforced_reason",
  "capability.available_projects",
  "capability.unknown_available_project_count",
  "capability.enabled_projects", "capability.unknown_enabled_project_count",
  "capability.lists", "capability.lists.group", "capability.lists.resource",
  "capability.lists.columns", "capability.lists.columns.label",
  "capability.lists.columns.path", "capability.lists.columns.link_path",
  "capability.lists.columns.format",
  "capability.forms", "capability.forms.form_id", "capability.forms.title",
  "capability.forms.group", "capability.forms.resource",
  "capability.forms.action", "capability.forms.fields",
  "capability.forms.fields.label", "capability.forms.fields.help_text",
  "capability.forms.fields.input", "capability.forms.fields.path",
  "capability.forms.fields.choices",
  "capability.forms.fields.choices.string_value",
  "capability.forms.fields.choices.integer_value",
  "capability.forms.fields.choices.label"
]) &&
message.connector.uri.matches("^(https://[a-z0-9.-]{1,253}(:[0-9]{1,5})?(/[A-Za-z0-9._~/-]*)?)?$") &&
message.connector.uri.size() <= 512 &&
message.capability.capability_id.matches("^[a-z0-9-]{0,63}$") &&
message.capability.display_name.size() <= 63 &&
message.capability.description.size() <= 1024 &&
message.capability.category.size() <= 63 &&
message.capability.contact.size() <= 253 &&
message.capability.ready_reason.matches("^[A-Za-z0-9_,:]{0,128}$") &&
message.capability.enforced_reason.matches("^[A-Za-z0-9_,:]{0,128}$") &&
message.capability.available_projects.all(p, p.matches("^[a-z0-9-]{1,63}$")) &&
message.capability.enabled_projects.all(p, p.matches("^[a-z0-9-]{1,63}$")) &&
message.capability.lists.size() <= 16 &&
message.capability.lists.all(l,
  l.group.matches("^[a-z0-9.-]{1,253}$") &&
  l.resource.matches("^[a-z0-9-]{1,63}$") &&
  l.columns.size() <= 12 &&
  l.columns.all(c,
    c.label.size() <= 63 &&
    c.path.matches("^(metadata|spec|status)[.][A-Za-z0-9._-]{1,246}$") &&
    c.link_path.matches("^((spec|status)[.][A-Za-z0-9._-]{1,246})?$")
  )
) &&
message.capability.forms.size() <= 16 &&
message.capability.forms.all(f,
  f.form_id.matches("^[a-z0-9-]{1,63}$") &&
  f.title.size() <= 63 &&
  f.group.matches("^[a-z0-9.-]{1,253}$") &&
  f.resource.matches("^[a-z0-9-]{1,63}$") &&
  f.fields.size() <= 16 &&
  f.fields.all(d,
    d.label.size() <= 63 &&
    d.help_text.size() <= 512 &&
    d.path.matches("^(metadata|spec)[.][A-Za-z0-9._-]{1,248}$") &&
    d.choices.size() <= 32 &&
    d.choices.all(c, c.string_value.size() <= 253 && c.label.size() <= 63)
  )
)`

// capabilityCost is the most that CapabilityRule may cost: enough for the
// largest capability, with its lists and forms of catalog.MaxViewBytes.
const capabilityCost = 5_000_000

// GitProjectsRule allows a GitProjectsReport. Its text is what the platform
// team wrote in git, and its members are the ones git names.
const GitProjectsRule = `subject == "holos.console.broker.gitprojects" &&
fields.all(f, f in [
  "report_number", "withheld", "report_time",
  "projects", "projects.project_id", "projects.display_name",
  "projects.description", "projects.owners", "projects.editors",
  "projects.viewers"
]) &&
message.projects.size() <= 2000 &&
(!message.withheld || message.projects.size() == 0) &&
message.projects.all(p,
  p.project_id.matches("^[a-z0-9-]{1,63}$") &&
  p.display_name.size() <= 63 &&
  p.description.size() <= 500 &&
  p.owners.all(m, size(m) <= 254 && m.matches("^[^@[:space:][:cntrl:]]+@[^@[:space:][:cntrl:]]+$")) &&
  p.editors.all(m, size(m) <= 254 && m.matches("^[^@[:space:][:cntrl:]]+@[^@[:space:][:cntrl:]]+$")) &&
  p.viewers.all(m, size(m) <= 254 && m.matches("^[^@[:space:][:cntrl:]]+@[^@[:space:][:cntrl:]]+$"))
)`

// gitProjectsCost is the most that GitProjectsRule may cost: enough for the
// largest report, of MaxGitProjectsBytes.
const gitProjectsCost = 20_000_000

// ProjectObjectsRule allows a ProjectObjectsReport. Its values are the fields
// of a project's objects that the platform team named in the lists and forms
// of a capability. A rule cannot know those names, so it holds each value to
// its length and each path to its form: the broker reads no other field, which
// TestObjectsAgainstAPIServer proves.
const ProjectObjectsRule = `subject == "holos.console.broker.objects" &&
fields.all(f, f in [
  "report_number", "project_id", "source", "report_time",
  "limits", "limits.figure", "limits.used", "limits.limit",
  "limits.default_limit", "limits.maximum",
  "lists", "lists.capability_id", "lists.group", "lists.resource",
  "lists.unreadable", "lists.object_count",
  "lists.objects", "lists.objects.object_id", "lists.objects.fields",
  "lists.objects.fields.path", "lists.objects.fields.string_value",
  "lists.objects.fields.integer_value", "lists.objects.fields.bool_value",
  "lists.objects.fields.list_value",
  "lists.objects.fields.list_value.entries",
  "lists.objects.fields.entry_count", "lists.objects.fields.truncated",
  "lists.objects.object_uid", "lists.objects.deleting",
  "lists.objects.holder", "lists.objects.holder.git",
  "lists.objects.holder.git.application",
  "lists.objects.holder.git.repository", "lists.objects.holder.object",
  "lists.objects.holder.object.kind", "lists.objects.holder.object.object_id",
  "production",
  "model_budget", "model_budget.daily_amount", "model_budget.dashboard_uri"
]) &&
message.project_id.matches("^[a-z0-9-]{1,63}$") &&
message.model_budget.daily_amount.matches("^([0-9]{1,5}[.][0-9]{2})?$") &&
message.model_budget.dashboard_uri.size() <= 512 &&
message.model_budget.dashboard_uri.matches("^(https://[a-z0-9.:-]+/[A-Za-z0-9._~/%?&=+-]*)?$") &&
message.limits.size() <= 32 &&
message.limits.all(l,
  l.figure.matches("^[a-z0-9./-]{1,253}$") &&
  [l.used, l.limit, l.default_limit, l.maximum].all(v, v.matches("^[0-9]{1,16}(m|Mi|Gi)?$"))
) &&
message.lists.all(l,
  l.capability_id.matches("^[a-z0-9-]{1,63}$") &&
  l.group.matches("^[a-z0-9.-]{1,253}$") &&
  l.resource.matches("^[a-z0-9-]{1,63}$") &&
  l.objects.size() <= 500 &&
  l.objects.all(o,
    o.object_id.matches("^[a-z0-9.-]{1,253}$") &&
    o.object_uid.matches("^[0-9a-f-]{0,36}$") &&
    (!has(o.holder) ||
      o.holder.git.application.matches("^[a-z0-9.-]{0,253}$") &&
      o.holder.git.repository.size() <= 512 &&
      o.holder.git.repository.matches("^(https://[A-Za-z0-9.:-]+/[A-Za-z0-9._~/%-]+)?$") &&
      o.holder.object.kind.matches("^[A-Za-z0-9]{0,63}$") &&
      o.holder.object.object_id.matches("^[a-z0-9.-]{0,253}$")) &&
    o.fields.all(f,
      f.path.matches("^(metadata|spec|status)[.][A-Za-z0-9._-]{1,246}$") &&
      f.string_value.size() <= 1024 &&
      f.list_value.entries.size() <= 200 &&
      f.list_value.entries.all(e, e.size() <= 1024)
    )
  )
)`

// projectObjectsCost is the most that ProjectObjectsRule may cost: enough for
// the largest report, of catalog.MaxReportBytes.
const projectObjectsCost = 20_000_000

// CapabilityUsageRule allows a CapabilityUsageReport: numbers, for the names of
// the kinds that the platform team's capabilities offer and the IDs of projects.
const CapabilityUsageRule = `subject == "holos.console.broker.usage" &&
fields.all(f, f in [
  "day", "report_time",
  "kinds", "kinds.capability_id", "kinds.group", "kinds.resource",
  "not_counted", "not_counted.capability_id", "not_counted.group",
  "not_counted.resource",
  "projects", "projects.project_id", "projects.source",
  "projects.counts", "projects.counts.kind_number", "projects.counts.count",
  "projects.not_counted_kind_numbers"
]) &&
message.day.matches("^[0-9]{4}-[0-9]{2}-[0-9]{2}$") &&
message.kinds.all(k,
  k.capability_id.matches("^[a-z0-9-]{1,63}$") &&
  k.group.matches("^[a-z0-9.-]{1,253}$") &&
  k.resource.matches("^[a-z0-9-]{1,63}$")
) &&
message.not_counted.all(k,
  k.capability_id.matches("^[a-z0-9-]{1,63}$") &&
  k.group.matches("^[a-z0-9.-]{1,253}$") &&
  k.resource.matches("^[a-z0-9-]{1,63}$")
) &&
message.projects.all(p, p.project_id.matches("^[a-z0-9-]{1,63}$"))`

// capabilityUsageCost is the most that CapabilityUsageRule may cost: enough for
// the largest report, of catalog.MaxUsageBytes.
const capabilityUsageCost = 20_000_000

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
		Messages: []proto.Message{&consolev1.PlacementReport{}, &delegationv1.Answer{}, &consolev1.ClaimPolicy{}, &consolev1.CapabilityReport{}, &consolev1.GitProjectsReport{}, &consolev1.ProjectObjectsReport{}, &consolev1.CapabilityUsageReport{}},
		Rules: []allowlist.Rule{
			{Name: "placement-report", Expression: PlacementRule},
			{Name: "answer", Expression: AnswerRule},
			{Name: "claim-policy", Expression: ClaimPolicyRule},
			{Name: "capability-report", Expression: CapabilityRule, CostLimit: capabilityCost},
			{Name: "git-projects-report", Expression: GitProjectsRule, CostLimit: gitProjectsCost},
			{Name: "project-objects-report", Expression: ProjectObjectsRule, CostLimit: projectObjectsCost},
			{Name: "capability-usage-report", Expression: CapabilityUsageRule, CostLimit: capabilityUsageCost},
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
			EnabledCapabilities: []string{"static-sites"},
			HostApprovals:       []*delegationv1.HostApproval{{Kind: "EgressPolicy", Name: "payments", Host: "api.example.com"}},
			RefusedHostApprovals: []*delegationv1.Answer_RefusedHostApproval{{
				Approval: &delegationv1.HostApproval{Kind: "Workload", Name: "web", Host: "files.example.net"},
				Reason:   delegationv1.Answer_RefusedHostApproval_REASON_DENIED,
			}},
			Limits: []*delegationv1.LimitRaise{{Figure: "pods", Value: "30"}},
			RefusedLimits: []*delegationv1.Answer_RefusedLimit{{
				Limit:   &delegationv1.LimitRaise{Figure: "requests.memory", Value: "32Gi"},
				Reason:  delegationv1.Answer_RefusedLimit_REASON_ABOVE_MAXIMUM,
				Maximum: "16Gi",
			}},
			Stops: []*delegationv1.Stop{{
				Kind: "Agent", Name: "answers", Authority: delegationv1.StopAuthority_STOP_AUTHORITY_OWNER,
				Reason: "It answers with old prices.", Person: "user_01JABCDEFGHJKMNPQRSTVWXYZ0", StopTime: at,
			}},
			StopsKnown: true,
			RefusedStops: []*delegationv1.Answer_RefusedStop{{
				Kind: "Project", Name: "my-project", Authority: delegationv1.StopAuthority_STOP_AUTHORITY_PLATFORM_TEAM,
				Lift: true, Reason: delegationv1.Answer_RefusedStop_REASON_PLATFORM_TEAM,
			}},
			ModelShares: []*delegationv1.ModelShare{{Kind: "Agent", Name: "answers", Amount: "2.50"}},
			RefusedModelShares: []*delegationv1.Answer_RefusedModelShare{{
				Share: &delegationv1.ModelShare{Kind: "CronJob", Name: "nightly", Amount: "1.00"}, Reason: delegationv1.Answer_RefusedModelShare_REASON_KIND,
			}},
			PathApprovals: []*delegationv1.PathApproval{{Kind: "Workload", Name: "web", Path: "/hooks/github", Way: "github", Secret: "hook", Key: "secret"}},
			RefusedPathApprovals: []*delegationv1.Answer_RefusedPathApproval{{
				Approval: &delegationv1.PathApproval{Kind: "Workload", Name: "web", Path: "/ci", Way: "token", Issuer: "https://ci.example.com", Subjects: []string{"repo:example/app:*"}},
				Reason:   delegationv1.Answer_RefusedPathApproval_REASON_ISSUER,
			}},
			AccessApprovals: []*delegationv1.AccessApproval{{
				Project: "billing", ServiceAccount: "invoices", Service: "web", Methods: []string{"GET"}, Paths: []string{"/api/orders/*"}, ApproveTime: at,
			}},
			RefusedAccessApprovals: []*delegationv1.Answer_RefusedAccessApproval{{
				Approval: &delegationv1.AccessApproval{Addresses: "203.0.113.0/24"}, Reason: delegationv1.Answer_RefusedAccessApproval_REASON_DENIED,
			}, {
				Approval: &delegationv1.AccessApproval{Addresses: "2001:db8:1::/48"}, Reason: delegationv1.Answer_RefusedAccessApproval_REASON_TOO_WIDE,
			}},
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
			ProjectCapabilities:  true,
			FormChanges:          true,
			HostApprovals:        true,
			ProjectLimits:        true,
			ObjectDeletes:        []*consolev1.ClaimPolicy_DeletableKind{{Group: "api.example.com", Resource: "sites", OwnerOnly: true}},
			StoppableKinds:       []string{"Agent", "Workload"},
			ModelShareKinds:      []string{"Agent", "Workload"},
			PathApprovals:        true,
			AccessApprovals:      true,
		}},
		{delegation.CapabilitiesSubject, &consolev1.CapabilityReport{
			SetNumber: at.GetSeconds(),
			SetSize:   1,
			Catalog:   consolev1.CapabilityReport_CATALOG_SERVED,
			Capability: &consolev1.CapabilityReport_ReportedCapability{
				CapabilityId:                 "static-sites",
				DisplayName:                  "Static sites",
				Description:                  "Publish a folder of files as a site.",
				Category:                     "publishing",
				Contact:                      "the platform team",
				Access:                       consolev1.Capability_ACCESS_LIMITED,
				EnabledByDefault:             true,
				UseMethod:                    consolev1.Capability_USE_METHOD_CONNECTOR,
				Ready:                        true,
				ReadyReason:                  "Ready",
				Enforced:                     true,
				EnforcedReason:               "Enforced",
				AvailableProjects:            []string{"my-project"},
				UnknownAvailableProjectCount: 1,
				EnabledProjects:              []string{"my-project"},
				UnknownEnabledProjectCount:   1,
				Lists: []*consolev1.Capability_ObjectList{{
					Group: "api.example.com", Resource: "sites",
					Columns: []*consolev1.Capability_ObjectList_Column{
						{Label: "Site", Path: "metadata.name", LinkPath: "status.uri", Format: consolev1.Capability_ObjectList_FORMAT_TEXT},
					},
				}},
				Forms: []*consolev1.Capability_Form{{
					FormId: "publish", Title: "Publish a site", Group: "api.example.com", Resource: "sites",
					Action: consolev1.Capability_Form_ACTION_CREATE,
					Fields: []*consolev1.Capability_Form_Field{
						{Label: "Name", HelpText: "It is part of the address.", Input: consolev1.Capability_Form_INPUT_TEXT, Path: "metadata.name"},
						{Label: "Copies", Input: consolev1.Capability_Form_INPUT_CHOICE, Path: "spec.replicas", Choices: []*consolev1.Capability_Form_Choice{
							{Value: &consolev1.Capability_Form_Choice_IntegerValue{IntegerValue: 1}, Label: "One"},
							{Value: &consolev1.Capability_Form_Choice_StringValue{StringValue: "auto"}, Label: "As needed"},
						}},
					},
				}},
			},
			Connector:  &consolev1.ClusterConnector{Uri: "https://holos-api.example.com/mcp", CloudReachable: true},
			ReportTime: at,
		}},
		{delegation.GitProjectsSubject, &consolev1.GitProjectsReport{
			ReportNumber: at.GetSeconds(),
			Projects: []*consolev1.GitProjectsReport_ReportedProject{{
				ProjectId:   "claimed-in-git",
				DisplayName: "Claimed in git",
				Description: "Answers questions about taxes.",
				Owners:      []string{"ann@example.com"},
				Editors:     []string{"bob@example.com"},
				Viewers:     []string{"eve@example.com"},
			}},
			ReportTime: at,
		}},
		{delegation.ProjectObjectsSubject, &consolev1.ProjectObjectsReport{
			ReportNumber: at.GetSeconds(),
			ProjectId:    "my-project",
			Source:       consolev1.ProjectObjectsReport_SOURCE_CONSOLE,
			Lists: []*consolev1.ProjectObjectsReport_ReportedList{{
				CapabilityId: "static-sites", Group: "api.example.com", Resource: "sites", ObjectCount: 2,
				Objects: []*consolev1.ProjectObjectsReport_ReportedObject{{
					ObjectId: "handbook", ObjectUid: "5f0c7a44-6d9c-4f0b-9b1f-0d3b5d6b7a10", Deleting: true,
					Holder: &consolev1.ProjectObject_Holder{Holder: &consolev1.ProjectObject_Holder_Git{Git: &consolev1.ProjectObject_Holder_GitSource{
						Application: "my-project", Repository: "https://git.example.com/my-org/my-project",
					}}},
					Fields: []*consolev1.ProjectObject_Field{
						{Path: "spec.replicas", Value: &consolev1.ProjectObject_Field_IntegerValue{IntegerValue: 2}},
						{Path: "spec.viewers", Value: &consolev1.ProjectObject_Field_ListValue{ListValue: &consolev1.ProjectObject_TextList{Entries: []string{"ann@example.com"}}}},
						{Path: "status.files", Value: &consolev1.ProjectObject_Field_EntryCount{EntryCount: 12}},
						{Path: "status.public", Value: &consolev1.ProjectObject_Field_BoolValue{BoolValue: true}},
						{Path: "status.uri", Value: &consolev1.ProjectObject_Field_StringValue{StringValue: "https://handbook.sites.example.com/"}, Truncated: true},
					},
				}, {
					ObjectId: "preview",
					Holder: &consolev1.ProjectObject_Holder{Holder: &consolev1.ProjectObject_Holder_Object{Object: &consolev1.ProjectObject_Holder_OwnerObject{
						Kind: "Preview", ObjectId: "my-app-pr-1",
					}}},
				}},
			}, {
				CapabilityId: "database", Group: "api.example.com", Resource: "databases", Unreadable: true,
			}},
			Limits:     []*consolev1.ProjectObjectsReport_ReportedLimit{{Figure: "requests.memory", Used: "2560Mi", Limit: "4Gi", DefaultLimit: "4Gi", Maximum: "16Gi"}},
			Production: true,
			ModelBudget: &consolev1.ProjectObjectsReport_ReportedModelBudget{
				DailyAmount: "10.00", DashboardUri: "https://perses.example.com/projects/my-project/dashboards/project",
			},
			ReportTime: at,
		}},
		{delegation.CapabilityUsageSubject, &consolev1.CapabilityUsageReport{
			Day: "2026-01-02",
			Kinds: []*consolev1.CapabilityUsageReport_ReportedKind{
				{CapabilityId: "caches", Group: "api.example.com", Resource: "caches"},
				{CapabilityId: "static-sites", Group: "api.example.com", Resource: "sites"},
			},
			NotCounted: []*consolev1.CapabilityUsageReport_ReportedKind{{CapabilityId: "database", Group: "api.example.com", Resource: "databases"}},
			Projects: []*consolev1.CapabilityUsageReport_ReportedProject{{
				ProjectId: "my-project",
				Source:    consolev1.ProjectObjectsReport_SOURCE_CONSOLE,
				Counts:    []*consolev1.CapabilityUsageReport_ReportedCount{{KindNumber: 2, Count: 3}},

				NotCountedKindNumbers: []int32{1},
			}},
			ReportTime: at,
		}},
	}
}
