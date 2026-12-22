// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package usage

import (
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
)

// Rule is the one rule of what the project agent publishes: the usage
// report, with the fields named here and no other. Each string it may hold
// is a name, an ID or a version of a fixed form, so none can carry text.
// The README quotes it, and TestReadmeQuotesTheRule keeps the two the same.
const Rule = `subject == "holos.console.usage" &&
fields.all(f, f in [
  "name", "cluster", "request_id", "observe_time", "agent_version",
  "active_preview_count", "ready_preview_count", "progressing_preview_count",
  "sleeping_preview_count", "failed_preview_count"
]) &&
message.name.matches("^projects/[a-z0-9-]{1,63}/placements/[a-z0-9-]{1,63}/agents/[a-z0-9-]{1,63}$") &&
(message.cluster == "" || message.cluster.matches("^organizations/[a-z0-9-]{1,63}/clusters/[a-z0-9-]{1,63}$")) &&
message.request_id.matches("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$") &&
message.agent_version.matches("^[0-9A-Za-z.+_-]{1,64}$")`

// Publisher returns the usage reporter's part of the outbound allowlist.
func Publisher() allowlist.Publisher {
	return allowlist.Publisher{
		Name:     "holos_usage",
		Messages: []proto.Message{&consolev1.ReportUsageSnapshotRequest{}},
		Rules:    []allowlist.Rule{{Name: "usage-report", Expression: Rule}},
	}
}

// SampleReport returns a report as the agent sends it, with made up names
// and counts, to try a publishRule on.
func SampleReport() *consolev1.ReportUsageSnapshotRequest {
	c := Counts{Ready: 2, Progressing: 1, Sleeping: 3, Failed: 1}
	return &consolev1.ReportUsageSnapshotRequest{
		Name:                    "projects/my-project/placements/dev-east/agents/0f8b2c1e-6a51-4d0b-9c3e-2f7a1b5d8e90",
		Cluster:                 "organizations/my-organization/clusters/dev-east",
		RequestId:               "0b6f1a52-5e1c-4c39-9d8e-0d4a8f3c2b71",
		ObserveTime:             timestamppb.New(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)),
		AgentVersion:            "v1.0.0",
		ActivePreviewCount:      c.Active(),
		ReadyPreviewCount:       c.Ready,
		ProgressingPreviewCount: c.Progressing,
		SleepingPreviewCount:    c.Sleeping,
		FailedPreviewCount:      c.Failed,
	}
}
