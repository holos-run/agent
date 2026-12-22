// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package usage

import (
	"errors"
	"os"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
)

func newGate(t *testing.T, publishRule string) *allowlist.Gate {
	t.Helper()
	g, err := allowlist.New(Publisher(), publishRule, nil)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// TestRule: the base rule allows the report the agent sends, and denies one
// that holds text where a name, an ID or a version belongs.
func TestRule(t *testing.T) {
	g := newGate(t, "")
	for _, tc := range []struct {
		name    string
		subject string
		change  func(*consolev1.ReportUsageSnapshotRequest)
		allowed bool
	}{
		{name: "the sample", allowed: true},
		{name: "a paused report", allowed: true, change: func(m *consolev1.ReportUsageSnapshotRequest) {
			m.ActivePreviewCount, m.ReadyPreviewCount, m.ProgressingPreviewCount, m.SleepingPreviewCount, m.FailedPreviewCount = 0, 0, 0, 0, 0
		}},
		{name: "no cluster", allowed: true, change: func(m *consolev1.ReportUsageSnapshotRequest) { m.Cluster = "" }},
		{name: "a new request ID", allowed: true, change: func(m *consolev1.ReportUsageSnapshotRequest) { m.RequestId = NewUUID() }},
		{name: "a development version", allowed: true, change: func(m *consolev1.ReportUsageSnapshotRequest) { m.AgentVersion = "v0.13.0-3-gabc1234+dirty" }},
		{name: "another subject", subject: "holos.console.other"},
		{name: "text in the name", change: func(m *consolev1.ReportUsageSnapshotRequest) { m.Name += " and more" }},
		{name: "a line after the name", change: func(m *consolev1.ReportUsageSnapshotRequest) { m.Name += "\nmore" }},
		{name: "text in the cluster", change: func(m *consolev1.ReportUsageSnapshotRequest) { m.Cluster = "my cluster" }},
		{name: "text in the request ID", change: func(m *consolev1.ReportUsageSnapshotRequest) { m.RequestId = "hello" }},
		{name: "text in the version", change: func(m *consolev1.ReportUsageSnapshotRequest) { m.AgentVersion = "v1 hello" }},
		{name: "a long version", change: func(m *consolev1.ReportUsageSnapshotRequest) { m.AgentVersion = strings.Repeat("a", 65) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := SampleReport()
			if tc.change != nil {
				tc.change(m)
			}
			subject := Subject
			if tc.subject != "" {
				subject = tc.subject
			}
			err := g.Check(subject, m)
			if tc.allowed && err != nil {
				t.Errorf("Check = %v, want nil", err)
			}
			if !tc.allowed && !errors.Is(err, allowlist.ErrDenied) {
				t.Errorf("Check = %v, want ErrDenied", err)
			}
		})
	}
}

// TestRuleNamesEveryField: the rule names each field of the report, and the
// sample sets each, so a field a later release of the API adds fails here
// until someone decides whether it may leave the cluster.
func TestRuleNamesEveryField(t *testing.T) {
	m := SampleReport().ProtoReflect()
	fds := m.Descriptor().Fields()
	for i := range fds.Len() {
		fd := fds.Get(i)
		if !strings.Contains(Rule, `"`+string(fd.Name())+`"`) {
			t.Errorf("Rule does not name %s, so a report that sets it is denied", fd.Name())
		}
		if !m.Has(fd) {
			t.Errorf("SampleReport does not set %s", fd.Name())
		}
		if fd.Kind() == protoreflect.StringKind && !strings.Contains(Rule, "message."+string(fd.Name())+".matches(") {
			t.Errorf("Rule does not hold the string %s to a form", fd.Name())
		}
	}
	if err := newGate(t, "").Check(Subject, proto.Clone(SampleReport())); err != nil {
		t.Error(err)
	}
}

// TestReadmeQuotesTheRule: the rule a reviewer reads is the one the agent
// applies.
func TestReadmeQuotesTheRule(t *testing.T) {
	b, err := os.ReadFile("../../README.md")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), "```\n"+Rule+"\n```") {
		t.Error("README.md does not quote usage.Rule")
	}
}
