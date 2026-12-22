// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestCheckRule(t *testing.T) {
	for _, tc := range []struct {
		name  string
		args  []string
		stdin string
		code  int
		want  string
	}{
		{name: "allows", args: []string{"message.active_preview_count == 7"}, code: ruleAllows, want: "allowed"},
		{name: "denies", args: []string{"message.active_preview_count > 7"}, code: ruleDenies, want: "the publishRule does not allow it"},
		{name: "not valid", args: []string{"message.count > 7"}, code: ruleInvalid, want: "undefined field 'count'"},
		{name: "a report of one's own", args: []string{"--report", "-", "message.active_preview_count < 7"}, code: ruleAllows, want: "allowed",
			stdin: `{"name":"projects/web/placements/east/agents/a1","requestId":"0b6f1a52-5e1c-4c39-9d8e-0d4a8f3c2b71","agentVersion":"v1.0.0","activePreviewCount":1}`},
		{name: "a report the agent never sends", args: []string{"--report", "-", "true"}, stdin: `{"name":"hello"}`, code: ruleDenies, want: "no rule of this release allows it"},
		{name: "not a report", args: []string{"--report", "-", "true"}, stdin: `{"text":"hello"}`, code: ruleInvalid, want: "not a ReportUsageSnapshotRequest"},
		{name: "no file", args: []string{"--report", "missing.json", "true"}, code: ruleInvalid, want: "missing.json"},
		{name: "no expression", code: ruleInvalid, want: "Usage: holos-agent check-rule"},
		{name: "help", args: []string{"--help"}, want: "Usage: holos-agent check-rule"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if code := checkRule(tc.args, strings.NewReader(tc.stdin), &out, &out); code != tc.code {
				t.Errorf("exit code %d, want %d: %s", code, tc.code, out.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Errorf("got %s, want %q", out.String(), tc.want)
			}
		})
	}
}
