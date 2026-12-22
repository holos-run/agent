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
		name string
		args []string
		code int
		want string
	}{
		{"allows", []string{`size(fields) > 0`}, ruleAllows, "allowed"},
		{"keeps the claim policy", []string{`subject != "holos.console.broker.claimpolicy"`}, ruleDenies, "the publishRule does not allow it"},
		{"names a field one message lacks", []string{`message.placement != ""`}, ruleDenies, "the publishRule failed"},
		{"not valid", []string{"message."}, ruleInvalid, "Syntax error"},
		{"no expression", nil, ruleInvalid, "Usage: holos-broker check-rule"},
		{"an option", []string{"--report"}, ruleInvalid, "Usage: holos-broker check-rule"},
		{"help", []string{"--help"}, ruleAllows, "Usage: holos-broker check-rule"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			if code := checkRule(tc.args, &out, &out); code != tc.code {
				t.Errorf("exit code %d, want %d: %s", code, tc.code, out.String())
			}
			if !strings.Contains(out.String(), tc.want) {
				t.Errorf("got %s, want %q", out.String(), tc.want)
			}
		})
	}
}
