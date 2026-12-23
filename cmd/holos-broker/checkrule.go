// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"io"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/broker"
)

// checkRuleCommand is the subcommand that tries a publishRule.
const checkRuleCommand = "check-rule"

// The exit codes of check-rule.
const (
	ruleAllows  = 0
	ruleDenies  = 1
	ruleInvalid = 2
)

const checkRuleUsage = `Usage: holos-broker check-rule EXPRESSION

Compiles EXPRESSION as the broker's publishRule and evaluates it on a sample
of each message the broker sends: a placement report, an answer, the claim
policy, a capability, the projects claimed in git and what a project made. It connects to nothing.

It exits 0 if the broker would send all of them, 1 if it would not send one,
and 2 if EXPRESSION is not valid or the command failed.
`

// checkRule runs check-rule with the arguments after its name, and returns
// its exit code.
func checkRule(args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		_, _ = io.WriteString(stdout, checkRuleUsage)
		return 0
	}
	if len(args) != 1 || strings.HasPrefix(args[0], "--") {
		_, _ = io.WriteString(stderr, checkRuleUsage)
		return ruleInvalid
	}
	gate, err := allowlist.New(broker.Publisher(), args[0], nil)
	if err == nil {
		err = gate.Invalid()
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "holos-broker %s: %v\n", checkRuleCommand, err)
		return ruleInvalid
	}
	code := ruleAllows
	for _, s := range broker.Samples() {
		_, _ = fmt.Fprintf(stdout, "subject: %s\nmessage:\n%s\n", s.Subject,
			protojson.MarshalOptions{Multiline: true, UseProtoNames: true}.Format(s.Message))
		if err := gate.Check(s.Subject, s.Message); err != nil {
			_, _ = fmt.Fprintf(stdout, "denied: %v\n\n", err)
			code = ruleDenies
			continue
		}
		_, _ = fmt.Fprint(stdout, "allowed: the broker would send this message\n\n")
	}
	return code
}
