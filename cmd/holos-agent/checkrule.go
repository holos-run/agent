// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"google.golang.org/protobuf/encoding/protojson"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/usage"
)

// checkRuleCommand is the subcommand that tries a publishRule.
const checkRuleCommand = "check-rule"

// The exit codes of check-rule.
const (
	ruleAllows  = 0
	ruleDenies  = 1
	ruleInvalid = 2
)

const checkRuleUsage = `Usage: holos-agent check-rule [--report FILE] EXPRESSION

Compiles EXPRESSION as the publishRule of a HolosAgent and evaluates it on a
usage report: a sample, or the ReportUsageSnapshotRequest in protobuf JSON in
FILE, or on standard input if FILE is -. It connects to nothing.

It exits 0 if the agent would publish the report, 1 if it would not, and 2 if
EXPRESSION is not valid or the command failed.
`

// checkRule runs check-rule with the arguments after its name, and returns
// its exit code.
func checkRule(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(checkRuleCommand, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() { _, _ = io.WriteString(stderr, checkRuleUsage) }
	file := fs.String("report", "", "")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return ruleInvalid
	}
	if fs.NArg() != 1 {
		fs.Usage()
		return ruleInvalid
	}
	fail := func(err error) int {
		_, _ = fmt.Fprintf(stderr, "holos-agent %s: %v\n", checkRuleCommand, err)
		return ruleInvalid
	}

	report := usage.SampleReport()
	if *file != "" {
		b, err := readFile(*file, stdin)
		if err != nil {
			return fail(err)
		}
		report = &consolev1.ReportUsageSnapshotRequest{}
		if err := protojson.Unmarshal(b, report); err != nil {
			return fail(fmt.Errorf("%s is not a ReportUsageSnapshotRequest in protobuf JSON: %w", *file, err))
		}
	}
	gate, err := allowlist.New(usage.Publisher(), fs.Arg(0), nil)
	if err != nil {
		return fail(err)
	}
	if err := gate.Invalid(); err != nil {
		return fail(err)
	}
	_, _ = fmt.Fprintf(stdout, "subject: %s\nreport:\n%s\n", usage.Subject,
		protojson.MarshalOptions{Multiline: true, UseProtoNames: true}.Format(report))
	if err := gate.Check(usage.Subject, report); err != nil {
		_, _ = fmt.Fprintf(stdout, "denied: %v\n", err)
		return ruleDenies
	}
	_, _ = fmt.Fprintln(stdout, "allowed: the agent would publish this report")
	return ruleAllows
}

func readFile(name string, stdin io.Reader) ([]byte, error) {
	if name == "-" {
		return io.ReadAll(stdin)
	}
	return os.ReadFile(name)
}
