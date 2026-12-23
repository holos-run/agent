// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/status"
)

func newGate(t *testing.T, publishRule string) *allowlist.Gate {
	t.Helper()
	g, err := allowlist.New(Publisher(), publishRule, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// TestRules: the base rules allow each sentence the broker says and each
// message as it sends it, and deny one that holds text of the cluster.
func TestRules(t *testing.T) {
	g := newGate(t, "")
	samples := Samples()
	for _, s := range samples {
		if err := g.Check(s.Subject, s.Message); err != nil {
			t.Errorf("the sample of %s: %v", s.Subject, err)
		}
		for _, other := range samples {
			if other.Subject != s.Subject && g.Check(other.Subject, s.Message) == nil {
				t.Errorf("the message of %s is allowed on %s", s.Subject, other.Subject)
			}
		}
	}

	placement := func(change func(*consolev1.PlacementReport)) proto.Message {
		m := proto.Clone(samples[0].Message).(*consolev1.PlacementReport)
		change(m)
		return m
	}
	answer := func(change func(*delegationv1.Answer)) proto.Message {
		m := proto.Clone(samples[1].Message).(*delegationv1.Answer)
		change(m)
		return m
	}
	policy := func(change func(*consolev1.ClaimPolicy)) proto.Message {
		m := proto.Clone(samples[2].Message).(*consolev1.ClaimPolicy)
		change(m)
		return m
	}
	gitProjects := func(change func(*consolev1.GitProjectsReport)) proto.Message {
		m := proto.Clone(samples[len(samples)-1].Message).(*consolev1.GitProjectsReport)
		change(m)
		return m
	}
	for _, w := range append([]string{""}, placementWords...) {
		if err := g.Check(delegation.PlacementReportSubject, placement(func(m *consolev1.PlacementReport) { m.Message = w })); err != nil {
			t.Errorf("a report that says %q: %v", w, err)
		}
	}
	for _, w := range append([]string{""}, answerWords...) {
		if err := g.Check(delegation.AnswerSubject, answer(func(m *delegationv1.Answer) { m.Message = w })); err != nil {
			t.Errorf("an answer that says %q: %v", w, err)
		}
	}

	for _, tc := range []struct {
		name    string
		subject string
		m       proto.Message
		allowed bool
	}{
		{"an answer to a record that does not verify", delegation.AnswerSubject, answer(func(m *delegationv1.Answer) {
			m.Object, m.OwnersGeneration, m.PlacementGeneration, m.Message = nil, 0, 0, wordsDropped
		}), true},
		{"an answer to an owner change", delegation.AnswerSubject, answer(func(m *delegationv1.Answer) {
			m.Object.ApiGroup, m.Object.Kind, m.Object.Name = "", "", ""
		}), true},
		{"a policy that allows nobody", delegation.ClaimPolicySubject, ClaimPolicy{Missing: true, Hold: DefaultHold}.Proto(), true},
		{"a policy of an address with a plus", delegation.ClaimPolicySubject, policy(func(m *consolev1.ClaimPolicy) { m.AllowedEmails = []string{"ann+holos@example.org"} }), true},

		{"an admission policy's text in a report", delegation.PlacementReportSubject, placement(func(m *consolev1.PlacementReport) { m.Message = "admission webhook denied it: secret" }), false},
		{"text after a sentence", delegation.PlacementReportSubject, placement(func(m *consolev1.PlacementReport) { m.Message = wordsReleased + ": more" }), false},
		{"an answer's sentence in a report", delegation.PlacementReportSubject, placement(func(m *consolev1.PlacementReport) { m.Message = wordsDropped }), false},
		{"text in the placement", delegation.PlacementReportSubject, placement(func(m *consolev1.PlacementReport) { m.Placement += "\nmore" }), false},
		{"text among the pending members", delegation.PlacementReportSubject, placement(func(m *consolev1.PlacementReport) { m.PendingMembers = append(m.PendingMembers, "a @ b") }), false},
		{"a long pending member", delegation.PlacementReportSubject, placement(func(m *consolev1.PlacementReport) { m.PendingMembers = []string{strings.Repeat("a", 254) + "@b"} }), false},
		{"text in an answer", delegation.AnswerSubject, answer(func(m *delegationv1.Answer) { m.Message = "namespaces is forbidden" }), false},
		{"text in the request ID", delegation.AnswerSubject, answer(func(m *delegationv1.Answer) { m.RequestId = "hello" }), false},
		{"text in the object's name", delegation.AnswerSubject, answer(func(m *delegationv1.Answer) { m.Object.Name = "hello there" }), false},
		{"text in the object's kind", delegation.AnswerSubject, answer(func(m *delegationv1.Answer) { m.Object.Kind = "a b" }), false},
		{"text in the object's project", delegation.AnswerSubject, answer(func(m *delegationv1.Answer) { m.Object.Project = "a b" }), false},
		{"text in a domain", delegation.ClaimPolicySubject, policy(func(m *consolev1.ClaimPolicy) { m.AllowedDomains = []string{"a b"} }), false},
		{"text in an address", delegation.ClaimPolicySubject, policy(func(m *consolev1.ClaimPolicy) { m.AllowedEmails = []string{"a b@example.com"} }), false},
		{"a policy with a name", delegation.ClaimPolicySubject, policy(func(m *consolev1.ClaimPolicy) { m.Name = "x" }), false},
		{"projects withheld", delegation.GitProjectsSubject, &consolev1.GitProjectsReport{Withheld: true}, true},
		{"projects in a report that withholds them", delegation.GitProjectsSubject, gitProjects(func(m *consolev1.GitProjectsReport) { m.Withheld = true }), false},
		{"text in a project's ID", delegation.GitProjectsSubject, gitProjects(func(m *consolev1.GitProjectsReport) { m.Projects[0].ProjectId = "a b" }), false},
		{"a long description of a project", delegation.GitProjectsSubject, gitProjects(func(m *consolev1.GitProjectsReport) { m.Projects[0].Description = strings.Repeat("a", 501) }), false},
		{"text among the owners", delegation.GitProjectsSubject, gitProjects(func(m *consolev1.GitProjectsReport) { m.Projects[0].Owners = []string{"a b@example.com"} }), false},
		{"text among the editors", delegation.GitProjectsSubject, gitProjects(func(m *consolev1.GitProjectsReport) { m.Projects[0].Editors = []string{"bob"} }), false},
		{"text among the viewers", delegation.GitProjectsSubject, gitProjects(func(m *consolev1.GitProjectsReport) { m.Projects[0].Viewers = []string{"a@b@c"} }), false},
		{"a message of another type", delegation.AnswerSubject, &consolev1.Placement{}, false},
	} {
		err := g.Check(tc.subject, tc.m)
		if tc.allowed && err != nil {
			t.Errorf("%s: %v, want allowed", tc.name, err)
		}
		if !tc.allowed && !errors.Is(err, allowlist.ErrDenied) {
			t.Errorf("%s: %v, want ErrDenied", tc.name, err)
		}
	}
}

// TestRulesNameEveryField: the rules name each field of each message, and
// the samples set each, so a field a later release of the API adds fails
// here until someone decides whether it may leave the cluster. The name of
// a claim policy is the one field the broker never sends.
func TestRulesNameEveryField(t *testing.T) {
	rules := Publisher().Rules
	for i, s := range Samples() {
		var check func(prefix string, m protoreflect.Message)
		check = func(prefix string, m protoreflect.Message) {
			fds := m.Descriptor().Fields()
			for j := range fds.Len() {
				fd := fds.Get(j)
				path := prefix + string(fd.Name())
				if s.Subject == delegation.ClaimPolicySubject && path == "name" {
					continue
				}
				if !strings.Contains(rules[i].Expression, `"`+path+`"`) {
					t.Errorf("the rule %s does not name %s", rules[i].Name, path)
				}
				// A report that withholds the projects has none, so one sample
				// cannot set both.
				if !m.Has(fd) && path != "withheld" {
					t.Errorf("the sample of %s does not set %s", s.Subject, path)
				}
				if fd.Kind() == protoreflect.StringKind && !strings.Contains(rules[i].Expression, "message."+path+".") && !strings.Contains(rules[i].Expression, "message."+path+" in [") {
					t.Errorf("the rule %s does not hold the string %s to a form", rules[i].Name, path)
				}
				if fd.Message() != nil && !fd.IsList() && fd.Message().ParentFile().Package() != "google.protobuf" {
					check(path+".", m.Get(fd).Message())
				}
			}
		}
		check("", s.Message.ProtoReflect())
	}
}

// TestWordsAreListed: each sentence of words.go is in the list of a rule,
// so none the broker says is denied.
func TestWordsAreListed(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "words.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, d := range f.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || g.Tok != token.CONST {
			continue
		}
		for _, s := range g.Specs {
			v := s.(*ast.ValueSpec)
			w, err := strconv.Unquote(v.Values[0].(*ast.BasicLit).Value)
			if err != nil {
				t.Fatal(err)
			}
			n++
			if !slices.Contains(placementWords, w) && !slices.Contains(answerWords, w) {
				t.Errorf("no rule allows %s", v.Names[0].Name)
			}
		}
	}
	if n != len(placementWords)+len(answerWords) {
		t.Errorf("words.go has %d sentences, and the rules list %d", n, len(placementWords)+len(answerWords))
	}
}

// TestDocQuotesTheRules: the rules a reviewer reads are the ones the broker
// applies.
func TestDocQuotesTheRules(t *testing.T) {
	b, err := os.ReadFile("../../docs/broker.md")
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range Publisher().Rules {
		if !strings.Contains(string(b), "```\n"+r.Expression+"\n```") {
			t.Errorf("docs/broker.md does not quote the rule %s:\n%s", r.Name, r.Expression)
		}
	}
}

// TestDeniedReport: a message the platform's publishRule denies is not
// sent, is no error, and sets Publishing; the others go out.
func TestDeniedReport(t *testing.T) {
	for _, tc := range []struct {
		name, rule string
		sent       int
		reason     status.Reason
	}{
		{"no rule", "", 3, Allowed},
		{"a rule that keeps the claim policy", `subject != "holos.console.broker.claimpolicy"`, 2, status.PublishDenied},
		{"a rule that cannot widen", "true", 3, Allowed},
		{"a rule that does not compile", "message.", 0, status.PublishRuleInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sub, cond := &fakeSubmitter{}, &conditions{}
			g := newGate(t, tc.rule)
			cond.Set(PublishingCondition(g))
			r := &Reporter{Submitter: sub, Gate: g, Conditions: cond}
			s := Samples()
			if err := errors.Join(
				r.ReportPlacement(s[0].Message.(*consolev1.PlacementReport)),
				r.Answer(s[1].Message.(*delegationv1.Answer)),
				r.ReportClaimPolicy(s[2].Message.(*consolev1.ClaimPolicy)),
			); err != nil {
				t.Fatal(err)
			}
			if len(sub.got) != tc.sent || g.Denied() != int64(3-tc.sent) {
				t.Errorf("sent %d and denied %d, want %d sent", len(sub.got), g.Denied(), tc.sent)
			}
			if c := cond.last(); c.Type != Publishing || c.Reason != tc.reason || (c.Status == status.True) != (tc.reason == Allowed) {
				t.Errorf("Publishing = %+v, want %s", c, tc.reason)
			}
		})
	}
}
