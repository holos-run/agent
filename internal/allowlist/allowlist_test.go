// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package allowlist

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

const subject = "holos.test"

type spool struct {
	payloads [][]byte
	err      error
}

func (s *spool) Submit(_, _ string, payload []byte) error {
	if s.err != nil {
		return s.err
	}
	s.payloads = append(s.payloads, payload)
	return nil
}

func message() *consolev1.ReportUsageSnapshotRequest {
	return &consolev1.ReportUsageSnapshotRequest{Name: "n", ActivePreviewCount: 3, ObserveTime: timestamppb.New(time.Unix(1, 0))}
}

func publisher(rules ...string) Publisher {
	p := Publisher{Name: "test", Messages: []proto.Message{&consolev1.ReportUsageSnapshotRequest{}}}
	for _, r := range rules {
		p.Rules = append(p.Rules, Rule{Name: "r", Expression: r})
	}
	return p
}

// TestGate: a message is published when one of the publisher's rules and
// the publishRule allow it, and not otherwise.
func TestGate(t *testing.T) {
	unknown := message()
	unknown.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
	named := `fields.all(f, f in ["name", "active_preview_count", "observe_time"])`

	for _, tc := range []struct {
		name        string
		rules       []string
		publishRule string
		message     proto.Message
		// want is the error, nil for a message that is published, and why a
		// part of its text.
		want error
		why  string
	}{
		{name: "a rule allows it", rules: []string{"true"}},
		{name: "no rules deny it", want: ErrDenied, why: "no rule of this release allows it"},
		{name: "no rule allows it", rules: []string{"false", `subject == "other"`}, want: ErrDenied, why: "with the fields active_preview_count, name, observe_time"},
		{name: "the second rule allows it", rules: []string{"false", `subject == "holos.test"`}},
		{name: "a rule reads the message", rules: []string{`message.active_preview_count == 3 && message.name == "n" && message.observe_time < timestamp("2000-01-01T00:00:00Z")`}},
		{name: "a rule that fails allows nothing", rules: []string{`message.active_preview_count / 0 == 1`}, want: ErrDenied, why: "the rule r failed: division by zero"},
		{name: "a rule that fails leaves the others", rules: []string{`message.active_preview_count / 0 == 1`, "true"}},
		{name: "every field is named", rules: []string{named}},
		{name: "a field is not named", rules: []string{`fields.all(f, f in ["name"])`}, want: ErrDenied},
		{name: "a field the type does not have", rules: []string{named}, message: unknown, want: ErrDenied, why: "(unknown)"},
		{name: "a message of another type", rules: []string{"true"}, message: &consolev1.PlacementReport{}, want: ErrDenied, why: "type"},
		{name: "no message", rules: []string{"true"}, message: (*consolev1.PlacementReport)(nil), want: ErrDenied},

		{name: "the publishRule allows it too", rules: []string{"true"}, publishRule: "message.active_preview_count < 10"},
		{name: "the publishRule narrows", rules: []string{"true"}, publishRule: "message.active_preview_count < 3", want: ErrDenied, why: "the publishRule does not allow it"},
		{name: "the publishRule cannot widen", rules: []string{"false"}, publishRule: "true", want: ErrDenied, why: "no rule of this release"},
		{name: "the publishRule fails", rules: []string{"true"}, publishRule: "fields[99] == ''", want: ErrDenied, why: "the publishRule failed"},
		{name: "the publishRule costs too much", rules: []string{"true"},
			publishRule: "[" + strings.Repeat("1,", 200) + "1].all(a, [" + strings.Repeat("1,", 200) + "1].all(b, [" + strings.Repeat("1,", 200) + "1].all(c, a == b && b == c)))",
			want:        ErrDenied, why: "cost limit"},

		{name: "not CEL", rules: []string{"true"}, publishRule: "message.", want: ErrRuleInvalid, why: "line 1, column 9: Syntax error"},
		{name: "white space", rules: []string{"true"}, publishRule: " ", want: ErrRuleInvalid},
		{name: "a field that does not exist", rules: []string{"true"}, publishRule: "true ||\n  message.nope == 1", want: ErrRuleInvalid, why: "line 2, column 10: undefined field 'nope'"},
		{name: "not a bool", rules: []string{"true"}, publishRule: "size(fields)", want: ErrRuleInvalid, why: "evaluates to int, not to a bool"},
		{name: "a bad regular expression", rules: []string{"true"}, publishRule: `message.name.matches("(")`, want: ErrRuleInvalid, why: "invalid matches argument"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var log bytes.Buffer
			l := logrus.New()
			l.SetOutput(&log)
			g, err := New(publisher(tc.rules...), tc.publishRule, logrus.NewEntry(l))
			if err != nil {
				t.Fatal(err)
			}
			if got := errors.Is(g.Invalid(), ErrRuleInvalid); got != (tc.want == ErrRuleInvalid) {
				t.Errorf("Invalid = %v", g.Invalid())
			}
			m := tc.message
			if m == nil {
				m = message()
			}
			s := &spool{}
			err = g.Publish(s, subject, "id-1", m)
			if tc.want == nil {
				if err != nil {
					t.Fatalf("Publish = %v", err)
				}
				var got consolev1.ReportUsageSnapshotRequest
				if len(s.payloads) != 1 || protojson.Unmarshal(s.payloads[0], &got) != nil || !proto.Equal(&got, m) {
					t.Errorf("submitted %s, want the message", s.payloads)
				}
				if g.Denied() != 0 || !strings.Contains(log.String(), "Published holos.test, message id-1") {
					t.Errorf("denied %d, logged %s", g.Denied(), log.String())
				}
				return
			}
			if !errors.Is(err, tc.want) || !strings.Contains(err.Error(), tc.why) {
				t.Errorf("Publish = %v, want %v with %q", err, tc.want, tc.why)
			}
			if strings.Contains(err.Error(), "\n") {
				t.Errorf("the error has more than one line: %q", err)
			}
			if len(s.payloads) != 0 {
				t.Errorf("submitted %s", s.payloads)
			}
			if g.Denied() != 1 || !strings.Contains(log.String(), "Did not publish holos.test, message id-1") {
				t.Errorf("denied %d, logged %s", g.Denied(), log.String())
			}
		})
	}
}

// TestNilGateDenies: code that publishes with no Gate publishes nothing.
func TestNilGateDenies(t *testing.T) {
	s := &spool{}
	for _, g := range []*Gate{nil, {}} {
		if err := g.Publish(s, subject, "id-1", message()); !errors.Is(err, ErrDenied) {
			t.Errorf("Publish = %v, want ErrDenied", err)
		}
	}
	if len(s.payloads) != 0 {
		t.Errorf("submitted %s", s.payloads)
	}
}

// TestSpoolFails: a message that could not be spooled is not a denied one.
func TestSpoolFails(t *testing.T) {
	g, err := New(publisher("true"), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	full := errors.New("the spool is full")
	err = g.Publish(&spool{err: full}, subject, "id-1", message())
	if !errors.Is(err, full) || errors.Is(err, ErrDenied) || g.Denied() != 0 {
		t.Errorf("Publish = %v, denied %d", err, g.Denied())
	}
}

// TestNewRefuses: a publisher whose own rules do not compile, or that names
// no message, is an error of the program.
func TestNewRefuses(t *testing.T) {
	if _, err := New(publisher("message.nope == 1"), "", nil); err == nil {
		t.Error("New took a rule that does not compile")
	}
	if _, err := New(Publisher{Name: "test"}, "", nil); err == nil {
		t.Error("New took a publisher with no message")
	}
}

// TestMoreThanOneMessage: with messages of more than one type, a rule
// tells them apart by subject.
func TestMoreThanOneMessage(t *testing.T) {
	g, err := New(Publisher{
		Name:     "test",
		Messages: []proto.Message{&consolev1.ReportUsageSnapshotRequest{}, &consolev1.PlacementReport{}},
		Rules: []Rule{
			{Name: "usage", Expression: `subject == "usage" && message.active_preview_count >= 0`},
			{Name: "placement", Expression: `subject == "placement" && message.placement != ""`},
		},
	}, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Check("usage", message()); err != nil {
		t.Error(err)
	}
	if err := g.Check("placement", &consolev1.PlacementReport{Placement: "p"}); err != nil {
		t.Error(err)
	}
	if err := g.Check("placement", message()); !errors.Is(err, ErrDenied) {
		t.Errorf("Check = %v, want ErrDenied", err)
	}
}

// TestFieldPaths: the paths reach into messages, lists and maps.
func TestFieldPaths(t *testing.T) {
	s, err := structpb.NewStruct(map[string]any{"secret": "x", "list": []any{1, true}})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"fields", "fields.list_value", "fields.list_value.values", "fields.list_value.values.bool_value", "fields.list_value.values.number_value", "fields.string_value"}
	if got := fieldPaths(s.ProtoReflect()); !slices.Equal(got, want) {
		t.Errorf("got %q, want %q", got, want)
	}
	d := &consolev1.ReportUsageSnapshotResponse{ReportInterval: durationpb.New(time.Second)}
	if got := fieldPaths(d.ProtoReflect()); !slices.Equal(got, []string{"report_interval"}) {
		t.Errorf("got %q, want the duration as one value", got)
	}
	d.ReportInterval.ProtoReflect().SetUnknown(protowire.AppendVarint(protowire.AppendTag(nil, 99, protowire.VarintType), 1))
	if got := fieldPaths(d.ProtoReflect()); !slices.Equal(got, []string{"report_interval", "report_interval.(unknown)"}) {
		t.Errorf("got %q, want the unknown field of the duration", got)
	}
}
