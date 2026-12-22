// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package usage

import (
	"context"
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/status"
)

type fakeStacks struct {
	counts Counts
	err    error
	calls  int
}

func (f *fakeStacks) Count(context.Context) (Counts, error) {
	f.calls++
	return f.counts, f.err
}

type fakeDirective struct {
	value []byte
	err   error
}

func (f *fakeDirective) Directive(context.Context) ([]byte, error) { return f.value, f.err }

type submitted struct {
	subject, id string
	payload     []byte
}

type fakeSubmitter struct {
	sent []submitted
	err  error
}

func (f *fakeSubmitter) Submit(subject, id string, payload []byte) error {
	if f.err != nil {
		return f.err
	}
	f.sent = append(f.sent, submitted{subject, id, payload})
	return nil
}

type fakeConditions struct{ last status.Condition }

func (f *fakeConditions) Set(c status.Condition) { f.last = c }

// directive returns a directive as the console writes it.
func directive(t *testing.T, mode consolev1.Agent_ReportingMode, interval time.Duration) []byte {
	t.Helper()
	m := &consolev1.ReportUsageSnapshotResponse{ReportingMode: mode}
	if interval != 0 {
		m.ReportInterval = durationpb.New(interval)
	}
	b, err := protojson.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type fixture struct {
	stacks *fakeStacks
	dir    *fakeDirective
	sub    *fakeSubmitter
	cond   *fakeConditions
	r      *Reporter
}

var observed = time.Date(2026, 12, 18, 6, 0, 0, 123456789, time.UTC)

func newFixture() *fixture {
	gate, err := allowlist.New(Publisher(), "", nil)
	if err != nil {
		panic(err)
	}
	f := &fixture{
		stacks: &fakeStacks{counts: Counts{Ready: 2, Progressing: 1, Sleeping: 3, Failed: 1}},
		dir:    &fakeDirective{},
		sub:    &fakeSubmitter{},
		cond:   &fakeConditions{},
	}
	log := logrus.New()
	log.SetOutput(os.Stderr)
	f.r = &Reporter{
		Identity: Identity{
			Name:    "projects/web/placements/dev-east/agents/0f8b",
			Cluster: "organizations/acme/clusters/dev-east",
			AgentID: "0f8b",
		},
		Version:    "v0.6.0",
		Stacks:     f.stacks,
		Directives: f.dir,
		Submitter:  f.sub,
		Gate:       gate,
		Conditions: f.cond,
		Log:        logrus.NewEntry(log),
		Now:        func() time.Time { return observed },
		NewID:      func() string { return "0b6f1a52-5e1c-4c39-9d8e-0d4a8f3c2b71" },
	}
	return f
}

// last returns the request the fixture's reporter submitted last.
func (f *fixture) last(t *testing.T) *consolev1.ReportUsageSnapshotRequest {
	t.Helper()
	if len(f.sub.sent) == 0 {
		t.Fatal("nothing submitted")
	}
	s := f.sub.sent[len(f.sub.sent)-1]
	if s.subject != "holos.console.usage" {
		t.Errorf("subject = %q, want holos.console.usage", s.subject)
	}
	var m consolev1.ReportUsageSnapshotRequest
	if err := protojson.Unmarshal(s.payload, &m); err != nil {
		t.Fatalf("the payload is not a ReportUsageSnapshotRequest in protobuf JSON: %v: %s", err, s.payload)
	}
	if s.id != m.GetRequestId() {
		t.Errorf("message ID = %q, want the request_id %q", s.id, m.GetRequestId())
	}
	return &m
}

func (f *fixture) wantCondition(t *testing.T, s status.ConditionStatus, r status.Reason) {
	t.Helper()
	if f.cond.last.Type != status.Reporting || f.cond.last.Status != s || f.cond.last.Reason != r {
		t.Errorf("condition = %s=%s/%s (%s), want Reporting=%s/%s", f.cond.last.Type, f.cond.last.Status, f.cond.last.Reason, f.cond.last.Message, s, r)
	}
}

// TestReportRequest: with no directive, the agent reports its counts with
// its name, cluster, version, a new request_id and the time it counted, and
// waits the default interval. Reporting is True once the report is spooled.
func TestReportRequest(t *testing.T) {
	f := newFixture()
	wait, stopped := f.r.Step(context.Background())
	if stopped {
		t.Fatal("stopped with no directive")
	}
	if wait != DefaultInterval {
		t.Errorf("wait = %s, want %s", wait, DefaultInterval)
	}
	m := f.last(t)
	want := &consolev1.ReportUsageSnapshotRequest{
		Name:                    "projects/web/placements/dev-east/agents/0f8b",
		Cluster:                 "organizations/acme/clusters/dev-east",
		RequestId:               "0b6f1a52-5e1c-4c39-9d8e-0d4a8f3c2b71",
		ActivePreviewCount:      7,
		ReadyPreviewCount:       2,
		ProgressingPreviewCount: 1,
		SleepingPreviewCount:    3,
		FailedPreviewCount:      1,
		AgentVersion:            "v0.6.0",
	}
	if !m.GetObserveTime().AsTime().Equal(observed) {
		t.Errorf("observe_time = %s, want %s", m.GetObserveTime().AsTime(), observed)
	}
	m.ObserveTime = nil
	if !proto.Equal(m, want) {
		t.Errorf("request = %v, want %v", m, want)
	}
	f.wantCondition(t, status.True, status.Reported)
	if !f.r.Reported() {
		t.Error("Reported is false after a report was spooled")
	}
}

// TestNewUUID: request IDs are lower case version 4 UUIDs, as the console
// requires, and differ.
func TestNewUUID(t *testing.T) {
	re := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	a, b := NewUUID(), NewUUID()
	if !re.MatchString(a) || !re.MatchString(b) {
		t.Errorf("NewUUID = %q, %q: not version 4 UUIDs in lower case", a, b)
	}
	if a == b {
		t.Error("NewUUID returned the same UUID twice")
	}
}

// TestDirectiveReport: a directive to report sets the interval, no shorter
// than MinInterval, and keeps it when a later one sets none.
func TestDirectiveReport(t *testing.T) {
	f := newFixture()
	f.dir.value = directive(t, consolev1.Agent_REPORTING_MODE_REPORT, 2*time.Minute)
	if wait, _ := f.r.Step(context.Background()); wait != 2*time.Minute {
		t.Errorf("wait = %s, want 2m", wait)
	}
	f.dir.value = directive(t, consolev1.Agent_REPORTING_MODE_UNSPECIFIED, 0)
	if wait, _ := f.r.Step(context.Background()); wait != 2*time.Minute {
		t.Errorf("wait after a directive with no interval = %s, want 2m", wait)
	}
	f.dir.value = directive(t, consolev1.Agent_REPORTING_MODE_REPORT, time.Second)
	if wait, _ := f.r.Step(context.Background()); wait != MinInterval {
		t.Errorf("wait after a 1s directive = %s, want %s", wait, MinInterval)
	}
	if len(f.sub.sent) != 3 || f.last(t).GetActivePreviewCount() != 7 {
		t.Errorf("sent %d reports, the last with %d previews; want 3, with 7", len(f.sub.sent), f.last(t).GetActivePreviewCount())
	}
	f.wantCondition(t, status.True, status.Reported)
}

// TestDirectivePause: a paused agent keeps checking in each interval with
// a report that carries no counts, does not count, and says Paused.
// Resuming reports the counts again.
func TestDirectivePause(t *testing.T) {
	f := newFixture()
	f.dir.value = directive(t, consolev1.Agent_REPORTING_MODE_PAUSE, time.Minute)
	for range 2 {
		wait, stopped := f.r.Step(context.Background())
		if stopped || wait != time.Minute {
			t.Fatalf("Step = %s, %v; want 1m, not stopped", wait, stopped)
		}
		m := f.last(t)
		if m.GetActivePreviewCount() != 0 || m.GetReadyPreviewCount() != 0 || m.GetProgressingPreviewCount() != 0 ||
			m.GetSleepingPreviewCount() != 0 || m.GetFailedPreviewCount() != 0 {
			t.Errorf("a paused report carries counts: %v", m)
		}
		if m.GetName() == "" || m.GetRequestId() == "" || m.GetObserveTime() == nil || m.GetAgentVersion() == "" {
			t.Errorf("a paused report lacks name, request_id, observe_time or agent_version: %v", m)
		}
		f.wantCondition(t, status.False, status.Paused)
	}
	if len(f.sub.sent) != 2 {
		t.Errorf("sent %d reports while paused, want 2: a paused agent must not go quiet", len(f.sub.sent))
	}
	if f.stacks.calls != 0 {
		t.Errorf("counted the Stacks %d times while paused", f.stacks.calls)
	}

	f.dir.value = directive(t, consolev1.Agent_REPORTING_MODE_REPORT, time.Minute)
	f.r.Step(context.Background())
	if f.last(t).GetActivePreviewCount() != 7 {
		t.Errorf("after resuming, active_preview_count = %d, want 7", f.last(t).GetActivePreviewCount())
	}
	f.wantCondition(t, status.True, status.Reported)
}

// TestDirectiveStop: a stopped agent sends nothing, says Stopped with a
// remedy that restarts the Pod, and Run stops reporting until the context
// ends, whatever later directives say.
func TestDirectiveStop(t *testing.T) {
	f := newFixture()
	f.dir.value = directive(t, consolev1.Agent_REPORTING_MODE_STOP, 0)
	ctx, cancel := context.WithCancel(context.Background())
	f.r.StartDelay = -1
	done := make(chan struct{})
	go func() {
		f.r.Run(ctx)
		close(done)
	}()
	// Run stays stopped until ctx ends.
	select {
	case <-done:
		t.Fatal("Run returned before its context ended")
	case <-time.After(100 * time.Millisecond):
	}
	cancel()
	<-done
	if len(f.sub.sent) != 0 {
		t.Errorf("a stopped agent sent %d reports", len(f.sub.sent))
	}
	f.wantCondition(t, status.False, status.Stopped)
	if r := status.Stopped.Remedy(); !regexp.MustCompile(`restart the Pod`).MatchString(r) {
		t.Errorf("the remedy of Stopped does not say to restart the Pod: %s", r)
	}
}

// TestStacksUnavailable: an agent that cannot count Stacks reports zeros
// and says StacksUnavailable.
func TestStacksUnavailable(t *testing.T) {
	f := newFixture()
	f.stacks.err = &UnavailableError{Err: errors.New("the cluster serves no Stack kind, api.holos.run/v1alpha1")}
	f.r.Step(context.Background())
	if m := f.last(t); m.GetActivePreviewCount() != 0 {
		t.Errorf("active_preview_count = %d, want 0", m.GetActivePreviewCount())
	}
	f.wantCondition(t, status.False, status.StacksUnavailable)
}

// TestStacksUnknown: when the counts are not known, for a reason other
// than a cluster with no Stacks, the agent skips the report rather than
// send zeros, and leaves Reporting as it was.
func TestStacksUnknown(t *testing.T) {
	f := newFixture()
	f.r.Step(context.Background())
	f.stacks.err = errors.New("discover api.holos.run/v1alpha1: connection refused")
	wait, stopped := f.r.Step(context.Background())
	if stopped || wait != DefaultInterval {
		t.Errorf("Step = %s, %v; want the default interval, not stopped", wait, stopped)
	}
	if len(f.sub.sent) != 1 {
		t.Errorf("sent %d reports, want 1: the second, whose counts are not known, is skipped", len(f.sub.sent))
	}
	f.wantCondition(t, status.True, status.Reported)
}

// TestDirectiveUnreadable: a directive that cannot be read, or is not a
// directive, leaves the last one in force.
func TestDirectiveUnreadable(t *testing.T) {
	f := newFixture()
	f.dir.value = directive(t, consolev1.Agent_REPORTING_MODE_PAUSE, time.Minute)
	f.r.Step(context.Background())
	f.dir.value = []byte("not json")
	f.r.Step(context.Background())
	f.dir.value, f.dir.err = nil, errors.New("no responders")
	f.r.Step(context.Background())
	if d := f.r.Directive(); d.Mode != Pause || d.Interval != time.Minute {
		t.Errorf("directive = %+v, want the pause of 1m", d)
	}
}

// TestSubmitFails: a spool that fails says SubmitFailed.
func TestSubmitFails(t *testing.T) {
	f := newFixture()
	f.sub.err = errors.New("spool is full")
	f.r.Step(context.Background())
	f.wantCondition(t, status.False, status.SubmitFailed)
	if f.r.Reported() {
		t.Error("Reported is true with nothing spooled")
	}
}

// TestPublishRule: a report the allowlist denies is not submitted, and
// Reporting says why. An invalid publishRule denies every report, a paused
// one too. The agent goes on at its interval.
func TestPublishRule(t *testing.T) {
	for _, tc := range []struct {
		name   string
		gate   *allowlist.Gate
		mode   consolev1.Agent_ReportingMode
		reason status.Reason
		why    string
	}{
		{name: "denies", gate: newGate(t, "message.active_preview_count < 7"), reason: status.PublishDenied, why: "the publishRule does not allow it"},
		{name: "not valid", gate: newGate(t, "message.nope"), reason: status.PublishRuleInvalid, why: "undefined field 'nope'"},
		{name: "not valid while paused", gate: newGate(t, "message.nope"), mode: consolev1.Agent_REPORTING_MODE_PAUSE, reason: status.PublishRuleInvalid},
		{name: "no gate", reason: status.PublishDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture()
			f.r.Gate = tc.gate
			f.dir.value = directive(t, tc.mode, time.Minute)
			if wait, stopped := f.r.Step(context.Background()); wait != time.Minute || stopped {
				t.Errorf("Step = %s, %v; want 1m, not stopped", wait, stopped)
			}
			if len(f.sub.sent) != 0 || f.r.Reported() {
				t.Errorf("sent %d reports", len(f.sub.sent))
			}
			f.wantCondition(t, status.False, tc.reason)
			if !strings.Contains(f.cond.last.Message, tc.why) {
				t.Errorf("message = %s, want %q", f.cond.last.Message, tc.why)
			}
		})
	}

	// A publishRule that allows some reports lets those through.
	f := newFixture()
	f.r.Gate = newGate(t, "message.active_preview_count < 7")
	f.r.Step(context.Background())
	f.stacks.counts = Counts{Ready: 1}
	f.r.Step(context.Background())
	if len(f.sub.sent) != 1 || f.last(t).GetActivePreviewCount() != 1 || f.r.Gate.Denied() != 1 {
		t.Errorf("sent %d reports and denied %d, want 1 and 1", len(f.sub.sent), f.r.Gate.Denied())
	}
	f.wantCondition(t, status.True, status.Reported)
}

// TestIdentityFromConfig names the agent from the keys enrollment writes.
func TestIdentityFromConfig(t *testing.T) {
	opts := map[string]string{
		"plugin.holos.agent_id":     "0f8b",
		"plugin.holos.organization": "acme",
		"plugin.holos.project":      "web",
		"plugin.holos.cluster":      "dev-east",
	}
	get := func(k string) string { return opts[k] }
	id, err := IdentityFromConfig(get)
	if err != nil {
		t.Fatal(err)
	}
	want := Identity{Name: "projects/web/placements/dev-east/agents/0f8b", Cluster: "organizations/acme/clusters/dev-east", AgentID: "0f8b"}
	if id != want {
		t.Errorf("identity = %+v, want %+v", id, want)
	}
	delete(opts, "plugin.holos.cluster")
	if _, err := IdentityFromConfig(get); !errors.Is(err, ErrNotPlaced) {
		t.Errorf("IdentityFromConfig with no cluster: err = %v, want ErrNotPlaced", err)
	}
	opts["plugin.holos.cluster"] = "dev-east"
	delete(opts, "plugin.holos.agent_id")
	if _, err := IdentityFromConfig(get); err == nil {
		t.Error("named an agent with no agent_id")
	}
	if DirectiveKey("0f8b") != "holos.console.agents.0f8b.directive" {
		t.Errorf("DirectiveKey = %s", DirectiveKey("0f8b"))
	}
}

// TestKVDirective reads the directive from a CONFIG bucket.
func TestKVDirective(t *testing.T) {
	ns, err := natsserver.NewServer(&natsserver.Options{Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	defer ns.Shutdown()
	if !ns.ReadyForConnections(5 * time.Second) {
		t.Fatal("nats server did not start")
	}
	nc, err := nats.Connect(ns.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	k := &KVDirective{JetStream: js, Key: DirectiveKey("0f8b")}
	if b, err := k.Directive(ctx); b != nil || err != nil {
		t.Fatalf("Directive with no bucket = %q, %v; want nil, nil", b, err)
	}
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: ConfigBucket, History: 1})
	if err != nil {
		t.Fatal(err)
	}
	if b, err := k.Directive(ctx); b != nil || err != nil {
		t.Fatalf("Directive with no key = %q, %v; want nil, nil", b, err)
	}
	want := directive(t, consolev1.Agent_REPORTING_MODE_PAUSE, 90*time.Second)
	if _, err := kv.Put(ctx, "holos.console.agents.0f8b.directive", want); err != nil {
		t.Fatal(err)
	}
	b, err := k.Directive(ctx)
	if err != nil || string(b) != string(want) {
		t.Fatalf("Directive = %q, %v; want %q", b, err, want)
	}
	d, err := ParseDirective(b)
	if err != nil || d != (Directive{Interval: 90 * time.Second, Mode: Pause}) {
		t.Errorf("ParseDirective = %+v, %v", d, err)
	}
}
