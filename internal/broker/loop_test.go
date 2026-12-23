// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/sirupsen/logrus"
	"github.com/sirupsen/logrus/hooks/test"

	"github.com/holos-run/agent/internal/status"
)

// siteInbox is the inbox prefix of the site's server's connection, as
// Choria makes it: <collective>.reply.<unique id>.
const siteInbox = "choria.reply.0f8b2c1e"

// sitePermissions are the permissions the site's own broker gives the
// connection of a server whose token allows streams and submission, as
// go-choria's setClaimsBasedServerPermissions sets them for the
// collective choria. The loop must work with these and no more.
func sitePermissions() *natsserver.Permissions {
	return &natsserver.Permissions{
		Publish: &natsserver.SubjectPermission{Allow: []string{
			"choria.lifecycle.>",
			"choria.machine.transition",
			"choria.machine.watcher.>",
			"choria.reply.>",
			"choria.broadcast.agent.registration",
			"choria.federation.choria.collective",
			"choria.submission.in.>",
			"$JS.API.STREAM.INFO.*",
			"$JS.API.STREAM.MSG.GET.*",
			"$JS.API.STREAM.MSG.DELETE.*",
			"$JS.API.DIRECT.GET.*",
			"$JS.API.DIRECT.GET.*.>",
			"$JS.API.CONSUMER.CREATE.*",
			"$JS.API.CONSUMER.CREATE.*.>",
			"$JS.API.CONSUMER.DURABLE.CREATE.*.*",
			"$JS.API.CONSUMER.INFO.*.*",
			"$JS.API.CONSUMER.MSG.NEXT.*.*",
			"$JS.ACK.>",
			"$JS.FC.>",
		}},
		Subscribe: &natsserver.SubjectPermission{Allow: []string{
			"choria.republish.>",
			"choria.broadcast.agent.>",
			"choria.node.site-test",
			siteInbox + ".>",
		}},
	}
}

// fixture is an embedded NATS server with JetStream, a connection that
// writes the bucket as Machine Room's copy does, and a connection with the
// site's server's permissions, which the loop reads with.
type fixture struct {
	srv   *natsserver.Server
	admin jetstream.JetStream
	site  jetstream.JetStream
	kv    jetstream.KeyValue
	conds *conditions
	log   *test.Hook
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	srv, err := natsserver.NewServer(&natsserver.Options{
		Host: "127.0.0.1", Port: -1, JetStream: true, StoreDir: t.TempDir(), NoSigs: true,
		Users: []*natsserver.User{
			{Username: "admin", Password: "admin"},
			{Username: "site", Password: "site", Permissions: sitePermissions()},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	go srv.Start()
	t.Cleanup(srv.Shutdown)
	if !srv.ReadyForConnections(5 * time.Second) {
		t.Fatal("nats server did not start")
	}
	connect := func(user string, opts ...nats.Option) jetstream.JetStream {
		nc, err := nats.Connect(srv.ClientURL(), append(opts, nats.UserInfo(user, user))...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(nc.Close)
		js, err := jetstream.New(nc)
		if err != nil {
			t.Fatal(err)
		}
		return js
	}
	f := &fixture{
		srv:   srv,
		admin: connect("admin"),
		site:  connect("site", nats.CustomInboxPrefix(siteInbox)),
		conds: &conditions{},
	}
	return f
}

// bucket makes the bucket, as Machine Room does when the site starts.
func (f *fixture) bucket(t *testing.T) {
	t.Helper()
	kv, err := f.admin.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{Bucket: ConfigBucket, History: 5})
	if err != nil {
		t.Fatal(err)
	}
	f.kv = kv
}

func (f *fixture) put(t *testing.T, key, value string) uint64 {
	t.Helper()
	rev, err := f.kv.PutString(t.Context(), key, value)
	if err != nil {
		t.Fatal(err)
	}
	return rev
}

// run starts a loop over the site's connection with the routes, and
// returns a function that stops it and waits for it.
func (f *fixture) run(t *testing.T, routes ...Route) func() {
	t.Helper()
	logger, hook := test.NewNullLogger()
	logger.SetLevel(logrus.DebugLevel)
	f.log = hook
	l := &Loop{
		JetStream:        f.site,
		Routes:           routes,
		Conditions:       f.conds,
		Log:              logrus.NewEntry(logger),
		PollInterval:     50 * time.Millisecond,
		RetryInterval:    50 * time.Millisecond,
		MaxRetryInterval: 200 * time.Millisecond,
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		l.Run(ctx)
		close(done)
	}()
	stop := func() {
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return stop
}

// conditions records the condition Records the loop sets.
type conditions struct {
	mu  sync.Mutex
	all []status.Condition
}

func (c *conditions) Set(cond status.Condition) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.all = append(c.all, cond)
}

func (c *conditions) last() status.Condition {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.all) == 0 {
		return status.Condition{}
	}
	return c.all[len(c.all)-1]
}

// recorder is a handler that records what it is handed, and fails while
// fail returns an error.
type recorder struct {
	mu   sync.Mutex
	got  []Record
	fail func(Record) error
}

func (r *recorder) Handle(_ context.Context, rec Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.got = append(r.got, rec)
	if r.fail != nil {
		return r.fail(rec)
	}
	return nil
}

func (r *recorder) records() []Record {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.got)
}

// eventually waits for cond, failing with what if it does not hold within
// 10 seconds.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (f *fixture) waitReason(t *testing.T, want status.Reason) status.Condition {
	t.Helper()
	eventually(t, "Records "+string(want), func() bool { return f.conds.last().Reason == want })
	return f.conds.last()
}

// TestLoopReadsEveryRecordAndEachChange: the loop reads the records the
// bucket holds when it starts, through the permissions of the site's
// server, routes each by its key's prefix, and reads each change after.
func TestLoopReadsEveryRecordAndEachChange(t *testing.T) {
	f := newFixture(t)
	f.bucket(t)
	r1 := f.put(t, "holos.console.placements.checkout", "claim-1")
	f.put(t, "holos.console.owners.checkout", "owners-1")

	placements := &recorder{}
	f.run(t, Route{Prefix: PlacementPrefix, Handler: placements})

	c := f.waitReason(t, UnknownRecordKind)
	if c.Status != status.False || !strings.Contains(c.Message, "owners (1)") || strings.Contains(c.Message, "placement") {
		t.Errorf("Records = %+v, want False naming owners alone", c)
	}
	if got := placements.records(); len(got) != 1 || got[0].Key != "holos.console.placements.checkout" || string(got[0].Value) != "claim-1" || got[0].Revision != r1 {
		t.Fatalf("the placement handler got %+v", got)
	}

	// A change of a key the loop routes reaches its handler, with the new
	// revision.
	r2 := f.put(t, "holos.console.placements.checkout", "claim-2")
	eventually(t, "the second claim", func() bool { return len(placements.records()) == 2 })
	if got := placements.records()[1]; string(got.Value) != "claim-2" || got.Revision != r2 {
		t.Errorf("the placement handler got %+v, want claim-2 at revision %d", got, r2)
	}
	// A new record of a kind no route matches is reported.
	f.put(t, "holos.console.delegations.checkout.example_com.Widget.w1", "env")
	eventually(t, "the delegation reported", func() bool {
		return strings.Contains(f.conds.last().Message, "delegation (1)")
	})
}

// TestLoopRestartReadsAgain: a loop that starts again reads every record
// again, and a handler that keys on what the record says sees the same
// revisions it saw before.
func TestLoopRestartReadsAgain(t *testing.T) {
	f := newFixture(t)
	f.bucket(t)
	rev := f.put(t, "holos.console.placements.checkout", "claim-1")

	first := &recorder{}
	stop := f.run(t, Route{Prefix: PlacementPrefix, Handler: first})
	f.waitReason(t, Handled)
	stop()

	second := &recorder{}
	f.run(t, Route{Prefix: PlacementPrefix, Handler: second})
	eventually(t, "the record read again", func() bool { return len(second.records()) == 1 })
	if got := second.records()[0]; got.Revision != rev || string(got.Value) != "claim-1" {
		t.Errorf("read again %+v, want claim-1 at revision %d", got, rev)
	}
	if c := f.waitReason(t, Handled); c.Status != status.True || !strings.Contains(c.Message, "1 record(s)") {
		t.Errorf("Records = %+v", c)
	}
}

// TestLoopMissingRecordIsNotARelease: a key the console deletes or purges
// reaches no handler, and the loop forgets it.
func TestLoopMissingRecordIsNotARelease(t *testing.T) {
	f := newFixture(t)
	f.bucket(t)
	f.put(t, "holos.console.placements.checkout", "claim-1")
	f.put(t, "holos.console.placements.billing", "claim-1")

	h := &recorder{}
	f.run(t, Route{Prefix: PlacementPrefix, Handler: h})
	eventually(t, "both records", func() bool { return len(h.records()) == 2 })

	if err := f.kv.Delete(t.Context(), "holos.console.placements.checkout"); err != nil {
		t.Fatal(err)
	}
	if err := f.kv.Purge(t.Context(), "holos.console.placements.billing"); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the loop forgot both keys", func() bool {
		return strings.Contains(f.conds.last().Message, "0 record(s)")
	})
	if n := len(h.records()); n != 2 {
		t.Errorf("the handler was called %d times, want 2: a missing record reaches no handler", n)
	}
	logged := false
	for _, e := range f.log.AllEntries() {
		if strings.Contains(e.Message, "does not read a missing record as a release") {
			logged = true
		}
	}
	if !logged {
		t.Error("the loop did not log that a missing record is not a release")
	}
}

// TestLoopRetriesAFailedHandler: a handler that fails is tried again with
// the record's newest value, Records says so meanwhile, and a record of a
// kind no handler knows is not tried again.
func TestLoopRetriesAFailedHandler(t *testing.T) {
	f := newFixture(t)
	f.bucket(t)
	f.put(t, "holos.console.placements.checkout", "claim-1")

	var mu sync.Mutex
	failing := true
	h := &recorder{fail: func(Record) error {
		mu.Lock()
		defer mu.Unlock()
		if failing {
			return errors.New("the API server did not answer")
		}
		return nil
	}}
	f.run(t, Route{Prefix: PlacementPrefix, Handler: h})

	c := f.waitReason(t, HandlerFailed)
	if c.Status != status.False || !strings.Contains(c.Message, "the API server did not answer") {
		t.Errorf("Records = %+v", c)
	}
	eventually(t, "a retry", func() bool { return len(h.records()) >= 3 })

	// A newer value replaces the one being tried again.
	f.put(t, "holos.console.placements.checkout", "claim-2")
	mu.Lock()
	failing = false
	mu.Unlock()
	f.waitReason(t, Handled)
	got := h.records()
	if last := got[len(got)-1]; string(last.Value) != "claim-2" {
		t.Errorf("the last record handled is %q, want claim-2", last.Value)
	}
	n := len(got)
	time.Sleep(300 * time.Millisecond)
	if len(h.records()) != n {
		t.Error("the loop tried again a record its handler acted on")
	}
}

// TestLoopUnknownIsNotRetried: a record no route matches goes to
// ReportUnknown once for each value, is logged once, and names its kind.
func TestLoopUnknownIsNotRetried(t *testing.T) {
	f := newFixture(t)
	f.bucket(t)
	f.put(t, "holos.console.broker.update", "directive-1")
	f.put(t, "machines", "products")

	calls := 0
	var mu sync.Mutex
	l := &Loop{JetStream: f.site, Conditions: f.conds, RetryInterval: 10 * time.Millisecond,
		Unknown: HandlerFunc(func(ctx context.Context, r Record) error {
			mu.Lock()
			calls++
			mu.Unlock()
			return ReportUnknown(ctx, r)
		})}
	logger, hook := test.NewNullLogger()
	l.Log = logrus.NewEntry(logger)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { l.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	c := f.waitReason(t, UnknownRecordKind)
	if !strings.Contains(c.Message, "emergency-update (1), other (1)") {
		t.Errorf("Records = %+v", c)
	}
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	if calls != 2 {
		t.Errorf("the unknown handler was called %d times, want 2", calls)
	}
	mu.Unlock()

	// A record signed again is read again, and not logged again.
	f.put(t, "holos.console.broker.update", "directive-1")
	eventually(t, "the record read again", func() bool { mu.Lock(); defer mu.Unlock(); return calls == 3 })
	warned := 0
	for _, e := range hook.AllEntries() {
		if e.Level == logrus.WarnLevel && strings.Contains(e.Message, "holos.console.broker.update") {
			warned++
		}
	}
	if warned != 1 {
		t.Errorf("logged the unknown record %d times, want once", warned)
	}
}

// TestLoopWaitsForTheBucket: before Machine Room makes the bucket, the
// loop says so and waits.
func TestLoopWaitsForTheBucket(t *testing.T) {
	f := newFixture(t)
	h := &recorder{}
	f.run(t, Route{Prefix: PlacementPrefix, Handler: h})
	c := f.waitReason(t, BucketUnavailable)
	if c.Status != status.Unknown || !strings.Contains(c.Message, "waiting for Machine Room") {
		t.Errorf("Records = %+v", c)
	}
	f.bucket(t)
	f.waitReason(t, Handled)
	f.put(t, "holos.console.placements.checkout", "claim-1")
	eventually(t, "the claim", func() bool { return len(h.records()) == 1 })
}

// TestLoopLongestPrefixWins: of two routes that match a key, the one with
// the longer prefix handles it.
func TestLoopLongestPrefixWins(t *testing.T) {
	short, long := &recorder{}, &recorder{}
	l := &Loop{Routes: []Route{{Prefix: "holos.console.", Handler: short}, {Prefix: PlacementPrefix, Handler: long}}}
	if err := l.handler("holos.console.placements.x").Handle(t.Context(), Record{}); err != nil {
		t.Fatal(err)
	}
	if len(long.records()) != 1 || len(short.records()) != 0 {
		t.Errorf("long %d, short %d; want the longer prefix", len(long.records()), len(short.records()))
	}
	err := (&Loop{}).handler("x").Handle(t.Context(), Record{Key: "x"})
	if !errors.Is(err, ErrUnknownKind) {
		t.Errorf("a loop with no Unknown handed x to %v, want ReportUnknown", err)
	}
}

func TestKindOf(t *testing.T) {
	for key, want := range map[string]string{
		"holos.console.placements.checkout":                       KindPlacement,
		"holos.console.owners.checkout":                           KindOwners,
		"holos.console.delegations.checkout.example_com.Widget.w": KindDelegation,
		"holos.console.broker.update":                             KindEmergencyUpdate,
		"holos.console.broker.renewal":                            KindRenewal,
		"holos.console.broker.update.x":                           KindOther,
		"machines":                                                KindOther,
	} {
		if got := KindOf(key); got != want {
			t.Errorf("KindOf(%s) = %s, want %s", key, got, want)
		}
	}
	err := ReportUnknown(t.Context(), Record{Key: "holos.console.owners.checkout"})
	if !errors.Is(err, ErrUnknownKind) || !strings.Contains(err.Error(), fmt.Sprintf("kind %s", KindOwners)) {
		t.Errorf("ReportUnknown = %v", err)
	}
}

// TestLoopRewatchDoesNotRetryAGoneRecord: a record whose handler failed,
// and which left the bucket while no watch ran, is not tried again when
// the loop watches again: a missing record reaches no handler.
func TestLoopRewatchDoesNotRetryAGoneRecord(t *testing.T) {
	f := newFixture(t)
	f.bucket(t)
	const k = "holos.console.placements.gone"
	f.put(t, k, "claim-1")
	now := time.Now()
	var afterPurge bool
	var goneHandled int
	h := HandlerFunc(func(_ context.Context, r Record) error {
		if r.Key == k {
			if afterPurge {
				goneHandled++
			}
			return errors.New("fails")
		}
		time.Sleep(5 * time.Millisecond)
		return nil
	})
	logger, _ := test.NewNullLogger()
	l := &Loop{JetStream: f.site, Routes: []Route{{Prefix: PlacementPrefix, Handler: h}}, Conditions: f.conds,
		Log: logrus.NewEntry(logger), RetryInterval: time.Hour, MaxRetryInterval: time.Hour, Now: func() time.Time { return now }}
	kv, err := f.site.KeyValue(t.Context(), ConfigBucket)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error)
	go func() { done <- l.watch(ctx, kv) }()
	f.waitReason(t, HandlerFailed)
	cancel()
	<-done
	// the key leaves the bucket entirely while no watch runs
	s, err := f.admin.Stream(t.Context(), "KV_"+ConfigBucket)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Purge(t.Context(), jetstream.WithPurgeSubject("$KV."+ConfigBucket+"."+k)); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 12; i++ {
		f.put(t, fmt.Sprintf("holos.console.placements.a%d", i), "x")
	}
	afterPurge = true
	now = now.Add(2 * time.Hour)
	ctx2, cancel2 := context.WithCancel(t.Context())
	go func() { done <- l.watch(ctx2, kv) }()
	f.waitReason(t, Handled)
	cancel2()
	<-done
	if goneHandled > 0 {
		t.Errorf("a record missing from the bucket was handed to its handler %d time(s) on the re-watch", goneHandled)
	}
}

// TestLoopApart: a route that is Apart waits without holding up the others, and
// its failures are not in the condition Records.
func TestLoopApart(t *testing.T) {
	f := newFixture(t)
	f.bucket(t)
	f.put(t, FormPrefix+"checkout.slow", "1")
	release, started := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	forms := HandlerFunc(func(context.Context, Record) error {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		return errors.New("away")
	})
	placements := &recorder{}
	f.run(t, Route{Prefix: PlacementPrefix, Handler: placements}, Route{Prefix: FormPrefix, Handler: forms, Apart: true})
	<-started
	f.put(t, PlacementPrefix+"checkout", "claim-1")
	eventually(t, "the claim while the form waits", func() bool { return len(placements.records()) == 1 })
	close(release)
	eventually(t, "the form tried again", func() bool { return calls.Load() >= 3 })
	f.waitReason(t, Handled)
	f.conds.mu.Lock()
	defer f.conds.mu.Unlock()
	for _, c := range f.conds.all {
		if c.Reason == HandlerFailed || c.Reason == UnknownRecordKind {
			t.Errorf("Records = %+v", c)
		}
	}
}
