// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package broker is the broker's own work: a loop over the records the
// console writes to the broker's bucket, the handlers that act on them,
// and the reports the broker sends back.
//
// The console writes each record to the broker's CONFIG bucket on the hub,
// and Machine Room copies the bucket down to the site. The copy starts
// again from the first record at each start of the site, and the console
// signs every record again about every 3 minutes, so the loop reads one
// record many times. Every handler is idempotent: it compares the counter
// the record carries, such as a placement's placement_generation, with
// the one it holds, and a record it has acted on already changes nothing.
//
// A record the console deletes from the bucket is not a release or a
// delete. The console releases a placement with a release record, and
// deletes the key only once the placement is DELETED. The loop never calls
// a handler for a key that is missing.
package broker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/sirupsen/logrus"

	"github.com/holos-run/agent/internal/status"
)

// ConfigBucket is the key-value bucket Machine Room copies down from the
// hub to the site, where the console writes the broker's records.
const ConfigBucket = "CONFIG"

// The intervals of a Loop when its own are not set.
const (
	// DefaultPollInterval is how often the loop looks for the bucket
	// while Machine Room has not made it.
	DefaultPollInterval = 10 * time.Second
	// DefaultRetryInterval is the first wait before a record whose
	// handler failed is handled again. Each failure in a row doubles it,
	// up to DefaultMaxRetryInterval.
	DefaultRetryInterval    = 5 * time.Second
	DefaultMaxRetryInterval = 5 * time.Minute
	// ApartMaxRetryInterval is the longest wait of a route that is Apart, whose
	// records live for minutes.
	ApartMaxRetryInterval = 30 * time.Second
)

// Record is the value of one key of the bucket.
type Record struct {
	// Key is the record's key, such as holos.console.placements.checkout.
	Key string
	// Value is the record as the console wrote it.
	Value []byte
	// Revision is the bucket's sequence of the value. A value the console
	// writes again, such as a record it signed again, has a new revision.
	Revision uint64
}

// Handler acts on the records of one kind.
//
// The loop calls Handle once for each new value of a key, again after a
// start, and again after Handle returned an error other than one wrapping
// ErrUnknownKind. So Handle must be idempotent: it keys what it does on
// the counter the record carries, not on the revision. It returns an
// error only for a failure that may pass, such as an API server that does
// not answer. A record it refuses, it answers to the console, and returns
// nil.
type Handler interface {
	Handle(ctx context.Context, r Record) error
}

// HandlerFunc is a function that is a Handler.
type HandlerFunc func(ctx context.Context, r Record) error

// Handle calls f.
func (f HandlerFunc) Handle(ctx context.Context, r Record) error { return f(ctx, r) }

// ErrUnknownKind is what a handler returns for a record of a kind it does
// not act on. The loop says so in its log and in the condition Records,
// and does not try the record again until its value changes.
var ErrUnknownKind = errors.New("no handler for the record's kind")

// Route sends the records whose keys start with Prefix to Handler.
type Route struct {
	Prefix  string
	Handler Handler
	// Apart gives the records of the route a loop of their own, so that a
	// handler that waits holds up no other record. Its failures are in the log,
	// and not in the condition Records.
	Apart bool
}

// Conditions are where the loop sets the condition Records.
// *status.Writer is one.
type Conditions interface {
	Set(status.Condition)
}

// Loop reads every record of the broker's bucket, at its start and at
// each change, and hands each to the handler of its route, or to Unknown.
type Loop struct {
	// JetStream is the JetStream of the site's own broker, which holds the
	// site's copy of the bucket.
	JetStream jetstream.JetStream
	// Routes are the handlers of the kinds of record the broker acts on.
	// The longest prefix that matches a key wins.
	Routes []Route
	// Unknown handles a record no route matches. ReportUnknown if nil.
	Unknown Handler
	// Conditions is where the loop sets Records. With none, it only logs.
	Conditions Conditions
	Log        *logrus.Entry

	// PollInterval, RetryInterval and MaxRetryInterval are the package's
	// defaults if not positive.
	PollInterval     time.Duration
	RetryInterval    time.Duration
	MaxRetryInterval time.Duration
	// Now returns the time. time.Now if nil.
	Now func() time.Time

	// keys holds what the loop knows of each key in the bucket. Only Run's
	// goroutine touches it.
	keys     map[string]*keyState
	caughtUp bool
	// apart is set on the loop of a route that is Apart: its prefix, the only
	// one that the loop reads.
	apart string
}

// outcome is what became of a key's newest record.
type outcome int

const (
	handled outcome = iota
	unknown
	failed
)

// keyState is what the loop knows of one key.
type keyState struct {
	rec     Record
	outcome outcome
	err     error
	// current is false from the start of a watch until the watch reads
	// the key again, so the loop never tries again a record that may be
	// gone or replaced since the last watch.
	current bool
	// retryAt and backoff are set while the outcome is failed.
	retryAt time.Time
	backoff time.Duration
}

// errWatchEnded is the error of a watch whose updates stopped.
var errWatchEnded = errors.New("the watch of the bucket ended")

// Run reads the bucket until ctx ends. It waits for the bucket while
// Machine Room has not made it, and watches it again, from its first
// record, if the watch ends.
func (l *Loop) Run(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, r := range l.Routes {
		if r.Apart && l.apart == "" {
			own := &Loop{JetStream: l.JetStream, Routes: []Route{r}, Log: l.Log, Now: l.Now, apart: r.Prefix,
				PollInterval: l.PollInterval, RetryInterval: l.RetryInterval, MaxRetryInterval: min(positive(l.MaxRetryInterval, DefaultMaxRetryInterval), ApartMaxRetryInterval)}
			wg.Go(func() { own.Run(ctx) })
		}
	}
	for {
		kv, err := l.open(ctx)
		if err != nil {
			return
		}
		err = l.watch(ctx, kv)
		if ctx.Err() != nil {
			return
		}
		l.setCondition(status.Condition{Type: Records, Status: status.Unknown, Reason: BucketUnavailable,
			Message: fmt.Sprintf("the watch of the bucket %s ended, reading it again: %v", ConfigBucket, err)})
		if sleep(ctx, l.pollInterval()) != nil {
			return
		}
	}
}

// open returns the bucket, waiting while it does not exist. It returns an
// error only when ctx ends.
func (l *Loop) open(ctx context.Context) (jetstream.KeyValue, error) {
	for {
		kv, err := l.JetStream.KeyValue(ctx, ConfigBucket)
		if err == nil {
			return kv, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		msg := fmt.Sprintf("waiting for Machine Room to copy the bucket %s down from the hub", ConfigBucket)
		if !errors.Is(err, jetstream.ErrBucketNotFound) {
			msg = fmt.Sprintf("could not open the bucket %s, will try again: %v", ConfigBucket, err)
		}
		l.setCondition(status.Condition{Type: Records, Status: status.Unknown, Reason: BucketUnavailable, Message: msg})
		if err := sleep(ctx, l.pollInterval()); err != nil {
			return nil, err
		}
	}
}

// watch reads every record of kv, then each change, until ctx ends or the
// watch ends.
func (l *Loop) watch(ctx context.Context, kv jetstream.KeyValue) error {
	// The watch ends with ctx, which stops it. The loop does not stop it
	// itself: stopping deletes the watch's consumer, which the site's
	// server may not do, so the request would wait for its timeout. The
	// site's broker removes the idle consumer on its own.
	w, err := kv.Watch(ctx, l.apart+">")
	if err != nil {
		return fmt.Errorf("watch the bucket %s: %w", ConfigBucket, err)
	}
	if l.keys == nil {
		l.keys = map[string]*keyState{}
	}
	// A watch again reads every key again; a key that is gone meanwhile
	// is forgotten once the watch caught up.
	l.caughtUp = false
	for _, ks := range l.keys {
		ks.current = false
	}
	seen := map[string]bool{}
	retry := time.NewTimer(time.Hour)
	retry.Stop()
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case e, ok := <-w.Updates():
			if !ok {
				return errWatchEnded
			}
			if e == nil {
				// Every record the bucket held when the watch began has
				// been read.
				for key := range l.keys {
					if !seen[key] {
						l.forget(key)
					}
				}
				l.caughtUp = true
				l.Log.Infof("Read the bucket %s: %d record(s)", ConfigBucket, len(l.keys))
			} else {
				seen[e.Key()] = true
				l.receive(ctx, e)
			}
		case <-retry.C:
			l.retryDue(ctx)
		}
		if l.caughtUp {
			l.report()
		}
		l.resetRetry(retry)
	}
}

// receive acts on one entry of the watch.
func (l *Loop) receive(ctx context.Context, e jetstream.KeyValueEntry) {
	key := e.Key()
	if r := l.route(key); r != nil && r.Apart && l.apart == "" {
		return
	}
	switch e.Operation() {
	case jetstream.KeyValueDelete, jetstream.KeyValuePurge:
		l.forget(key)
		return
	}
	rec := Record{Key: key, Value: e.Value(), Revision: e.Revision()}
	if ks, ok := l.keys[key]; ok && ks.rec.Revision == rec.Revision && ks.outcome != failed {
		// A watch again reads a value the loop handled already.
		ks.current = true
		return
	}
	l.handle(ctx, rec)
}

// forget drops a key the bucket no longer holds. It calls no handler: a
// missing record is not a release or a delete.
func (l *Loop) forget(key string) {
	if _, ok := l.keys[key]; !ok {
		return
	}
	delete(l.keys, key)
	l.Log.Infof("The record %s is no longer in the bucket %s; the broker does not read a missing record as a release or a delete", key, ConfigBucket)
}

// handle hands rec to its handler and records the outcome.
func (l *Loop) handle(ctx context.Context, rec Record) {
	ks, ok := l.keys[rec.Key]
	if !ok {
		ks = &keyState{}
		l.keys[rec.Key] = ks
	}
	prev := ks.outcome
	if ks.rec.Revision != rec.Revision {
		// A new value starts its own backoff.
		ks.backoff = 0
	}
	ks.rec, ks.current = rec, true
	err := l.handler(rec.Key).Handle(ctx, rec)
	ks.err = err
	switch {
	case err == nil:
		ks.outcome, ks.backoff, ks.retryAt = handled, 0, time.Time{}
	case errors.Is(err, ErrUnknownKind):
		ks.outcome, ks.backoff, ks.retryAt = unknown, 0, time.Time{}
		if !ok || prev != unknown {
			l.Log.WithField("key", rec.Key).Warnf("Not acting on the record %s: %v", rec.Key, err)
		}
	default:
		ks.outcome = failed
		ks.backoff = min(max(2*ks.backoff, positive(l.RetryInterval, DefaultRetryInterval)),
			positive(l.MaxRetryInterval, DefaultMaxRetryInterval))
		ks.retryAt = l.now().Add(ks.backoff)
		l.Log.WithField("key", rec.Key).Warnf("Could not act on the record %s, will try again in %s: %v", rec.Key, ks.backoff, err)
	}
}

// handler returns the handler of the route whose prefix is the longest
// that matches key, or Unknown.
func (l *Loop) handler(key string) Handler {
	if r := l.route(key); r != nil {
		return r.Handler
	}
	if l.Unknown != nil {
		return l.Unknown
	}
	return HandlerFunc(ReportUnknown)
}

// route returns the route whose prefix is the longest that matches key, or nil.
func (l *Loop) route(key string) *Route {
	var best *Route
	for i := range l.Routes {
		r := &l.Routes[i]
		if strings.HasPrefix(key, r.Prefix) && (best == nil || len(r.Prefix) > len(best.Prefix)) {
			best = r
		}
	}
	return best
}

// retryDue handles again each record whose handler failed and whose wait
// ended.
func (l *Loop) retryDue(ctx context.Context) {
	now := l.now()
	var due []string
	for key, ks := range l.keys {
		if ks.outcome == failed && ks.current && !now.Before(ks.retryAt) {
			due = append(due, key)
		}
	}
	sort.Strings(due)
	for _, key := range due {
		l.handle(ctx, l.keys[key].rec)
	}
}

// resetRetry sets t to fire when the first failed record is due.
func (l *Loop) resetRetry(t *time.Timer) {
	var next time.Time
	for _, ks := range l.keys {
		if ks.outcome == failed && ks.current && (next.IsZero() || ks.retryAt.Before(next)) {
			next = ks.retryAt
		}
	}
	t.Stop()
	if !next.IsZero() {
		t.Reset(max(next.Sub(l.now()), 0))
	}
}

// report sets Records from the outcome of every key.
func (l *Loop) report() {
	var failedKeys []string
	unknownKinds := map[string]int{}
	for key, ks := range l.keys {
		switch ks.outcome {
		case failed:
			failedKeys = append(failedKeys, key)
		case unknown:
			unknownKinds[KindOf(key)]++
		}
	}
	switch {
	case len(failedKeys) > 0:
		sort.Strings(failedKeys)
		first := l.keys[failedKeys[0]]
		l.setCondition(status.Condition{Type: Records, Status: status.False, Reason: HandlerFailed,
			Message: fmt.Sprintf("could not act on %d record(s), trying again; %s: %v", len(failedKeys), failedKeys[0], first.err)})
	case len(unknownKinds) > 0:
		kinds := make([]string, 0, len(unknownKinds))
		for k, n := range unknownKinds {
			kinds = append(kinds, fmt.Sprintf("%s (%d)", k, n))
		}
		slices.Sort(kinds)
		l.setCondition(status.Condition{Type: Records, Status: status.False, Reason: UnknownRecordKind,
			Message: "this release of the broker does not act on records of the kinds " + strings.Join(kinds, ", ")})
	default:
		l.setCondition(status.Condition{Type: Records, Status: status.True, Reason: Handled,
			Message: fmt.Sprintf("acted on every record of the bucket %s: %d record(s)", ConfigBucket, len(l.keys))})
	}
}

func (l *Loop) setCondition(c status.Condition) {
	if l.apart != "" {
		return
	}
	if l.Conditions != nil {
		l.Conditions.Set(c)
		return
	}
	l.Log.WithField("condition", c.Type).Infof("%s: %s", c.Reason, c.Message)
}

func (l *Loop) pollInterval() time.Duration {
	return positive(l.PollInterval, DefaultPollInterval)
}

func (l *Loop) now() time.Time {
	if l.Now != nil {
		return l.Now()
	}
	return time.Now()
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func positive(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}
