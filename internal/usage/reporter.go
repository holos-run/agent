// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

// Package usage counts the previews of the agent's namespace and reports
// them to the Holos console: the agent's one product.
//
// Each interval the Reporter reads its directive from the site's copy of
// the CONFIG bucket, counts the namespace's Stacks, and submits a
// ReportUsageSnapshotRequest in protobuf JSON as the Machine Room
// submission holos.console.usage. Machine Room's spool and its SUBMIT
// stream hold the report until the hub takes it. The console writes the
// directive back: the interval, and whether to report, pause or stop.
package usage

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/timestamppb"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/status"
	"github.com/holos-run/agent/internal/uplink"
)

// The intervals of the Reporter.
const (
	// DefaultInterval is how long the agent waits between reports until a
	// directive says otherwise. It is the console's own default.
	DefaultInterval = 5 * time.Minute
	// MinInterval is the shortest interval the agent takes from a
	// directive, the shortest the console asks for.
	MinInterval = 30 * time.Second
	// DefaultStartDelay is how long the agent waits before its first
	// report, so Machine Room can copy the CONFIG bucket, and a directive
	// that pauses or stops the agent, down to the site first.
	DefaultStartDelay = 10 * time.Second
)

// Identity names the agent in its reports.
type Identity struct {
	// Name is the agent's resource name,
	// projects/{project}/placements/{cluster}/agents/{agent}.
	Name string
	// Cluster is organizations/{organization}/clusters/{cluster}, or
	// empty when the configuration names no organization.
	Cluster string
	// AgentID is the last part of Name.
	AgentID string
}

// The keys of Machine Room's configuration file that enrollment writes,
// from the provisioning helper's reply.
const (
	agentIDKey      = uplink.AgentIDKey
	organizationKey = uplink.OrganizationKey
	projectKey      = uplink.ProjectKey
	clusterKey      = uplink.ClusterKey
)

// ErrNotPlaced is the error of IdentityFromConfig for a configuration that
// names no cluster: the site enrolled before the console wrote one, and
// the hub drops a report that does not name the agent's placement.
var ErrNotPlaced = errors.New("the configuration names no plugin.holos.cluster, so the agent's placement is not known and the hub would drop its reports")

// IdentityFromConfig returns the agent's identity from the options of
// Machine Room's configuration file, which option returns, or "" for a
// key the file does not hold. Without a cluster it returns ErrNotPlaced.
func IdentityFromConfig(option func(key string) string) (Identity, error) {
	agentID, project := option(agentIDKey), option(projectKey)
	org, cluster := option(organizationKey), option(clusterKey)
	for _, kv := range [][2]string{{agentIDKey, agentID}, {projectKey, project}, {clusterKey, cluster}} {
		k, v := kv[0], kv[1]
		if v == "" && k == clusterKey {
			return Identity{}, ErrNotPlaced
		}
		if v == "" {
			return Identity{}, fmt.Errorf("the configuration names no %s: enroll the site with a token the console issued", k)
		}
		if strings.Contains(v, "/") {
			return Identity{}, fmt.Errorf("%s %q holds a /", k, v)
		}
	}
	id := Identity{
		Name:    "projects/" + project + "/placements/" + cluster + "/agents/" + agentID,
		AgentID: agentID,
	}
	if org != "" {
		id.Cluster = "organizations/" + org + "/clusters/" + cluster
	}
	return id, nil
}

// StackCounter counts the namespace's Stacks. *Stacks is one.
type StackCounter interface {
	Count(ctx context.Context) (Counts, error)
}

// Submitter hands a report to Machine Room's submission spool.
// submit.Spool is one.
type Submitter interface {
	Submit(subject, id string, payload []byte) error
}

// PublishFunc decides whether the agent may publish a report. The
// publishRule of the HolosAgent, a CEL allowlist, is applied here.
type PublishFunc func(*consolev1.ReportUsageSnapshotRequest) (bool, error)

// AllowAll is the PublishFunc of a release that does not apply the
// publishRule yet: it allows every report.
func AllowAll(*consolev1.ReportUsageSnapshotRequest) (bool, error) { return true, nil }

// Conditions are where the Reporter sets the condition Reporting.
// *status.Writer is one.
type Conditions interface {
	Set(status.Condition)
}

// Reporter reports the namespace's previews each interval.
type Reporter struct {
	Identity   Identity
	Version    string
	Stacks     StackCounter
	Directives DirectiveSource
	Submitter  Submitter
	// Publish decides whether a report is submitted. Nil is AllowAll.
	Publish    PublishFunc
	Conditions Conditions
	Log        *logrus.Entry
	// DefaultInterval is the interval until a directive sets one.
	// DefaultInterval of the package if zero.
	DefaultInterval time.Duration
	// StartDelay is the wait before the first report. DefaultStartDelay
	// if zero; negative is none.
	StartDelay time.Duration

	// Now and NewID are the clock and the request IDs, for the tests.
	Now   func() time.Time
	NewID func() string

	mu        sync.Mutex
	directive Directive
	reported  bool
}

// Run reports until ctx ends, or until a directive stops it, after which
// it waits for ctx to end: reporting again takes a Pod restart.
func (r *Reporter) Run(ctx context.Context) {
	wait := r.StartDelay
	if wait == 0 {
		wait = DefaultStartDelay
	}
	for {
		if wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
		}
		var stopped bool
		wait, stopped = r.Step(ctx)
		if stopped {
			<-ctx.Done()
			return
		}
	}
}

// Step reads the directive and reports once, as the directive says. It
// returns how long to wait before the next step, and true if the
// directive stopped the agent.
func (r *Reporter) Step(ctx context.Context) (time.Duration, bool) {
	r.readDirective(ctx)
	d := r.Directive()
	interval := r.interval(d)
	if d.Mode == Stop {
		r.set(status.False, status.Stopped,
			"the console stopped the agent's reporting; the agent sends no report and reads no directive until its Pod restarts")
		return interval, true
	}

	m := &consolev1.ReportUsageSnapshotRequest{
		Name:         r.Identity.Name,
		Cluster:      r.Identity.Cluster,
		RequestId:    r.newID(),
		ObserveTime:  timestamppb.New(r.now()),
		AgentVersion: r.Version,
	}
	var unavailable error
	if d.Mode == Report {
		c, err := r.Stacks.Count(ctx)
		switch {
		case IsUnavailable(err):
			// The namespace has no Stacks the agent can count: it
			// reports zeros, so the console still sees it run, and says
			// why.
			unavailable = err
			c = Counts{}
		case err != nil:
			// The counts are not known: a report of zeros would be
			// wrong, so the agent skips this one and tries again at the
			// next interval.
			r.log().Warnf("Skipping a usage report, since the agent could not count the Stacks: %v", err)
			return interval, false
		}
		m.ActivePreviewCount = c.Active()
		m.ReadyPreviewCount = c.Ready
		m.ProgressingPreviewCount = c.Progressing
		m.SleepingPreviewCount = c.Sleeping
		m.FailedPreviewCount = c.Failed
	}

	publish := r.Publish
	if publish == nil {
		publish = AllowAll
	}
	ok, err := publish(m)
	if err != nil || !ok {
		why := "the publish rule does not allow it"
		if err != nil {
			why = err.Error()
		}
		r.log().Warnf("Not submitting usage report %s: %s", m.GetRequestId(), why)
		return interval, false
	}

	b, err := protojson.Marshal(m)
	if err != nil {
		r.set(status.False, status.SubmitFailed, fmt.Sprintf("encode usage report: %v", err))
		return interval, false
	}
	if err := r.Submitter.Submit(Subject, m.GetRequestId(), b); err != nil {
		r.set(status.False, status.SubmitFailed, fmt.Sprintf("the agent could not spool usage report %s: %v", m.GetRequestId(), err))
		return interval, false
	}
	r.mu.Lock()
	r.reported = true
	r.mu.Unlock()
	r.log().Debugf("Spooled usage report %s: %d previews (%d ready, %d progressing, %d sleeping, %d failed)",
		m.GetRequestId(), m.GetActivePreviewCount(), m.GetReadyPreviewCount(), m.GetProgressingPreviewCount(),
		m.GetSleepingPreviewCount(), m.GetFailedPreviewCount())

	switch {
	case d.Mode == Pause:
		r.set(status.False, status.Paused, fmt.Sprintf(
			"the console paused the agent's reporting; the agent sends a report with no counts every %s, so the console still sees it run", interval))
	case unavailable != nil:
		r.set(status.False, status.StacksUnavailable, fmt.Sprintf(
			"the agent reports 0 previews every %s, since it cannot count the Stacks of the namespace: %v", interval, unavailable))
	default:
		r.set(status.True, status.Reported, fmt.Sprintf(
			"the agent reports its previews every %s; it last spooled %d at %s",
			interval, m.GetActivePreviewCount(), m.GetObserveTime().AsTime().UTC().Format(time.RFC3339)))
	}
	return interval, false
}

// Reported reports whether the agent spooled a report since it started.
func (r *Reporter) Reported() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reported
}

// Directive returns the directive the agent follows.
func (r *Reporter) Directive() Directive {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.directive
}

// readDirective reads the directive, and keeps the last one it read when
// there is none or it cannot be read.
func (r *Reporter) readDirective(ctx context.Context) {
	if r.Directives == nil {
		return
	}
	b, err := r.Directives.Directive(ctx)
	if err != nil {
		r.log().Warnf("Could not read the agent's directive, keeping the last one: %v", err)
		return
	}
	if b == nil {
		return
	}
	d, err := ParseDirective(b)
	if err != nil {
		// A value that is not a directive is skipped, as the console's
		// stand-in for the agent does.
		r.log().Warnf("Ignoring the agent's directive: %v", err)
		return
	}
	r.mu.Lock()
	prev := r.directive
	if d.Interval == 0 {
		d.Interval = prev.Interval
	}
	r.directive = d
	r.mu.Unlock()
	if d != prev {
		r.log().Infof("The console's directive: %s every %s", d.Mode, r.interval(d))
	}
}

// interval is how long the agent waits between reports: the directive's,
// no shorter than MinInterval, or the default.
func (r *Reporter) interval(dir Directive) time.Duration {
	d := dir.Interval
	if d == 0 {
		return r.defaultInterval()
	}
	return max(d, MinInterval)
}

func (r *Reporter) defaultInterval() time.Duration {
	return positive(r.DefaultInterval, DefaultInterval)
}

func (r *Reporter) set(s status.ConditionStatus, reason status.Reason, msg string) {
	if r.Conditions == nil {
		return
	}
	r.Conditions.Set(status.Condition{Type: status.Reporting, Status: s, Reason: reason, Message: msg})
}

func (r *Reporter) log() *logrus.Entry {
	if r.Log == nil {
		return logrus.NewEntry(logrus.StandardLogger())
	}
	return r.Log
}

func (r *Reporter) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Reporter) newID() string {
	if r.NewID != nil {
		return r.NewID()
	}
	return NewUUID()
}

// NewUUID returns a random version 4 UUID in lower case, as the console
// requires of a request_id.
func NewUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:])
}

func positive(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}
