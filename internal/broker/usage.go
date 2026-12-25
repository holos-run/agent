// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/discovery/cached/memory"
	"k8s.io/client-go/metadata"

	"github.com/holos-run/api/catalog"
	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/status"
)

// DefaultUsagePoll is how often the broker counts what the projects have. An
// object that is there for less may not be in the highest count of its day.
const DefaultUsagePoll = time.Minute

// usageRetry is how long the broker waits after counts it could not send.
const usageRetry = 5 * time.Minute

// UsageReported is the broker's condition of the counts of what the projects
// made: True once the console was sent them, and False while the broker cannot
// count a kind, keep the counts or send them.
const UsageReported status.ConditionType = "UsageReported"

// The reasons of UsageReported. UsageSent has the word of CatalogReported.
const (
	// UsageSent: the broker sent the counts.
	UsageSent status.Reason = "Reported"
	// UsageNotCounted: the broker cannot count a kind that a capability
	// offers.
	UsageNotCounted status.Reason = "KindsNotCounted"
	// UsageNotKept: the broker cannot write the counts of the last days to its
	// volume, or cannot read its projects.
	UsageNotKept status.Reason = "UsageNotKept"
	// UsageNotSent: the broker could not send the counts, or the outbound
	// allowlist denied them.
	UsageNotSent status.Reason = "UsageNotSent"
)

// OfferedKind is a kind that a capability offers its projects, one of the
// object's spec.resources.
type OfferedKind struct{ Capability, Group, Resource string }

// MarshalText returns the kind as <capability>/<resource>.<group>.
func (k OfferedKind) MarshalText() ([]byte, error) {
	return []byte(k.Capability + "/" + k.Resource + "." + k.Group), nil
}

// UnmarshalText reads what MarshalText returns.
func (k *OfferedKind) UnmarshalText(b []byte) error {
	capability, kind, ok := strings.Cut(string(b), "/")
	resource, group, dot := strings.Cut(kind, ".")
	if !ok || !dot {
		return fmt.Errorf("%.80q is not a kind", b)
	}
	*k = OfferedKind{Capability: capability, Group: group, Resource: resource}
	return nil
}

func (k OfferedKind) compare(o OfferedKind) int {
	return cmp.Or(cmp.Compare(k.Capability, o.Capability), cmp.Compare(k.Group, o.Group), cmp.Compare(k.Resource, o.Resource))
}

func (k OfferedKind) reported() *consolev1.CapabilityUsageReport_ReportedKind {
	return &consolev1.CapabilityUsageReport_ReportedKind{CapabilityId: k.Capability, Group: k.Group, Resource: k.Resource}
}

// offeredKinds returns the kinds that the Capability objects offer, sorted,
// each once. It leaves out what is not a custom resource, which the CRD refuses
// too.
func offeredKinds(objects []unstructured.Unstructured) []OfferedKind {
	kinds := []OfferedKind{}
	for _, u := range objects {
		if !capabilityID.MatchString(u.GetName()) {
			continue
		}
		list, _, _ := unstructured.NestedSlice(u.Object, "spec", "resources")
		for _, v := range list {
			m, _ := v.(map[string]any)
			group, _ := m["group"].(string)
			resource, _ := m["resource"].(string)
			if catalog.CheckKind(group, resource) == nil {
				kinds = append(kinds, OfferedKind{Capability: u.GetName(), Group: group, Resource: resource})
			}
		}
	}
	slices.SortFunc(kinds, OfferedKind.compare)
	return slices.Compact(kinds)
}

// usageProject is a project of the cluster. The same ID can be one of the
// console's and, another day, one of git's.
type usageProject struct {
	git bool
	id  string
}

// MarshalText returns the project as console/<id> or git/<id>.
func (p usageProject) MarshalText() ([]byte, error) {
	if p.git {
		return []byte("git/" + p.id), nil
	}
	return []byte("console/" + p.id), nil
}

// UnmarshalText reads what MarshalText returns.
func (p *usageProject) UnmarshalText(b []byte) error {
	source, id, _ := strings.Cut(string(b), "/")
	if id == "" || source != "git" && source != "console" {
		return fmt.Errorf("%.80q is not a project", b)
	}
	*p = usageProject{git: source == "git", id: id}
	return nil
}

func (p usageProject) source() consolev1.ProjectObjectsReport_Source {
	if p.git {
		return consolev1.ProjectObjectsReport_SOURCE_GIT
	}
	return consolev1.ProjectObjectsReport_SOURCE_CONSOLE
}

// usageDay is what the broker counted on one day.
type usageDay struct {
	// Kinds has each kind that was offered that day, and whether the broker
	// counted it at least once.
	Kinds map[OfferedKind]bool `json:"kinds"`
	// Projects has the highest count of each kind, also zero, for each project.
	// A kind that is not there was not counted while the project was.
	Projects map[usageProject]map[OfferedKind]int32 `json:"projects"`
}

// Usage counts the objects of the kinds that the cluster's capabilities offer,
// in the namespace of each project, and reports the highest count of each day in
// UTC to the console. Each hour it reports the last catalog.UsageDays days, so
// a report that is lost is made good by the next.
//
// It lists the metadata of the objects alone, and keeps none of it: only the
// number of the objects of a kind in a namespace.
type Usage struct {
	Metadata  metadata.Interface
	Discovery discovery.DiscoveryInterface
	// Store has the projects the broker manages. Nil is none.
	Store *PlacementStore
	// GitProjects returns the projects claimed in git that the broker reports,
	// as GitProjectsFile does. Nil is none.
	GitProjects func() (*consolev1.GitProjectsReport, error)
	// File keeps the days, on the broker's volume.
	File       string
	Conditions Conditions
	Reporter   *Reporter
	// UplinkDown is as the Catalog's.
	UplinkDown func() bool
	Log        *logrus.Entry

	// Interval and Poll are DefaultCatalogInterval and DefaultUsagePoll if 0.
	Interval, Poll time.Duration
	// Now returns the time. time.Now if nil.
	Now func() time.Time

	// The loop alone uses these. days is by catalog.UsageDayFormat, and dirty says
	// that File does not hold it as it is.
	days  map[string]*usageDay
	dirty bool
	// git are the projects claimed in git, as last read, and gitRead says that
	// they were read since the start.
	git     []string
	gitRead bool
	// sent is when the broker last sent the days, or the allowlist denied them,
	// which denied says. After a failure it tries again after the time after,
	// and failed is why it failed.
	sent, after    time.Time
	denied, failed error
	bytes          *rate.Limiter

	mu sync.Mutex
	// offered are the kinds the Catalog read last, nil before it read any.
	offered []OfferedKind
}

// Offer gives the kinds that the Catalog read.
func (s *Usage) Offer(kinds []OfferedKind) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.offered = kinds
}

// Run counts and reports until ctx ends. It begins with the first kinds it is
// offered.
func (s *Usage) Run(ctx context.Context) {
	s.load()
	poll := cmp.Or(s.Poll, DefaultUsagePoll)
	// The first kinds arrive a moment after the start.
	t := time.NewTicker(min(time.Second, poll))
	defer t.Stop()
	for begun := false; ; {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		s.mu.Lock()
		kinds := s.offered
		s.mu.Unlock()
		if kinds == nil {
			continue
		}
		if !begun {
			begun = true
			t.Reset(poll)
		}
		s.round(ctx, kinds)
	}
}

// round counts once, reports when it is time, and sets the condition.
func (s *Usage) round(ctx context.Context, kinds []OfferedKind) {
	uncounted, failure, err := s.count(ctx, kinds)
	if ctx.Err() != nil {
		return
	}
	if err == nil {
		err = s.keep()
	}
	notSent := s.report(ctx)
	switch {
	case ctx.Err() != nil:
	case err != nil:
		s.condition(status.False, UsageNotKept, "the broker cannot keep the counts of what the projects made: "+err.Error())
	case notSent != nil:
		s.condition(status.False, UsageNotSent, "the broker did not send the counts of what the projects made: "+notSent.Error())
	case len(uncounted) > 0:
		s.condition(status.False, UsageNotCounted, fmt.Sprintf("the broker cannot count %d of the kinds that the capabilities offer: %s; the first: %v", len(uncounted), strings.Join(uncounted, ", "), failure))
	default:
		s.condition(status.True, UsageSent, fmt.Sprintf("the broker reported how many objects the projects have: %d kinds", len(kinds)))
	}
}

// report sends the days when the last report is an hour old, and returns why the
// console does not have them.
func (s *Usage) report(ctx context.Context) error {
	now := s.now()
	switch {
	case s.uplinkDown():
		return errUplinkDown
	case len(s.days) == 0:
		// The cluster offers no kind.
		return nil
	case now.Before(s.after):
		return s.failed
	case !s.sent.IsZero() && now.Sub(s.sent) < cmp.Or(s.Interval, DefaultCatalogInterval):
		return s.denied
	}
	err := s.send(ctx, now)
	s.denied, s.failed, s.after = nil, nil, time.Time{}
	switch {
	case err == nil:
		s.sent = now
	case errors.Is(err, allowlist.ErrDenied) || errors.Is(err, allowlist.ErrRuleInvalid):
		s.sent, s.denied = now, err
	case !errors.Is(err, errUplinkDown):
		s.failed, s.after = err, now.Add(usageRetry)
	}
	return err
}

var errUplinkDown = errors.New("the uplink is down: it sends them once the uplink is back")

func (s *Usage) uplinkDown() bool { return s.UplinkDown != nil && s.UplinkDown() }

// count counts the kinds, and takes the counts into the day it is. It returns
// the kinds it cannot count and why it cannot count the first, and an error when
// it cannot read its projects.
func (s *Usage) count(ctx context.Context, kinds []OfferedKind) (uncounted []string, failure, err error) {
	projects, err := s.projects(ctx)
	if err != nil {
		return nil, nil, err
	}
	began := s.now().UTC().Format(catalog.UsageDayFormat)
	type counted struct {
		byNamespace map[string]int32
		err         error
	}
	counts := map[schema.GroupResource]counted{}
	// One round of counts asks once what the cluster serves.
	served := memory.NewMemCacheClient(s.Discovery)
	for _, k := range kinds {
		gr := schema.GroupResource{Group: k.Group, Resource: k.Resource}
		if _, ok := counts[gr]; ok {
			continue
		}
		var c counted
		if c.byNamespace, c.err = s.list(ctx, served, gr); c.err != nil {
			uncounted, failure = append(uncounted, gr.String()), cmp.Or(failure, c.err)
		}
		counts[gr] = c
	}
	now := s.now().UTC()
	first, last := now.AddDate(0, 0, 1-catalog.UsageDays).Format(catalog.UsageDayFormat), now.Format(catalog.UsageDayFormat)
	maps.DeleteFunc(s.days, func(d string, _ *usageDay) bool {
		// A day after this one is of a clock that was ahead.
		gone := d < first || d > last
		s.dirty = s.dirty || gone
		return gone
	})
	// A round over midnight is of neither day. The next one follows in a minute.
	if len(kinds) == 0 || began != last {
		return uncounted, failure, nil
	}
	day := s.days[last]
	if day == nil {
		day = &usageDay{Kinds: map[OfferedKind]bool{}, Projects: map[usageProject]map[OfferedKind]int32{}}
		s.days[last], s.dirty = day, true
	}
	for _, p := range projects {
		if day.Projects[p] == nil {
			day.Projects[p], s.dirty = map[OfferedKind]int32{}, true
		}
	}
	for _, k := range kinds {
		gr := schema.GroupResource{Group: k.Group, Resource: k.Resource}
		c := counts[gr]
		was, ok := day.Kinds[k]
		if !ok && len(day.Kinds) >= catalog.MaxUsageKinds {
			// No report names it, so the console has no data of it.
			if c.err == nil {
				uncounted, failure = append(uncounted, gr.String()), cmp.Or(failure, fmt.Errorf("a day has at most %d kinds", catalog.MaxUsageKinds))
			}
			continue
		}
		if is := was || c.err == nil; !ok || is != was {
			day.Kinds[k], s.dirty = is, true
		}
		if c.err != nil {
			continue
		}
		for _, p := range projects {
			n := c.byNamespace[p.id]
			if most, ok := day.Projects[p][k]; !ok || n > most {
				day.Projects[p][k], s.dirty = n, true
			}
		}
	}
	return uncounted, failure, nil
}

// list returns how many objects of a kind each namespace has.
func (s *Usage) list(ctx context.Context, served discovery.DiscoveryInterface, gr schema.GroupResource) (map[string]int32, error) {
	version, err := servedVersion(served, gr)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, catalogReadTimeout)
	defer cancel()
	// The version 0 is any that the API server has in memory, so a count each
	// minute is no read of etcd.
	list, err := s.Metadata.Resource(gr.WithVersion(version)).List(ctx, metav1.ListOptions{ResourceVersion: "0"})
	if err != nil {
		return nil, err
	}
	counts := map[string]int32{}
	for i := range list.Items {
		if ns := list.Items[i].Namespace; counts[ns] < math.MaxInt32 && (gr != authorizationPolicies || !platforms(&list.Items[i])) {
			counts[ns]++
		}
	}
	return counts, nil
}

// authorizationPolicies is a kind that a project's owners write, and that the platform
// writes in each project too.
var authorizationPolicies = schema.GroupResource{Group: "security.istio.io", Resource: "authorizationpolicies"}

// platforms reports whether the platform wrote the object in the project: KRO, the
// controller of who may call it, or Argo CD from the project's claim in git. Its
// admission lets nobody else set these marks.
func platforms(o *metav1.PartialObjectMetadata) bool {
	_, owned := o.Labels["kro.run/owned"]
	return owned ||
		slices.Contains([]string{"kro", "capabilities-access", "capabilities-access-waypoint"}, o.Labels["app.kubernetes.io/managed-by"]) ||
		strings.HasPrefix(o.Annotations["argocd.argoproj.io/tracking-id"], "project-"+o.Namespace+":")
}

// projects returns the projects of the cluster that the console knows: the
// ones the broker manages, a released one until its namespace is deleted, and
// the ones it reports as claimed in git. One claimed in the console is that,
// also when git names it. It forgets every count of git's projects when the
// platform team withholds them.
func (s *Usage) projects(ctx context.Context) ([]usageProject, error) {
	now := map[string]usageProject{}
	if s.GitProjects != nil {
		// GitProjectsReported says why a file cannot be read. The projects are
		// the last ones read until it can.
		if r, err := s.GitProjects(); err == nil {
			s.git = nil
			for _, p := range r.GetProjects() {
				s.git = append(s.git, p.GetProjectId())
			}
			s.gitRead = true
			if r.GetWithheld() {
				for _, d := range s.days {
					maps.DeleteFunc(d.Projects, func(p usageProject, _ map[OfferedKind]int32) bool {
						s.dirty = s.dirty || p.git
						return p.git
					})
				}
			}
		}
		for _, id := range s.git {
			now[id] = usageProject{git: true, id: id}
		}
	}
	if s.Store != nil {
		held, err := s.Store.All(ctx)
		if err != nil {
			return nil, err
		}
		for id, p := range held {
			if p.Live() || p.Purpose == delegation.PurposeRelease && p.Root && p.DeletedAt.IsZero() {
				now[id] = usageProject{id: id}
			}
		}
	}
	return slices.Collect(maps.Values(now)), nil
}

// load reads the days that File keeps.
func (s *Usage) load() {
	s.days, s.bytes = map[string]*usageDay{}, newObjectsBytes()
	b, err := os.ReadFile(s.File)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err == nil {
		err = json.Unmarshal(b, &s.days)
	}
	if err != nil {
		s.Log.Warnf("Counting today and the days before it from zero: read %s: %v", s.File, err)
		s.days = map[string]*usageDay{}
	}
	maps.DeleteFunc(s.days, func(_ string, d *usageDay) bool { return d == nil || d.Kinds == nil || d.Projects == nil })
}

// keep writes the days to File when they changed.
func (s *Usage) keep() error {
	if !s.dirty {
		return nil
	}
	b, err := json.Marshal(s.days)
	if err != nil {
		return err
	}
	if err := writeFile(s.File, b); err != nil {
		return err
	}
	s.dirty = false
	return nil
}

// send sends each day that the broker counted on, this one first. It takes its
// time for many large messages, as Objects does, so that they do not push the
// reports of claims out of the hub.
func (s *Usage) send(ctx context.Context, now time.Time) error {
	var first error
	for _, day := range slices.Backward(slices.Sorted(maps.Keys(s.days))) {
		messages, err := s.days[day].reports(day, now, s.gitRead || s.GitProjects == nil)
		if err != nil {
			// The other days go out.
			first = cmp.Or(first, fmt.Errorf("the counts of %s: %w", day, err))
			continue
		}
		for i, m := range messages {
			if err := s.bytes.WaitN(ctx, min(proto.Size(m)*2, objectsBytesBurst)); err != nil {
				return err
			}
			if s.uplinkDown() {
				return errUplinkDown
			}
			if err := s.Reporter.ReportCapabilityUsage(m, i+1); err != nil {
				return err
			}
		}
	}
	return first
}

// reports returns the messages of a day: as many as it needs to keep each within
// catalog.MaxUsageBytes. Each says all there is of the projects in it. The ones
// claimed in git are left out unless git is true.
func (d *usageDay) reports(day string, now time.Time, git bool) ([]*consolev1.CapabilityUsageReport, error) {
	next := func() *consolev1.CapabilityUsageReport {
		return &consolev1.CapabilityUsageReport{Day: day, ReportTime: timestamppb.New(now)}
	}
	base := next()
	var kinds []OfferedKind
	for _, k := range slices.SortedFunc(maps.Keys(d.Kinds), OfferedKind.compare) {
		if d.Kinds[k] {
			kinds = append(kinds, k)
			base.Kinds = append(base.Kinds, k.reported())
		} else {
			base.NotCounted = append(base.NotCounted, k.reported())
		}
	}
	b, err := protojson.Marshal(base)
	if err != nil {
		return nil, err
	}
	// With room for the name of the field of the projects.
	least := len(b) + 64
	out, size := []*consolev1.CapabilityUsageReport{base}, least
	projects := slices.SortedFunc(maps.Keys(d.Projects), func(a, b usageProject) int {
		return cmp.Or(cmp.Compare(a.id, b.id), cmp.Compare(a.source(), b.source()))
	})
	for _, p := range projects {
		if p.git && !git {
			continue
		}
		r := &consolev1.CapabilityUsageReport_ReportedProject{ProjectId: p.id, Source: p.source()}
		for i, k := range kinds {
			if n, ok := d.Projects[p][k]; !ok {
				r.NotCountedKindNumbers = append(r.NotCountedKindNumbers, int32(i+1))
			} else if n > 0 {
				r.Counts = append(r.Counts, &consolev1.CapabilityUsageReport_ReportedCount{KindNumber: int32(i + 1), Count: n})
			}
		}
		b, err := protojson.Marshal(r)
		if err != nil {
			return nil, err
		}
		// With a comma and the space protojson may write after it.
		more := len(b) + 2
		if least+more > catalog.MaxUsageBytes {
			return nil, fmt.Errorf("those of one project are more than the %d KiB of a report", catalog.MaxUsageBytes>>10)
		}
		if size+more > catalog.MaxUsageBytes {
			m := next()
			m.Kinds, m.NotCounted = base.Kinds, base.NotCounted
			out, size = append(out, m), least
		}
		m := out[len(out)-1]
		m.Projects, size = append(m.Projects, r), size+more
	}
	return out, nil
}

func (s *Usage) condition(c status.ConditionStatus, r status.Reason, msg string) {
	if s.Conditions != nil {
		s.Conditions.Set(status.Condition{Type: UsageReported, Status: c, Reason: r, Message: msg})
	}
}

func (s *Usage) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}
