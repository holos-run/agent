// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/sirupsen/logrus"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/tools/cache"

	"github.com/holos-run/api/catalog"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/status"
)

// How often and how much the broker reports of what the projects made.
const (
	// objectsTick is how often it looks for a change to report, so changes
	// made within it make one report.
	objectsTick = time.Second
	// objectsSync is how long a kind may take to answer before the broker
	// reports it as not readable.
	objectsSync = 30 * time.Second
	// objectsRetry is how long it waits after a report it could not send.
	objectsRetry = 30 * time.Second
	// A project that changes without end gets objectsBurst reports at once,
	// and then one each objectsSpacing.
	objectsBurst   = 10
	objectsSpacing = 30 * time.Second
	// A change of how much a project uses alone waits usageSpacing after its
	// last report, since each start and end of a pod is one.
	usageSpacing = time.Minute
	// All reports together are at most objectsBytesPerSecond, after a first
	// objectsBytesBurst, so that they do not fill the uplink or the part of
	// the hub that keeps a broker's messages.
	objectsBytesPerSecond = 128 << 10
	objectsBytesBurst     = 2 * catalog.MaxReportBytes
)

// ProjectObjectsReported is the broker's condition of what it reports of the
// objects the projects made: True once the console was sent the newest report
// of each project, and False while the broker cannot read a kind or send a
// report.
const ProjectObjectsReported status.ConditionType = "ProjectObjectsReported"

// The reasons of ProjectObjectsReported. ProjectObjectsSent has the word of
// CatalogReported.
const (
	// ProjectObjectsSent: the broker sent what each project made.
	ProjectObjectsSent status.Reason = "Reported"
	// ProjectObjectsWaiting: the broker reads the kinds, or sends the first
	// reports.
	ProjectObjectsWaiting status.Reason = "Waiting"
	// ProjectObjectsUnreadable: the broker cannot read a kind that a list of
	// a capability names, and reported that.
	ProjectObjectsUnreadable status.Reason = "ObjectsUnreadable"
	// ProjectObjectsNotSent: the broker could not send a report, or the
	// outbound allowlist denied it.
	ProjectObjectsNotSent status.Reason = "ObjectsNotSent"
)

// byNamespace is the index of a kind's objects.
const byNamespace = cache.NamespaceIndex

// Objects reports what each project made with the cluster's capabilities to
// the console: for each list of each capability the objects of its kind in the
// project's namespace, with the fields the list and the forms name. It sends
// one message for each project, when something in it changes and once an hour.
//
// It drops every other field as it reads an object, before it keeps it. So no
// part of the broker has a value that no list and no form names.
//
// The report has the project's limits too, from the ResourceQuota that the
// platform puts in its namespace, and its model budget, which the platform team
// sets in git.
type Objects struct {
	Dynamic   dynamic.Interface
	Discovery discovery.DiscoveryInterface
	// Store has the projects the broker manages. Nil is none.
	Store *PlacementStore
	// GitProjects returns the projects claimed in git that the broker
	// reports, as GitProjectsFile does. Nil is none.
	GitProjects func() (*consolev1.GitProjectsReport, error)
	// ArgoCDNamespace is where Argo CD's own Applications are;
	// DefaultArgoCDNamespace if empty.
	ArgoCDNamespace string
	// Limits returns the limits that the platform team sets, as LimitsFile
	// does. Nil where the broker reports none.
	Limits func() (*Limits, error)
	// ModelBudgets returns the model budgets that the platform team sets, as
	// ModelBudgetsFile does. Nil where the broker reports none.
	ModelBudgets func() (*ModelBudgets, error)
	// File keeps the highest number of a report, on the broker's volume.
	File       string
	Conditions Conditions
	Reporter   *Reporter
	// UplinkDown is as the Catalog's.
	UplinkDown func() bool
	Log        *logrus.Entry

	// Interval is DefaultCatalogInterval if 0, and Tick, Sync and Retry are
	// the times above.
	Interval, Tick, Sync, Retry time.Duration
	// Now returns the time. time.Now if nil.
	Now func() time.Time

	// The loop alone uses these.
	lists    []madeList
	kinds    map[schema.GroupResource]*madeKind
	projects map[string]*madeProject
	git      []string
	// limits are the ones the platform team sets, and quota what the broker
	// reads of the ResourceQuotas. Both are nil where it reports none.
	limits *Limits
	quota  *madeKind
	// budgets are the model budgets. They are nil until the broker has read them.
	budgets *ModelBudgets
	// sources is what the broker read of each Application since the last set.
	sources map[string]*consolev1.ProjectObject_Holder_GitSource
	bytes   *rate.Limiter
	// number is the highest number of a report, which File keeps.
	number int64
	// said is the last condition.
	said status.Condition

	mu sync.Mutex
	// offered is the newest set of capabilities that the loop has not seen.
	offered []*consolev1.CapabilityReport
	// changed has the namespaces in which an object changed, and used those
	// in which only the use of a limit did.
	changed, used map[string]bool
}

// madeList is one list of one capability.
type madeList struct {
	capability string
	kind       schema.GroupResource
	paths      []catalog.NamedPath
}

// madeKind is what the broker reads of one kind, in every namespace.
type madeKind struct {
	paths []catalog.NamedPath
	stop  context.CancelFunc
	// objects and synced are nil while the broker does not read the kind.
	objects cache.Indexer
	synced  func() bool
	started time.Time
	// unreadable says why the broker cannot read the kind, as of the last
	// time it tried. It stays until the kind is read.
	unreadable error

	mu sync.Mutex
	// refused is the API server's last refusal of the kind.
	refused error
}

// madeObject is what the broker keeps of an object.
type madeObject struct {
	metav1.ObjectMeta
	fields map[catalog.NamedPath]*consolev1.ProjectObject_Field
	// madeBy is what makes the object again when it is deleted.
	madeBy madeBy
	// quota is set of a ResourceQuota alone.
	quota *projectQuota
}

// madeProject is what the broker reported of one project.
type madeProject struct {
	source consolev1.ProjectObjectsReport_Source
	// production is whether only the project's Git repository changes it.
	production bool
	// dirty says that something may have changed since the last report.
	dirty bool
	// used says that the use of a limit may have changed since then.
	used bool
	// said is the hash of what the last report said, sent its time, and number
	// one that no report of the project is above.
	said   [sha256.Size]byte
	sent   time.Time
	number int64
	// after is when the broker may try again, and err why it did not send
	// the newest report.
	after time.Time
	err   error
	turns *rate.Limiter
}

func newObjectsBytes() *rate.Limiter {
	return rate.NewLimiter(objectsBytesPerSecond, objectsBytesBurst)
}
func newObjectsTurns() *rate.Limiter {
	return rate.NewLimiter(rate.Every(objectsSpacing), objectsBurst)
}

// Offer gives the capabilities the Catalog read, whose lists say what to
// report.
func (o *Objects) Offer(set []*consolev1.CapabilityReport) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.offered = set
}

// Run reports until ctx ends. It begins with the first set it is offered.
func (o *Objects) Run(ctx context.Context) {
	o.kinds, o.projects = map[schema.GroupResource]*madeKind{}, map[string]*madeProject{}
	o.bytes = newObjectsBytes()
	o.number = lastNumber(o.File, "objects the projects made", o.Log)
	defer func() {
		for _, k := range o.kinds {
			k.close()
		}
		if o.quota != nil {
			o.quota.close()
		}
	}()
	t := time.NewTicker(cmp.Or(o.Tick, objectsTick))
	defer t.Stop()
	begun := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		o.mu.Lock()
		set, changed, used := o.offered, o.changed, o.used
		o.offered, o.changed, o.used = nil, nil, nil
		o.mu.Unlock()
		if set != nil {
			begun = true
			o.define(ctx, set)
		}
		if !begun {
			continue
		}
		for ns := range changed {
			if p := o.projects[ns]; p != nil {
				p.dirty = true
			}
		}
		for ns := range used {
			if p := o.projects[ns]; p != nil {
				p.used = true
			}
		}
		if o.settled() {
			o.report(ctx)
		}
		o.outcome()
	}
}

// define takes the lists of the set and the projects of the cluster as they
// are now, and reads the kinds the lists name.
func (o *Objects) define(ctx context.Context, set []*consolev1.CapabilityReport) {
	lists, kinds := listsOf(set)
	if !slices.EqualFunc(lists, o.lists, func(a, b madeList) bool {
		return a.capability == b.capability && a.kind == b.kind && slices.Equal(a.paths, b.paths)
	}) {
		o.lists = lists
		o.touch()
	}
	for gr, k := range o.kinds {
		if !slices.Equal(kinds[gr], k.paths) {
			k.close()
			delete(o.kinds, gr)
		}
	}
	for gr, paths := range kinds {
		k := o.kinds[gr]
		if k == nil {
			k = &madeKind{paths: paths}
			o.kinds[gr] = k
		}
		if k.objects == nil {
			o.open(ctx, gr, k)
		}
	}
	o.defineLimits(ctx)
	o.defineModelBudgets()
	// An Application can name another repository now.
	o.sources = nil
	if err := o.members(ctx); err != nil {
		// The projects stay as they are until the next set.
		o.Log.Warnf("Not reading the projects of the cluster again: %v", err)
	}
	o.marks(ctx)
}

// marks reads which projects are production, from the label that the platform
// keeps on their namespaces. A namespace that it cannot read stays as it was.
func (o *Objects) marks(ctx context.Context) {
	for id, p := range o.projects {
		u, err := o.Dynamic.Resource(namespaceResource).Get(ctx, id, metav1.GetOptions{})
		if err != nil {
			if !apierrors.IsNotFound(err) {
				o.Log.Warnf("Not reading whether project %s is production: %v", id, err)
			}
			continue
		}
		if marked := u.GetLabels()[productionLabel] == "true"; marked != p.production {
			p.production, p.dirty = marked, true
		}
	}
}

// holderOf returns what the report says of what makes an object again.
func (o *Objects) holderOf(ctx context.Context, m madeBy) *consolev1.ProjectObject_Holder {
	switch {
	case m.kind != "":
		return &consolev1.ProjectObject_Holder{Holder: &consolev1.ProjectObject_Holder_Object{Object: &consolev1.ProjectObject_Holder_OwnerObject{Kind: m.kind, ObjectId: m.name}}}
	case m.app == "":
		return nil
	}
	s, ok := o.sources[m.app]
	if !ok {
		var err error
		if s, err = (applications{o.Dynamic, o.ArgoCDNamespace}).source(ctx, m.app); err != nil {
			o.Log.Warnf("Not reporting the repository of objects of the projects: %v", err)
		}
		if o.sources == nil {
			o.sources = map[string]*consolev1.ProjectObject_Holder_GitSource{}
		}
		o.sources[m.app] = s
	}
	if s == nil {
		return nil
	}
	return &consolev1.ProjectObject_Holder{Holder: &consolev1.ProjectObject_Holder_Git{Git: s}}
}

// listsOf returns the lists of a set, by capability, group and resource, and
// for each kind every field that they name.
func listsOf(set []*consolev1.CapabilityReport) ([]madeList, map[schema.GroupResource][]catalog.NamedPath) {
	var lists []madeList
	kinds := map[schema.GroupResource][]catalog.NamedPath{}
	for _, r := range set {
		c := r.GetCapability()
		for _, l := range c.GetLists() {
			m := madeList{
				capability: c.GetCapabilityId(),
				kind:       schema.GroupResource{Group: l.GetGroup(), Resource: l.GetResource()},
				paths:      catalog.NamedPaths(l, c.GetForms()),
			}
			// The console refuses a report with the same list twice.
			if slices.ContainsFunc(lists, func(o madeList) bool { return o.capability == m.capability && o.kind == m.kind }) {
				continue
			}
			lists = append(lists, m)
			kinds[m.kind] = append(kinds[m.kind], m.paths...)
		}
	}
	slices.SortFunc(lists, func(a, b madeList) int {
		return cmp.Or(cmp.Compare(a.capability, b.capability), cmp.Compare(a.kind.Group, b.kind.Group), cmp.Compare(a.kind.Resource, b.kind.Resource))
	})
	for gr, paths := range kinds {
		slices.SortFunc(paths, func(a, b catalog.NamedPath) int {
			return cmp.Or(cmp.Compare(a.Path, b.Path), cmp.Compare(strconv.FormatBool(a.CountOnly), strconv.FormatBool(b.CountOnly)))
		})
		kinds[gr] = slices.Compact(paths)
	}
	return lists, kinds
}

// members takes the projects of the cluster that the console knows. One
// claimed in the console is that, also when git names it.
func (o *Objects) members(ctx context.Context) error {
	now := map[string]consolev1.ProjectObjectsReport_Source{}
	if o.GitProjects != nil {
		// GitProjectsReported says why a file cannot be read. The projects
		// are the last ones read until it can.
		if r, err := o.GitProjects(); err == nil {
			o.git = nil
			for _, p := range r.GetProjects() {
				o.git = append(o.git, p.GetProjectId())
			}
		}
		for _, id := range o.git {
			now[id] = consolev1.ProjectObjectsReport_SOURCE_GIT
		}
	}
	if o.Store != nil {
		held, err := o.Store.All(ctx)
		if err != nil {
			return err
		}
		for id, p := range held {
			if p.Live() {
				now[id] = consolev1.ProjectObjectsReport_SOURCE_CONSOLE
			}
		}
	}
	for id, p := range o.projects {
		if now[id] != p.source {
			delete(o.projects, id)
		}
	}
	for id, source := range now {
		if o.projects[id] == nil {
			// It may have been here before, with any number so far.
			o.projects[id] = &madeProject{source: source, dirty: true, number: o.number, turns: newObjectsTurns()}
		}
	}
	return nil
}

// touch makes the broker look at every project again.
func (o *Objects) touch() {
	for _, p := range o.projects {
		p.dirty = true
	}
}

// defineLimits takes the limits that the platform team sets as they are now, and
// reads the quotas of that name. While it cannot read the file, the limits stay
// the last ones read.
func (o *Objects) defineLimits(ctx context.Context) {
	if o.Limits == nil {
		return
	}
	l, err := o.Limits()
	if err != nil {
		o.Log.Warnf("Not reading the limits of the projects again: %v", err)
		return
	}
	if o.limits == nil || l.quota != o.limits.quota {
		if o.quota != nil {
			o.quota.close()
		}
		o.quota = &madeKind{}
	}
	if o.limits == nil || !maps.Equal(l.figures, o.limits.figures) || l.quota != o.limits.quota {
		o.limits = l
		o.touch()
	}
	if o.quota.objects == nil {
		o.watch(ctx, ResourceQuotaResource, o.quota, func(opts *metav1.ListOptions) {
			opts.FieldSelector = fields.OneTermEqualSelector("metadata.name", l.quota).String()
		}, func(v any) any {
			u, ok := v.(*unstructured.Unstructured)
			if !ok {
				return v
			}
			m := metaOf(u)
			m.quota = quotaOf(u)
			return m
		})
	}
}

// open begins to read a kind. It sets why it cannot in k.
func (o *Objects) open(ctx context.Context, gr schema.GroupResource, k *madeKind) {
	version, err := servedVersion(o.Discovery, gr)
	if err != nil {
		o.fail(k, err)
		return
	}
	o.watch(ctx, gr.WithVersion(version), k, nil, func(v any) any { return keep(v, k.paths) })
}

// watch begins to read the objects of a resource that tweak selects, and keeps
// of each what transform returns. It sets why it cannot in k.
func (o *Objects) watch(ctx context.Context, gvr schema.GroupVersionResource, k *madeKind, tweak dynamicinformer.TweakListOptionsFunc, transform func(any) any) {
	ctx, k.stop = context.WithCancel(ctx)
	informer := dynamicinformer.NewFilteredDynamicInformer(o.Dynamic, gvr, metav1.NamespaceAll, 0,
		cache.Indexers{byNamespace: cache.MetaNamespaceIndexFunc}, tweak).Informer()
	k.objects, k.synced, k.started, k.refused = informer.GetIndexer(), informer.HasSynced, o.now(), nil
	stop := k.stop
	err := errors.Join(
		informer.SetTransform(func(v any) (any, error) { return transform(v), nil }),
		informer.SetWatchErrorHandlerWithContext(func(_ context.Context, _ *cache.Reflector, err error) {
			// Any other error passes, and the informer tries again itself.
			if !apierrors.IsForbidden(err) && !apierrors.IsNotFound(err) && !apierrors.IsMethodNotSupported(err) {
				return
			}
			k.mu.Lock()
			defer k.mu.Unlock()
			k.refused = err
			stop()
		}),
	)
	if err == nil {
		_, err = informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    o.mark,
			UpdateFunc: o.update,
			DeleteFunc: o.mark,
		})
	}
	if err != nil {
		k.close()
		o.fail(k, err)
		return
	}
	go informer.RunWithContext(ctx)
}

// errNotServed is the error of a kind that the cluster does not serve to a
// project.
var errNotServed = errors.New("the cluster does not serve it")

// servedVersion returns the version of a namespaced kind that the cluster prefers.
func servedVersion(d discovery.DiscoveryInterface, gr schema.GroupResource) (string, error) {
	groups, err := d.ServerGroups()
	if err != nil {
		return "", fmt.Errorf("read what the cluster serves: %w", err)
	}
	for _, g := range groups.Groups {
		if g.Name != gr.Group {
			continue
		}
		versions := append([]metav1.GroupVersionForDiscovery{g.PreferredVersion}, g.Versions...)
		for _, v := range versions {
			list, err := d.ServerResourcesForGroupVersion(v.GroupVersion)
			if err != nil {
				return "", fmt.Errorf("read what the cluster serves of %s: %w", v.GroupVersion, err)
			}
			for _, r := range list.APIResources {
				if r.Name != gr.Resource {
					continue
				}
				if !r.Namespaced {
					return "", fmt.Errorf("%w: its objects are in no namespace, so they belong to no project", errNotServed)
				}
				return v.Version, nil
			}
		}
	}
	return "", errNotServed
}

// close stops the reads of the kind.
func (k *madeKind) close() {
	if k.stop != nil {
		k.stop()
	}
	k.stop, k.objects, k.synced = nil, nil, nil
}

// defineModelBudgets takes the model budgets that the platform team sets as they are
// now. While it cannot read the file, they stay the last ones read.
func (o *Objects) defineModelBudgets() {
	if o.ModelBudgets == nil {
		return
	}
	m, err := o.ModelBudgets()
	if err != nil {
		o.Log.Warnf("Not reading the model budgets of the projects again: %v", err)
		return
	}
	if !m.equal(o.budgets) {
		o.budgets = m
		o.touch()
	}
}

// refusal is the API server's last refusal of the kind.
func (k *madeKind) refusal() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.refused
}

// fail sets why the broker cannot read the kind.
func (o *Objects) fail(k *madeKind, err error) {
	if k.unreadable == nil {
		o.touch()
	}
	k.unreadable = err
}

// settled reports whether the broker knows of each kind whether it can read
// it. Until then a report would say that a project has no object, or that a
// kind is not readable, and be wrong a moment later.
func (o *Objects) settled() bool {
	all := true
	kinds := slices.Collect(maps.Values(o.kinds))
	if o.quota != nil {
		kinds = append(kinds, o.quota)
	}
	for _, k := range kinds {
		switch {
		case k.objects == nil:
		case k.refusal() != nil:
			err := k.refusal()
			// The next set tries again, once a minute.
			k.close()
			o.fail(k, err)
		case k.synced():
			if k.unreadable != nil {
				k.unreadable = nil
				o.touch()
			}
		case k.unreadable == nil && o.now().Sub(k.started) > cmp.Or(o.Sync, objectsSync):
			o.fail(k, errors.New("the API server did not give its objects in time"))
		case k.unreadable == nil:
			all = false
		}
	}
	return all
}

// update remembers that an object changed, and of a quota whether only what the
// project uses did.
func (o *Objects) update(before, after any) {
	a, _ := before.(*madeObject)
	b, _ := after.(*madeObject)
	if a == nil || b == nil || a.quota == nil || b.quota == nil || !maps.Equal(a.quota.hard, b.quota.hard) {
		o.mark(after)
		return
	}
	if maps.Equal(a.quota.used, b.quota.used) {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.used == nil {
		o.used = map[string]bool{}
	}
	o.used[b.Namespace] = true
}

// mark remembers that an object of a namespace changed.
func (o *Objects) mark(v any) {
	if d, ok := v.(cache.DeletedFinalStateUnknown); ok {
		v = d.Obj
	}
	m, ok := v.(*madeObject)
	if !ok {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.changed == nil {
		o.changed = map[string]bool{}
	}
	o.changed[m.Namespace] = true
}

// report sends the report of each project that changed, or whose last one is
// an hour old, as far as the limits allow.
func (o *Objects) report(ctx context.Context) {
	if o.UplinkDown != nil && o.UplinkDown() {
		return
	}
	now := o.now()
	// The one that waits longest is first, so that no project keeps the
	// others waiting.
	ids := slices.SortedFunc(maps.Keys(o.projects), func(a, b string) int {
		return cmp.Or(o.projects[a].sent.Compare(o.projects[b].sent), cmp.Compare(a, b))
	})
	for _, id := range ids {
		p := o.projects[id]
		due := now.Sub(p.sent) >= cmp.Or(o.Interval, DefaultCatalogInterval)
		used := p.used && now.Sub(p.sent) >= usageSpacing
		if !p.dirty && !used && !due || now.Before(p.after) {
			continue
		}
		if o.bytes.TokensAt(now) < 0 {
			return
		}
		if p.turns.TokensAt(now) < 1 {
			continue
		}
		r, size, err := o.reportOf(ctx, id, p)
		if err != nil {
			p.err, p.after = err, now.Add(cmp.Or(o.Retry, objectsRetry))
			continue
		}
		said, err := hashOf(r)
		if err != nil {
			p.err, p.after = err, now.Add(cmp.Or(o.Retry, objectsRetry))
			continue
		}
		if said == p.said && !due {
			p.dirty, p.used = false, false
			continue
		}
		err = o.send(p, r, now)
		p.turns.AllowN(now, 1)
		o.bytes.ReserveN(now, min(size, objectsBytesBurst))
		p.err = err
		// A report the allowlist denied is denied again until it changes, so
		// it waits for its next turn as one that was sent.
		if err == nil || errors.Is(err, allowlist.ErrDenied) || errors.Is(err, allowlist.ErrRuleInvalid) {
			p.dirty, p.used, p.said, p.sent = false, false, said, now
			continue
		}
		// Such as a spool that is full, which the other reports find too.
		for _, q := range o.projects {
			q.after = now.Add(cmp.Or(o.Retry, objectsRetry))
		}
		return
	}
}

// send sends the report under the project's next number.
func (o *Objects) send(p *madeProject, r *consolev1.ProjectObjectsReport, now time.Time) error {
	n := numberAfter(p.number, now)
	// The file goes back only after a clock that was far ahead.
	if n > o.number || numberAfter(o.number, now) <= o.number {
		if err := keepNumber(o.File, n); err != nil {
			return err
		}
		o.number = n
	}
	p.number = n
	r.ReportNumber, r.ReportTime = n, timestamppb.New(now)
	return o.Reporter.ReportProjectObjects(r)
}

// reportOf returns the report of a project as the cluster is now, with no
// number and no time, and its size.
func (o *Objects) reportOf(ctx context.Context, project string, p *madeProject) (*consolev1.ProjectObjectsReport, int, error) {
	r := &consolev1.ProjectObjectsReport{ProjectId: project, Source: p.source, Production: p.production}
	// made has when each object of each list was made, to leave out the
	// oldest.
	made := make([]map[string]time.Time, len(o.lists))
	for i, l := range o.lists {
		m := &consolev1.ProjectObjectsReport_ReportedList{CapabilityId: l.capability, Group: l.kind.Group, Resource: l.kind.Resource}
		r.Lists = append(r.Lists, m)
		k := o.kinds[l.kind]
		if k == nil || k.objects == nil || k.unreadable != nil {
			m.Unreadable = true
			continue
		}
		held, err := k.objects.ByIndex(byNamespace, project)
		if err != nil {
			return nil, 0, err
		}
		made[i] = map[string]time.Time{}
		for _, v := range held {
			u, ok := v.(*madeObject)
			if !ok {
				continue
			}
			c := &consolev1.ProjectObjectsReport_ReportedObject{
				ObjectId: u.Name, ObjectUid: string(u.UID), Holder: o.holderOf(ctx, u.madeBy), Deleting: u.DeletionTimestamp != nil,
			}
			for _, path := range l.paths {
				if f := u.fields[path]; f != nil {
					c.Fields = append(c.Fields, f)
				}
			}
			m.Objects = append(m.Objects, c)
			made[i][u.Name] = u.CreationTimestamp.Time
		}
		m.ObjectCount = int32(min(len(m.Objects), math.MaxInt32))
	}
	if o.quota != nil && o.quota.objects != nil && o.quota.unreadable == nil {
		held, err := o.quota.objects.ByIndex(byNamespace, project)
		if err != nil {
			return nil, 0, err
		}
		for _, v := range held {
			if u, ok := v.(*madeObject); ok && u.quota != nil {
				r.Limits = o.limits.report(u.quota)
			}
		}
	}
	if o.budgets != nil {
		r.ModelBudget = o.budgets.report(project)
	}
	size, err := cut(r, made)
	return r, size, err
}

// cut leaves out the objects that were made first until the report is within
// its limits, from the largest list each time, and sorts the others by name.
// It returns the size of the report.
func cut(r *consolev1.ProjectObjectsReport, made []map[string]time.Time) (int, error) {
	total := 0
	sizes := make([][]int, len(r.GetLists()))
	sums := make([]int, len(r.GetLists()))
	for i, l := range r.GetLists() {
		// The newest are first.
		slices.SortFunc(l.Objects, func(a, b *consolev1.ProjectObjectsReport_ReportedObject) int {
			return cmp.Or(made[i][b.GetObjectId()].Compare(made[i][a.GetObjectId()]), strings.Compare(a.GetObjectId(), b.GetObjectId()))
		})
		l.Objects = l.Objects[:min(len(l.Objects), catalog.MaxObjects)]
		for _, c := range l.Objects {
			b, err := protojson.Marshal(c)
			if err != nil {
				return 0, err
			}
			// With a comma and the space protojson may write after it.
			sizes[i] = append(sizes[i], len(b)+2)
			sums[i] += len(b) + 2
		}
		b, err := protojson.Marshal(&consolev1.ProjectObjectsReport_ReportedList{CapabilityId: l.CapabilityId, Group: l.Group, Resource: l.Resource, Unreadable: l.Unreadable, ObjectCount: l.ObjectCount})
		if err != nil {
			return 0, err
		}
		total += len(b) + len(`, "objects": []`) + 2 + sums[i]
	}
	// The project, its source, the number and the time, with room, and its
	// limits and its model budget.
	total += 512
	if len(r.GetLimits()) > 0 || r.ModelBudget != nil {
		b, err := protojson.Marshal(&consolev1.ProjectObjectsReport{Limits: r.GetLimits(), ModelBudget: r.GetModelBudget()})
		if err != nil {
			return 0, err
		}
		total += len(b)
	}
	for total > catalog.MaxReportBytes {
		i := 0
		for j := range sums {
			if sums[j] > sums[i] {
				i = j
			}
		}
		if len(sums) == 0 || sums[i] == 0 {
			return 0, fmt.Errorf("its %d lists alone are more than the %d KiB of a report", len(r.GetLists()), catalog.MaxReportBytes>>10)
		}
		n := len(sizes[i]) - 1
		sums[i] -= sizes[i][n]
		total -= sizes[i][n]
		sizes[i] = sizes[i][:n]
		r.Lists[i].Objects = r.Lists[i].Objects[:n]
	}
	for _, l := range r.GetLists() {
		slices.SortFunc(l.Objects, func(a, b *consolev1.ProjectObjectsReport_ReportedObject) int {
			return strings.Compare(a.GetObjectId(), b.GetObjectId())
		})
	}
	return total, nil
}

// metaOf returns the metadata that the broker keeps of an object it read.
func metaOf(u *unstructured.Unstructured) *madeObject {
	return &madeObject{ObjectMeta: metav1.ObjectMeta{
		Namespace: u.GetNamespace(), Name: u.GetName(), UID: u.GetUID(),
		ResourceVersion: u.GetResourceVersion(), CreationTimestamp: u.GetCreationTimestamp(), DeletionTimestamp: u.GetDeletionTimestamp(),
	}}
}

// keep returns what the broker keeps of an object it read: its name, when it
// was made, what made it, and the fields of paths.
func keep(v any, paths []catalog.NamedPath) any {
	u, ok := v.(*unstructured.Unstructured)
	if !ok {
		return v
	}
	m := metaOf(u)
	m.madeBy = madeByOf(u)
	m.fields = map[catalog.NamedPath]*consolev1.ProjectObject_Field{}
	for _, p := range paths {
		if f := fieldOf(u.Object, p); f != nil {
			m.fields[p] = f
		}
	}
	return m
}

// fieldOf returns the field of the object that p names, or nil when it has no
// value or one that the console does not show, such as an object.
func fieldOf(object map[string]any, p catalog.NamedPath) *consolev1.ProjectObject_Field {
	v, ok, err := unstructured.NestedFieldNoCopy(object, strings.Split(p.Path, ".")...)
	if !ok || err != nil {
		return nil
	}
	f := &consolev1.ProjectObject_Field{Path: p.Path}
	list, isList := v.([]any)
	if p.CountOnly {
		if !isList || len(list) == 0 {
			return nil
		}
		f.Value = &consolev1.ProjectObject_Field_EntryCount{EntryCount: int32(min(len(list), math.MaxInt32))}
		return f
	}
	switch v := v.(type) {
	case bool:
		f.Value = &consolev1.ProjectObject_Field_BoolValue{BoolValue: v}
		return f
	case int64:
		f.Value = &consolev1.ProjectObject_Field_IntegerValue{IntegerValue: v}
		return f
	}
	if isList {
		out := &consolev1.ProjectObject_TextList{}
		for _, e := range list {
			s, ok := textOf(e)
			if !ok {
				return nil
			}
			if len(out.Entries) == catalog.MaxEntries {
				f.Truncated = true
				break
			}
			t := firstRunes(s, catalog.MaxText)
			f.Truncated = f.Truncated || t != s
			out.Entries = append(out.Entries, t)
		}
		if len(out.Entries) == 0 {
			return nil
		}
		f.Value = &consolev1.ProjectObject_Field_ListValue{ListValue: out}
		return f
	}
	s, ok := textOf(v)
	if !ok || s == "" {
		return nil
	}
	t := firstRunes(s, catalog.MaxText)
	f.Value, f.Truncated = &consolev1.ProjectObject_Field_StringValue{StringValue: t}, t != s
	return f
}

// textOf returns a value that is a text, a number, or yes or no as a text.
func textOf(v any) (string, bool) {
	switch v := v.(type) {
	case string:
		return v, utf8.ValidString(v)
	case bool:
		return strconv.FormatBool(v), true
	case int64:
		return strconv.FormatInt(v, 10), true
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64), true
	}
	return "", false
}

func hashOf(r *consolev1.ProjectObjectsReport) ([sha256.Size]byte, error) {
	b, err := proto.MarshalOptions{Deterministic: true}.Marshal(r)
	return sha256.Sum256(b), err
}

// outcome sets the condition.
func (o *Objects) outcome() {
	var (
		unreadable, failed []string
		waiting            int
		first              error
	)
	for _, l := range o.lists {
		if k := o.kinds[l.kind]; k != nil && k.unreadable != nil && !slices.Contains(unreadable, l.kind.String()) {
			unreadable = append(unreadable, l.kind.String())
			if first == nil {
				first = k.unreadable
			}
		}
	}
	if o.quota != nil && o.quota.unreadable != nil {
		unreadable = append(unreadable, ResourceQuotaResource.Resource)
		if first == nil {
			first = o.quota.unreadable
		}
	}
	var failure error
	for _, id := range slices.Sorted(maps.Keys(o.projects)) {
		p := o.projects[id]
		if p.err != nil {
			failed = append(failed, id)
			if failure == nil {
				failure = p.err
			}
		}
		if p.sent.IsZero() {
			waiting++
		}
	}
	switch {
	case o.UplinkDown != nil && o.UplinkDown():
		o.condition(status.False, ProjectObjectsNotSent, "the broker did not send what the projects made: the uplink is down: it sends the reports once the uplink is back")
	case len(failed) > 0:
		o.condition(status.False, ProjectObjectsNotSent, fmt.Sprintf("the broker did not send what %d projects made, the first %s: %v", len(failed), failed[0], failure))
	case len(unreadable) > 0:
		o.condition(status.False, ProjectObjectsUnreadable, fmt.Sprintf("the broker cannot read %d of the kinds that the capabilities list, and reported that: %s; the first: %v", len(unreadable), strings.Join(unreadable, ", "), first))
	case waiting > 0:
		o.condition(status.Unknown, ProjectObjectsWaiting, fmt.Sprintf("the broker has not reported yet what %d projects made", waiting))
	default:
		o.condition(status.True, ProjectObjectsSent, fmt.Sprintf("the broker reported what the projects made: %d projects, %d kinds", len(o.projects), len(o.kinds)))
	}
}

func (o *Objects) condition(s status.ConditionStatus, r status.Reason, msg string) {
	c := status.Condition{Type: ProjectObjectsReported, Status: s, Reason: r, Message: msg}
	if o.Conditions != nil && c != o.said {
		o.Conditions.Set(c)
		o.said = c
	}
}

func (o *Objects) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}
