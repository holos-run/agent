// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"

	"github.com/holos-run/api/catalog"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/status"
)

// CapabilityResource is the Capability kind of the Holos API: what the
// cluster offers its projects, which the platform team commits to git.
var CapabilityResource = schema.GroupVersionResource{Group: "api.holos.run", Version: "v1alpha1", Resource: "capabilities"}

// DefaultHolosAPINamespace is the namespace of the Holos API, which holds
// the cluster's Capability objects.
const DefaultHolosAPINamespace = "holos-api"

// The conditions of a Capability the broker reports, their status and their
// reason alone.
const (
	capabilityReady    = "Ready"
	capabilityEnforced = "Enforced"
	// notReported is the reason the broker gives for a condition the
	// object does not have.
	notReported = "NotReported"
)

// The bounds of a set, as the contract gives them.
const (
	// MaxCapabilities is the most capabilities of a set. The broker reports
	// the first ones by name.
	MaxCapabilities = 200
	// maxSetAhead is how far a set's number may be above the time in
	// seconds since the epoch. The console refuses a higher one.
	maxSetAhead = 24 * time.Hour

	maxDisplayName     = 63
	maxDescription     = 1024
	maxCategory        = 63
	maxContact         = 253
	maxConditionReason = 128
	maxConnectorURI    = 512
)

// When the Catalog reads and reports. DefaultCatalogInterval is under half
// of the 2 hours after which the console calls a broker silent.
const (
	// DefaultCatalogInterval is how long after a set the broker sends the
	// next one when nothing changed.
	DefaultCatalogInterval = time.Hour
	// DefaultCatalogPoll is how often the broker reads the capabilities when
	// nothing tells it of a change, such as while the kind is not served.
	DefaultCatalogPoll = time.Minute
	// DefaultCatalogSettle is how long the broker waits after a change for
	// the next one, so that changes made together make one set.
	DefaultCatalogSettle = 2 * time.Second
	// maxCatalogSettle is the longest it waits, which it does after changes
	// that follow each other without end.
	maxCatalogSettle = 5 * time.Minute
	// DefaultCatalogSpacing is the least time from a set to the one a change
	// makes.
	DefaultCatalogSpacing = 30 * time.Second
)

// catalogReadTimeout bounds each read of the API but the watch.
const catalogReadTimeout = 30 * time.Second

// Reported is the broker's condition of what it reports of the cluster's
// capabilities: True once the console was sent the newest set, and False
// while the broker cannot read the capabilities or send them.
const Reported status.ConditionType = "CapabilitiesReported"

// The reasons of Reported.
const (
	// CatalogReported: the broker sent the capabilities, or that there are
	// none.
	CatalogReported status.Reason = "Reported"
	// NoHolosAPI: the cluster does not serve the Capability kind, which the
	// broker reported.
	NoHolosAPI status.Reason = "NoHolosAPI"
	// CapabilitiesUnreadable: the broker cannot read the capabilities.
	CapabilitiesUnreadable status.Reason = "CapabilitiesUnreadable"
	// CapabilitiesNotSent: the broker could not send the set, or the
	// outbound allowlist denied a message of it.
	CapabilitiesNotSent status.Reason = "CapabilitiesNotSent"
)

var (
	capabilityID    = regexp.MustCompile(`^[a-z]([a-z0-9-]{0,61}[a-z0-9])?$`)
	conditionReason = regexp.MustCompile(`^[A-Za-z]([A-Za-z0-9_,:]*[A-Za-z0-9_])?$`)
	connectorURI    = regexp.MustCompile(`^https://([a-z0-9.-]+)(?::([0-9]{1,5}))?(/[A-Za-z0-9._~/-]*)?$`)
	hostLabel       = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
)

// Catalog reports what the cluster offers its projects, the Capability
// objects of the Holos API's namespace, to the console. It sends the whole
// set, one message for each capability, when anything in it changes and once
// an hour. A set also changes when the broker starts or stops to manage a
// project that a capability names.
//
// A cluster that does not serve the kind is reported as one with no
// catalog. The kind can appear later: the Catalog looks again each
// DefaultCatalogPoll.
//
// It sends no message of a condition, no instructions, and of the entries
// of a list that name neither a project the broker manages nor one it reports as
// claimed in git their number alone.
type Catalog struct {
	Dynamic   dynamic.Interface
	Discovery discovery.DiscoveryInterface
	// Namespace is the namespace of the Holos API. The broker reads the
	// Capability objects there and in no other namespace.
	Namespace string
	// Connector is the cluster's connector, as the platform team set it.
	// Nil is none.
	Connector *consolev1.ClusterConnector
	// Store has the projects the broker manages. Nil is none.
	Store *PlacementStore
	// GitProjects returns the projects claimed in git, as GitProjectsFile
	// does. Nil is none.
	GitProjects func() (*consolev1.GitProjectsReport, error)
	// File keeps the number of the last set. It is on the broker's volume,
	// so it lasts as long as the broker's enrollment.
	File       string
	Conditions Conditions
	Reporter   *Reporter
	// OnRead, if not nil, gets each set the Catalog reads, with no number and
	// no time, also one it does not send.
	OnRead func([]*consolev1.CapabilityReport)
	// OnKinds, if not nil, gets the kinds that the capabilities offer each time
	// the Catalog reads them.
	OnKinds func([]OfferedKind)
	// UplinkDown reports whether the uplink to the console is known to be
	// down. The Catalog sends nothing then. Nil is never.
	UplinkDown func() bool
	Log        *logrus.Entry

	// Interval, Poll, Settle and Spacing are the defaults above if 0.
	Interval, Poll, Settle, Spacing time.Duration
	// Now returns the time. time.Now if nil.
	Now func() time.Time

	// withheld has the capabilities of the last read whose lists and forms
	// are too large to report.
	withheld []string
	// kinds are the kinds of the last read.
	kinds []OfferedKind
}

// Run reports until ctx ends.
func (c *Catalog) Run(ctx context.Context) {
	var (
		// last is the newest set the broker sent, or the allowlist denied,
		// at the time sent. denied is why it was denied.
		last   []*consolev1.CapabilityReport
		sent   time.Time
		denied error
		// tried is the last time it began to send one.
		tried time.Time
		gap   time.Duration
	)
	for ctx.Err() == nil {
		watchCtx, stop := context.WithCancel(ctx)
		set, w, err := c.read(watchCtx)
		if err == nil && c.OnRead != nil {
			c.OnRead(set)
		}
		if err == nil && c.OnKinds != nil {
			c.OnKinds(c.kinds)
		}
		switch {
		case ctx.Err() != nil:
		case err != nil:
			c.condition(status.False, CapabilitiesUnreadable, "the broker cannot read what the cluster offers its projects: "+err.Error())
		case sameSet(set, last) && c.now().Sub(sent) < cmp.Or(c.Interval, DefaultCatalogInterval):
			// A read that failed since then may have set the condition.
			c.outcome(set, denied)
		case c.UplinkDown != nil && c.UplinkDown():
			// Machine Room would hold each set for a day and send them all
			// in order, before the reports of claims that come after them.
			c.outcome(set, errors.New("the uplink is down: it sends the set once the uplink is back"))
		default:
			tried = c.now()
			err := c.send(set)
			c.outcome(set, err)
			// A set the allowlist denied is denied again until it changes,
			// so it waits for its next turn as one that was sent.
			if err == nil || errors.Is(err, allowlist.ErrDenied) || errors.Is(err, allowlist.ErrRuleInvalid) {
				last, sent, denied = set, tried, err
			}
		}
		// Changes that follow each other within a poll make the broker wait
		// longer each time, so that a cluster that changes without end does
		// not fill the uplink or load the API server.
		if c.wait(ctx, w, tried, max(gap, cmp.Or(c.Settle, DefaultCatalogSettle))) {
			gap = min(2*max(gap, cmp.Or(c.Settle, DefaultCatalogSettle)), maxCatalogSettle)
		} else {
			gap = 0
		}
		stop()
		if w != nil {
			w.Stop()
		}
	}
}

// wait returns when it is time to read again: after DefaultCatalogPoll, or
// after a change, once it settled and the last set is DefaultCatalogSpacing
// old. It reports whether there was a change.
func (c *Catalog) wait(ctx context.Context, w watch.Interface, tried time.Time, settle time.Duration) bool {
	var events <-chan watch.Event
	if w != nil {
		events = w.ResultChan()
	}
	var placements <-chan struct{}
	if c.Store != nil {
		placements = c.Store.Changed
	}
	poll := time.NewTimer(cmp.Or(c.Poll, DefaultCatalogPoll))
	defer poll.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-poll.C:
		return false
	case <-events:
	case <-placements:
	}
	t := time.NewTimer(max(settle, tried.Add(cmp.Or(c.Spacing, DefaultCatalogSpacing)).Sub(c.now())))
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
	return true
}

// read returns the set as the cluster has it now, with no number and no
// time, and a watch of the changes after it, which lasts as long as ctx. The
// watch is nil when there is nothing to watch or it did not start: the next
// poll reads again.
func (c *Catalog) read(ctx context.Context) ([]*consolev1.CapabilityReport, watch.Interface, error) {
	readCtx, cancel := context.WithTimeout(ctx, catalogReadTimeout)
	defer cancel()
	// Discovery tells a cluster without the kind from one that gives the
	// broker no right to it, which a list alone answers the same way.
	served, err := c.served()
	if err != nil {
		return nil, nil, err
	}
	if !served {
		c.kinds = []OfferedKind{}
		return []*consolev1.CapabilityReport{{Catalog: consolev1.CapabilityReport_CATALOG_NO_HOLOS_API, Connector: c.Connector}}, nil, nil
	}
	objects := c.Dynamic.Resource(CapabilityResource).Namespace(c.Namespace)
	list, err := objects.List(readCtx, metav1.ListOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("list the capabilities of namespace %s: %w", c.Namespace, err)
	}
	known, err := c.known(readCtx)
	if err != nil {
		return nil, nil, err
	}
	c.kinds = offeredKinds(list.Items)
	set := c.set(list.Items, func(id string) bool { return known[id] })
	w, err := objects.Watch(ctx, metav1.ListOptions{ResourceVersion: list.GetResourceVersion()})
	if err != nil {
		c.Log.Warnf("Not watching the capabilities of namespace %s, reading them again in %s: %v", c.Namespace, cmp.Or(c.Poll, DefaultCatalogPoll), err)
		return set, nil, nil
	}
	return set, w, nil
}

// known returns the projects of the cluster that the console knows: the ones
// the broker manages, and the ones it reports as claimed in git.
func (c *Catalog) known(ctx context.Context) (map[string]bool, error) {
	known := map[string]bool{}
	if c.Store != nil {
		held, err := c.Store.All(ctx)
		if err != nil {
			return nil, err
		}
		for id, p := range held {
			known[id] = p.Live()
		}
	}
	if c.GitProjects != nil {
		// A file that it cannot read makes them unknown and holds nothing
		// back: GitProjectsReported says why.
		if r, err := c.GitProjects(); err == nil {
			for _, p := range r.GetProjects() {
				known[p.GetProjectId()] = true
			}
		}
	}
	return known, nil
}

// served reports whether the cluster serves the Capability kind.
func (c *Catalog) served() (bool, error) {
	gv := CapabilityResource.GroupVersion().String()
	list, err := c.Discovery.ServerResourcesForGroupVersion(gv)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read what the cluster serves of %s: %w", gv, err)
	}
	return slices.ContainsFunc(list.APIResources, func(r metav1.APIResource) bool { return r.Name == CapabilityResource.Resource }), nil
}

// set returns the messages of the objects, by name.
func (c *Catalog) set(objects []unstructured.Unstructured, manages func(string) bool) []*consolev1.CapabilityReport {
	c.withheld = nil
	objects = slices.DeleteFunc(slices.Clone(objects), func(u unstructured.Unstructured) bool {
		// The console refuses the message of such a name, and with it the
		// whole set. The CRD refuses the name too.
		bad := !capabilityID.MatchString(u.GetName())
		if bad {
			c.Log.Warnf("Not reporting the Capability %s: its name is not one the console takes", u.GetName())
		}
		return bad
	})
	slices.SortFunc(objects, func(a, b unstructured.Unstructured) int { return strings.Compare(a.GetName(), b.GetName()) })
	if len(objects) > MaxCapabilities {
		c.Log.Warnf("The cluster has %d capabilities, and the console takes %d: not reporting those after %s", len(objects), MaxCapabilities, objects[MaxCapabilities-1].GetName())
		objects = objects[:MaxCapabilities]
	}
	if len(objects) == 0 {
		return []*consolev1.CapabilityReport{{Catalog: consolev1.CapabilityReport_CATALOG_EMPTY, Connector: c.Connector}}
	}
	set := make([]*consolev1.CapabilityReport, 0, len(objects))
	for _, u := range objects {
		r := reportedCapability(&u, manages)
		r.Lists, r.Forms = c.views(&u)
		set = append(set, &consolev1.CapabilityReport{
			SetSize:    int32(len(objects)),
			Catalog:    consolev1.CapabilityReport_CATALOG_SERVED,
			Capability: r,
			Connector:  c.Connector,
		})
	}
	return set
}

// accesses are the values of a Capability's spec.access. Any other, and
// none, is reported as unspecified, which is available to no project.
var accesses = map[string]consolev1.Capability_Access{
	"Open":      consolev1.Capability_ACCESS_OPEN,
	"Limited":   consolev1.Capability_ACCESS_LIMITED,
	"Withdrawn": consolev1.Capability_ACCESS_WITHDRAWN,
}

// reportedCapability returns what the broker says of the object, but for its
// lists and forms, which views returns. A field it cannot read counts as not set. manages says whether the console knows a
// project of the cluster.
func reportedCapability(u *unstructured.Unstructured, manages func(string) bool) *consolev1.CapabilityReport_ReportedCapability {
	text := func(field string, most int) string {
		v, _, _ := unstructured.NestedString(u.Object, "spec", field)
		return firstRunes(v, most)
	}
	access, _, _ := unstructured.NestedString(u.Object, "spec", "access")
	r := &consolev1.CapabilityReport_ReportedCapability{
		CapabilityId:     u.GetName(),
		DisplayName:      text("displayName", maxDisplayName),
		Description:      text("description", maxDescription),
		Category:         text("category", maxCategory),
		Contact:          text("contact", maxContact),
		Access:           accesses[access],
		EnabledByDefault: true,
	}
	if v, ok, err := unstructured.NestedBool(u.Object, "spec", "enabledByDefault"); ok || err != nil {
		r.EnabledByDefault = v
	}
	r.UseMethod = useMethod(u)
	r.Ready, r.ReadyReason = conditionOf(u, capabilityReady)
	r.Enforced, r.EnforcedReason = conditionOf(u, capabilityEnforced)

	projects := func(field string) (known []string, unknown int32) {
		list, _, _ := unstructured.NestedStringSlice(u.Object, "spec", field)
		slices.Sort(list)
		for _, id := range slices.Compact(list) {
			if manages(id) {
				known = append(known, id)
			} else {
				unknown++
			}
		}
		return known, unknown
	}
	if r.Access == consolev1.Capability_ACCESS_LIMITED {
		r.AvailableProjects, r.UnknownAvailableProjectCount = projects("projects")
	}
	if !r.EnabledByDefault {
		r.EnabledProjects, r.UnknownEnabledProjectCount = projects("enabledProjects")
	}
	return r
}

// useMethod is how a project uses the capability, as the cluster's Holos API
// says in status.useMethod. An older Holos API says nothing. It has no tools for
// a capability with instructions, so that one needs kubectl.
func useMethod(u *unstructured.Unstructured) consolev1.Capability_UseMethod {
	switch said, _, _ := unstructured.NestedString(u.Object, "status", "useMethod"); said {
	case "Connector":
		return consolev1.Capability_USE_METHOD_CONNECTOR
	case "Kubectl":
		return consolev1.Capability_USE_METHOD_KUBECTL
	}
	if v, _, err := unstructured.NestedString(u.Object, "spec", "instructions"); v != "" || err != nil {
		return consolev1.Capability_USE_METHOD_KUBECTL
	}
	return consolev1.Capability_USE_METHOD_CONNECTOR
}

// conditionOf returns whether the object's condition is True, and its reason.
// It never returns the condition's message, which names hosts and projects.
func conditionOf(u *unstructured.Unstructured, conditionType string) (bool, string) {
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, c := range conds {
		m, ok := c.(map[string]any)
		if !ok || m["type"] != conditionType {
			continue
		}
		reason, _ := m["reason"].(string)
		if len(reason) > maxConditionReason || !conditionReason.MatchString(reason) {
			reason = notReported
		}
		return m["status"] == "True", reason
	}
	return false, notReported
}

// firstRunes returns the first most characters of s. The CRD holds each
// text to its length already.
func firstRunes(s string, most int) string {
	n := 0
	for i := range s {
		if n == most {
			return s[:i]
		}
		n++
	}
	return s
}

// send sends the set under the next number.
func (c *Catalog) send(set []*consolev1.CapabilityReport) error {
	number, err := c.nextNumber()
	if err != nil {
		return err
	}
	now := timestamppb.New(c.now())
	messages := make([]*consolev1.CapabilityReport, 0, len(set))
	for _, r := range set {
		m := proto.Clone(r).(*consolev1.CapabilityReport)
		m.SetNumber, m.ReportTime = number, now
		messages = append(messages, m)
	}
	return c.Reporter.ReportCapabilities(messages)
}

// catalogFile is what the broker keeps of the sets it sent, and in files of
// their own, of the reports of the projects claimed in git and of what the
// projects made.
type catalogFile struct {
	// SetNumber is the number of the last set or report.
	SetNumber int64 `json:"setNumber"`
}

// nextNumber returns the number of the next set and keeps it before a
// message carries it.
func (c *Catalog) nextNumber() (int64, error) {
	return nextNumber(c.File, "capabilities", c.now(), c.Log)
}

// nextNumber returns the number of the next report of what, and keeps it in
// file. It is the time in seconds since the epoch, or one more
// than the last number where that is higher, so it grows also when the
// clock goes back by less than a day, or the file is lost. A last number a day
// or more ahead does not count: a clock that was far ahead made it, and the
// console refuses the number after it.
func nextNumber(file, what string, now time.Time, log *logrus.Entry) (int64, error) {
	last := lastNumber(file, what, log)
	n := numberAfter(last, now)
	if n <= last {
		log.Warnf("The last report of the %s had the number %d, a day or more ahead of this clock: numbering by the clock again. If the clock is wrong now, the console ignores the reports until it is right", what, last)
	}
	return n, keepNumber(file, n)
}

// lastNumber returns the number that file keeps, or 0 when it has none.
func lastNumber(file, what string, log *logrus.Entry) int64 {
	var f catalogFile
	b, err := os.ReadFile(file)
	if err == nil {
		err = json.Unmarshal(b, &f)
	}
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Warnf("Numbering the %s by the clock alone: read %s: %v", what, file, err)
		}
		return 0
	}
	return f.SetNumber
}

// numberAfter returns the number of the report after the one of number last.
// It is not above last only when last is a day or more ahead of now.
func numberAfter(last int64, now time.Time) int64 {
	if last < now.Add(maxSetAhead).Unix() {
		return max(now.Unix(), last+1)
	}
	return now.Unix()
}

// keepNumber writes the number of a report to file.
func keepNumber(file string, n int64) error {
	b, err := json.Marshal(catalogFile{SetNumber: n})
	if err != nil {
		return err
	}
	if err := writeFile(file, append(b, '\n')); err != nil {
		return fmt.Errorf("keep the number of the report: %w", err)
	}
	return nil
}

// sameSet reports whether two sets, with no number and no time, say the same.
func sameSet(a, b []*consolev1.CapabilityReport) bool {
	return slices.EqualFunc(a, b, func(x, y *consolev1.CapabilityReport) bool { return proto.Equal(x, y) })
}

// outcome sets the condition of a set that is sent, or that err kept back.
func (c *Catalog) outcome(set []*consolev1.CapabilityReport, err error) {
	if err != nil {
		c.condition(status.False, CapabilitiesNotSent, "the broker did not send what the cluster offers its projects: "+err.Error())
		return
	}
	if len(set) == 1 && set[0].GetCatalog() == consolev1.CapabilityReport_CATALOG_NO_HOLOS_API {
		c.condition(status.True, NoHolosAPI, "the cluster does not serve the Holos API's kind Capability, and the broker reported that it has no catalog")
		return
	}
	msg := fmt.Sprintf("the broker reported what the cluster offers its projects: %d capabilities, of namespace %s", set[0].GetSetSize(), c.Namespace)
	if n := len(c.withheld); n > 0 {
		msg += fmt.Sprintf("; it left out the lists and the forms of %d of them, the first %s, which are more than %d KiB together", n, c.withheld[0], catalog.MaxViewBytes>>10)
	}
	c.condition(status.True, CatalogReported, msg)
}

func (c *Catalog) condition(s status.ConditionStatus, r status.Reason, msg string) {
	if c.Conditions != nil {
		c.Conditions.Set(status.Condition{Type: Reported, Status: s, Reason: r, Message: msg})
	}
}

func (c *Catalog) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// NewConnector returns the cluster's connector at uri, or nil when uri is
// empty. The console takes an address in one form alone, since a person
// pastes it into a command and signs in there: https, a DNS name in lower
// case, an optional port and an optional path.
func NewConnector(uri string, cloudReachable bool) (*consolev1.ClusterConnector, error) {
	if uri == "" {
		return nil, nil
	}
	m := connectorURI.FindStringSubmatch(uri)
	if m == nil || len(uri) > maxConnectorURI {
		return nil, fmt.Errorf("%q is not https:// with a DNS name in lower case, an optional port and an optional path, of at most %d characters", uri, maxConnectorURI)
	}
	labels := strings.Split(m[1], ".")
	_, numeric := strconv.ParseUint(labels[len(labels)-1], 0, 64)
	if len(m[1]) > 253 || numeric == nil || slices.ContainsFunc(labels, func(l string) bool { return !hostLabel.MatchString(l) }) {
		return nil, fmt.Errorf("the host %q is not a DNS name", m[1])
	}
	if m[2] != "" {
		if p, err := strconv.ParseUint(m[2], 10, 16); err != nil || p == 0 {
			return nil, fmt.Errorf("the port %s is not a port", m[2])
		}
	}
	return &consolev1.ClusterConnector{Uri: uri, CloudReachable: cloudReachable}, nil
}
