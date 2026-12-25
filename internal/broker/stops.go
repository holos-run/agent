// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	"github.com/holos-run/api/stops"
)

// StopsRevisionAnnotation is the counter of the owner change that the annotation
// stops.Annotation came from, on the namespace of a project claimed in git. It
// is not EnabledCapabilitiesRevisionAnnotation, since the broker can take the
// stops of a change whose other choices it refuses.
const StopsRevisionAnnotation = "console.holos.run/stops-revision"

// maxAppKinds is the most kinds that a ClaimPolicy names as stoppable, or as those that
// a model share is for.
const maxAppKinds = 20

var appKind = regexp.MustCompile(`^[A-Z][A-Za-z0-9]{0,62}$`)

// AppKinds reads kinds of apps and agents, joined with commas: those whose controllers
// on the cluster obey a stop, or those whose names the model gateway knows. Empty is
// none, and the broker then takes no stop, or no model share.
func AppKinds(v string) ([]string, error) {
	kinds := splitList(v)
	if len(kinds) > maxAppKinds {
		return nil, fmt.Errorf("%d kinds, more than %d", len(kinds), maxAppKinds)
	}
	for _, k := range kinds {
		if !appKind.MatchString(k) || k == delegation.KindProject {
			return nil, fmt.Errorf("%q is not the kind of an app or an agent", k)
		}
	}
	return kinds, nil
}

type (
	heldStops map[delegation.StopTarget]delegation.Stop

	// refusedStops are the stops and the lifts of an owner change that the
	// cluster did not take. No target is in both lists of a change.
	refusedStops map[delegation.StopTarget]delegationv1.Answer_RefusedStop_Reason
)

// stopChange is what became of the stops and the lifts of one owner change. The
// zero value is that of a change whose stops the broker did not look at.
type stopChange struct {
	// known is whether the broker could read what the cluster holds, and held is
	// what it holds now.
	known   bool
	held    heldStops
	refused refusedStops
}

// answer sets on a the stops that the cluster holds, with no email, and the ones
// of c that it did not take.
func (s stopChange) answer(a *delegationv1.Answer, c delegation.Claims) {
	a.StopsKnown = s.known
	for _, stop := range delegation.SortStops(slices.Collect(maps.Values(s.held))) {
		if stop.Validate() != nil {
			// Only somebody else can have written it.
			continue
		}
		stop.Email = ""
		a.Stops = append(a.Stops, stop.Proto())
	}
	refuse := func(t delegation.StopTarget, lift bool) {
		if reason, ok := s.refused[t]; ok {
			a.RefusedStops = append(a.RefusedStops, &delegationv1.Answer_RefusedStop{
				Kind: t.Kind, Name: t.Name, Authority: t.Authority.Proto(), Lift: lift, Reason: reason,
			})
		}
	}
	for _, stop := range c.Stops {
		refuse(stop.StopTarget, false)
	}
	for _, l := range c.StopLifts {
		refuse(l.StopTarget, true)
	}
}

// mergeStops returns what the cluster is to hold after the owner change c, when it
// holds held, and why it does not take the rest. A stop that c names neither as a
// stop nor as a lift stays. owner says whether the person of the address is an
// owner of a project that git claims. It is nil for a project of the console,
// which says itself who its owners are.
func (h *Handlers) mergeStops(c delegation.Claims, held heldStops, owner func(email string) bool) (heldStops, refusedStops) {
	want, refused := maps.Clone(held), refusedStops{}
	if want == nil {
		want = heldStops{}
	}
	may := func(a delegation.StopAuthority, email string) bool {
		return a != delegation.StopByOwner || owner == nil || owner(email)
	}
	// The lifts first, so that a new stop finds the room that they make.
	for _, l := range c.StopLifts {
		if _, ok := held[l.StopTarget]; !ok {
			continue
		}
		switch {
		case !l.Allowed():
			refused[l.StopTarget] = delegationv1.Answer_RefusedStop_REASON_PLATFORM_TEAM
		case !may(l.LifterAuthority, l.Email):
			refused[l.StopTarget] = delegationv1.Answer_RefusedStop_REASON_NOT_AN_OWNER
		default:
			delete(want, l.StopTarget)
		}
	}
	count := map[delegation.StopAuthority]int{}
	for t := range want {
		if t.Kind != delegation.KindProject {
			count[t.Authority]++
		}
	}
	for _, s := range c.Stops {
		has, ok := held[s.StopTarget]
		switch {
		case ok && has == s:
			// Taken already. The person can have been an owner then, and the kind
			// one that something obeys.
			continue
		case !may(s.Authority, s.Email):
			refused[s.StopTarget] = delegationv1.Answer_RefusedStop_REASON_NOT_AN_OWNER
		case ok:
			want[s.StopTarget] = s
		case s.Kind == delegation.KindProject && len(h.StopKinds) == 0,
			s.Kind != delegation.KindProject && !slices.Contains(h.StopKinds, s.Kind):
			refused[s.StopTarget] = delegationv1.Answer_RefusedStop_REASON_KIND
		case s.Kind != delegation.KindProject && count[s.Authority] >= delegation.MaxStops:
			refused[s.StopTarget] = delegationv1.Answer_RefusedStop_REASON_LIST_FULL
		default:
			want[s.StopTarget] = s
			if s.Kind != delegation.KindProject {
				count[s.Authority]++
			}
		}
	}
	return want, refused
}

// takeStops applies the stops and the lifts of the owner change c to entries, what
// the cluster holds, as stops.Stop.Format writes each. write writes the new ones with
// the counter of c, also when they are the same ones, unless it holds both already.
// Its error is a refusal by the cluster, which holds back nothing else of c, or one
// that the loop tries again.
func (h *Handlers) takeStops(c delegation.Claims, held []stops.Stop, readErr error, owner func(email string) bool, write func(entries []string) error) (stopChange, error) {
	asked := len(c.Stops)+len(c.StopLifts) != 0
	if readErr != nil {
		// Only somebody else can have written such a list. It is not replaced: it
		// can hold a stop that nobody lifted.
		h.Log.Errorf("Taking no stop and no lift for project %s: the broker cannot read the stops that the cluster holds: %v", c.Project, readErr)
		out := stopChange{refused: refusedStops{}}
		for _, t := range targets(c) {
			out.refused[t] = delegationv1.Answer_RefusedStop_REASON_NOT_TAKEN
		}
		h.recordStops(c, nil, out)
		return out, nil
	}
	before := heldStops{}
	for _, s := range held {
		d := fromHeld(s)
		before[d.StopTarget] = d
	}
	out := stopChange{known: true, held: before}
	if !asked {
		return out, nil
	}
	want, refused := h.mergeStops(c, before, owner)
	out.refused = refused
	entries, err := formatStops(want)
	if err != nil {
		return out, err
	}
	switch err = write(entries); {
	case err == nil:
		out.held = want
	case refusedByCluster(err):
		h.Log.Errorf("The cluster refused the stops of project %s, so it keeps the ones it had: %v", c.Project, err)
		for _, s := range c.Stops {
			if _, ok := refused[s.StopTarget]; !ok && before[s.StopTarget] != s {
				refused[s.StopTarget] = delegationv1.Answer_RefusedStop_REASON_NOT_TAKEN
			}
		}
		for _, l := range c.StopLifts {
			_, has := before[l.StopTarget]
			if _, ok := refused[l.StopTarget]; !ok && has {
				refused[l.StopTarget] = delegationv1.Answer_RefusedStop_REASON_NOT_TAKEN
			}
		}
	default:
		return out, fmt.Errorf("write the stops of project %s: %w", c.Project, err)
	}
	h.recordStops(c, before, out)
	return out, nil
}

func targets(c delegation.Claims) []delegation.StopTarget {
	var out []delegation.StopTarget
	for _, s := range c.Stops {
		out = append(out, s.StopTarget)
	}
	for _, l := range c.StopLifts {
		out = append(out, l.StopTarget)
	}
	return out
}

func fromHeld(s stops.Stop) delegation.Stop {
	return delegation.Stop{
		StopTarget: delegation.StopTarget{Kind: s.Kind, Name: s.Name, Authority: delegation.StopAuthority(s.Authority)},
		Reason:     s.Reason, Person: s.Person, Email: s.Email, Time: s.Time.Unix(),
	}
}

// formatStops returns each stop as the cluster holds it, sorted by its target.
func formatStops(list heldStops) ([]string, error) {
	var out []string
	for _, s := range delegation.SortStops(slices.Collect(maps.Values(list))) {
		e, err := stops.Stop{
			Kind: s.Kind, Name: s.Name, Authority: stops.Authority(s.Authority),
			Reason: s.Reason, Person: s.Person, Email: s.Email, Time: time.Unix(s.Time, 0),
		}.Format()
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, nil
}

// rootStops returns the stops that a root holds.
func rootStops(u *unstructured.Unstructured) ([]stops.Stop, error) {
	list, _, err := unstructured.NestedStringSlice(u.Object, "spec", StopsField)
	if err != nil {
		return nil, fmt.Errorf("spec.%s of %s %s: %w", StopsField, RootKind, u.GetName(), err)
	}
	return stops.Parse(u.GetName(), stops.Join(list))
}

// rootStopsRevision returns the counter of the owner change that the stops of a root
// came from, 0 when it has none.
func rootStopsRevision(u *unstructured.Unstructured) int64 {
	rev, _, _ := unstructured.NestedInt64(u.Object, "spec", StopsRevisionField)
	return rev
}

// takeRootStops applies the stops and the lifts of the owner change c to the
// project's root, in a write of their own before the rest of c, so that nothing
// else of c holds one back. The counter of c goes with them. It returns the root as the cluster has it then.
func (h *Handlers) takeRootStops(ctx context.Context, c delegation.Claims, root *unstructured.Unstructured) (*unstructured.Unstructured, stopChange, error) {
	held, readErr := rootStops(root)
	out, err := h.takeStops(c, held, readErr, nil, func(entries []string) error {
		if has, _, err := unstructured.NestedStringSlice(root.Object, "spec", StopsField); err == nil && slices.Equal(has, entries) && rootStopsRevision(root) == c.OwnersGeneration {
			return nil
		}
		patched, err := h.patchRoot(ctx, root, map[string]any{StopsField: orNull(entries), StopsRevisionField: c.OwnersGeneration})
		if err == nil {
			root = patched
		}
		return err
	})
	return root, out, err
}

// takeGitStops applies the stops and the lifts of the owner change c to the
// annotations of the namespace ns of a project claimed in git, which has the owners
// owners, as takeRootStops does. The counter of c goes with them: an older record
// does not bring one back.
func (h *Handlers) takeGitStops(ctx context.Context, c delegation.Claims, ns *unstructured.Unstructured, owners []string) (*unstructured.Unstructured, stopChange, error) {
	held, readErr := stops.Parse(c.Project, ns.GetAnnotations()[stops.Annotation])
	owner := func(email string) bool { return slices.Contains(owners, strings.ToLower(email)) }
	rev := strconv.FormatInt(c.OwnersGeneration, 10)
	out, err := h.takeStops(c, held, readErr, owner, func(entries []string) error {
		value := stops.Join(entries)
		if ns.GetAnnotations()[StopsRevisionAnnotation] == rev && ns.GetAnnotations()[stops.Annotation] == value {
			return nil
		}
		patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
			"uid":             ns.GetUID(),
			"resourceVersion": ns.GetResourceVersion(),
			"annotations":     map[string]any{stops.Annotation: textOrNull(value), StopsRevisionAnnotation: rev},
		}})
		if err != nil {
			return err
		}
		patched, err := h.Dynamic.Resource(namespaceResource).Patch(ctx, c.Project, types.MergePatchType, patch, metav1.PatchOptions{FieldManager: Name})
		if err == nil {
			ns = patched
		}
		return err
	})
	return ns, out, err
}

// recordStops writes a line to the log for each stop that c made, each that it
// lifted and each that the cluster did not take, with the fields that every record
// of the platform has.
func (h *Handlers) recordStops(c delegation.Claims, before heldStops, o stopChange) {
	entry := func(t delegation.StopTarget, person string) *logrus.Entry {
		// The person's ID in the console, and never their email. It is not
		// user.id, which is Keycloak's.
		return stopEntry(h.Log, c.Project, t.Kind, t.Name, string(t.Authority), stops.Console).WithField("holos.approver", person)
	}
	refused := map[string]string{}
	refuse := func(e *logrus.Entry, t delegation.StopTarget, msg string) {
		reason := o.refused[t].String()
		refused[t.String()] = reason
		h.mu.Lock()
		again := h.refusedStops[c.Project][t.String()] == reason
		h.mu.Unlock()
		// The console signs the record again every few minutes.
		if !again {
			e.WithFields(logrus.Fields{"event.name": "stop.refused", "reason": reason}).Warn(msg)
		}
	}
	for _, s := range c.Stops {
		e := entry(s.StopTarget, s.Person).WithFields(logrus.Fields{"holos.stop.reason": s.Reason, "holos.stop.time": rfc3339(s.Time)})
		if _, ok := o.refused[s.StopTarget]; ok {
			refuse(e, s.StopTarget, "A stop is refused")
		} else if before[s.StopTarget] != s {
			e.WithField("event.name", "stop.made").Info("A stop is made")
		}
	}
	for _, l := range c.StopLifts {
		e := entry(l.StopTarget, l.Person).WithField("holos.stop.time", rfc3339(l.Time))
		if _, ok := o.refused[l.StopTarget]; ok {
			refuse(e, l.StopTarget, "The lift of a stop is refused")
		} else if _, ok := before[l.StopTarget]; ok {
			e.WithField("event.name", "stop.lifted").Info("A stop is lifted")
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.refusedStops == nil {
		h.refusedStops = map[string]map[string]string{}
	}
	h.refusedStops[c.Project] = refused
}

func rfc3339(at int64) string { return time.Unix(at, 0).UTC().Format(time.RFC3339) }

// stopEntry is a line of the log about one stop. A stop of everything in a project
// names no app.
func stopEntry(log *logrus.Entry, project, kind, name, by string, source stops.Source) *logrus.Entry {
	f := logrus.Fields{
		"service.name": Name, "holos.project": project, "holos.stop.by": by, "holos.stop.source": string(source),
		"client.service.kind": kind,
	}
	if kind != stops.KindProject {
		f["client.service.name"] = name
	}
	return log.WithFields(f)
}

// GitStops writes to the log the stops of the platform's Git repository, as the
// broker does those of the console: the ones in force at its start, and each that
// comes and goes after it. Git has who wrote each, and the cluster is held to them
// without the broker.
type GitStops struct {
	// Source is the file of the list, which the platform team's package renders
	// and mounts in the broker's pod. Empty is none.
	Source string
	Log    *logrus.Entry
	// Poll is DefaultCatalogPoll if 0.
	Poll time.Duration

	last    map[string][]stops.Stop
	problem string
}

// Run reads the list until ctx ends.
func (g *GitStops) Run(ctx context.Context) {
	if g.Source == "" {
		return
	}
	poll := g.Poll
	if poll <= 0 {
		poll = DefaultCatalogPoll
	}
	t := time.NewTicker(poll)
	defer t.Stop()
	for {
		g.read()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (g *GitStops) read() {
	b, err := os.ReadFile(g.Source)
	var next map[string][]stops.Stop
	if err == nil {
		next, err = stops.ParseList(b)
	}
	if err != nil {
		if g.problem != err.Error() {
			g.problem = err.Error()
			g.Log.Errorf("Cannot read the stops in Git: %v", err)
		}
		return
	}
	g.problem = ""
	first := g.last == nil
	line := func(project string, s stops.Stop, event, msg string) {
		// The person is left out: the platform team wrote the name as they like, and
		// it can be an email. Git has it.
		stopEntry(g.Log, project, s.Kind, s.Name, string(s.Authority), stops.Git).WithFields(logrus.Fields{
			"holos.stop.reason": s.Reason, "holos.stop.time": s.Time.Format(time.RFC3339), "event.name": event,
		}).Info(msg)
	}
	for _, project := range slices.Sorted(maps.Keys(next)) {
		for _, s := range next[project] {
			switch {
			case first:
				line(project, s, "stop.held", "A stop is in force")
			case !slices.Contains(g.last[project], s):
				line(project, s, "stop.made", "A stop is made")
			}
		}
	}
	for _, project := range slices.Sorted(maps.Keys(g.last)) {
		for _, s := range g.last[project] {
			if !slices.ContainsFunc(next[project], s.Same) {
				line(project, s, "stop.lifted", "A stop is lifted")
			}
		}
	}
	g.last = next
}

// revision reads a counter from an annotation of a namespace, 0 when it has none.
func (h *Handlers) revision(ns *unstructured.Unstructured, annotation string) int64 {
	v := ns.GetAnnotations()[annotation]
	if v == "" {
		return 0
	}
	rev, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		h.Log.Warnf("Reading the annotation %s of the namespace %s as 0: %v", annotation, ns.GetName(), err)
		return 0
	}
	return rev
}
