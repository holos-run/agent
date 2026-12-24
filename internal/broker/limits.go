// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"

	"github.com/sirupsen/logrus"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// ResourceQuotaResource is the resource of the quota that holds a project's
// limits.
var ResourceQuotaResource = schema.GroupVersionResource{Version: "v1", Resource: "resourcequotas"}

// Limits are what the platform team says in git of how much a project may use:
// the default of each figure, and the maximum that an owner may raise it to.
type Limits struct {
	// quota is the name of the ResourceQuota in each project's namespace.
	quota   string
	figures map[string]limitFigure
}

// limitFigure is one figure, in the amounts of delegation.ParseLimit. restore is
// the room for the restore of a database, which the quota has on top of the
// limit.
type limitFigure struct{ def, max, restore int64 }

// LimitsFile returns a function that reads the limits from the file source, or
// nil when source is empty: the broker then takes no raise and reports no limit.
func LimitsFile(source string) func() (*Limits, error) {
	if source == "" {
		return nil
	}
	return func() (*Limits, error) {
		b, err := os.ReadFile(source)
		if err != nil {
			return nil, err
		}
		l, err := parseLimits(b)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", source, err)
		}
		return l, nil
	}
}

// parseLimits reads the file the platform team's package renders. A field this
// release does not know is ignored, and one it needs must be there.
func parseLimits(b []byte) (*Limits, error) {
	var f struct {
		Quota   string `json:"quota"`
		Figures map[string]struct {
			Default string `json:"default"`
			Maximum string `json:"maximum"`
			Restore string `json:"restore"`
		} `json:"figures"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, err
	}
	if f.Quota == "" || len(f.Figures) == 0 {
		return nil, fmt.Errorf("it has no quota or no figures")
	}
	if len(f.Figures) > delegation.MaxLimitRaises {
		return nil, fmt.Errorf("it has %d figures, more than %d", len(f.Figures), delegation.MaxLimitRaises)
	}
	l := &Limits{quota: f.Quota, figures: map[string]limitFigure{}}
	for name, v := range f.Figures {
		var (
			o   limitFigure
			err error
		)
		if o.def, err = delegation.ParseLimit(name, v.Default); err != nil {
			return nil, fmt.Errorf("the default: %w", err)
		}
		if o.max, err = delegation.ParseLimit(name, v.Maximum); err != nil {
			return nil, fmt.Errorf("the maximum: %w", err)
		}
		if v.Restore != "" {
			if o.restore, err = delegation.ParseLimit(name, v.Restore); err != nil {
				return nil, fmt.Errorf("the room for a restore: %w", err)
			}
		}
		if o.def > o.max {
			return nil, fmt.Errorf("the default of %s, %s, is above its maximum %s", name, v.Default, v.Maximum)
		}
		l.figures[name] = o
	}
	return l, nil
}

// limitRefusal is why the cluster does not hold a limit as an owner asked for
// it, and the maximum when there is one.
type limitRefusal struct {
	reason  delegationv1.Answer_RefusedLimit_Reason
	maximum string
}

// limitRaises are the raises of one owner change: the limits the root is to hold,
// and why it does not hold the others as asked.
type limitRaises struct {
	want    map[string]int64
	refused map[string]limitRefusal
}

// limitRaises compares the raises of the owner change c with the maximums of the
// platform team, which always win. held is what the root holds.
//
// A raise above the maximum changes nothing: the root keeps the limit it held,
// or the maximum where the platform team lowered it below that. One that is not
// above the default is not held, since the project has the default. While the
// broker cannot read the maximums it takes no higher limit, and still lowers
// one: who may use a project does not wait for the file.
func (h *Handlers) limitRaises(c delegation.Claims, held map[string]int64) limitRaises {
	out := limitRaises{want: map[string]int64{}, refused: map[string]limitRefusal{}}
	if len(c.Limits) == 0 {
		return out
	}
	var (
		limits *Limits
		err    error
	)
	if h.Limits != nil {
		if limits, err = h.Limits(); err != nil {
			h.Log.Warnf("Taking no higher limit for project %s: the broker cannot read the maximums that the platform team sets: %v", c.Project, err)
		}
	}
	for _, r := range c.Limits {
		n, err := delegation.ParseLimit(r.Figure, r.Value)
		if err != nil {
			// The record is valid, so this is a figure of a later release.
			out.refused[r.Figure] = limitRefusal{reason: delegationv1.Answer_RefusedLimit_REASON_NO_SUCH_FIGURE}
			continue
		}
		keep := n
		if limits == nil {
			if keep = min(n, held[r.Figure]); keep < n {
				out.refused[r.Figure] = limitRefusal{reason: delegationv1.Answer_RefusedLimit_REASON_NOT_TAKEN}
			}
			if keep > 0 {
				out.want[r.Figure] = keep
			}
			continue
		}
		f, ok := limits.figures[r.Figure]
		if !ok {
			out.refused[r.Figure] = limitRefusal{reason: delegationv1.Answer_RefusedLimit_REASON_NO_SUCH_FIGURE}
			continue
		}
		if n > f.max {
			out.refused[r.Figure] = limitRefusal{reason: delegationv1.Answer_RefusedLimit_REASON_ABOVE_MAXIMUM, maximum: delegation.FormatLimit(r.Figure, f.max)}
			keep = min(held[r.Figure], f.max)
		}
		if keep > f.def {
			out.want[r.Figure] = keep
		}
	}
	return out
}

// lost says why the root does not hold the raise r as asked, when held is what
// it holds, and false when it does or needs none.
func (o limitRaises) lost(r delegation.LimitRaise, held map[string]int64) (limitRefusal, bool) {
	if why, ok := o.refused[r.Figure]; ok {
		return why, true
	}
	if want, ok := o.want[r.Figure]; ok && held[r.Figure] == want {
		return limitRefusal{}, false
	} else if !ok && o.want != nil {
		return limitRefusal{}, false
	}
	return limitRefusal{reason: delegationv1.Answer_RefusedLimit_REASON_NOT_TAKEN}, true
}

// answer sets on a the limits the root holds, and each raise of c that it does
// not hold as asked, with the reason.
func (o limitRaises) answer(a *delegationv1.Answer, c delegation.Claims, held map[string]int64) {
	for _, f := range slices.Sorted(maps.Keys(held)) {
		// Only somebody else can have written a figure that is none.
		if delegation.ValidLimitFigure(f) == nil {
			a.Limits = append(a.Limits, &delegationv1.LimitRaise{Figure: f, Value: delegation.FormatLimit(f, held[f])})
		}
	}
	for _, r := range c.Limits {
		if why, ok := o.lost(r, held); ok {
			a.RefusedLimits = append(a.RefusedLimits, &delegationv1.Answer_RefusedLimit{
				Limit: &delegationv1.LimitRaise{Figure: r.Figure, Value: r.Value}, Reason: why.reason, Maximum: why.maximum,
			})
		}
	}
}

// recordLimits writes a line to the log for each limit that c changed and each
// raise it did not get, with the fields that every record of the platform has.
func (h *Handlers) recordLimits(c delegation.Claims, o limitRaises, before, after map[string]int64) {
	asked := map[string]delegation.LimitRaise{}
	for _, r := range c.Limits {
		asked[r.Figure] = r
	}
	entry := func(figure string) *logrus.Entry {
		e := h.Log.WithFields(logrus.Fields{"service.name": Name, "holos.project": c.Project, "holos.limit.figure": figure})
		if r, ok := asked[figure]; ok {
			// The person's ID in the console, and never their email. It is
			// not user.id, which is Keycloak's.
			e = e.WithField("holos.approver", r.Raiser)
		}
		return e
	}
	// 0 is a figure whose limit is the platform's default.
	text := func(figure string, n int64) string {
		if n == 0 {
			return "default"
		}
		return delegation.FormatLimit(figure, n)
	}
	figures := map[string]bool{}
	for f := range before {
		figures[f] = true
	}
	for f := range after {
		figures[f] = true
	}
	for _, f := range slices.Sorted(maps.Keys(figures)) {
		if before[f] == after[f] {
			continue
		}
		e := entry(f).WithFields(logrus.Fields{"holos.limit.from": text(f, before[f]), "holos.limit.to": text(f, after[f])})
		if after[f] > before[f] {
			e.WithField("event.name", "project_limit.raised").Info("An owner raised a limit of the project")
			continue
		}
		e.WithField("event.name", "project_limit.lowered").Info("A limit of the project is lowered")
	}
	refused := map[string]string{}
	for _, r := range c.Limits {
		why, ok := o.lost(r, after)
		if !ok {
			continue
		}
		said := r.Value + " " + why.reason.String() + " " + why.maximum
		refused[r.Figure] = said
		// The console signs the record again every few minutes.
		h.mu.Lock()
		again := h.refusedLimits[c.Project][r.Figure] == said
		h.mu.Unlock()
		if again {
			continue
		}
		e := entry(r.Figure).WithFields(logrus.Fields{"event.name": "project_limit.refused", "holos.limit.to": r.Value, "reason": why.reason.String()})
		if why.maximum != "" {
			e = e.WithField("holos.limit.maximum", why.maximum)
		}
		e.Warn("An owner's raise of a limit is refused")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.refusedLimits == nil {
		h.refusedLimits = map[string]map[string]string{}
	}
	h.refusedLimits[c.Project] = refused
}

// limitsPatch is the merge patch that makes the limits of a root that holds held
// the ones of want: a figure that is gone is null, and so is an empty map.
func limitsPatch(held, want map[string]int64) any {
	if len(want) == 0 {
		return nil
	}
	out := map[string]any{}
	for f := range held {
		out[f] = nil
	}
	for f, n := range want {
		out[f] = n
	}
	return out
}

// report returns the limits of a project whose namespace has the quota u.
func (l *Limits) report(u *projectQuota) []*consolev1.ProjectObjectsReport_ReportedLimit {
	var out []*consolev1.ProjectObjectsReport_ReportedLimit
	for _, f := range slices.Sorted(maps.Keys(l.figures)) {
		hard, ok := amountOf(f, u.hard[f])
		if !ok {
			continue
		}
		used, _ := amountOf(f, u.used[f])
		o := l.figures[f]
		out = append(out, &consolev1.ProjectObjectsReport_ReportedLimit{
			Figure: f, Used: delegation.FormatLimit(f, used), Limit: delegation.FormatLimit(f, max(hard-o.restore, 0)),
			DefaultLimit: delegation.FormatLimit(f, o.def), Maximum: delegation.FormatLimit(f, o.max),
		})
	}
	return out
}

// amountOf returns a quantity of the API server as an amount of
// delegation.ParseLimit, rounded up.
func amountOf(figure, quantity string) (int64, bool) {
	q, err := resource.ParseQuantity(quantity)
	if err != nil || q.Sign() < 0 {
		return 0, false
	}
	switch figure {
	case "requests.cpu":
		return q.MilliValue(), true
	case "requests.memory", "limits.memory", "requests.storage":
		v := q.Value()
		n := v >> 20
		if v&(1<<20-1) != 0 {
			n++
		}
		return n, true
	}
	return q.Value(), true
}

// projectQuota is what the broker keeps of a project's ResourceQuota.
type projectQuota struct{ hard, used map[string]string }

func quotaOf(u *unstructured.Unstructured) *projectQuota {
	q := &projectQuota{}
	q.hard, _, _ = unstructured.NestedStringMap(u.Object, "spec", "hard")
	q.used, _, _ = unstructured.NestedStringMap(u.Object, "status", "used")
	return q
}
