// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// testLimits is the file the distribution's package renders.
const testLimits = `{
	"quota": "the-quota",
	"figures": {
		"limits.memory": {"default": "8Gi", "maximum": "16Gi", "restore": "2Gi"},
		"pods": {"default": "20", "maximum": "50", "restore": "2"},
		"requests.cpu": {"default": "2", "maximum": "4", "restore": "500m"},
		"count/widgets.example.com": {"default": "3", "maximum": "10"}
	}
}`

// raises returns raises, each FIGURE=LIMIT, of the person user_1.
func raises(s ...string) []delegation.LimitRaise {
	var out []delegation.LimitRaise
	for _, r := range s {
		f, v, _ := strings.Cut(r, "=")
		out = append(out, delegation.LimitRaise{Figure: f, Value: v, Raiser: "user_1"})
	}
	return delegation.SortLimitRaises(out)
}

// answeredLimits returns what an answer says of the limits: the ones the cluster
// holds, and the others with their reasons.
func answeredLimits(a *delegationv1.Answer) (held, refused []string) {
	for _, m := range a.GetLimits() {
		held = append(held, m.GetFigure()+"="+m.GetValue())
	}
	for _, r := range a.GetRefusedLimits() {
		refused = append(refused, strings.TrimSpace(fmt.Sprintf("%s=%s %s %s", r.GetLimit().GetFigure(), r.GetLimit().GetValue(), strings.TrimPrefix(r.GetReason().String(), "REASON_"), r.GetMaximum())))
	}
	return held, refused
}

func TestLimitsFile(t *testing.T) {
	if LimitsFile("") != nil {
		t.Fatal("no file gave a reader")
	}
	if _, err := LimitsFile(filepath.Join(t.TempDir(), "none"))(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a missing file gave %v", err)
	}
	l, err := parseLimits([]byte(testLimits))
	if err != nil {
		t.Fatal(err)
	}
	if want := (limitFigure{def: 2000, max: 4000, restore: 500}); l.quota != "the-quota" || l.figures["requests.cpu"] != want {
		t.Fatalf("%+v", l)
	}
	for name, edit := range map[string][2]string{
		"no quota":                    {`"quota"`, `"name"`},
		"no figures":                  {`"figures"`, `"limits"`},
		"no maximum":                  {`"maximum": "4"`, `"max": "4"`},
		"no default":                  {`"default": "2"`, `"def": "2"`},
		"a default above the maximum": {`"default": "2"`, `"default": "5"`},
		"a room that is no amount":    {`"500m"`, `"0.5"`},
		"a figure that is none":       {`"pods"`, `"services"`},
		"not JSON":                    {`{`, `[`},
	} {
		if _, err := parseLimits([]byte(strings.Replace(testLimits, edit[0], edit[1], 1))); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestLimitRaises(t *testing.T) {
	limits, err := parseLimits([]byte(testLimits))
	if err != nil {
		t.Fatal(err)
	}
	read := func() (*Limits, error) { return limits, nil }
	broken := func() (*Limits, error) { return nil, errors.New("broken") }
	type held = map[string]int64
	for _, tt := range []struct {
		name    string
		limits  func() (*Limits, error)
		held    held
		raise   string
		want    held
		refused string
	}{
		{"within the maximum", read, nil, "pods=30", held{"pods": 30}, ""},
		{"to the maximum", read, nil, "requests.cpu=4", held{"requests.cpu": 4000}, ""},
		{"above it", read, nil, "pods=51", held{}, "pods=51 ABOVE_MAXIMUM 50"},
		{"above it, on top of a raise", read, held{"pods": 30}, "pods=51", held{"pods": 30}, "pods=51 ABOVE_MAXIMUM 50"},
		{"a maximum that is lowered under a raise", read, held{"pods": 60}, "pods=60", held{"pods": 50}, "pods=60 ABOVE_MAXIMUM 50"},
		{"the default", read, held{"pods": 30}, "pods=20", held{}, ""},
		{"below the default", read, nil, "pods=5", held{}, ""},
		{"a lower raise", read, held{"pods": 40}, "pods=30", held{"pods": 30}, ""},
		{"a figure with no maximum", read, nil, "requests.storage=1Gi", held{}, "requests.storage=1Gi NO_SUCH_FIGURE"},
		{"a file that is broken", broken, held{"pods": 30}, "pods=40", held{"pods": 30}, "pods=40 NOT_TAKEN"},
		{"a lower raise with a file that is broken", broken, held{"pods": 40}, "pods=30", held{"pods": 30}, ""},
		{"no file", nil, nil, "pods=30", held{}, "pods=30 NOT_TAKEN"},
	} {
		h := &Handlers{Log: quietLog(), Limits: tt.limits}
		c := delegation.Claims{Limits: raises(tt.raise)}
		got := h.limitRaises(c, tt.held)
		if !maps.Equal(got.want, tt.want) {
			t.Errorf("%s: %v, want %v", tt.name, got.want, tt.want)
		}
		a := &delegationv1.Answer{}
		got.answer(a, c, got.want)
		if _, refused := answeredLimits(a); strings.Join(refused, ",") != tt.refused {
			t.Errorf("%s: refused %q, want %q", tt.name, refused, tt.refused)
		}
	}
}

// TestReportedLimits: the limit of a report has no room for a restore, and what
// is used is rounded up.
func TestReportedLimits(t *testing.T) {
	l, err := parseLimits([]byte(testLimits))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, r := range l.report(&projectQuota{
		hard: map[string]string{"requests.cpu": "3500m", "limits.memory": "10Gi", "pods": "22", "services": "4"},
		used: map[string]string{"requests.cpu": "1.2505", "limits.memory": "1500M", "pods": "7"},
	}) {
		got = append(got, strings.Join([]string{r.GetFigure(), r.GetUsed(), r.GetLimit(), r.GetDefaultLimit(), r.GetMaximum()}, " "))
	}
	want := []string{"limits.memory 1431Mi 8Gi 8Gi 16Gi", "pods 7 20 20 50", "requests.cpu 1251m 3 2 4"}
	if !slices.Equal(got, want) {
		t.Fatalf("%q, want %q", got, want)
	}
}

// testRootLimits is a part of TestHandlersAgainstAPIServer: the limits that the
// owners of a project of the console raise.
func (w *world) testRootLimits(t *testing.T) {
	ctx := t.Context()
	h, sub := w.handlers(true)
	lines := hostLog(h)
	file := filepath.Join(t.TempDir(), "limits.json")
	write := func(content string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(testLimits)
	h.Limits = LimitsFile(file)
	const project = "raised"
	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	apply := func(gen int64, viewers, asked, want, wantRefused, wantEvents []string) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Owners: []string{"ann@example.com"}, Viewers: viewers, Limits: raises(asked...),
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		last := a[len(a)-1]
		held, refused := answeredLimits(last)
		if last.GetState() != delegationv1.Answer_STATE_APPLIED || !slices.Equal(held, want) || !slices.Equal(refused, wantRefused) {
			t.Fatalf("answer %v, want it applied with %q and %q refused", last, want, wantRefused)
		}
		u := w.root(project)
		got, err := rootLimits(u)
		var gotText []string
		for _, f := range slices.Sorted(maps.Keys(got)) {
			gotText = append(gotText, f+"="+delegation.FormatLimit(f, got[f]))
		}
		m, rev, _ := rootMembers(u)
		if err != nil || rev != gen || !slices.Equal(gotText, want) || !slices.Equal(m.Viewers, viewers) {
			t.Fatalf("the root holds %q and viewers %q at %d (%v), want %q and %q at %d", gotText, m.Viewers, rev, err, want, viewers, gen)
		}
		var events []string
		for _, l := range lines(t) {
			if l["holos.project"] != project || l["service.name"] != Name {
				t.Fatalf("the line has no project or no service: %v", l)
			}
			s := fmt.Sprint(strings.TrimPrefix(l["event.name"].(string), "project_limit."), " ", l["holos.limit.figure"], " ", l["holos.limit.to"])
			if v, ok := l["holos.approver"]; ok {
				s += fmt.Sprint(" ", v)
			}
			events = append(events, s)
		}
		if !slices.Equal(events, wantEvents) {
			t.Fatalf("the log has %q, want %q", events, wantEvents)
		}
	}
	list := func(s ...string) []string { return s }

	apply(1, nil, nil, nil, nil, nil)
	apply(2, nil, list("pods=30", "requests.cpu=8"), list("pods=30"), list("requests.cpu=8 ABOVE_MAXIMUM 4"),
		list("raised pods 30 user_1", "refused requests.cpu 8 user_1"))
	// Signed again, it changes nothing, and the log does not repeat the
	// refusal.
	apply(2, nil, list("pods=30", "requests.cpu=8"), list("pods=30"), list("requests.cpu=8 ABOVE_MAXIMUM 4"), nil)
	// One more raise, and the first goes back to the default.
	apply(3, nil, list("limits.memory=12Gi"), list("limits.memory=12Gi"), nil,
		list("raised limits.memory 12Gi user_1", "lowered pods default"))

	// The platform team lowers the maximum, and the next signing of the same
	// change lowers the limit. When they raise it again, the limit comes back.
	write(strings.Replace(testLimits, `"16Gi"`, `"10Gi"`, 1))
	apply(3, nil, list("limits.memory=12Gi"), list("limits.memory=10Gi"), list("limits.memory=12Gi ABOVE_MAXIMUM 10Gi"),
		list("lowered limits.memory 10Gi user_1", "refused limits.memory 12Gi user_1"))
	write(testLimits)
	apply(3, nil, list("limits.memory=12Gi"), list("limits.memory=12Gi"), nil, list("raised limits.memory 12Gi user_1"))

	// While the maximums cannot be read, nothing rises, and the members change.
	write("{")
	bob := list("bob@example.com")
	apply(4, bob, list("limits.memory=12Gi", "pods=30"), list("limits.memory=12Gi"), list("pods=30 NOT_TAKEN"), list("refused pods 30 user_1"))
	apply(5, bob, nil, nil, nil, list("lowered limits.memory default"))
	write(testLimits)

	// A root definition from before the field holds back no member.
	schema := ownersOnlySchema()
	props := schema.OpenAPIV3Schema.Properties["spec"].Properties
	props[ViewersField], props[EnabledCapabilitiesField], props[ApprovedHostsField] = props[OwnersField], props[OwnersField], props[OwnersField]
	props[DisplayNameField], props[DescriptionField] = apiextensionsv1.JSONSchemaProps{Type: "string"}, apiextensionsv1.JSONSchemaProps{Type: "string"}
	w.setRootSchema(schema)
	w.rootFieldServed(t, project, LimitsField, false)
	apply(6, nil, list("pods=30"), nil, list("pods=30 NOT_TAKEN"), list("refused pods 30 user_1"))
	w.setRootSchema(openSchema())
	w.rootFieldServed(t, project, LimitsField, true)
	apply(6, nil, list("pods=30"), list("pods=30"), nil, list("raised pods 30 user_1"))

	// A broker with no file takes no new one.
	h.Limits = nil
	apply(7, nil, list("pods=40"), list("pods=30"), list("pods=40 NOT_TAKEN"), list("refused pods 40 user_1"))
}

// TestLimitsReports: a change of a limit is reported at once, and a change of
// what the project uses at most once a minute.
func TestLimitsReports(t *testing.T) {
	w := newObjectsWorld(t, "")
	l, err := parseLimits([]byte(testLimits))
	if err != nil {
		t.Fatal(err)
	}
	w.limits = l
	w.quota = &madeKind{
		objects: cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{byNamespace: cache.MetaNamespaceIndexFunc}),
		synced:  func() bool { return true },
	}
	w.project("alpha")
	quota := func(hard, used string) *madeObject {
		return &madeObject{ObjectMeta: metav1.ObjectMeta{Namespace: "alpha", Name: "the-quota"}, quota: &projectQuota{hard: map[string]string{"pods": hard}, used: map[string]string{"pods": used}}}
	}
	last := quota("22", "1")
	set := func(q *madeObject) {
		t.Helper()
		if err := w.quota.objects.Add(q); err != nil {
			t.Fatal(err)
		}
		w.used, w.changed = nil, nil
		w.update(last, q)
		last = q
		w.projects["alpha"].dirty = w.projects["alpha"].dirty || w.changed["alpha"]
		w.projects["alpha"].used = w.projects["alpha"].used || w.used["alpha"]
		w.report(t.Context())
	}
	check := func(n int, want string) {
		t.Helper()
		got := w.sub.reports(t)
		if len(got) != n {
			t.Fatalf("%d reports, want %d", len(got), n)
		}
		r := got[n-1].GetLimits()
		if len(r) != 1 || r[0].GetUsed()+" of "+r[0].GetLimit() != want {
			t.Fatalf("%v, want %s", r, want)
		}
	}
	set(quota("22", "1"))
	check(1, "1 of 20")
	set(quota("22", "2"))
	check(1, "1 of 20")
	w.at = w.at.Add(usageSpacing)
	w.report(t.Context())
	check(2, "2 of 20")
	set(quota("32", "2"))
	check(3, "2 of 30")
}

// testLimitsRead is a part of TestObjectsAgainstAPIServer: the broker reads the
// quota of the platform's name alone.
func testLimitsRead(t *testing.T, admin kubernetes.Interface, offer func(), latest func(string) *consolev1.ProjectObjectsReport) {
	ctx := t.Context()
	quotas := admin.CoreV1().ResourceQuotas("alpha")
	quantities := func(pods string) corev1.ResourceList {
		return corev1.ResourceList{corev1.ResourcePods: resource.MustParse(pods)}
	}
	for _, name := range []string{"the-quota", "keep-another"} {
		q, err := quotas.Create(ctx, &corev1.ResourceQuota{
			ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: corev1.ResourceQuotaSpec{Hard: quantities("22")},
		}, metav1.CreateOptions{})
		if err != nil {
			t.Fatal(err)
		}
		q.Status = corev1.ResourceQuotaStatus{Hard: quantities("22"), Used: quantities("3")}
		if _, err := quotas.UpdateStatus(ctx, q, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	is := func(want string) func() bool {
		return func() bool {
			offer()
			var got []string
			for _, l := range latest("alpha").GetLimits() {
				got = append(got, l.GetFigure()+" "+l.GetUsed()+" of "+l.GetLimit())
			}
			return strings.Join(got, ",") == want
		}
	}
	eventually(t, "the limits once the broker may read them", is("pods 3 of 20"))
	q, err := quotas.Get(ctx, "the-quota", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	q.Spec.Hard = quantities("42")
	if _, err := quotas.Update(ctx, q, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the raised limit", is("pods 3 of 40"))
}
