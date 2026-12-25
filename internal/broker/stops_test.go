// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-api/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/holos-run/api/delegation"
	delegationv1 "github.com/holos-run/api/gen/holos/console/delegation/v1"
	"github.com/holos-run/api/stops"
)

// stopTarget reads a target as StopTarget.String writes it.
func stopTarget(key string) delegation.StopTarget {
	p := strings.Split(key, "/")
	return delegation.StopTarget{Kind: p[0], Name: p[1], Authority: delegation.StopAuthority(p[2])}
}

// stopsOf are stops that ann made, each as its target and, after a space, its
// reason.
func stopsOf(list ...string) []delegation.Stop {
	var out []delegation.Stop
	for _, v := range list {
		key, reason, ok := strings.Cut(v, " ")
		if !ok {
			reason = `It says "no" & <stops>.`
		}
		out = append(out, delegation.Stop{StopTarget: stopTarget(key), Reason: reason, Person: "user_1", Email: "ann@example.com", Time: 1798000000})
	}
	return delegation.SortStops(out)
}

// liftsOf are lifts by ann, by the right of authority.
func liftsOf(authority delegation.StopAuthority, keys ...string) []delegation.StopLift {
	var out []delegation.StopLift
	for _, k := range keys {
		out = append(out, delegation.StopLift{StopTarget: stopTarget(k), LifterAuthority: authority, Person: "user_2", Email: "ann@example.com", Time: 1798000060})
	}
	return delegation.SortStopLifts(out)
}

// stopAnswer returns what an answer says of the stops: the ones the cluster holds,
// and the refusals.
func stopAnswer(t *testing.T, a *delegationv1.Answer) (held, refused []string) {
	t.Helper()
	for _, m := range a.GetStops() {
		if m.GetEmail() != "" {
			t.Fatalf("the answer has an email: %v", m)
		}
		held = append(held, delegation.StopsFromProto([]*delegationv1.Stop{m})[0].String())
	}
	for _, r := range a.GetRefusedStops() {
		s := delegation.StopTarget{Kind: r.GetKind(), Name: r.GetName(), Authority: delegation.StopAuthorityFromProto(r.GetAuthority())}.String()
		if r.GetLift() {
			s = "lift " + s
		}
		refused = append(refused, s+" "+strings.TrimPrefix(r.GetReason().String(), "REASON_"))
	}
	return held, refused
}

func stopEvents(lines []map[string]any) []string {
	var out []string
	for _, m := range lines {
		name := m["client.service.name"]
		if name == nil {
			name = "all"
		}
		out = append(out, fmt.Sprint(m["event.name"], " ", name, " ", m["holos.stop.by"], " ", m["holos.approver"]))
	}
	return out
}

func TestStopKinds(t *testing.T) {
	for v, want := range map[string][]string{"": nil, "Workload,Agent": {"Agent", "Workload"}} {
		if got, err := StopKinds(v); err != nil || !slices.Equal(got, want) {
			t.Errorf("%q: %q, %v", v, got, err)
		}
	}
	for _, v := range []string{"agent", "Agent, Workload", "Project"} {
		if _, err := StopKinds(v); err == nil {
			t.Errorf("%q: no error", v)
		}
	}
}

func TestMergeStops(t *testing.T) {
	const (
		agent     = "Agent/answers/owner"
		agentTeam = "Agent/answers/platform-team"
		all       = "Project/shop/owner"
		allTeam   = "Project/shop/platform-team"
	)
	many := func(n int, authority string) (out []string) {
		for i := range n {
			out = append(out, fmt.Sprintf("Workload/w%02d/%s", i, authority))
		}
		return out
	}
	anyone := func(string) bool { return true }
	nobody := func(string) bool { return false }
	both := []string{"Agent", "Workload"}
	list := func(s ...string) []string { return s }
	for _, tc := range []struct {
		name        string
		kinds, held []string
		stops       []string
		lifts       []delegation.StopLift
		owner       func(string) bool
		want        []string
		refused     []string
	}{
		{name: "a stop that the record leaves out stays", kinds: both, held: list(agent), stops: list(all), want: list(agent, all)},
		{name: "each authority has a stop of its own", kinds: both, held: list(agent), stops: list(agentTeam), want: list(agent, agentTeam)},
		{name: "an owner lifts an owner's", kinds: both, held: list(agent, agentTeam), lifts: liftsOf("owner", agent), want: list(agentTeam)},
		{name: "an owner does not lift the platform team's", kinds: both, held: list(agentTeam, allTeam), lifts: liftsOf("owner", agentTeam, allTeam), want: list(agentTeam, allTeam),
			refused: list(agentTeam+" PLATFORM_TEAM", allTeam+" PLATFORM_TEAM")},
		{name: "the platform team lifts either", kinds: both, held: list(agent, agentTeam), lifts: liftsOf("platform-team", agent, agentTeam)},
		{name: "a lift of a stop that is not there is done", kinds: both, lifts: liftsOf("owner", agentTeam)},
		{name: "a kind that nothing obeys", kinds: both[:1], stops: list(agent, "Workload/web/owner"), want: list(agent), refused: list("Workload/web/owner KIND")},
		{name: "nothing obeys a stop", stops: list(agent, all), refused: list(agent+" KIND", all+" KIND")},
		{name: "a stop lifts where nothing obeys one now", held: list(agent), lifts: liftsOf("owner", agent)},
		{name: "a full list takes everything still", kinds: both, held: many(delegation.MaxStops, "owner"), stops: list(all, agent, agentTeam),
			want: slices.Concat(list(agentTeam, all), many(delegation.MaxStops, "owner")), refused: list(agent + " LIST_FULL")},
		{name: "a lift makes room", kinds: both, held: many(delegation.MaxStops, "owner"), stops: list(agent), lifts: liftsOf("owner", "Workload/w00/owner"),
			want: slices.Concat(list(agent), many(delegation.MaxStops, "owner")[1:])},
		{name: "a full list takes a new reason", kinds: both, held: many(delegation.MaxStops, "owner"), stops: list("Workload/w00/owner New."), want: many(delegation.MaxStops, "owner")},
		{name: "an owner whom git names", kinds: both, held: list(agent), stops: list(all), lifts: liftsOf("owner", agent), owner: anyone, want: list(all)},
		{name: "a person whom git does not name", kinds: both, held: list(agent, agentTeam), stops: list(all, allTeam), lifts: liftsOf("owner", agent), owner: nobody,
			want: list(agent, agentTeam, allTeam), refused: list(all+" NOT_AN_OWNER", agent+" NOT_AN_OWNER")},
		{name: "a stop of a person whom git names no more stays", kinds: both, held: list(agent), stops: list(agent), owner: nobody, want: list(agent)},
		{name: "git names nobody of the platform team", kinds: both, held: list(agent), lifts: liftsOf("platform-team", agent), owner: nobody},
	} {
		t.Run(tc.name, func(t *testing.T) {
			held := heldStops{}
			for _, s := range stopsOf(tc.held...) {
				held[s.StopTarget] = s
			}
			c := delegation.Claims{ObjectRef: delegation.ObjectRef{Project: "shop"}, Stops: stopsOf(tc.stops...), StopLifts: tc.lifts}
			if err := delegation.ValidStops("shop", c.Stops, c.StopLifts); err != nil {
				t.Fatal(err)
			}
			want, reasons := (&Handlers{StopKinds: tc.kinds}).mergeStops(c, held, tc.owner)
			got := slices.Sorted(func(yield func(string) bool) {
				for k := range want {
					if !yield(k.String()) {
						return
					}
				}
			})
			var refused []string
			for k, r := range reasons {
				refused = append(refused, k.String()+" "+strings.TrimPrefix(r.String(), "REASON_"))
			}
			slices.Sort(refused)
			slices.Sort(tc.refused)
			slices.Sort(tc.want)
			if !slices.Equal(got, tc.want) || !slices.Equal(refused, tc.refused) {
				t.Fatalf("holds %q with %q refused, want %q with %q", got, refused, tc.want, tc.refused)
			}
		})
	}
}

// TestLargestStopAnswer checks that the largest answer passes the outbound rule,
// within its cost limit.
func TestLargestStopAnswer(t *testing.T) {
	c := delegation.Claims{ObjectRef: delegation.ObjectRef{Project: "shop"}}
	a := answerTo(c, delegationv1.Answer_STATE_APPLIED, 0, wordsOwnersHeld)
	a.RequestId = newRequestID(t)
	o := stopChange{known: true, held: heldStops{}, refused: refusedStops{}}
	for i := range 2 * delegation.MaxStops {
		s := stopsOf(fmt.Sprintf("Workload/%s%03d/owner %s", strings.Repeat(strings.Repeat("n", 49)+".", 5), i, strings.Repeat("é", delegation.MaxStopReason)))[0]
		if i >= delegation.MaxStops {
			s.Authority = delegation.StopByPlatformTeam
		}
		o.held[s.StopTarget] = s
		c.Stops = append(c.Stops, s)
		o.refused[s.StopTarget] = delegationv1.Answer_RefusedStop_REASON_LIST_FULL
	}
	o.answer(a, c)
	if len(a.GetStops()) != 100 || len(a.GetRefusedStops()) != 100 {
		t.Fatalf("%d stops and %d refused", len(a.GetStops()), len(a.GetRefusedStops()))
	}
	gate := newGate(t, "")
	if err := (&Reporter{Submitter: &lockedSubmitter{}, Gate: gate}).Answer(a); err != nil || gate.Denied() != 0 {
		t.Fatalf("the outbound allowlist denied the largest answer: %v", err)
	}
}

// testRootStops is a part of TestHandlersAgainstAPIServer: what is stopped in a
// project of the console.
func (w *world) testRootStops(t *testing.T) {
	ctx := t.Context()
	h, sub := w.handlers(true)
	lines := hostLog(h)
	h.StopKinds = []string{"Agent", "Workload"}
	const (
		project = "stopping"
		agent   = "Agent/answers/owner"
		team    = "Agent/answers/platform-team"
		all     = "Project/stopping/platform-team"
	)
	if err := h.HandlePlacement(ctx, w.claimRecord(project, "ann@example.com", 1, nil)); err != nil {
		t.Fatal(err)
	}
	send := func(gen int64, viewers []string, made []delegation.Stop, lifted []delegation.StopLift, want, wantRefused, wantEvents []string) *delegationv1.Answer {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Owners: []string{"ann@example.com"}, Viewers: viewers, Stops: made, StopLifts: lifted,
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		last := a[len(a)-1]
		held, refused := stopAnswer(t, last)
		if !slices.Equal(held, want) || !slices.Equal(refused, wantRefused) || !last.GetStopsKnown() {
			t.Fatalf("answer %v, want %q with %q refused", last, want, wantRefused)
		}
		list, err := rootStops(w.root(project))
		var got []string
		for _, s := range list {
			got = append(got, fromHeld(s).String())
		}
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("the root holds %q (%v), want %q", got, err, want)
		}
		if got := stopEvents(lines(t)); !slices.Equal(got, wantEvents) {
			t.Fatalf("the log has %q, want %q", got, wantEvents)
		}
		return last
	}
	list := func(s ...string) []string { return s }

	send(1, nil, stopsOf(agent), nil, list(agent), nil, list("stop.made answers owner user_1"))
	// Signed again, it changes nothing. What is there is what a reader reads.
	send(1, nil, stopsOf(agent), nil, list(agent), nil, nil)
	held, err := rootStops(w.root(project))
	if err != nil || held[0].Reason != `It says "no" & <stops>.` || held[0].Email != "ann@example.com" || held[0].Time.Unix() != 1798000000 {
		t.Fatalf("the root holds %+v, %v", held, err)
	}
	// A record without it lifts nothing.
	send(2, nil, nil, nil, list(agent), nil, nil)
	send(3, nil, stopsOf(team, all), nil, list(agent, team, all), nil,
		list("stop.made answers platform-team user_1", "stop.made all platform-team user_1"))
	// An owner lifts their own alone. The refusal is in the log once, and holds
	// back no member.
	bob := list("bob@example.com")
	lifts := liftsOf("owner", agent, team)
	send(4, bob, nil, lifts, list(team, all), list("lift "+team+" PLATFORM_TEAM"),
		list("stop.lifted answers owner user_2", "stop.refused answers platform-team user_2"))
	if m, rev, _ := rootMembers(w.root(project)); rev != 4 || !slices.Equal(m.Viewers, bob) {
		t.Fatalf("the root holds %v at %d", m, rev)
	}
	send(4, bob, nil, lifts, list(team, all), list("lift "+team+" PLATFORM_TEAM"), nil)
	send(5, nil, nil, liftsOf("platform-team", team, all), nil, nil,
		list("stop.lifted answers platform-team user_2", "stop.lifted all platform-team user_2"))
	if spec, _, _ := unstructured.NestedMap(w.root(project).Object, "spec"); spec[StopsField] != nil {
		t.Fatalf("the root keeps %v", spec[StopsField])
	}

	// An older record stops nothing, and starts nothing.
	if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
		ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: 3, Owners: list("ann@example.com"), Stops: stopsOf(all),
	}, w.key)); err != nil {
		t.Fatal(err)
	}
	a := sub.answers(t)
	if last := a[len(a)-1]; last.GetReason() != delegationv1.Answer_REASON_COUNTER_STALE || last.GetStopsKnown() || len(last.GetStops()) != 0 {
		t.Fatalf("answer %v, want it stale", last)
	}
	if held, _ := rootStops(w.root(project)); len(held) != 0 {
		t.Fatalf("the older record made %v", held)
	}

	// A root definition from before the field takes no stop, and says so. It holds
	// back no member.
	schema := ownersOnlySchema()
	props := schema.OpenAPIV3Schema.Properties["spec"].Properties
	props[ViewersField] = props[OwnersField]
	w.setRootSchema(schema)
	w.rootFieldServed(t, project, StopsField, false)
	send(6, bob, stopsOf(agent), nil, nil, list(agent+" NOT_TAKEN"), list("stop.refused answers owner user_1"))
	if m, rev, _ := rootMembers(w.root(project)); rev != 6 || !slices.Equal(m.Viewers, bob) {
		t.Fatalf("the root holds %v at %d", m, rev)
	}
	w.setRootSchema(openSchema())
	w.rootFieldServed(t, project, StopsField, true)
	send(6, bob, stopsOf(agent), nil, list(agent), nil, list("stop.made answers owner user_1"))

	// The cluster takes the stops of a change and refuses its rest. The change before
	// it, sent again, lifts nothing and stops nothing then.
	schema = openSchema()
	spec := schema.OpenAPIV3Schema.Properties["spec"]
	spec.Properties = map[string]apiextensionsv1.JSONSchemaProps{OwnersRevisionField: {Type: "integer", Maximum: ptr(6.0)}}
	schema.OpenAPIV3Schema.Properties["spec"] = spec
	w.setRootSchema(schema)
	record := func(gen int64, made []delegation.Stop, lifted []delegation.StopLift) *delegationv1.Answer {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen,
			Owners: list("ann@example.com"), Stops: made, StopLifts: lifted,
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		return a[len(a)-1]
	}
	gen := int64(8)
	for deadline := time.Now().Add(30 * time.Second); ; gen++ {
		// The API server serves the new schema a moment later.
		if a := record(gen, stopsOf(agent), nil); a.GetReason() == delegationv1.Answer_REASON_ADMISSION_REFUSED && a.GetStopsKnown() {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("answer %v, want the rest refused", a)
		}
	}
	w.setRootSchema(openSchema())
	if a := record(gen-1, stopsOf(all), liftsOf("owner", agent)); a.GetReason() != delegationv1.Answer_REASON_COUNTER_STALE || a.GetStopsKnown() {
		t.Fatalf("answer %v, want it stale", a)
	}
	if held, err := rootStops(w.root(project)); err != nil || len(held) != 1 || fromHeld(held[0]).String() != agent {
		t.Fatalf("the root holds %v, %v after the older record", held, err)
	}
	lines(t)

	// A list that cannot be read is not replaced.
	u := w.root(project)
	_ = unstructured.SetNestedStringSlice(u.Object, list("{"), "spec", StopsField)
	if _, err := w.adminDyn.Resource(RootResourceVersion).Update(ctx, u, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
		ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen + 1, Owners: list("ann@example.com"), StopLifts: liftsOf("owner", agent),
	}, w.key)); err != nil {
		t.Fatal(err)
	}
	a = sub.answers(t)
	last := a[len(a)-1]
	if _, refused := stopAnswer(t, last); last.GetState() != delegationv1.Answer_STATE_APPLIED || last.GetStopsKnown() || !slices.Equal(refused, list("lift "+agent+" NOT_TAKEN")) {
		t.Fatalf("answer %v, want the lift refused and the rest applied", last)
	}
	if raw, _, _ := unstructured.NestedStringSlice(w.root(project).Object, "spec", StopsField); !slices.Equal(raw, list("{")) {
		t.Fatalf("the root has %q", raw)
	}
}

// testGitStops is a part of TestHandlersAgainstAPIServer: what is stopped in a
// project claimed in git. testGitChoices gave the broker its rights on namespaces.
func (w *world) testGitStops(t *testing.T) {
	ctx := t.Context()
	const (
		project = "git-stopping"
		agent   = "Agent/answers/owner"
		team    = "Project/git-stopping/platform-team"
	)
	if _, err := w.adminCS.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: project, Labels: map[string]string{ProjectLabel: project}}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "projects.json")
	owners := func(email string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(`{"projects": [{"id": "git-stopping", "owners": ["`+email+`"]}]}`), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	h, sub := w.handlers(true)
	h.GitProjects, h.StopKinds = GitProjectsFile(file), []string{"Agent"}
	send := func(gen int64, email string, made []delegation.Stop, lifted []delegation.StopLift, reason delegationv1.Answer_Reason, want, wantRefused []string, rev string) {
		t.Helper()
		if err := h.HandleOwners(ctx, w.ownerChange(delegation.Claims{
			ObjectRef: delegation.ObjectRef{Project: project}, OwnersGeneration: gen, Subject: "user_1", Email: email, EmailVerified: true,
			Owners: []string{email}, EnabledCapabilities: []string{"database"}, Stops: made, StopLifts: lifted,
		}, w.key)); err != nil {
			t.Fatal(err)
		}
		a := sub.answers(t)
		last := a[len(a)-1]
		held, refused := stopAnswer(t, last)
		if last.GetReason() != reason || !slices.Equal(held, want) || !slices.Equal(refused, wantRefused) {
			t.Fatalf("answer %v, want %v with %q and %q refused", last, reason, want, wantRefused)
		}
		ns, err := w.adminCS.CoreV1().Namespaces().Get(ctx, project, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		list, err := stops.Parse(project, ns.Annotations[stops.Annotation])
		if err != nil || len(list) != len(want) && reason != delegationv1.Answer_REASON_COUNTER_STALE || ns.Annotations[StopsRevisionAnnotation] != rev {
			t.Fatalf("the namespace has %v (%v)", ns.Annotations, err)
		}
	}
	const (
		none     = delegationv1.Answer_REASON_UNSPECIFIED
		notOwner = delegationv1.Answer_REASON_NOT_AN_OWNER
		stale    = delegationv1.Answer_REASON_COUNTER_STALE
	)
	list := func(s ...string) []string { return s }
	owners("ann@example.com")
	send(1, "ann@example.com", nil, nil, none, nil, nil, "")
	send(2, "ann@example.com", stopsOf(agent), nil, none, list(agent), nil, "2")

	// Git gives the project to another person. What ann stopped stays, they lift
	// nothing, and the platform team still stops everything, though the broker
	// refuses the rest of the change.
	owners("zoe@example.com")
	send(3, "eve@example.com", stopsOf(team), liftsOf("owner", agent), notOwner, list(agent, team), list("lift "+agent+" NOT_AN_OWNER"), "3")
	send(3, "eve@example.com", stopsOf(team), liftsOf("owner", agent), notOwner, list(agent, team), list("lift "+agent+" NOT_AN_OWNER"), "3")
	// The older record does not lift it, though the choices are older still.
	send(2, "ann@example.com", nil, liftsOf("platform-team", team), stale, nil, nil, "3")
	send(4, "zoe@example.com", nil, liftsOf("platform-team", agent, team), none, nil, nil, "4")
	ns, err := w.adminCS.CoreV1().Namespaces().Get(ctx, project, metav1.GetOptions{})
	if _, ok := ns.Annotations[stops.Annotation]; err != nil || ok {
		t.Fatalf("the namespace has %v (%v)", ns.Annotations, err)
	}
}

func TestGitStops(t *testing.T) {
	h := &Handlers{}
	lines := hostLog(h)
	file := filepath.Join(t.TempDir(), "stops.json")
	g := &GitStops{Source: file, Log: h.Log}
	read := func(content string, want ...string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		g.read()
		var got []string
		for _, m := range lines(t) {
			got = append(got, fmt.Sprint(m["event.name"], " ", m["holos.project"], " ", m["client.service.name"], " ", m["holos.stop.source"]))
		}
		if !slices.Equal(got, want) {
			t.Fatalf("the log has %q, want %q", got, want)
		}
	}
	const rest = `"person": "ann@example.com", "reason": "It costs too much.", "time": "2026-12-25T10:00:00Z"}`
	shop := `"shop": [{"kind": "Agent", "name": "answers", ` + rest + `]`
	read(`{"projects": {`+shop+`}}`, "stop.held shop answers git")
	read(`{"projects": {` + shop + `}}`)
	read(`{`)
	read(`{"projects": {`+shop+`, "tax": [{"kind": "Project", "name": "tax", `+rest+`]}}`, "stop.made tax <nil> git")
	read(`{"projects": {}}`, "stop.lifted shop answers git", "stop.lifted tax <nil> git")
}
