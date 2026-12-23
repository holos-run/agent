// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/status"
)

// latest keeps the newest condition.
type latest struct {
	c atomic.Pointer[status.Condition]
}

func (l *latest) Set(c status.Condition) {
	if c.Type == GitProjectsReported {
		l.c.Store(&c)
	}
}

func (l *latest) reason() string {
	if c := l.c.Load(); c != nil {
		return string(c.Status) + " " + string(c.Reason)
	}
	return ""
}

type gitWorld struct {
	*GitProjects
	t    *testing.T
	out  *snapshots
	cond *latest
}

func newGitWorld(t *testing.T, publishRule string) *gitWorld {
	t.Helper()
	gate, err := allowlist.New(Publisher(), publishRule, nil)
	if err != nil {
		t.Fatal(err)
	}
	w := &gitWorld{t: t, out: &snapshots{}, cond: &latest{}}
	dir := t.TempDir()
	w.GitProjects = &GitProjects{
		Source: filepath.Join(dir, "projects.json"), File: filepath.Join(dir, "number.json"),
		Conditions: w.cond, Reporter: &Reporter{Snapshots: w.out, Gate: gate},
		Log: logrus.NewEntry(logrus.New()), Poll: 5 * time.Millisecond,
	}
	return w
}

func (w *gitWorld) write(content string) {
	w.t.Helper()
	if err := writeFile(w.Source, []byte(content)); err != nil {
		w.t.Fatal(err)
	}
}

func (w *gitWorld) run() {
	ctx, cancel := context.WithCancel(w.t.Context())
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	w.t.Cleanup(func() { cancel(); <-done })
}

func (w *gitWorld) sent() []*consolev1.GitProjectsReport {
	w.t.Helper()
	w.out.mu.Lock()
	defer w.out.mu.Unlock()
	var out []*consolev1.GitProjectsReport
	for _, g := range w.out.got {
		var r consolev1.GitProjectsReport
		if err := protojson.Unmarshal(g.payload, &r); err != nil {
			w.t.Fatal(err)
		}
		if g.subject != delegation.GitProjectsSubject || g.id != fmt.Sprintf("gitprojects/%d", r.GetReportNumber()) || r.GetReportTime() == nil {
			w.t.Fatalf("submitted %s %s %v", g.subject, g.id, &r)
		}
		out = append(out, &r)
	}
	return out
}

func (w *gitWorld) until(what string, f func() bool) {
	w.t.Helper()
	for range 1000 {
		if f() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	w.t.Fatalf("%s: the condition is %s and %d reports are sent", what, w.cond.reason(), len(w.sent()))
}

func TestGitProjects(t *testing.T) {
	w := newGitWorld(t, "")
	var down atomic.Bool
	w.UplinkDown = down.Load
	w.run()
	w.until("with no file", func() bool { return w.cond.reason() == "False GitProjectsUnreadable" })

	down.Store(true)
	w.write(`{"projects": [
		{"id": "web", "owners": ["bob@example.com"]},
		{"id": "0tax", "displayName": "Tax", "description": "Taxes.", "owners": ["Zoe@example.com", "ann@example.com", "zoe@example.com"], "editors": ["ed@example.com"], "viewers": ["eve@example.com"], "later": 1}
	]}`)
	w.until("the uplink down", func() bool { return w.cond.reason() == "False GitProjectsNotSent" })
	if n := len(w.sent()); n != 0 {
		t.Fatalf("%d reports while the uplink is down", n)
	}
	down.Store(false)
	w.until("the uplink back", func() bool { return w.cond.reason() == "True Reported" })
	want := []*consolev1.GitProjectsReport_ReportedProject{
		{ProjectId: "0tax", DisplayName: "Tax", Description: "Taxes.", Owners: []string{"ann@example.com", "zoe@example.com"}, Editors: []string{"ed@example.com"}, Viewers: []string{"eve@example.com"}},
		{ProjectId: "web", Owners: []string{"bob@example.com"}},
	}
	first := w.sent()[0]
	if !slices.EqualFunc(first.GetProjects(), want, func(a, b *consolev1.GitProjectsReport_ReportedProject) bool { return proto.Equal(a, b) }) {
		t.Fatalf("reported %v", first)
	}
	// Nothing changes, so nothing is sent.
	time.Sleep(50 * time.Millisecond)
	if n := len(w.sent()); n != 1 {
		t.Fatalf("%d reports of the same projects", n)
	}

	// A file that lost its projects does not empty the console's list.
	for _, bad := range []string{`{}`, `null`, `{"projects": null}`, ``, `{"projects": [{"id": "A"}]}`, `{"projects": [{"id": "a"}, {"id": "a"}]}`} {
		w.write(bad)
		w.until("the file "+bad, func() bool { return w.cond.reason() == "False GitProjectsUnreadable" })
		w.write(`{"withheld": true}`)
		w.until("withheld after "+bad, func() bool { return w.cond.reason() == "True Withheld" })
	}
	w.write(`{"projects": []}`)
	w.until("no projects", func() bool { return w.cond.reason() == "True Reported" })
	sent := w.sent()
	if len(sent) != 3 || !sent[1].GetWithheld() || len(sent[1].GetProjects()) != 0 || sent[2].GetWithheld() || len(sent[2].GetProjects()) != 0 {
		t.Fatalf("sent %v", sent)
	}
	for i := 1; i < len(sent); i++ {
		if sent[i].GetReportNumber() <= sent[i-1].GetReportNumber() {
			t.Errorf("report %d after %d", sent[i].GetReportNumber(), sent[i-1].GetReportNumber())
		}
	}
}

func TestGitProjectsAgainEachInterval(t *testing.T) {
	w := newGitWorld(t, "")
	w.Interval = time.Millisecond
	w.write(`{"projects": []}`)
	w.run()
	w.until("three reports", func() bool { return len(w.sent()) >= 3 })
}

func TestGitProjectsNotGiven(t *testing.T) {
	w := newGitWorld(t, "")
	w.Source = ""
	w.Run(t.Context())
	if w.cond.reason() != "True NotGiven" || len(w.sent()) != 0 {
		t.Fatalf("%s, %d reports", w.cond.reason(), len(w.sent()))
	}
}

// TestGitProjectsDenied: the platform's own rule keeps them in the cluster,
// and the broker does not try without end.
func TestGitProjectsDenied(t *testing.T) {
	w := newGitWorld(t, `subject != "holos.console.broker.gitprojects"`)
	w.write(`{"projects": []}`)
	w.run()
	w.until("denied", func() bool { return w.cond.reason() == "False GitProjectsNotSent" })
	b, _ := os.ReadFile(w.File)
	time.Sleep(1100 * time.Millisecond)
	if again, _ := os.ReadFile(w.File); string(again) != string(b) {
		t.Errorf("tried again: %s then %s", b, again)
	}
}

// TestGitProjectsBounds: the largest report passes the broker's rule, and a
// larger one is not sent in part.
func TestGitProjectsBounds(t *testing.T) {
	file := func(projects, members int) string {
		type p struct {
			ID     string   `json:"id"`
			Owners []string `json:"owners"`
		}
		var list []p
		for i := range projects {
			one := p{ID: fmt.Sprintf("p%d", i)}
			for m := range members {
				one.Owners = append(one.Owners, fmt.Sprintf("p%d@x%d.co", m, i))
			}
			list = append(list, one)
		}
		b, err := json.Marshal(map[string]any{"projects": list})
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	for _, c := range []struct {
		projects, members int
		want              string
	}{
		{MaxGitProjects, 14, ""},
		{1, 5000, ""},
		{MaxGitProjects + 1, 0, "at most 2000"},
		{MaxGitProjects, 25, "bytes"},
	} {
		w := newGitWorld(t, "")
		w.write(file(c.projects, c.members))
		r, err := w.read()
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		err = w.send(r, time.Now())
		t.Logf("%d projects with %d members: %d bytes in %s", c.projects, c.members, proto.Size(r), time.Since(start))
		if c.want == "" && err != nil || c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)) || errors.Is(err, allowlist.ErrDenied) {
			t.Errorf("%d projects with %d members: %v, want %q", c.projects, c.members, err, c.want)
		}
	}
}
