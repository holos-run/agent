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
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	consolev1 "github.com/holos-run/api/gen/holos/console/v1"

	"github.com/holos-run/agent/internal/allowlist"
	"github.com/holos-run/agent/internal/status"
)

// The bounds of a report, as the contract gives them.
const (
	// MaxGitProjects is the most projects of a report, and
	// MaxGitProjectsBytes the largest one. The broker sends no part of a
	// larger one, since the console would read it as the whole.
	MaxGitProjects      = 2000
	MaxGitProjectsBytes = 512 << 10

	maxGitProjectDescription = 500
)

// GitProjectsReported is the broker's condition of what it reports of the
// projects claimed in git: True once the console was sent the newest report,
// or when there is nothing to send, and False while the broker cannot read or
// send them.
const GitProjectsReported status.ConditionType = "GitProjectsReported"

// The reasons of GitProjectsReported. GitProjectsSent has the word of
// CatalogReported.
const (
	// GitProjectsSent: the broker sent the projects, or that there are none.
	GitProjectsSent status.Reason = "Reported"
	// GitProjectsWithheld: the platform team withholds the projects, which
	// the broker reported.
	GitProjectsWithheld status.Reason = "Withheld"
	// GitProjectsNotGiven: the broker's package gives it no file of the
	// projects, so it reports nothing of them.
	GitProjectsNotGiven status.Reason = "NotGiven"
	// GitProjectsUnreadable: the broker cannot read the file, or it holds
	// something else.
	GitProjectsUnreadable status.Reason = "GitProjectsUnreadable"
	// GitProjectsNotSent: the broker could not send the report, or the
	// outbound allowlist denied it.
	GitProjectsNotSent status.Reason = "GitProjectsNotSent"
)

// gitProjectID is the ID of a project claimed in git, the name of its
// namespace.
var gitProjectID = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)

// GitProjects reports the projects the platform team claimed in git on the
// cluster, with their members, to the console. It sends all of them in one
// message when something changes and once an hour.
//
// It reads them from a file that the platform team's package renders and
// mounts in the broker's pod, not from the cluster's objects. So it needs no
// right for them, and what it reports is what git says and nothing that
// somebody made on the cluster.
type GitProjects struct {
	// Source is the file. Empty is none, and then it reports nothing.
	Source string
	// File keeps the number of the last report, on the broker's volume.
	File       string
	Conditions Conditions
	Reporter   *Reporter
	// UplinkDown is as the Catalog's.
	UplinkDown func() bool
	Log        *logrus.Entry

	// Interval and Poll are DefaultCatalogInterval and DefaultCatalogPoll if
	// 0. The kubelet brings a change of the file within about a minute.
	Interval, Poll time.Duration
	// Now returns the time. time.Now if nil.
	Now func() time.Time
}

// Run reports until ctx ends.
func (g *GitProjects) Run(ctx context.Context) {
	if g.Source == "" {
		g.condition(status.True, GitProjectsNotGiven, "the broker's package gives it no file of the projects claimed in git, so it reports none")
		return
	}
	var (
		// last is the newest report the broker sent, or the allowlist denied,
		// at the time sent. denied is why it was denied.
		last   *consolev1.GitProjectsReport
		sent   time.Time
		denied error
	)
	t := time.NewTicker(cmp.Or(g.Poll, DefaultCatalogPoll))
	defer t.Stop()
	for ctx.Err() == nil {
		r, err := g.read()
		switch {
		case err != nil:
			g.condition(status.False, GitProjectsUnreadable, "the broker cannot read the projects claimed in git: "+err.Error())
		case last != nil && proto.Equal(r, last) && g.now().Sub(sent) < cmp.Or(g.Interval, DefaultCatalogInterval):
			// A read that failed since then may have set the condition.
			g.outcome(r, denied)
		case g.UplinkDown != nil && g.UplinkDown():
			g.outcome(r, errors.New("the uplink is down: it sends the report once the uplink is back"))
		default:
			now := g.now()
			err := g.send(r, now)
			g.outcome(r, err)
			if err == nil || errors.Is(err, allowlist.ErrDenied) || errors.Is(err, allowlist.ErrRuleInvalid) {
				last, sent, denied = r, now, err
			}
		}
		select {
		case <-ctx.Done():
		case <-t.C:
		}
	}
}

// gitProjectsFile is the file the platform team's package renders. A field
// this release does not know is ignored.
type gitProjectsFile struct {
	// Withheld says that the platform team does not report the projects.
	Withheld bool `json:"withheld"`
	// Projects is nil when the file does not have it, which is not the same
	// as no projects.
	Projects *[]struct {
		ID          string   `json:"id"`
		DisplayName string   `json:"displayName"`
		Description string   `json:"description"`
		Owners      []string `json:"owners"`
		Editors     []string `json:"editors"`
		Viewers     []string `json:"viewers"`
	} `json:"projects"`
}

// GitProjectsFile returns a function that reads the projects claimed in git
// from the file source, as the broker reports them: none when the platform team
// withholds them, or when source is empty, which is the same to the console. What the console was not told of is
// not a project to the broker either.
func GitProjectsFile(source string) func() (*consolev1.GitProjectsReport, error) {
	return func() (*consolev1.GitProjectsReport, error) {
		if source == "" {
			return &consolev1.GitProjectsReport{Withheld: true}, nil
		}
		return (&GitProjects{Source: source}).read()
	}
}

// read returns the report as the file has it now, with no number and no time.
func (g *GitProjects) read() (*consolev1.GitProjectsReport, error) {
	b, err := os.ReadFile(g.Source)
	if err != nil {
		return nil, err
	}
	var f gitProjectsFile
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, fmt.Errorf("read %s: %w", g.Source, err)
	}
	if f.Withheld {
		return &consolev1.GitProjectsReport{Withheld: true}, nil
	}
	if f.Projects == nil {
		return nil, fmt.Errorf("%s has neither projects nor withheld", g.Source)
	}
	r := &consolev1.GitProjectsReport{}
	seen := map[string]bool{}
	for _, p := range *f.Projects {
		if !gitProjectID.MatchString(p.ID) || seen[p.ID] {
			return nil, fmt.Errorf("%s has the project ID %.80q, which is not one or is there twice", g.Source, p.ID)
		}
		seen[p.ID] = true
		r.Projects = append(r.Projects, &consolev1.GitProjectsReport_ReportedProject{
			ProjectId:   p.ID,
			DisplayName: firstRunes(p.DisplayName, maxDisplayName),
			Description: firstRunes(p.Description, maxGitProjectDescription),
			Owners:      emails(p.Owners),
			Editors:     emails(p.Editors),
			Viewers:     emails(p.Viewers),
		})
	}
	slices.SortFunc(r.Projects, func(a, b *consolev1.GitProjectsReport_ReportedProject) int {
		return strings.Compare(a.GetProjectId(), b.GetProjectId())
	})
	return r, nil
}

// emails returns the addresses in lower case, sorted, each once.
func emails(list []string) []string {
	out := make([]string, 0, len(list))
	for _, e := range list {
		out = append(out, strings.ToLower(strings.TrimSpace(e)))
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// send sends the report under the next number.
func (g *GitProjects) send(r *consolev1.GitProjectsReport, now time.Time) error {
	if n := len(r.GetProjects()); n > MaxGitProjects {
		return fmt.Errorf("git claims %d projects, and a report has at most %d", n, MaxGitProjects)
	}
	b, err := protojson.Marshal(r)
	if err != nil {
		return err
	}
	if len(b) > MaxGitProjectsBytes {
		return fmt.Errorf("the report has %d bytes, and at most %d are sent", len(b), MaxGitProjectsBytes)
	}
	number, err := nextNumber(g.File, "projects claimed in git", now, g.Log)
	if err != nil {
		return err
	}
	m := proto.Clone(r).(*consolev1.GitProjectsReport)
	m.ReportNumber, m.ReportTime = number, timestamppb.New(now)
	return g.Reporter.ReportGitProjects(m)
}

// outcome sets the condition of a report that is sent, or that err kept back.
func (g *GitProjects) outcome(r *consolev1.GitProjectsReport, err error) {
	switch {
	case err != nil:
		g.condition(status.False, GitProjectsNotSent, "the broker did not send the projects claimed in git: "+err.Error())
	case r.GetWithheld():
		g.condition(status.True, GitProjectsWithheld, "the platform team withholds the projects claimed in git, and the broker reported that alone")
	default:
		g.condition(status.True, GitProjectsSent, fmt.Sprintf("the broker reported the projects claimed in git: %d", len(r.GetProjects())))
	}
}

func (g *GitProjects) condition(s status.ConditionStatus, r status.Reason, msg string) {
	if g.Conditions != nil {
		g.Conditions.Set(status.Condition{Type: GitProjectsReported, Status: s, Reason: r, Message: msg})
	}
}

func (g *GitProjects) now() time.Time {
	if g.Now != nil {
		return g.Now()
	}
	return time.Now()
}
