// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// testBudgets is the file the distribution's package renders.
const testBudgets = `{
	"dashboard": "https://perses.example.com/projects/{project}/dashboards/project",
	"projects": {"alpha": 10, "beta": 2.5, "gamma": 0.29}
}`

func TestModelBudgetsFile(t *testing.T) {
	if ModelBudgetsFile("") != nil {
		t.Error("no file is not nil")
	}
	if _, err := ModelBudgetsFile(filepath.Join(t.TempDir(), "none"))(); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a file that is not there: %v", err)
	}
	m, err := parseModelBudgets([]byte(testBudgets))
	if err != nil {
		t.Fatal(err)
	}
	for id, want := range map[string]string{"alpha": "10.00", "beta": "2.50", "gamma": "0.29", "delta": ""} {
		r := m.report(id)
		if r.GetDailyAmount() != want || r.GetDashboardUri() != "https://perses.example.com/projects/"+id+"/dashboards/project" {
			t.Errorf("%s: %v", id, r)
		}
	}
	if m, err := parseModelBudgets([]byte(`{"projects": {}}`)); err != nil || m.report("alpha").GetDashboardUri() != "" {
		t.Errorf("no dashboard: %v", err)
	}
	for name, edit := range map[string][2]string{
		"no projects":             {`"projects": {`, `"others": {`},
		"nothing to spend":        {"2.5", "0"},
		"below a cent":            {"2.5", "2.505"},
		"above the most":          {"2.5", "40000.01"},
		"not a number":            {"2.5", `"2.5"`},
		"a page for all projects": {"{project}", "all"},
		"a page with no https":    {"https:", "http:"},
	} {
		if _, err := parseModelBudgets([]byte(strings.Replace(testBudgets, edit[0], edit[1], 1))); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// TestModelBudgetReports: a change of a budget is reported at once, and a file that
// cannot be read changes nothing.
func TestModelBudgetReports(t *testing.T) {
	w := newObjectsWorld(t, "")
	w.project("alpha")
	w.project("other")
	file := filepath.Join(t.TempDir(), "budgets.json")
	w.ModelBudgets = ModelBudgetsFile(file)
	read := func(content string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		w.defineModelBudgets()
		w.report(t.Context())
	}
	check := func(n int, want string) {
		t.Helper()
		got := w.sub.reports(t)
		if len(got) != n {
			t.Fatalf("%d reports, want %d", len(got), n)
		}
		said := map[string]string{}
		for _, r := range got {
			if r.ModelBudget == nil {
				t.Fatalf("%s: no budget", r.GetProjectId())
			}
			said[r.GetProjectId()] = r.GetModelBudget().GetDailyAmount()
		}
		if said["alpha"] != want || said["other"] != "" {
			t.Fatalf("%v, want %s", said, want)
		}
	}
	read(testBudgets)
	check(2, "10.00")
	read(testBudgets)
	check(2, "10.00")
	read("{")
	check(2, "10.00")
	read(strings.Replace(testBudgets, "10", "12.5", 1))
	check(3, "12.50")
}
