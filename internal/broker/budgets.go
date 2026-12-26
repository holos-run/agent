// Copyright 2026 The Holos Authors
// SPDX-License-Identifier: Apache-2.0

package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"strings"

	"github.com/holos-run/api/catalog"
	"github.com/holos-run/api/delegation"
	consolev1 "github.com/holos-run/api/gen/holos/console/v1"
)

// projectWord stands for the ID of a project in the address of its dashboard.
const projectWord = "{project}"

// ModelBudgets are what the platform team says in git of how much each project may
// spend on models in a day.
type ModelBudgets struct {
	// amounts are in dollars, as delegation.FormatModelShareAmount writes them, by
	// the ID of the project. A project that is not here may use no model.
	amounts map[string]string
	// dashboard is the address of the page with what a project spent, with
	// projectWord in it. Empty is none.
	dashboard string
}

// ModelBudgetsFile returns a function that reads the budgets from the file source,
// or nil when source is empty: the broker then reports no budget.
func ModelBudgetsFile(source string) func() (*ModelBudgets, error) {
	if source == "" {
		return nil
	}
	return func() (*ModelBudgets, error) {
		b, err := os.ReadFile(source)
		if err != nil {
			return nil, err
		}
		m, err := parseModelBudgets(b)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", source, err)
		}
		return m, nil
	}
}

// parseModelBudgets reads the file the platform team's package renders. A field
// this release does not know is ignored, and one it needs must be there.
func parseModelBudgets(b []byte) (*ModelBudgets, error) {
	var f struct {
		Projects  map[string]float64 `json:"projects"`
		Dashboard string             `json:"dashboard"`
	}
	if err := json.Unmarshal(b, &f); err != nil {
		return nil, err
	}
	if f.Projects == nil {
		return nil, errors.New("it has no projects")
	}
	if f.Dashboard != "" && !strings.Contains(f.Dashboard, projectWord) {
		return nil, fmt.Errorf("dashboard %q does not have %s", f.Dashboard, projectWord)
	}
	m := &ModelBudgets{amounts: map[string]string{}, dashboard: f.Dashboard}
	for id, dollars := range f.Projects {
		cents := math.Round(dollars * 100)
		if math.Abs(dollars*100-cents) > 1e-6 || cents < 1 || cents > delegation.MaxModelShareCents {
			return nil, fmt.Errorf("the budget %v of project %s is not dollars and cents, from 0.01 to %s", dollars, id, delegation.FormatModelShareAmount(delegation.MaxModelShareCents))
		}
		m.amounts[id] = delegation.FormatModelShareAmount(int64(cents))
	}
	// Any project shows whether the address is one the console takes.
	if err := catalog.CheckReportedModelBudget(m.report("project")); err != nil {
		return nil, err
	}
	return m, nil
}

// report returns the budget of a project. One with no amount may use no model.
func (m *ModelBudgets) report(project string) *consolev1.ProjectObjectsReport_ReportedModelBudget {
	return &consolev1.ProjectObjectsReport_ReportedModelBudget{
		DailyAmount:  m.amounts[project],
		DashboardUri: strings.ReplaceAll(m.dashboard, projectWord, project),
	}
}

func (m *ModelBudgets) equal(n *ModelBudgets) bool {
	return m != nil && n != nil && m.dashboard == n.dashboard && maps.Equal(m.amounts, n.amounts)
}
