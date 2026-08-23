package engine

import (
	"time"

	"telemetry-event-router/internal/domain"
)

// DryRunStep is one stage in a dry-run timeline.
type DryRunStep struct {
	RuleID    int64          `json:"rule_id"`
	RuleName  string         `json:"rule_name"`
	Priority  int            `json:"priority"`
	Matched   bool           `json:"matched"`
	RouteMode string         `json:"routing_mode"`
	Actions   []DryRunAction `json:"actions"`
}

// DryRunAction describes the intended effect of one action without executing it.
type DryRunAction struct {
	Type    string `json:"type"`
	Target  string `json:"target"`
	Enabled bool   `json:"enabled"`
}

// DryRunResult is the full timeline for an event against the active rules.
type DryRunResult struct {
	EventID     string       `json:"event_id"`
	EvaluatedAt time.Time    `json:"evaluated_at"`
	Steps       []DryRunStep `json:"steps"`
	Selected    int          `json:"selected_rules"`
}

// EvaluateDryRun evaluates every active rule against the event in priority
// order, applying short-circuit selection, and returns a timeline of which
// rules would match and what actions they would trigger — without executing.
func EvaluateDryRun(rules []domain.Rule, ev domain.Event, now time.Time) (*DryRunResult, error) {
	SortRules(rules)
	matched, err := MatchRules(rules, ev)
	if err != nil {
		return nil, err
	}
	selected := SelectRules(matched)
	selectedSet := make(map[int64]bool, len(selected))
	for _, r := range selected {
		selectedSet[r.ID] = true
	}

	result := &DryRunResult{EventID: ev.EventID, EvaluatedAt: now}
	for _, r := range rules {
		if !r.Enabled || r.Status != domain.RuleStatusActive {
			continue
		}
		ok, err := Match(r, ev)
		if err != nil {
			return nil, err
		}
		step := DryRunStep{
			RuleID:    r.ID,
			RuleName:  r.Name,
			Priority:  r.Priority,
			Matched:   ok,
			RouteMode: r.RoutingMode,
		}
		actions, err := ParseActions(r)
		if err != nil {
			return nil, err
		}
		for _, a := range actions {
			step.Actions = append(step.Actions, DryRunAction{
				Type:    a.Type,
				Target:  a.Target,
				Enabled: a.Enabled,
			})
		}
		if selectedSet[r.ID] {
			result.Selected++
		}
		result.Steps = append(result.Steps, step)
	}

	return result, nil
}
