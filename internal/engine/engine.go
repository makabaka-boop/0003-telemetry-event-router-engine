// Package engine implements rule matching, priority ordering, and
// short-circuit/continue routing of actions.
package engine

import (
	"encoding/json"
	"sort"

	"telemetry-event-router/internal/domain"
)

// MatchResult captures a rule match decision against an event.
type MatchResult struct {
	Rule    domain.Rule
	Matched bool
}

// EnrichedEvent is the event plus its parsed labels for matching.
type EnrichedEvent struct {
	Event  domain.Event
	Labels map[string]string
}

// Match evaluates a single rule's match condition against the event.
func Match(rule domain.Rule, ev domain.Event) (bool, error) {
	var cond domain.MatchCondition
	if err := json.Unmarshal(rule.Match, &cond); err != nil {
		return false, err
	}
	if cond.DeviceType != "" && cond.DeviceType != ev.DeviceType {
		return false, nil
	}
	if cond.Metric != "" && cond.Metric != ev.Metric {
		return false, nil
	}
	if cond.MinValue != nil && ev.Value < *cond.MinValue {
		return false, nil
	}
	if cond.MaxValue != nil && ev.Value > *cond.MaxValue {
		return false, nil
	}
	if len(cond.Labels) > 0 {
		var labels map[string]string
		if err := json.Unmarshal(ev.Labels, &labels); err != nil {
			return false, err
		}
		for k, v := range cond.Labels {
			if labels[k] != v {
				return false, nil
			}
		}
	}
	return true, nil
}

// SortRules orders rules by ascending priority (stable for equal priorities).
func SortRules(rules []domain.Rule) {
	sort.SliceStable(rules, func(i, j int) bool { return rules[i].Priority < rules[j].Priority })
}

// MatchRules returns, in priority order, the enabled rules that match the event.
func MatchRules(rules []domain.Rule, ev domain.Event) ([]domain.Rule, error) {
	var matched []domain.Rule
	for _, r := range rules {
		if !r.Enabled || r.Status != domain.RuleStatusActive {
			continue
		}
		ok, err := Match(r, ev)
		if err != nil {
			return nil, err
		}
		if ok {
			matched = append(matched, r)
		}
	}
	return matched, nil
}

// SelectRules applies routing semantics: short_circuit keeps only the first
// matched rule, continue keeps all matched rules.
func SelectRules(matched []domain.Rule) []domain.Rule {
	for _, r := range matched {
		if r.RoutingMode == domain.RoutingModeShortCircuit {
			return []domain.Rule{r}
		}
	}
	return matched
}

// ParseActions decodes a rule's embedded actions JSON.
func ParseActions(rule domain.Rule) ([]domain.ActionDef, error) {
	var actions []domain.ActionDef
	if err := json.Unmarshal(rule.Actions, &actions); err != nil {
		return nil, err
	}
	return actions, nil
}
