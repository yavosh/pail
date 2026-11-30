package eventbridge

import (
	"context"
	"encoding/base64"
	"maps"
	"slices"
	"strconv"
	"strings"
)

const (
	maxRuleTargets  = 5
	maxBatchTargets = 10
	maxTargetPage   = 100
)

// Target identifies an SQS queue or SNS topic attached to a rule.
type Target struct {
	ID, ARN string
}

// TargetResult explains why an entry in a target update failed.
type TargetResult struct {
	ID, Code, Message string
}

func (e *Engine) supports(arn string) bool {
	return len(arn) <= 1600 && e.delivery != nil && e.delivery.Supports(arn)
}

// PutTargets adds or replaces targets for a rule in one configuration commit.
func (e *Engine) PutTargets(ctx context.Context, busRef, name string, targets []Target) ([]TargetResult, error) {
	if len(targets) < 1 || len(targets) > maxBatchTargets {
		return nil, invalid("a target batch must have 1 to 10 entries")
	}
	seen := make(map[string]bool, len(targets))
	for _, target := range targets {
		if !ruleNameRE.MatchString(target.ID) || seen[target.ID] {
			return nil, invalid("invalid or duplicate target id")
		}
		seen[target.ID] = true
	}
	if err := e.lock(ctx); err != nil {
		return nil, err
	}
	defer e.mu.Unlock()
	busName, bus, rule, err := e.findRule(busRef, name)
	if err != nil {
		return nil, err
	}
	rule.Targets = maps.Clone(rule.Targets)
	var failed []TargetResult
	changed := false
	for _, target := range targets {
		if !e.supports(target.ARN) {
			failed = append(failed, TargetResult{target.ID, "InvalidArgument", "target must be a local standard sqs queue or sns topic"})
			continue
		}
		if rule.Targets[target.ID] != target.ARN {
			changed = true
			rule.Targets[target.ID] = target.ARN
		}
	}
	if len(rule.Targets) > maxRuleTargets {
		return nil, failure("LimitExceededException", "a rule can have at most five targets")
	}
	if changed {
		if err := e.saveRule(ctx, busName, bus, name, rule); err != nil {
			return nil, err
		}
	}
	return failed, nil
}

// ListTargets returns a page of targets sorted by target ID.
func (e *Engine) ListTargets(ctx context.Context, busRef, name string, limit int, token string) ([]Target, string, error) {
	if limit == 0 {
		limit = maxTargetPage
	}
	if limit < 1 || limit > maxTargetPage {
		return nil, "", invalid("target page limit must be between 1 and 100")
	}
	if err := e.lock(ctx); err != nil {
		return nil, "", err
	}
	defer e.mu.Unlock()
	busName, _, rule, err := e.findRule(busRef, name)
	if err != nil {
		return nil, "", err
	}
	scope := busName + "/" + name + "/" + strconv.Itoa(limit) + "/"
	after, err := targetCursor(scope, token)
	if err != nil {
		return nil, "", err
	}
	targets := make([]Target, 0, min(len(rule.Targets), limit))
	for _, id := range slices.Sorted(maps.Keys(rule.Targets)) {
		if id <= after {
			continue
		}
		if len(targets) == limit {
			token := base64.RawURLEncoding.EncodeToString([]byte(scope + targets[len(targets)-1].ID))
			return targets, token, nil
		}
		targets = append(targets, Target{ID: id, ARN: rule.Targets[id]})
	}
	return targets, "", nil
}

func targetCursor(scope, token string) (string, error) {
	if token == "" {
		return "", nil
	}
	if len(token) > 2048 {
		return "", failure("InvalidToken", "invalid target page token")
	}
	raw, err := base64.RawURLEncoding.DecodeString(token)
	cursor, ok := strings.CutPrefix(string(raw), scope)
	if err != nil || !ok || !ruleNameRE.MatchString(cursor) {
		return "", failure("InvalidToken", "invalid target page token")
	}
	return cursor, nil
}

// RemoveTargets detaches targets by ID. Already absent targets are ignored.
func (e *Engine) RemoveTargets(ctx context.Context, busRef, name string, ids []string) ([]TargetResult, error) {
	if len(ids) < 1 || len(ids) > maxBatchTargets {
		return nil, invalid("a target batch must have 1 to 10 entries")
	}
	for _, id := range ids {
		if !ruleNameRE.MatchString(id) {
			return nil, invalid("invalid target id")
		}
	}
	if err := e.lock(ctx); err != nil {
		return nil, err
	}
	defer e.mu.Unlock()
	busName, bus, rule, err := e.findRule(busRef, name)
	if err != nil {
		return nil, err
	}
	next := maps.Clone(rule.Targets)
	for _, id := range ids {
		delete(next, id)
	}
	if len(next) == len(rule.Targets) {
		return nil, nil
	}
	rule.Targets = next
	return nil, e.saveRule(ctx, busName, bus, name, rule)
}
