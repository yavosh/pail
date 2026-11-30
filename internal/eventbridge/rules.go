package eventbridge

import (
	"cmp"
	"context"
	"maps"
)

// RuleInput replaces the configuration of an event pattern rule.
type RuleInput struct {
	Bus, Name, Pattern, Description, State string
}

// Rule describes an event pattern rule on its bus.
type Rule struct {
	Name, ARN, Bus, Pattern, Description, State string
}

func (e *Engine) findBus(ref string) (string, busRecord, error) {
	name, err := e.busName(ref)
	if err != nil {
		return "", busRecord{}, err
	}
	bus, ok := e.buses[name]
	if !ok {
		return "", busRecord{}, notFound("event bus not found")
	}
	return name, bus, nil
}

func (e *Engine) findRule(busRef, name string) (string, busRecord, ruleRecord, error) {
	if !ruleNameRE.MatchString(name) {
		return "", busRecord{}, ruleRecord{}, invalid("invalid rule name")
	}
	busName, bus, err := e.findBus(busRef)
	if err != nil {
		return "", busRecord{}, ruleRecord{}, err
	}
	rule, ok := bus.Rules[name]
	if !ok {
		return "", busRecord{}, ruleRecord{}, notFound("rule not found")
	}
	return busName, bus, rule, nil
}

func (e *Engine) describeRule(busName, name string, rule ruleRecord) Rule {
	resource := "rule/" + name
	if busName != defaultBus {
		resource = "rule/" + busName + "/" + name
	}
	return Rule{
		Name: name, ARN: e.arn(resource), Bus: busName, Pattern: rule.Pattern,
		Description: rule.Description, State: rule.State,
	}
}

func (e *Engine) saveRule(ctx context.Context, busName string, bus busRecord, name string, rule ruleRecord) error {
	bus.Rules = maps.Clone(bus.Rules)
	bus.Rules[name] = rule
	return e.saveBus(ctx, busName, bus)
}

// PutRule creates or replaces a rule and keeps its attached targets.
func (e *Engine) PutRule(ctx context.Context, in RuleInput) (Rule, error) {
	if !ruleNameRE.MatchString(in.Name) || !validDescription(in.Description) {
		return Rule{}, invalid("invalid rule name or description")
	}
	state := cmp.Or(in.State, enabled)
	if !validState(state) {
		return Rule{}, invalid("rule state must be enabled or disabled")
	}
	pattern, err := compilePattern(in.Pattern)
	if err != nil {
		return Rule{}, err
	}
	if err := e.lock(ctx); err != nil {
		return Rule{}, err
	}
	defer e.mu.Unlock()
	busName, bus, err := e.findBus(in.Bus)
	if err != nil {
		return Rule{}, err
	}
	rule, ok := bus.Rules[in.Name]
	if !ok {
		rule.Targets = map[string]string{}
	}
	rule.Description, rule.Pattern, rule.State, rule.pattern = in.Description, in.Pattern, state, pattern
	if err := e.saveRule(ctx, busName, bus, in.Name, rule); err != nil {
		return Rule{}, err
	}
	return e.describeRule(busName, in.Name, rule), nil
}

// DescribeRule retrieves the current rule configuration.
func (e *Engine) DescribeRule(ctx context.Context, busRef, name string) (Rule, error) {
	if err := e.lock(ctx); err != nil {
		return Rule{}, err
	}
	defer e.mu.Unlock()
	busName, _, rule, err := e.findRule(busRef, name)
	if err != nil {
		return Rule{}, err
	}
	return e.describeRule(busName, name, rule), nil
}

// SetRuleEnabled changes whether a rule matches new events.
func (e *Engine) SetRuleEnabled(ctx context.Context, busRef, name string, on bool) error {
	if err := e.lock(ctx); err != nil {
		return err
	}
	defer e.mu.Unlock()
	busName, bus, rule, err := e.findRule(busRef, name)
	if err != nil {
		return err
	}
	state := disabled
	if on {
		state = enabled
	}
	if rule.State == state {
		return nil
	}
	rule.State = state
	return e.saveRule(ctx, busName, bus, name, rule)
}

// DeleteRule removes a rule once its targets have been detached.
func (e *Engine) DeleteRule(ctx context.Context, busRef, name string) error {
	if !ruleNameRE.MatchString(name) {
		return invalid("invalid rule name")
	}
	if err := e.lock(ctx); err != nil {
		return err
	}
	defer e.mu.Unlock()
	busName, bus, err := e.findBus(busRef)
	if err != nil {
		return err
	}
	rule, ok := bus.Rules[name]
	if !ok {
		return nil
	}
	if len(rule.Targets) != 0 {
		return invalid("rule still has targets")
	}
	bus.Rules = maps.Clone(bus.Rules)
	delete(bus.Rules, name)
	return e.saveBus(ctx, busName, bus)
}
