package eventbridge

import (
	"context"
	"maps"
	"slices"
)

// ListBuses returns the buses visible to the local console.
func (e *Engine) ListBuses(ctx context.Context) ([]Bus, error) {
	if err := e.lock(ctx); err != nil {
		return nil, err
	}
	defer e.mu.Unlock()
	buses := make([]Bus, 0, len(e.buses))
	for _, name := range slices.Sorted(maps.Keys(e.buses)) {
		buses = append(buses, e.describeBus(name, e.buses[name]))
	}
	return buses, nil
}

// ListRules returns the rules on the console's selected bus.
func (e *Engine) ListRules(ctx context.Context, ref string) ([]Rule, error) {
	if err := e.lock(ctx); err != nil {
		return nil, err
	}
	defer e.mu.Unlock()
	name, bus, err := e.findBus(ref)
	if err != nil {
		return nil, err
	}
	rules := make([]Rule, 0, len(bus.Rules))
	for _, key := range slices.Sorted(maps.Keys(bus.Rules)) {
		rules = append(rules, e.describeRule(name, key, bus.Rules[key]))
	}
	return rules, nil
}
