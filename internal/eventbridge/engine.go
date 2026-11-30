// Package eventbridge stores event buses, rules, and targets and delivers matched events.
package eventbridge

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/yavosh/pail/internal/account"
	"github.com/yavosh/pail/internal/vfs"
)

const (
	stateDir   = "eventbridge"
	stateFile  = stateDir + "/state.json"
	defaultBus = "default"
	enabled    = "ENABLED"
	disabled   = "DISABLED"
)

var (
	busNameRE  = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,256}$`)
	ruleNameRE = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
)

// Delivery handles supported target ARNs. Supports only checks the ARN.
type Delivery interface {
	Supports(arn string) bool
	Deliver(ctx context.Context, arn, message, baseURL string) error
}

// Error holds an EventBridge service error.
type Error struct {
	Code, Message string
}

func (e *Error) Error() string { return e.Message }

func failure(code, message string) error {
	return &Error{Code: code, Message: message}
}

func invalid(message string) error { return failure("ValidationException", message) }

func notFound(message string) error { return failure("ResourceNotFoundException", message) }

// Bus describes a configured event bus.
type Bus struct {
	Name, ARN, Description         string
	CreationTime, LastModifiedTime float64
}

// Engine holds event bus configuration and dispatches events.
type Engine struct {
	mu       sync.Mutex
	fs       vfs.FS
	region   string
	delivery Delivery
	buses    map[string]busRecord
}

type state struct {
	Region string               `json:"region"`
	Buses  map[string]busRecord `json:"buses"`
}

type busRecord struct {
	Description string                `json:"description,omitempty"`
	Created     float64               `json:"created,omitempty"`
	Rules       map[string]ruleRecord `json:"rules"`
}

type ruleRecord struct {
	Description string            `json:"description,omitempty"`
	Pattern     string            `json:"pattern"`
	State       string            `json:"state"`
	Targets     map[string]string `json:"targets"`
	pattern     map[string]any
}

// Open loads the configuration and provides an empty default bus on first use.
func Open(ctx context.Context, fsys vfs.FS, region string, delivery Delivery) (*Engine, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := fsys.MkdirAll(stateDir); err != nil {
		return nil, fmt.Errorf("create eventbridge directory: %w", err)
	}
	e := &Engine{fs: fsys, region: region, delivery: delivery}
	var saved state
	err := vfs.ReadJSON(fsys, stateFile, &saved)
	if errors.Is(err, fs.ErrNotExist) {
		e.buses = map[string]busRecord{defaultBus: {Rules: map[string]ruleRecord{}}}
		return e, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load eventbridge configuration: %w", err)
	}
	if saved.Region != region || saved.Buses[defaultBus].Rules == nil {
		return nil, errors.New("eventbridge configuration has an invalid region or default bus")
	}
	for name, bus := range saved.Buses {
		if err := e.loadBus(ctx, name, bus); err != nil {
			return nil, err
		}
	}
	e.buses = saved.Buses
	return e, nil
}

func (e *Engine) loadBus(ctx context.Context, name string, bus busRecord) error {
	if !busNameRE.MatchString(name) || !validDescription(bus.Description) || bus.Rules == nil {
		return errors.New("invalid eventbridge bus configuration")
	}
	for ruleName, rule := range bus.Rules {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !ruleNameRE.MatchString(ruleName) || !validDescription(rule.Description) || !validState(rule.State) ||
			rule.Targets == nil || len(rule.Targets) > maxRuleTargets {
			return errors.New("invalid eventbridge rule configuration")
		}
		pattern, err := compilePattern(rule.Pattern)
		if err != nil {
			return fmt.Errorf("load eventbridge rule pattern: %w", err)
		}
		for id, arn := range rule.Targets {
			if !ruleNameRE.MatchString(id) || !e.supports(arn) {
				return errors.New("invalid eventbridge target configuration")
			}
		}
		rule.pattern = pattern
		bus.Rules[ruleName] = rule
	}
	return nil
}

func (e *Engine) lock(ctx context.Context) error {
	e.mu.Lock()
	if err := ctx.Err(); err != nil {
		e.mu.Unlock()
		return err
	}
	return nil
}

func (e *Engine) commit(ctx context.Context, buses map[string]busRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := vfs.WriteJSON(e.fs, stateFile, state{Region: e.region, Buses: buses}); err != nil {
		return fmt.Errorf("write eventbridge configuration: %w", err)
	}
	e.buses = buses
	return nil
}

func (e *Engine) saveBus(ctx context.Context, name string, bus busRecord) error {
	buses := maps.Clone(e.buses)
	buses[name] = bus
	return e.commit(ctx, buses)
}

func (e *Engine) arn(resource string) string {
	return "arn:aws:events:" + e.region + ":" + account.ID + ":" + resource
}

func (e *Engine) busName(ref string) (string, error) {
	if ref == "" {
		return defaultBus, nil
	}
	name := strings.TrimPrefix(ref, e.arn("event-bus/"))
	if !busNameRE.MatchString(name) {
		return "", invalid("invalid event bus name or arn")
	}
	return name, nil
}

func (e *Engine) describeBus(name string, bus busRecord) Bus {
	return Bus{
		Name: name, ARN: e.arn("event-bus/" + name), Description: bus.Description,
		CreationTime: bus.Created, LastModifiedTime: bus.Created,
	}
}

// CreateBus creates an empty custom event bus.
func (e *Engine) CreateBus(ctx context.Context, name, description string) (Bus, error) {
	if !busNameRE.MatchString(name) || !validDescription(description) {
		return Bus{}, invalid("invalid event bus name or description")
	}
	if err := e.lock(ctx); err != nil {
		return Bus{}, err
	}
	defer e.mu.Unlock()
	if _, ok := e.buses[name]; ok {
		return Bus{}, failure("ResourceAlreadyExistsException", "event bus already exists")
	}
	bus := busRecord{
		Description: description, Created: float64(time.Now().UnixMilli()) / 1000,
		Rules: map[string]ruleRecord{},
	}
	if err := e.saveBus(ctx, name, bus); err != nil {
		return Bus{}, err
	}
	return e.describeBus(name, bus), nil
}

// DescribeBus resolves an event bus by name or full local ARN.
func (e *Engine) DescribeBus(ctx context.Context, busRef string) (Bus, error) {
	name, err := e.busName(busRef)
	if err != nil {
		return Bus{}, err
	}
	if err := e.lock(ctx); err != nil {
		return Bus{}, err
	}
	defer e.mu.Unlock()
	bus, ok := e.buses[name]
	if !ok {
		return Bus{}, notFound("event bus not found")
	}
	return e.describeBus(name, bus), nil
}

// DeleteBus removes an empty custom bus.
func (e *Engine) DeleteBus(ctx context.Context, name string) error {
	if !busNameRE.MatchString(name) || name == defaultBus {
		return invalid("a custom event bus name is required")
	}
	if err := e.lock(ctx); err != nil {
		return err
	}
	defer e.mu.Unlock()
	bus, ok := e.buses[name]
	if !ok {
		return nil
	}
	if len(bus.Rules) != 0 {
		return invalid("event bus still has rules")
	}
	buses := maps.Clone(e.buses)
	delete(buses, name)
	return e.commit(ctx, buses)
}

func validDescription(description string) bool { return utf8.RuneCountInString(description) <= 512 }

func validState(state string) bool { return state == enabled || state == disabled }
