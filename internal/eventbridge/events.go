package eventbridge

import (
	"context"
	"crypto/rand"
	json "encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/yavosh/pail/internal/account"
)

const (
	maxEventSize    = 1 << 20
	maxEventEntries = 10
	maxDetailDepth  = 1000
)

// EventInput is a custom event for a named bus or the default bus.
type EventInput struct {
	Bus, Source, DetailType, Detail string
	Resources                       []string
	Time                            time.Time
}

// EventResult holds either a generated event ID or an entry error.
type EventResult struct {
	EventID, Code, Message string
}

type publication struct {
	bus     string
	fields  map[string]any
	targets []string
}

// PutEvents accepts a batch and delivers each valid event to its matched targets.
func (e *Engine) PutEvents(ctx context.Context, entries []EventInput, baseURL string) ([]EventResult, error) {
	if len(entries) < 1 || len(entries) > maxEventEntries {
		return nil, invalid("an event batch must have 1 to 10 entries")
	}
	size := 0
	hasCompleteEntry := false
	for _, in := range entries {
		size += entrySize(in)
		if size >= maxEventSize {
			return nil, invalid("event batch size must be less than 1 mib")
		}
		hasCompleteEntry = hasCompleteEntry || hasRequiredFields(in)
	}
	if !hasCompleteEntry {
		return nil, invalid("event entries require source, detail type, and detail")
	}

	results := make([]EventResult, len(entries))
	events := make([]publication, len(entries))
	for i, in := range entries {
		events[i], results[i] = e.prepareEvent(in)
	}
	if err := e.snapshotTargets(ctx, events); err != nil {
		return nil, err
	}
	for i, event := range events {
		if len(event.targets) == 0 {
			continue
		}
		body, err := json.Marshal(event.fields, json.Deterministic(true))
		if err != nil {
			clogEventbridge().Error("encode event", "event_id", results[i].EventID, "error", err)
			results[i] = eventFailure("InternalFailure", "could not encode event")
			continue
		}
		for _, target := range event.targets {
			if err := e.delivery.Deliver(ctx, target, string(body), baseURL); err != nil {
				clogEventbridge().Warn("target delivery failed", "event_id", results[i].EventID, "target", target, "error", err)
			}
		}
	}
	return results, nil
}

func hasRequiredFields(in EventInput) bool {
	return in.Source != "" && in.DetailType != "" && in.Detail != ""
}

func entrySize(in EventInput) int {
	size := len(in.Source) + len(in.DetailType) + len(in.Detail)
	if !in.Time.IsZero() {
		size += 14
	}
	for _, resource := range in.Resources {
		size += len(resource)
	}
	return size
}

func eventFailure(code, message string) EventResult {
	return EventResult{Code: code, Message: message}
}

func (e *Engine) prepareEvent(in EventInput) (publication, EventResult) {
	if !hasRequiredFields(in) {
		return publication{}, eventFailure("InvalidArgument", "source, detail type, and detail are required")
	}
	bus, err := e.busName(in.Bus)
	if err != nil || utf8.RuneCountInString(in.DetailType) > 128 {
		return publication{}, eventFailure("InvalidArgument", "invalid event bus or detail type")
	}
	if strings.HasPrefix(in.Source, "aws.") {
		return publication{}, eventFailure("NotAuthorizedForSourceException", "event source is reserved")
	}
	detail, err := decodeObject(in.Detail)
	if err != nil || !validDetail(detail, 1) {
		return publication{}, eventFailure("MalformedDetail", "detail must be a valid json object")
	}
	timestamp := in.Time.UTC()
	if timestamp.IsZero() {
		timestamp = time.Now().UTC()
	}
	if timestamp.Year() < 0 || timestamp.Year() > 9999 {
		return publication{}, eventFailure("InvalidArgument", "event time is out of range")
	}
	resources := make([]any, 0, len(in.Resources))
	for _, resource := range in.Resources {
		if utf8.RuneCountInString(resource) > 2048 {
			return publication{}, eventFailure("InvalidArgument", "event resource exceeds 2048 characters")
		}
		resources = append(resources, resource)
	}
	id := newEventID()
	fields := map[string]any{
		"version": "0", "id": id, "detail-type": in.DetailType, "source": in.Source,
		"account": account.ID, "time": timestamp.Format(time.RFC3339), "region": e.region,
		"resources": resources, "detail": detail,
	}
	return publication{bus: bus, fields: fields}, EventResult{EventID: id}
}

func validDetail(value any, depth int) bool {
	switch v := value.(type) {
	case map[string]any:
		if depth > maxDetailDepth {
			return false
		}
		for _, field := range v {
			if !validDetail(field, depth+1) {
				return false
			}
		}
	case []any:
		if depth > maxDetailDepth {
			return false
		}
		for _, item := range v {
			if !validDetail(item, depth+1) {
				return false
			}
		}
	case numberLiteral:
		if !strings.ContainsAny(string(v), ".eE") {
			_, err := strconv.ParseInt(string(v), 10, 64)
			return err == nil
		}
	}
	return true
}

func (e *Engine) snapshotTargets(ctx context.Context, events []publication) error {
	if err := e.lock(ctx); err != nil {
		return err
	}
	defer e.mu.Unlock()
	for i := range events {
		event := &events[i]
		bus := e.buses[event.bus]
		for _, name := range slices.Sorted(maps.Keys(bus.Rules)) {
			rule := bus.Rules[name]
			if rule.State != enabled || len(rule.Targets) == 0 || !matchesPattern(rule.pattern, event.fields) {
				continue
			}
			for _, id := range slices.Sorted(maps.Keys(rule.Targets)) {
				event.targets = append(event.targets, rule.Targets[id])
			}
		}
	}
	return nil
}

func newEventID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
}
