package eventbridge

import (
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"slices"
	"unicode/utf8"
)

const maxPatternLength = 4096

type numberLiteral string

func (n numberLiteral) MarshalJSON() ([]byte, error) { return []byte(n), nil }

// EventBridge exact matching distinguishes JSON numbers by their literal text.
var preserveNumberText = json.WithUnmarshalers(json.UnmarshalFromFunc(func(d *jsontext.Decoder, value *any) error {
	if d.PeekKind() != jsontext.KindNumber {
		return errors.ErrUnsupported
	}
	raw, err := d.ReadValue()
	if err != nil {
		return err
	}
	*value = numberLiteral(raw)
	return nil
}))

func decodeObject(text string) (map[string]any, error) {
	var object map[string]any
	if err := json.Unmarshal([]byte(text), &object, preserveNumberText); err != nil {
		return nil, err
	}
	if object == nil {
		return nil, errors.New("expected a json object")
	}
	return object, nil
}

func invalidPattern(message string) error { return failure("InvalidEventPatternException", message) }

func compilePattern(text string) (map[string]any, error) {
	if utf8.RuneCountInString(text) > maxPatternLength {
		return nil, invalidPattern("event pattern exceeds 4096 characters")
	}
	pattern, err := decodeObject(text)
	if err != nil {
		return nil, invalidPattern("event pattern must be a json object")
	}
	if err := validatePattern(pattern); err != nil {
		return nil, err
	}
	return pattern, nil
}

func validatePattern(pattern map[string]any) error {
	if len(pattern) == 0 {
		return invalidPattern("event pattern objects cannot be empty")
	}
	for field, value := range pattern {
		if field == "$or" {
			return invalidPattern("event pattern operators are not supported")
		}
		switch v := value.(type) {
		case map[string]any:
			if err := validatePattern(v); err != nil {
				return err
			}
		case []any:
			if len(v) == 0 {
				return invalidPattern("event pattern alternatives cannot be empty")
			}
			for _, item := range v {
				switch item.(type) {
				case nil, bool, string, numberLiteral:
				default:
					return invalidPattern("event pattern alternatives must be scalar values")
				}
			}
		default:
			return invalidPattern("event pattern fields must contain objects or arrays")
		}
	}
	return nil
}

func matchesPattern(pattern, event map[string]any) bool {
	for field, criterion := range pattern {
		value, ok := event[field]
		if !ok || !matchesField(criterion, value) {
			return false
		}
	}
	return true
}

func matchesField(criterion, value any) bool {
	if values, ok := value.([]any); ok {
		return slices.ContainsFunc(values, func(item any) bool {
			return matchesField(criterion, item)
		})
	}
	switch c := criterion.(type) {
	case map[string]any:
		object, ok := value.(map[string]any)
		return ok && matchesPattern(c, object)
	case []any:
		switch value.(type) {
		case nil, bool, string, numberLiteral:
			return slices.Contains(c, value)
		}
	}
	return false
}

// TestEventPattern applies the same matcher as PutEvents to an event envelope.
func TestEventPattern(event, pattern string) (bool, error) {
	compiled, err := compilePattern(pattern)
	if err != nil {
		return false, err
	}
	fields, err := decodeObject(event)
	if err != nil {
		return false, invalid("event must be a json object")
	}
	for _, name := range []string{"id", "account", "source", "time", "region", "detail-type"} {
		if _, ok := fields[name].(string); !ok {
			return false, invalid("event is missing required envelope fields")
		}
	}
	if _, ok := fields["resources"].([]any); !ok {
		return false, invalid("event is missing required envelope fields")
	}
	return matchesPattern(compiled, fields), nil
}
