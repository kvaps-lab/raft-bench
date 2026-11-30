package scenario

import (
	"encoding/json"
	"fmt"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration is a time.Duration that documents encode as a Go duration
// string such as "10s" or "1.5s", in both YAML and JSON. A bare 0 is
// accepted in place of "0s".
type Duration time.Duration

// D wraps a time.Duration as a Duration.
func D(d time.Duration) Duration { return Duration(d) }

// Duration returns the value as a time.Duration.
func (d Duration) Duration() time.Duration { return time.Duration(d) }

func (d Duration) String() string { return time.Duration(d).String() }

// MarshalYAML encodes the duration as a string, e.g. "1.5s".
func (d Duration) MarshalYAML() (any, error) { return d.String(), nil }

// UnmarshalYAML decodes a duration string; a bare 0 is accepted.
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	switch value.Tag {
	case "!!str":
		parsed, err := time.ParseDuration(value.Value)
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", value.Value, err)
		}
		*d = Duration(parsed)
		return nil
	case "!!int":
		if value.Value == "0" {
			*d = 0
			return nil
		}
		return fmt.Errorf("invalid duration %q: missing unit (use e.g. \"10s\")", value.Value)
	default:
		return fmt.Errorf("invalid duration: expected a string, got %s", value.Tag)
	}
}

// MarshalJSON encodes the duration as a string, e.g. "1.5s".
func (d Duration) MarshalJSON() ([]byte, error) { return []byte(`"` + d.String() + `"`), nil }

// UnmarshalJSON decodes a duration string; a bare 0 is accepted.
func (d *Duration) UnmarshalJSON(data []byte) error {
	if len(data) == 0 {
		return fmt.Errorf("invalid duration: empty value")
	}
	if data[0] == '"' {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return fmt.Errorf("invalid duration: %w", err)
		}
		if s == "0" {
			*d = 0
			return nil
		}
		parsed, err := time.ParseDuration(s)
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", s, err)
		}
		*d = Duration(parsed)
		return nil
	}
	if string(data) == "0" {
		*d = 0
		return nil
	}
	return fmt.Errorf("invalid duration %s: expected a string like \"10s\"", data)
}
