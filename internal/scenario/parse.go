package scenario

import (
	"bytes"
	"fmt"
	"io"

	"gopkg.in/yaml.v3"
)

// Parse decodes a scenario document from YAML, applies defaults for Load
// fields left at their zero value, and validates the result. The document
// must contain exactly one YAML document and no unknown fields.
func Parse(data []byte) (*Scenario, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	var s Scenario
	if err := dec.Decode(&s); err != nil {
		if err == io.EOF {
			return nil, fmt.Errorf("parse scenario: empty document")
		}
		return nil, fmt.Errorf("parse scenario: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("parse scenario: expected a single document")
	}
	s.applyDefaults()
	if err := s.Validate(); err != nil {
		return nil, fmt.Errorf("parse scenario: %w", err)
	}
	return &s, nil
}

func (s *Scenario) applyDefaults() {
	if s.Load.KeyPrefix == "" {
		s.Load.KeyPrefix = DefaultKeyPrefix
	}
	if s.Load.ValueSize == 0 {
		s.Load.ValueSize = DefaultValueSize
	}
	if s.Load.OpTimeout == 0 {
		s.Load.OpTimeout = DefaultOpTimeout
	}
}
