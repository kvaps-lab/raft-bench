// Package scenario defines the fault-schedule document that drives a
// raft-bench run: the cluster shape, the client load, the raft
// configurations to compare, and the timed fault schedule.
package scenario

import (
	"fmt"
	"regexp"
	"slices"
)

// Op identifies the kind of fault applied to the cluster network.
type Op string

const (
	// OpCut drops both directions of the link between A and B.
	OpCut Op = "cut"
	// OpCutDirection drops traffic from one member to another only.
	OpCutDirection Op = "cut-direction"
	// OpIsolate cuts a member off from a set of peers (all others when
	// Peers is empty).
	OpIsolate Op = "isolate"
	// OpFlap repeatedly cuts and restores the link between A and B.
	OpFlap Op = "flap"
)

// LeaderRef is the special member reference resolved at run time to the
// member currently leading the cluster.
const LeaderRef = "leader"

// Config is one raft configuration under test.
type Config struct {
	PreVote     bool `yaml:"prevote" json:"prevote"`
	CheckQuorum bool `yaml:"checkquorum" json:"checkquorum"`
}

// String renders the configuration as used in directory names and reports,
// e.g. "prevote=on,checkquorum=off".
func (c Config) String() string {
	return fmt.Sprintf("prevote=%s,checkquorum=%s", onOff(c.PreVote), onOff(c.CheckQuorum))
}

func onOff(b bool) string {
	if b {
		return "on"
	}
	return "off"
}

// DefaultConfigs returns every PreVote×CheckQuorum combination, the set a
// run compares when the scenario does not list configurations explicitly.
func DefaultConfigs() []Config {
	return []Config{
		{PreVote: true, CheckQuorum: true},
		{PreVote: true, CheckQuorum: false},
		{PreVote: false, CheckQuorum: true},
		{PreVote: false, CheckQuorum: false},
	}
}

// Cluster describes the member set to start.
type Cluster struct {
	// Members is the number of etcd members; 3 or 5.
	Members int `yaml:"members" json:"members"`
}

// Load describes the steady client load driven during the run. Zero values
// are replaced by defaults when the document is parsed.
type Load struct {
	WritesPerSecond int    `yaml:"writes_per_second" json:"writes_per_second"`
	ReadsPerSecond  int    `yaml:"reads_per_second" json:"reads_per_second"`
	KeyPrefix       string `yaml:"key_prefix" json:"key_prefix"`
	ValueSize       int    `yaml:"value_size" json:"value_size"`
	OpTimeout       Duration `yaml:"op_timeout" json:"op_timeout"`
}

// Defaults for Load fields left at their zero value.
const (
	DefaultKeyPrefix = "/bench"
	DefaultValueSize = 128
	DefaultOpTimeout = Duration(2e9) // 2s
)

// Fault is one scheduled network fault. The fields used depend on Op:
// cut and flap use A and B; cut-direction uses From and To; isolate uses
// Member and Peers. Flap additionally needs Down and Up, the lengths of
// the cut and restored phases of each cycle.
type Fault struct {
	At       Duration `yaml:"at" json:"at"`
	Op       Op       `yaml:"op" json:"op"`
	Duration Duration `yaml:"duration" json:"duration"`
	A        string   `yaml:"a,omitempty" json:"a,omitempty"`
	B        string   `yaml:"b,omitempty" json:"b,omitempty"`
	From     string   `yaml:"from,omitempty" json:"from,omitempty"`
	To       string   `yaml:"to,omitempty" json:"to,omitempty"`
	Member   string   `yaml:"member,omitempty" json:"member,omitempty"`
	Peers    []string `yaml:"peers,omitempty" json:"peers,omitempty"`
	Down     Duration `yaml:"down,omitempty" json:"down,omitempty"`
	Up       Duration `yaml:"up,omitempty" json:"up,omitempty"`
}

// End is the offset at which the fault stops.
func (f Fault) End() Duration { return f.At + f.Duration }

// Describe renders the fault's op-specific part, e.g. "cut m1↔m2" or
// "isolate leader from m3". Timing is left to the caller.
func (f Fault) Describe() string {
	switch f.Op {
	case OpCut:
		return fmt.Sprintf("cut %s↔%s", f.A, f.B)
	case OpCutDirection:
		return fmt.Sprintf("cut %s→%s", f.From, f.To)
	case OpIsolate:
		if len(f.Peers) == 0 {
			return fmt.Sprintf("isolate %s from all others", f.Member)
		}
		return fmt.Sprintf("isolate %s from %s", f.Member, joinPeers(f.Peers))
	case OpFlap:
		return fmt.Sprintf("flap %s↔%s (down %s, up %s)", f.A, f.B, f.Down, f.Up)
	default:
		return fmt.Sprintf("%s (unknown op)", f.Op)
	}
}

func joinPeers(peers []string) string {
	out := ""
	for i, p := range peers {
		if i > 0 {
			out += ","
		}
		out += p
	}
	return out
}

// Scenario is the top-level document of a run.
type Scenario struct {
	Name     string        `yaml:"name" json:"name"`
	Cluster  Cluster       `yaml:"cluster" json:"cluster"`
	Duration Duration      `yaml:"duration" json:"duration"`
	Load     Load          `yaml:"load" json:"load"`
	Configs  []Config      `yaml:"configs,omitempty" json:"configs,omitempty"`
	Faults   []Fault       `yaml:"faults,omitempty" json:"faults,omitempty"`
}

var namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)

// MemberNames returns the member names of the cluster, "m1".."mN".
func (s *Scenario) MemberNames() []string {
	names := make([]string, s.Cluster.Members)
	for i := range names {
		names[i] = fmt.Sprintf("m%d", i+1)
	}
	return names
}

// ConfigsOrDefault returns the configurations the run compares: the ones
// listed in the document, or every combination when none are listed.
func (s *Scenario) ConfigsOrDefault() []Config {
	if len(s.Configs) == 0 {
		return DefaultConfigs()
	}
	return slices.Clone(s.Configs)
}

// Validate checks the scenario for consistency and returns the first
// problem found. Durations, names and member references are all checked,
// including that every fault fits inside the scenario duration.
func (s *Scenario) Validate() error {
	if s.Name == "" {
		return fmt.Errorf("name: must not be empty")
	}
	if !namePattern.MatchString(s.Name) {
		return fmt.Errorf("name: %q must match %s", s.Name, namePattern)
	}
	if s.Cluster.Members != 3 && s.Cluster.Members != 5 {
		return fmt.Errorf("cluster.members: must be 3 or 5, got %d", s.Cluster.Members)
	}
	if s.Duration <= 0 {
		return fmt.Errorf("duration: must be > 0, got %s", s.Duration)
	}
	if err := s.validateLoad(); err != nil {
		return err
	}
	if err := s.validateConfigs(); err != nil {
		return err
	}
	for i := range s.Faults {
		if err := s.validateFault(&s.Faults[i]); err != nil {
			return fmt.Errorf("faults[%d]: %w", i, err)
		}
	}
	return nil
}

func (s *Scenario) validateLoad() error {
	l := &s.Load
	if l.WritesPerSecond < 0 {
		return fmt.Errorf("load.writes_per_second: must be >= 0, got %d", l.WritesPerSecond)
	}
	if l.ReadsPerSecond < 0 {
		return fmt.Errorf("load.reads_per_second: must be >= 0, got %d", l.ReadsPerSecond)
	}
	if l.WritesPerSecond == 0 && l.ReadsPerSecond == 0 {
		return fmt.Errorf("load: at least one of writes_per_second and reads_per_second must be > 0")
	}
	if l.KeyPrefix == "" || l.KeyPrefix[0] != '/' {
		return fmt.Errorf("load.key_prefix: must start with /, got %q", l.KeyPrefix)
	}
	if l.ValueSize <= 0 {
		return fmt.Errorf("load.value_size: must be > 0, got %d", l.ValueSize)
	}
	if l.OpTimeout <= 0 {
		return fmt.Errorf("load.op_timeout: must be > 0, got %s", l.OpTimeout)
	}
	return nil
}

func (s *Scenario) validateConfigs() error {
	for i, c := range s.Configs {
		if slices.Contains(s.Configs[:i], c) {
			return fmt.Errorf("configs[%d]: duplicate configuration %s", i, c)
		}
	}
	return nil
}

func (s *Scenario) validateFault(f *Fault) error {
	if f.At < 0 {
		return fmt.Errorf("at: must be >= 0, got %s", f.At)
	}
	if f.Duration <= 0 {
		return fmt.Errorf("duration: must be > 0, got %s", f.Duration)
	}
	if f.End() > s.Duration {
		return fmt.Errorf("fault ends at %s, after the scenario duration %s", f.End(), s.Duration)
	}
	switch f.Op {
	case OpCut:
		if err := s.requireMembers("cut", f, f.A, f.B); err != nil {
			return err
		}
		if f.A == f.B {
			return fmt.Errorf("cut: a and b must differ, both are %q", f.A)
		}
		return f.requireOnlyFields("a", "b")
	case OpCutDirection:
		if err := s.requireMembers("cut-direction", f, f.From, f.To); err != nil {
			return err
		}
		if f.From == f.To {
			return fmt.Errorf("cut-direction: from and to must differ, both are %q", f.From)
		}
		return f.requireOnlyFields("from", "to")
	case OpIsolate:
		if err := s.requireMembers("isolate", f, f.Member); err != nil {
			return err
		}
		if err := s.requireMembers("isolate peers", f, f.Peers...); err != nil {
			return err
		}
		if slices.Contains(f.Peers, f.Member) {
			return fmt.Errorf("isolate: member %q must not appear in peers", f.Member)
		}
		if hasDuplicates(f.Peers) {
			return fmt.Errorf("isolate: peers must not contain duplicates: %v", f.Peers)
		}
		return f.requireOnlyFields("member", "peers")
	case OpFlap:
		if err := s.requireMembers("flap", f, f.A, f.B); err != nil {
			return err
		}
		if f.A == f.B {
			return fmt.Errorf("flap: a and b must differ, both are %q", f.A)
		}
		if f.Down <= 0 {
			return fmt.Errorf("flap: down must be > 0, got %s", f.Down)
		}
		if f.Up <= 0 {
			return fmt.Errorf("flap: up must be > 0, got %s", f.Up)
		}
		if f.Duration < f.Down+f.Up {
			return fmt.Errorf("flap: duration %s must fit at least one down+up cycle of %s", f.Duration, f.Down+f.Up)
		}
		return f.requireOnlyFields("a", "b", "down", "up")
	default:
		return fmt.Errorf("op: unknown op %q", f.Op)
	}
}

func (s *Scenario) requireMembers(what string, _ *Fault, refs ...string) error {
	for _, ref := range refs {
		if !s.isMemberRef(ref) {
			return fmt.Errorf("%s: %q is not a member (want m1..m%d or %q)", what, ref, s.Cluster.Members, LeaderRef)
		}
	}
	return nil
}

func (s *Scenario) isMemberRef(ref string) bool {
	if ref == LeaderRef {
		return true
	}
	return slices.Contains(s.MemberNames(), ref)
}

func hasDuplicates(values []string) bool {
	for i, v := range values {
		if slices.Contains(values[:i], v) {
			return true
		}
	}
	return false
}

// requireOnlyFields rejects faults that set fields their op does not use,
// which almost always means a typo in the document.
func (f *Fault) requireOnlyFields(used ...string) error {
	fields := map[string]bool{}
	for _, u := range used {
		fields[u] = true
	}
	set := map[string]bool{
		"a": f.A != "", "b": f.B != "", "from": f.From != "", "to": f.To != "",
		"member": f.Member != "", "peers": len(f.Peers) > 0, "down": f.Down != 0, "up": f.Up != 0,
	}
	for name, isSet := range set {
		if isSet && !fields[name] {
			return fmt.Errorf("op %s does not take field %q", f.Op, name)
		}
	}
	return nil
}
