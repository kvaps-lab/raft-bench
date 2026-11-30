package scenario

import (
	"strings"
	"testing"
	"time"
)

const fullDocument = `
name: isolate-leader-from-minority
cluster: {members: 3}
duration: 60s
load:
  writes_per_second: 20
  reads_per_second: 10
  key_prefix: /bench
  value_size: 256
  op_timeout: 1s
configs:
  - {prevote: true, checkquorum: true}
  - {prevote: false, checkquorum: false}
faults:
  - {at: 10s, op: cut, a: m1, b: m3, duration: 5s}
  - {at: 20s, op: cut-direction, from: m1, to: m2, duration: 5s}
  - {at: 30s, op: isolate, member: leader, peers: [m3], duration: 10s}
  - {at: 45s, op: flap, a: m1, b: m2, down: 500ms, up: 500ms, duration: 10s}
`

func TestParseFullDocument(t *testing.T) {
	s, err := Parse([]byte(fullDocument))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if s.Name != "isolate-leader-from-minority" {
		t.Errorf("Name = %q", s.Name)
	}
	if s.Cluster.Members != 3 {
		t.Errorf("Members = %d", s.Cluster.Members)
	}
	if s.Duration.Duration() != 60*time.Second {
		t.Errorf("Duration = %s", s.Duration)
	}
	wantLoad := Load{WritesPerSecond: 20, ReadsPerSecond: 10, KeyPrefix: "/bench", ValueSize: 256, OpTimeout: D(time.Second)}
	if s.Load != wantLoad {
		t.Errorf("Load = %+v, want %+v", s.Load, wantLoad)
	}
	if len(s.Configs) != 2 || !s.Configs[0].PreVote || !s.Configs[0].CheckQuorum || s.Configs[1].PreVote || s.Configs[1].CheckQuorum {
		t.Errorf("Configs = %+v", s.Configs)
	}
	if len(s.Faults) != 4 {
		t.Fatalf("Faults = %d, want 4", len(s.Faults))
	}
	cut := s.Faults[0]
	if cut.Op != OpCut || cut.A != "m1" || cut.B != "m3" || cut.At.Duration() != 10*time.Second || cut.End().Duration() != 15*time.Second {
		t.Errorf("cut fault = %+v", cut)
	}
	dir := s.Faults[1]
	if dir.Op != OpCutDirection || dir.From != "m1" || dir.To != "m2" {
		t.Errorf("cut-direction fault = %+v", dir)
	}
	iso := s.Faults[2]
	if iso.Op != OpIsolate || iso.Member != LeaderRef || len(iso.Peers) != 1 || iso.Peers[0] != "m3" {
		t.Errorf("isolate fault = %+v", iso)
	}
	flap := s.Faults[3]
	if flap.Op != OpFlap || flap.Down.Duration() != 500*time.Millisecond || flap.Up.Duration() != 500*time.Millisecond {
		t.Errorf("flap fault = %+v", flap)
	}
}

func TestParseAppliesDefaults(t *testing.T) {
	s, err := Parse([]byte(`
name: minimal
cluster: {members: 5}
duration: 30s
load: {writes_per_second: 5}
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if s.Load.KeyPrefix != DefaultKeyPrefix || s.Load.ValueSize != DefaultValueSize || s.Load.OpTimeout != DefaultOpTimeout {
		t.Errorf("defaults not applied: %+v", s.Load)
	}
	if len(s.Configs) != 0 {
		t.Errorf("Configs = %+v, want none listed", s.Configs)
	}
	if got := s.ConfigsOrDefault(); len(got) != 4 {
		t.Errorf("ConfigsOrDefault = %v, want all 4 combinations", got)
	}
}

func TestParseRejects(t *testing.T) {
	cases := map[string]struct {
		doc  string
		want string
	}{
		"empty":            {"", "empty document"},
		"unknown field":    {"name: x\nbogus: 1\n", "bogus"},
		"second document":  {minimalDoc + "\n---\nname: other\n", "single document"},
		"missing name":     {"cluster: {members: 3}\nduration: 10s\nload: {writes_per_second: 1}\n", "name"},
		"bad name charset": {"name: Bad_Name!\ncluster: {members: 3}\nduration: 10s\nload: {writes_per_second: 1}\n", "name"},
	}
	for label, tc := range cases {
		t.Run(label, func(t *testing.T) {
			_, err := Parse([]byte(tc.doc))
			if err == nil {
				t.Fatalf("Parse succeeded, want error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want it to contain %q", err, tc.want)
			}
		})
	}
}

const minimalDoc = `
name: minimal
cluster: {members: 3}
duration: 30s
load: {writes_per_second: 1}
`

// validScenario returns a scenario that passes validation; each test
// mutates one aspect of it.
func validScenario() *Scenario {
	s, err := Parse([]byte(minimalDoc))
	if err != nil {
		panic(err)
	}
	return s
}

func TestValidateRejects(t *testing.T) {
	cases := map[string]struct {
		mutate func(s *Scenario)
		want   string
	}{
		"members not 3 or 5": {
			func(s *Scenario) { s.Cluster.Members = 4 },
			"members",
		},
		"zero duration": {
			func(s *Scenario) { s.Duration = 0 },
			"duration",
		},
		"no load at all": {
			func(s *Scenario) { s.Load.WritesPerSecond = 0 },
			"at least one",
		},
		"negative rate": {
			func(s *Scenario) { s.Load.ReadsPerSecond = -1 },
			"reads_per_second",
		},
		"key prefix without slash": {
			func(s *Scenario) { s.Load.KeyPrefix = "bench" },
			"key_prefix",
		},
		"zero value size": {
			func(s *Scenario) { s.Load.ValueSize = 0 },
			"value_size",
		},
		"zero op timeout": {
			func(s *Scenario) { s.Load.OpTimeout = 0 },
			"op_timeout",
		},
		"duplicate config": {
			func(s *Scenario) {
				s.Configs = []Config{{PreVote: true}, {PreVote: true}}
			},
			"duplicate",
		},
		"fault starts negative": {
			func(s *Scenario) { s.Faults = []Fault{{At: D(-time.Second), Op: OpCut, A: "m1", B: "m2", Duration: D(time.Second)}} },
			"at",
		},
		"fault runs past the end": {
			func(s *Scenario) {
				s.Faults = []Fault{{At: D(29 * time.Second), Op: OpCut, A: "m1", B: "m2", Duration: D(2 * time.Second)}}
			},
			"after the scenario duration",
		},
		"unknown op": {
			func(s *Scenario) { s.Faults = []Fault{{Op: "partition", Duration: D(time.Second)}} },
			"unknown op",
		},
		"cut with same member twice": {
			func(s *Scenario) { s.Faults = []Fault{{Op: OpCut, A: "m1", B: "m1", Duration: D(time.Second)}} },
			"must differ",
		},
		"cut with unknown member": {
			func(s *Scenario) { s.Faults = []Fault{{Op: OpCut, A: "m1", B: "m9", Duration: D(time.Second)}} },
			`"m9" is not a member`,
		},
		"cut-direction from equals to": {
			func(s *Scenario) {
				s.Faults = []Fault{{Op: OpCutDirection, From: "m2", To: "m2", Duration: D(time.Second)}}
			},
			"must differ",
		},
		"cut-direction with unknown member": {
			func(s *Scenario) {
				s.Faults = []Fault{{Op: OpCutDirection, From: "m1", To: "node-2", Duration: D(time.Second)}}
			},
			`"node-2" is not a member`,
		},
		"isolate member among peers": {
			func(s *Scenario) {
				s.Faults = []Fault{{Op: OpIsolate, Member: "m1", Peers: []string{"m2", "m1"}, Duration: D(time.Second)}}
			},
			"must not appear in peers",
		},
		"isolate with duplicate peers": {
			func(s *Scenario) {
				s.Faults = []Fault{{Op: OpIsolate, Member: "m1", Peers: []string{"m2", "m2"}, Duration: D(time.Second)}}
			},
			"duplicates",
		},
		"isolate with unknown peer": {
			func(s *Scenario) {
				s.Faults = []Fault{{Op: OpIsolate, Member: "m1", Peers: []string{"m7"}, Duration: D(time.Second)}}
			},
			`"m7" is not a member`,
		},
		"flap without down": {
			func(s *Scenario) {
				s.Faults = []Fault{{Op: OpFlap, A: "m1", B: "m2", Up: D(time.Second), Duration: D(3 * time.Second)}}
			},
			"down",
		},
		"flap without up": {
			func(s *Scenario) {
				s.Faults = []Fault{{Op: OpFlap, A: "m1", B: "m2", Down: D(time.Second), Duration: D(3 * time.Second)}}
			},
			"up",
		},
		"flap shorter than one cycle": {
			func(s *Scenario) {
				s.Faults = []Fault{{Op: OpFlap, A: "m1", B: "m2", Down: D(2 * time.Second), Up: D(2 * time.Second), Duration: D(3 * time.Second)}}
			},
			"at least one",
		},
		"cut given flap fields": {
			func(s *Scenario) {
				s.Faults = []Fault{{Op: OpCut, A: "m1", B: "m2", Down: D(time.Second), Duration: D(time.Second)}}
			},
			`does not take field "down"`,
		},
	}
	for label, tc := range cases {
		t.Run(label, func(t *testing.T) {
			s := validScenario()
			tc.mutate(s)
			err := s.Validate()
			if err == nil {
				t.Fatalf("Validate succeeded, want error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %q, want it to contain %q", err, tc.want)
			}
		})
	}
}

func TestValidateAcceptsLeaderRefEverywhere(t *testing.T) {
	s := validScenario()
	s.Cluster.Members = 5
	s.Faults = []Fault{
		{Op: OpCut, A: LeaderRef, B: "m2", Duration: D(time.Second)},
		{Op: OpCutDirection, From: LeaderRef, To: "m3", Duration: D(time.Second)},
		{Op: OpIsolate, Member: LeaderRef, Duration: D(time.Second)},
		{Op: OpFlap, A: LeaderRef, B: "m4", Down: D(time.Second), Up: D(time.Second), Duration: D(4 * time.Second)},
	}
	if err := s.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestMemberNames(t *testing.T) {
	s := validScenario()
	if got := strings.Join(s.MemberNames(), ","); got != "m1,m2,m3" {
		t.Errorf("MemberNames = %s", got)
	}
	s.Cluster.Members = 5
	if got := strings.Join(s.MemberNames(), ","); got != "m1,m2,m3,m4,m5" {
		t.Errorf("MemberNames = %s", got)
	}
}

func TestDescribe(t *testing.T) {
	cases := []struct {
		fault Fault
		want  string
	}{
		{Fault{Op: OpCut, A: "m1", B: "m3"}, "cut m1↔m3"},
		{Fault{Op: OpCutDirection, From: "m1", To: "m2"}, "cut m1→m2"},
		{Fault{Op: OpIsolate, Member: LeaderRef}, "isolate leader from all others"},
		{Fault{Op: OpIsolate, Member: "m2", Peers: []string{"m1", "m3"}}, "isolate m2 from m1,m3"},
		{Fault{Op: OpFlap, A: "m1", B: "m2", Down: D(500 * time.Millisecond), Up: D(time.Second)}, "flap m1↔m2 (down 500ms, up 1s)"},
	}
	for _, tc := range cases {
		if got := tc.fault.Describe(); got != tc.want {
			t.Errorf("Describe(%+v) = %q, want %q", tc.fault, got, tc.want)
		}
	}
}

func TestConfigString(t *testing.T) {
	c := Config{PreVote: true, CheckQuorum: false}
	if got := c.String(); got != "prevote=on,checkquorum=off" {
		t.Errorf("Config.String = %q", got)
	}
}

func TestDurationForms(t *testing.T) {
	var d Duration
	for _, doc := range []string{`"10s"`, `"1.5s"`, `"0s"`, `"0"`, `0`} {
		if err := d.UnmarshalJSON([]byte(doc)); err != nil {
			t.Errorf("UnmarshalJSON(%s): %v", doc, err)
		}
	}
	for _, doc := range []string{`"abc"`, `"10"`, `5`, `"1 day"`} {
		if err := d.UnmarshalJSON([]byte(doc)); err == nil {
			t.Errorf("UnmarshalJSON(%s) succeeded, want error", doc)
		}
	}
	if err := d.UnmarshalJSON([]byte(`"1.5s"`)); err != nil {
		t.Fatalf("UnmarshalJSON: %v", err)
	}
	if d.Duration() != 1500*time.Millisecond {
		t.Errorf("d = %s", d)
	}
	out, err := d.MarshalJSON()
	if err != nil {
		t.Fatalf("MarshalJSON: %v", err)
	}
	if string(out) != `"1.5s"` {
		t.Errorf("MarshalJSON = %s", out)
	}
}
