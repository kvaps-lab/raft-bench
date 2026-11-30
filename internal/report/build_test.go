package report

import (
	"strings"
	"testing"
	"time"

	"github.com/kvaps-lab/raft-bench/internal/scenario"
)

func testInput(t *testing.T) Input {
	t.Helper()
	s, err := scenario.Parse([]byte(`
name: demo
cluster: {members: 3}
duration: 10s
load: {writes_per_second: 10}
faults:
  - {at: 4s, op: cut, a: m1, b: m2, duration: 2s}
`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return Input{
		Scenario:  *s,
		Config:    scenario.Config{PreVote: true, CheckQuorum: true},
		StartedAt: time.Date(2026, 11, 30, 13, 0, 0, 0, time.UTC),
		Duration:  10 * time.Second,
	}
}

func TestBuildLeaderStats(t *testing.T) {
	in := testInput(t)
	in.LeaderEvents = []LeaderEvent{
		{At: 0, Member: "m1", Term: 1},
		{At: 5 * time.Second, Member: "m2", Term: 2},
		{At: 7 * time.Second, Member: "", Term: 0},
		{At: 9 * time.Second, Member: "m2", Term: 3},
	}
	r, err := Build(in)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	got := r.Leader
	if got.Changes != 1 {
		t.Errorf("Changes = %d, want 1 (m1→m2; losing and regaining m2 is an outage)", got.Changes)
	}
	if got.Leaderless.Duration() != 2*time.Second {
		t.Errorf("Leaderless = %s, want 2s", got.Leaderless)
	}
	wantSpans := []LeaderSpan{
		{Member: "m1", Term: 1, From: 0, To: scenario.D(5 * time.Second)},
		{Member: "m2", Term: 2, From: scenario.D(5 * time.Second), To: scenario.D(7 * time.Second)},
		{Member: "", Term: 0, From: scenario.D(7 * time.Second), To: scenario.D(9 * time.Second)},
		{Member: "m2", Term: 3, From: scenario.D(9 * time.Second), To: scenario.D(10 * time.Second)},
	}
	if len(got.Spans) != len(wantSpans) {
		t.Fatalf("Spans = %+v, want %+v", got.Spans, wantSpans)
	}
	for i := range wantSpans {
		if got.Spans[i] != wantSpans[i] {
			t.Errorf("Spans[%d] = %+v, want %+v", i, got.Spans[i], wantSpans[i])
		}
	}
}

func TestBuildLeaderStatsEdgeCases(t *testing.T) {
	t.Run("no events", func(t *testing.T) {
		r, err := Build(testInput(t))
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		if r.Leader.Changes != 0 || len(r.Leader.Spans) != 0 || r.Leader.Leaderless != 0 {
			t.Errorf("Leader = %+v, want zero", r.Leader)
		}
	})

	t.Run("first event after start opens a leaderless span", func(t *testing.T) {
		in := testInput(t)
		in.LeaderEvents = []LeaderEvent{{At: 3 * time.Second, Member: "m1", Term: 1}}
		r, err := Build(in)
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		if len(r.Leader.Spans) != 2 {
			t.Fatalf("Spans = %+v, want 2", r.Leader.Spans)
		}
		if r.Leader.Spans[0].Member != "" || r.Leader.Spans[0].To.Duration() != 3*time.Second {
			t.Errorf("Spans[0] = %+v", r.Leader.Spans[0])
		}
		if r.Leader.Leaderless.Duration() != 3*time.Second {
			t.Errorf("Leaderless = %s", r.Leader.Leaderless)
		}
	})

	t.Run("repeated observations of the same leader make no span", func(t *testing.T) {
		in := testInput(t)
		in.LeaderEvents = []LeaderEvent{
			{At: 0, Member: "m1", Term: 1},
			{At: time.Second, Member: "m1", Term: 1},
			{At: 2 * time.Second, Member: "m1", Term: 1},
		}
		r, err := Build(in)
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		if len(r.Leader.Spans) != 1 || r.Leader.Changes != 0 {
			t.Errorf("Leader = %+v", r.Leader)
		}
	})

	t.Run("outage and regain on the same member is not a change", func(t *testing.T) {
		in := testInput(t)
		in.LeaderEvents = []LeaderEvent{
			{At: 0, Member: "m1", Term: 1},
			{At: 5 * time.Second, Member: "", Term: 0},
			{At: 6 * time.Second, Member: "m1", Term: 2},
		}
		r, err := Build(in)
		if err != nil {
			t.Fatalf("Build: %v", err)
		}
		if r.Leader.Changes != 0 {
			t.Errorf("Changes = %d, want 0", r.Leader.Changes)
		}
		if r.Leader.Leaderless.Duration() != time.Second {
			t.Errorf("Leaderless = %s, want 1s", r.Leader.Leaderless)
		}
	})
}

func TestBuildKindStats(t *testing.T) {
	in := testInput(t)
	in.Observations = []Observation{
		{At: 1 * time.Second, Latency: 10 * time.Millisecond, Kind: OpWrite, Err: ErrNone},
		{At: 2 * time.Second, Kind: OpWrite, Err: ErrTimeout},
		{At: 3 * time.Second, Kind: OpWrite, Err: ErrUnavailable},
		{At: 4 * time.Second, Latency: 20 * time.Millisecond, Kind: OpWrite, Err: ErrNone},
		{At: 5 * time.Second, Kind: OpWrite, Err: ErrTimeout},
	}
	r, err := Build(in)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	w := r.Writes
	if w.Attempts != 5 || w.OK != 2 || w.Failed != 3 {
		t.Errorf("writes = %+v", w)
	}
	if w.Errors[ErrTimeout] != 2 || w.Errors[ErrUnavailable] != 1 {
		t.Errorf("Errors = %v", w.Errors)
	}
	// Failure streaks: [2s,4s) = 2s, [5s, end of run) = 5s.
	if w.LongestOutage.Duration() != 5*time.Second {
		t.Errorf("LongestOutage = %s, want 5s", w.LongestOutage)
	}
	if w.Latency.P50.Duration() != 10*time.Millisecond || w.Latency.Max.Duration() != 20*time.Millisecond {
		t.Errorf("Latency = %+v", w.Latency)
	}
	rd := r.Reads
	if rd.Attempts != 0 || rd.Errors != nil || rd.LongestOutage != 0 {
		t.Errorf("reads = %+v, want zero", rd)
	}
}

func TestBuildFaultWindows(t *testing.T) {
	in := testInput(t) // fault window is [4s, 6s)
	in.Observations = []Observation{
		{At: 3900 * time.Millisecond, Latency: time.Millisecond, Kind: OpWrite, Err: ErrNone},
		{At: 4 * time.Second, Kind: OpWrite, Err: ErrUnavailable},
		{At: 5900 * time.Millisecond, Latency: time.Millisecond, Kind: OpRead, Err: ErrNone},
		{At: 6 * time.Second, Latency: time.Millisecond, Kind: OpWrite, Err: ErrNone},
	}
	r, err := Build(in)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if len(r.Faults) != 1 {
		t.Fatalf("Faults = %d, want 1", len(r.Faults))
	}
	fw := r.Faults[0]
	if fw.Fault.Op != scenario.OpCut {
		t.Errorf("Fault = %+v", fw.Fault)
	}
	if fw.Writes.Attempts != 1 || fw.Writes.Failed != 1 {
		t.Errorf("window writes = %+v, want 1 attempt, 1 failed (op at 6s is outside)", fw.Writes)
	}
	if fw.Writes.LongestOutage.Duration() != 2*time.Second {
		t.Errorf("window outage = %s, want 2s (to the window end)", fw.Writes.LongestOutage)
	}
	if fw.Reads.Attempts != 1 || fw.Reads.OK != 1 {
		t.Errorf("window reads = %+v", fw.Reads)
	}
	// The same ops counted globally: 3 writes, 1 read.
	if r.Writes.Attempts != 3 || r.Reads.Attempts != 1 {
		t.Errorf("global = %d writes, %d reads", r.Writes.Attempts, r.Reads.Attempts)
	}
}

func TestBuildRejectsBadInput(t *testing.T) {
	cases := map[string]struct {
		mutate func(in *Input)
		want   string
	}{
		"zero duration": {
			func(in *Input) { in.Duration = 0 },
			"duration",
		},
		"negative observation time": {
			func(in *Input) { in.Observations = []Observation{{At: -time.Second, Kind: OpWrite}} },
			"outside",
		},
		"observation after the end": {
			func(in *Input) { in.Observations = []Observation{{At: 11 * time.Second, Kind: OpWrite}} },
			"outside",
		},
		"unknown kind": {
			func(in *Input) { in.Observations = []Observation{{Kind: "delete"}} },
			"unknown kind",
		},
		"negative latency": {
			func(in *Input) { in.Observations = []Observation{{Kind: OpWrite, Latency: -time.Second}} },
			"negative latency",
		},
		"leader event after the end": {
			func(in *Input) { in.LeaderEvents = []LeaderEvent{{At: 11 * time.Second, Member: "m1"}} },
			"outside",
		},
	}
	for label, tc := range cases {
		t.Run(label, func(t *testing.T) {
			in := testInput(t)
			tc.mutate(&in)
			_, err := Build(in)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Build error = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

func TestPercentiles(t *testing.T) {
	if got := percentiles(nil); got != (Percentiles{}) {
		t.Errorf("percentiles(nil) = %+v", got)
	}
	one := percentiles([]time.Duration{7 * time.Millisecond})
	if one.P50.Duration() != 7*time.Millisecond || one.P99.Duration() != 7*time.Millisecond || one.Max.Duration() != 7*time.Millisecond {
		t.Errorf("percentiles(1) = %+v", one)
	}
	hundred := make([]time.Duration, 100)
	for i := range hundred {
		hundred[i] = time.Duration(100-i) * time.Millisecond // unsorted on purpose
	}
	got := percentiles(hundred)
	want := Percentiles{
		P50: scenario.D(50 * time.Millisecond),
		P90: scenario.D(90 * time.Millisecond),
		P99: scenario.D(99 * time.Millisecond),
		Max: scenario.D(100 * time.Millisecond),
	}
	if got != want {
		t.Errorf("percentiles(1..100ms) = %+v, want %+v", got, want)
	}
}
