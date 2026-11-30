package report

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/kvaps-lab/raft-bench/internal/scenario"
)

func goldenReport() *Report {
	return &Report{
		Scenario: scenario.Scenario{
			Name:     "demo",
			Cluster:  scenario.Cluster{Members: 3},
			Duration: scenario.D(60 * time.Second),
			Load: scenario.Load{
				WritesPerSecond: 10,
				ReadsPerSecond:  10,
				KeyPrefix:       "/bench",
				ValueSize:       128,
				OpTimeout:       scenario.D(2 * time.Second),
			},
			Faults: []scenario.Fault{
				{At: scenario.D(10 * time.Second), Op: scenario.OpCut, Duration: scenario.D(5 * time.Second), A: "m1", B: "m2"},
			},
		},
		Config:    scenario.Config{PreVote: true, CheckQuorum: true},
		StartedAt: time.Date(2026, 11, 30, 13, 0, 0, 0, time.UTC),
		Duration:  scenario.D(60 * time.Second),
		Leader: LeaderStats{
			Changes:    2,
			Leaderless: scenario.D(3 * time.Second),
			Spans: []LeaderSpan{
				{Member: "m1", Term: 2, From: 0, To: scenario.D(10 * time.Second)},
				{Member: "", Term: 0, From: scenario.D(10 * time.Second), To: scenario.D(13 * time.Second)},
				{Member: "m3", Term: 3, From: scenario.D(13 * time.Second), To: scenario.D(60 * time.Second)},
			},
		},
		Writes: KindStats{
			Attempts: 3,
			OK:       2,
			Failed:   1,
			Errors:   map[ErrKind]int{ErrTimeout: 1},
			Latency: Percentiles{
				P50: scenario.D(10 * time.Millisecond),
				P90: scenario.D(20 * time.Millisecond),
				P99: scenario.D(30 * time.Millisecond),
				Max: scenario.D(40 * time.Millisecond),
			},
			LongestOutage: scenario.D(4 * time.Second),
		},
		Reads: KindStats{
			Attempts: 1,
			OK:       1,
			Latency: Percentiles{
				P50: scenario.D(5 * time.Millisecond),
				P90: scenario.D(5 * time.Millisecond),
				P99: scenario.D(5 * time.Millisecond),
				Max: scenario.D(5 * time.Millisecond),
			},
		},
		Faults: []FaultReport{
			{
				Fault: scenario.Fault{At: scenario.D(10 * time.Second), Op: scenario.OpCut, Duration: scenario.D(5 * time.Second), A: "m1", B: "m2"},
				Writes: KindStats{
					Attempts: 2,
					OK:       1,
					Failed:   1,
					Errors:   map[ErrKind]int{ErrUnavailable: 1},
				},
				Reads: KindStats{Attempts: 1, OK: 1},
			},
		},
	}
}

const goldenMarkdown = `# raft-bench report: demo

- Config: ` + "`prevote=on,checkquorum=on`" + `
- Started: 2026-11-30T13:00:00Z
- Duration: 1m0s
- Leader changes: 2 (leaderless for 3s)

## Leader timeline

| From | To | Leader | Term |
| --- | --- | --- | --- |
| 0s | 10s | m1 | 2 |
| 10s | 13s | (none) |  |
| 13s | 1m0s | m3 | 3 |

## Requests

| Kind | Attempts | OK | Failed | Errors | P50 | P90 | P99 | Max | Longest outage |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| write | 3 | 2 | 1 | timeout=1 | 10ms | 20ms | 30ms | 40ms | 4s |
| read | 1 | 1 | 0 |  | 5ms | 5ms | 5ms | 5ms | 0s |

## Faults

### 1. cut m1↔m2, at 10s for 5s

| Kind | Attempts | OK | Failed | Errors |
| --- | --- | --- | --- | --- |
| write | 2 | 1 | 1 | unavailable=1 |
| read | 1 | 1 | 0 |  |

`

func TestRenderMarkdown(t *testing.T) {
	var buf bytes.Buffer
	if err := RenderMarkdown(&buf, goldenReport()); err != nil {
		t.Fatalf("RenderMarkdown: %v", err)
	}
	if buf.String() != goldenMarkdown {
		t.Errorf("markdown mismatch:\n--- got ---\n%s\n--- want ---\n%s", buf.String(), goldenMarkdown)
	}
}

func TestRenderMarkdownEmpty(t *testing.T) {
	r := goldenReport()
	r.Leader = LeaderStats{}
	r.Faults = nil
	var buf bytes.Buffer
	if err := RenderMarkdown(&buf, r); err != nil {
		t.Fatalf("RenderMarkdown: %v", err)
	}
	for _, want := range []string{"No leader events observed.", "No faults scheduled."} {
		if !bytes.Contains(buf.Bytes(), []byte(want)) {
			t.Errorf("markdown does not contain %q:\n%s", want, buf.String())
		}
	}
}

func TestRenderJSONRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	if err := RenderJSON(&buf, goldenReport()); err != nil {
		t.Fatalf("RenderJSON: %v", err)
	}

	var decoded Report
	if err := json.Unmarshal(buf.Bytes(), &decoded); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	var again bytes.Buffer
	if err := RenderJSON(&again, &decoded); err != nil {
		t.Fatalf("RenderJSON after round trip: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), again.Bytes()) {
		t.Errorf("JSON round trip differs:\n--- first ---\n%s\n--- second ---\n%s", buf.Bytes(), again.Bytes())
	}

	var top map[string]json.RawMessage
	if err := json.Unmarshal(buf.Bytes(), &top); err != nil {
		t.Fatalf("Unmarshal top level: %v", err)
	}
	for _, key := range []string{"scenario", "config", "started_at", "duration", "leader", "writes", "reads", "faults"} {
		if _, ok := top[key]; !ok {
			t.Errorf("top-level key %q missing; keys: %v", key, top)
		}
	}
	if got := string(top["duration"]); got != `"1m0s"` {
		t.Errorf(`duration = %s, want "1m0s"`, got)
	}
}
