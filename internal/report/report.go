// Package report turns the raw observations of one raft-bench run into a
// report: leader changes over time, request outcomes and error kinds,
// latency percentiles, per scenario and per configuration, rendered as
// JSON and Markdown.
package report

import (
	"time"

	"github.com/kvaps-lab/raft-bench/internal/scenario"
)

// OpKind is the kind of client operation observed.
type OpKind string

const (
	OpWrite OpKind = "write"
	OpRead  OpKind = "read"
)

// ErrKind classifies the error an operation failed with; the empty kind
// means success.
type ErrKind string

const (
	ErrNone        ErrKind = ""
	ErrTimeout     ErrKind = "timeout"
	ErrUnavailable ErrKind = "unavailable"
	ErrCanceled    ErrKind = "canceled"
	ErrOther       ErrKind = "other"
)

// Observation is one completed client operation.
type Observation struct {
	// At is the offset of the operation's completion from the run start.
	At time.Duration
	// Latency is how long the operation took; meaningful only when Err is
	// ErrNone.
	Latency time.Duration
	Kind    OpKind
	Err     ErrKind
}

// LeaderEvent records that a member was observed as the cluster leader.
// An empty Member means the cluster had no known leader.
type LeaderEvent struct {
	At     time.Duration
	Member string
	Term   uint64
}

// Input is everything a run produces; Build aggregates it into a Report.
type Input struct {
	Scenario     scenario.Scenario
	Config       scenario.Config
	StartedAt    time.Time
	Duration     time.Duration
	Observations []Observation
	LeaderEvents []LeaderEvent
}

// Report is the aggregated, renderable result of one run under one
// configuration.
type Report struct {
	Scenario  scenario.Scenario `json:"scenario"`
	Config    scenario.Config   `json:"config"`
	StartedAt time.Time         `json:"started_at"`
	Duration  scenario.Duration `json:"duration"`
	Leader    LeaderStats       `json:"leader"`
	Writes    KindStats         `json:"writes"`
	Reads     KindStats         `json:"reads"`
	Faults    []FaultReport     `json:"faults,omitempty"`
}

// LeaderStats describes how leadership moved during the run.
type LeaderStats struct {
	// Changes counts transitions to a different, non-empty leader.
	// Losing the leader and regaining it on the same member is an
	// outage, not a change.
	Changes int `json:"changes"`
	// Leaderless is the total time the cluster had no known leader.
	Leaderless scenario.Duration `json:"leaderless"`
	// Spans is the leader timeline, covering [0, Duration].
	Spans []LeaderSpan `json:"spans"`
}

// LeaderSpan is one continuous period with the same observed leader.
type LeaderSpan struct {
	Member string            `json:"member"` // empty: no known leader
	Term   uint64            `json:"term"`
	From   scenario.Duration `json:"from"`
	To     scenario.Duration `json:"to"`
}

// KindStats aggregates the operations of one kind.
type KindStats struct {
	Attempts int             `json:"attempts"`
	OK       int             `json:"ok"`
	Failed   int             `json:"failed"`
	Errors   map[ErrKind]int `json:"errors,omitempty"`
	Latency  Percentiles     `json:"latency"`
	// LongestOutage is the longest span from the first failure of a
	// streak until the next success (or the end of the data).
	LongestOutage scenario.Duration `json:"longest_outage"`
}

// Percentiles of successful-operation latencies, nearest-rank.
type Percentiles struct {
	P50 scenario.Duration `json:"p50"`
	P90 scenario.Duration `json:"p90"`
	P99 scenario.Duration `json:"p99"`
	Max scenario.Duration `json:"max"`
}

// FaultReport restricts the statistics to one fault's window
// [At, At+Duration).
type FaultReport struct {
	Fault  scenario.Fault `json:"fault"`
	Writes KindStats      `json:"writes"`
	Reads  KindStats      `json:"reads"`
}
