package report

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/kvaps-lab/raft-bench/internal/scenario"
)

// Build validates the input, orders it by time, and aggregates it into a
// Report.
func Build(in Input) (*Report, error) {
	if in.Duration <= 0 {
		return nil, fmt.Errorf("build report: duration must be > 0, got %s", in.Duration)
	}
	observations, err := checkedObservations(in)
	if err != nil {
		return nil, err
	}
	events, err := checkedLeaderEvents(in)
	if err != nil {
		return nil, err
	}

	r := &Report{
		Scenario:  in.Scenario,
		Config:    in.Config,
		StartedAt: in.StartedAt.UTC(),
		Duration:  scenario.D(in.Duration),
		Leader:    buildLeaderStats(events, in.Duration),
		Writes:    buildKindStats(observations, OpWrite, in.Duration),
		Reads:     buildKindStats(observations, OpRead, in.Duration),
	}
	for _, f := range in.Scenario.Faults {
		window := slices.DeleteFunc(slices.Clone(observations), func(o Observation) bool {
			return o.At < f.At.Duration() || o.At >= f.End().Duration()
		})
		r.Faults = append(r.Faults, FaultReport{
			Fault:  f,
			Writes: buildKindStats(window, OpWrite, f.End().Duration()),
			Reads:  buildKindStats(window, OpRead, f.End().Duration()),
		})
	}
	return r, nil
}

func checkedObservations(in Input) ([]Observation, error) {
	observations := slices.Clone(in.Observations)
	for i := range observations {
		o := &observations[i]
		if o.At < 0 || o.At > in.Duration {
			return nil, fmt.Errorf("build report: observation %d at %s is outside [0, %s]", i, o.At, in.Duration)
		}
		if o.Kind != OpWrite && o.Kind != OpRead {
			return nil, fmt.Errorf("build report: observation %d has unknown kind %q", i, o.Kind)
		}
		if o.Latency < 0 {
			return nil, fmt.Errorf("build report: observation %d has negative latency %s", i, o.Latency)
		}
	}
	slices.SortStableFunc(observations, func(a, b Observation) int {
		return cmp.Compare(a.At, b.At)
	})
	return observations, nil
}

func checkedLeaderEvents(in Input) ([]LeaderEvent, error) {
	events := slices.Clone(in.LeaderEvents)
	for i := range events {
		if events[i].At < 0 || events[i].At > in.Duration {
			return nil, fmt.Errorf("build report: leader event %d at %s is outside [0, %s]", i, events[i].At, in.Duration)
		}
	}
	slices.SortStableFunc(events, func(a, b LeaderEvent) int {
		return cmp.Compare(a.At, b.At)
	})
	return events, nil
}

func buildLeaderStats(events []LeaderEvent, runDuration time.Duration) LeaderStats {
	stats := LeaderStats{}
	if len(events) == 0 {
		return stats
	}
	lastLeader := ""
	for i, e := range events {
		if i == 0 && e.At > 0 {
			stats.Spans = append(stats.Spans, LeaderSpan{Member: "", From: 0, To: scenario.D(e.At)})
		}
		if i > 0 && e.Member == events[i-1].Member {
			continue // same leader observed again, no new span
		}
		if e.Member != "" && lastLeader != "" && e.Member != lastLeader {
			stats.Changes++
		}
		if e.Member != "" {
			lastLeader = e.Member
		}
		stats.Spans = append(stats.Spans, LeaderSpan{Member: e.Member, Term: e.Term, From: scenario.D(e.At)})
	}
	for i := range stats.Spans {
		if i+1 < len(stats.Spans) {
			stats.Spans[i].To = stats.Spans[i+1].From
		} else {
			stats.Spans[i].To = scenario.D(runDuration)
		}
		if stats.Spans[i].Member == "" {
			stats.Leaderless += stats.Spans[i].To - stats.Spans[i].From
		}
	}
	return stats
}

func buildKindStats(observations []Observation, kind OpKind, dataEnd time.Duration) KindStats {
	stats := KindStats{}
	var latencies []time.Duration
	outageStart := time.Duration(-1)
	for _, o := range observations {
		if o.Kind != kind {
			continue
		}
		stats.Attempts++
		if o.Err == ErrNone {
			stats.OK++
			latencies = append(latencies, o.Latency)
			if outageStart >= 0 {
				stats.LongestOutage = maxDuration(stats.LongestOutage, o.At-outageStart)
				outageStart = -1
			}
			continue
		}
		stats.Failed++
		if stats.Errors == nil {
			stats.Errors = map[ErrKind]int{}
		}
		stats.Errors[o.Err]++
		if outageStart < 0 {
			outageStart = o.At
		}
	}
	if outageStart >= 0 {
		stats.LongestOutage = maxDuration(stats.LongestOutage, dataEnd-outageStart)
	}
	stats.Latency = percentiles(latencies)
	return stats
}

func percentiles(sorted []time.Duration) Percentiles {
	if len(sorted) == 0 {
		return Percentiles{}
	}
	slices.Sort(sorted)
	rank := func(q float64) time.Duration {
		i := int(math.Ceil(q*float64(len(sorted)))) - 1
		return sorted[max(i, 0)]
	}
	return Percentiles{
		P50: scenario.D(rank(0.50)),
		P90: scenario.D(rank(0.90)),
		P99: scenario.D(rank(0.99)),
		Max: scenario.D(sorted[len(sorted)-1]),
	}
}

func maxDuration(a scenario.Duration, b time.Duration) scenario.Duration {
	return scenario.D(max(a.Duration(), b))
}
