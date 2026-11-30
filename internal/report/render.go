package report

import (
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
)

// RenderJSON writes the report as indented JSON.
func RenderJSON(w io.Writer, r *Report) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r); err != nil {
		return fmt.Errorf("render json: %w", err)
	}
	return nil
}

// RenderMarkdown writes the report as a human-readable Markdown document.
func RenderMarkdown(w io.Writer, r *Report) error {
	var b strings.Builder
	fmt.Fprintf(&b, "# raft-bench report: %s\n\n", r.Scenario.Name)
	fmt.Fprintf(&b, "- Config: `%s`\n", r.Config)
	fmt.Fprintf(&b, "- Started: %s\n", r.StartedAt.UTC().Format(time.RFC3339))
	fmt.Fprintf(&b, "- Duration: %s\n", r.Duration)
	fmt.Fprintf(&b, "- Leader changes: %d (leaderless for %s)\n", r.Leader.Changes, r.Leader.Leaderless)

	b.WriteString("\n## Leader timeline\n\n")
	if len(r.Leader.Spans) == 0 {
		b.WriteString("No leader events observed.\n")
	} else {
		b.WriteString("| From | To | Leader | Term |\n| --- | --- | --- | --- |\n")
		for _, s := range r.Leader.Spans {
			member, term := s.Member, fmt.Sprintf("%d", s.Term)
			if member == "" {
				member, term = "(none)", ""
			}
			fmt.Fprintf(&b, "| %s | %s | %s | %s |\n", s.From, s.To, member, term)
		}
	}

	b.WriteString("\n## Requests\n\n")
	b.WriteString("| Kind | Attempts | OK | Failed | Errors | P50 | P90 | P99 | Max | Longest outage |\n")
	b.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
	writeKindRow(&b, "write", r.Writes, true)
	writeKindRow(&b, "read", r.Reads, true)

	b.WriteString("\n## Faults\n\n")
	if len(r.Faults) == 0 {
		b.WriteString("No faults scheduled.\n")
	}
	for i, f := range r.Faults {
		fmt.Fprintf(&b, "### %d. %s, at %s for %s\n\n", i+1, f.Fault.Describe(), f.Fault.At, f.Fault.Duration)
		b.WriteString("| Kind | Attempts | OK | Failed | Errors |\n")
		b.WriteString("| --- | --- | --- | --- | --- |\n")
		writeKindRow(&b, "write", f.Writes, false)
		writeKindRow(&b, "read", f.Reads, false)
		b.WriteString("\n")
	}

	if _, err := io.WriteString(w, b.String()); err != nil {
		return fmt.Errorf("render markdown: %w", err)
	}
	return nil
}

func writeKindRow(b *strings.Builder, kind string, s KindStats, withLatency bool) {
	fmt.Fprintf(b, "| %s | %d | %d | %d | %s |", kind, s.Attempts, s.OK, s.Failed, errorSummary(s.Errors))
	if withLatency {
		fmt.Fprintf(b, " %s | %s | %s | %s | %s |", s.Latency.P50, s.Latency.P90, s.Latency.P99, s.Latency.Max, s.LongestOutage)
	}
	b.WriteString("\n")
}

func errorSummary(errs map[ErrKind]int) string {
	if len(errs) == 0 {
		return ""
	}
	kinds := make([]string, 0, len(errs))
	for k := range errs {
		kinds = append(kinds, string(k))
	}
	slices.Sort(kinds)
	parts := make([]string, 0, len(kinds))
	for _, k := range kinds {
		parts = append(parts, fmt.Sprintf("%s=%d", k, errs[ErrKind(k)]))
	}
	return strings.Join(parts, ", ")
}
