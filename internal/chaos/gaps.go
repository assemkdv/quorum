package chaos

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"
)

// gapLine is the line a leader logs when a worker's longest silence of the
// term grows (internal/server, handleHeartbeat).
var gapLine = regexp.MustCompile(`worker (\S+) \(epoch \d+\): longest heartbeat gap this term: (\S+) `)

// reportGaps reports, for each worker, the longest silence between two of
// its heartbeats that any leader measured during the test: how close it came
// to being declared dead (WorkerTimeout). Passing tests report it too, so CI
// shows the margin and not only the failures (#88).
//
// Workers the test killed or froze on purpose are marked "faulted": their
// long gaps are the point of the test. Every other worker is meant to stay
// alive, so its gap should stay well under the timeout.
//
// The line goes to the test log and, if QUORUM_CHAOS_GAPS names a file, is
// appended to it (CI prints that file after the tests).
func (c *Cluster) reportGaps() {
	longest := map[string]time.Duration{}
	for _, s := range c.Servers {
		data, err := os.ReadFile(s.logPath)
		if err != nil {
			continue
		}
		for _, m := range gapLine.FindAllSubmatch(data, -1) {
			d, err := time.ParseDuration(string(m[2]))
			if w := string(m[1]); err == nil && d > longest[w] {
				longest[w] = d
			}
		}
	}
	var parts []string
	for _, a := range c.Agents {
		gap := "-"
		if d, ok := longest[a.Worker]; ok {
			gap = d.String()
		}
		a.mu.Lock()
		if a.faulted {
			gap += "(faulted)"
		}
		a.mu.Unlock()
		parts = append(parts, a.Name+"="+gap)
	}
	line := fmt.Sprintf("%s: longest heartbeat gap per worker (timeout %v): %s",
		c.t.Name(), c.cfg.WorkerTimeout, strings.Join(parts, " "))
	c.t.Log(line)
	if path := os.Getenv("QUORUM_CHAOS_GAPS"); path != "" {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			c.t.Errorf("heartbeat gap report: %v", err)
			return
		}
		defer f.Close()
		fmt.Fprintln(f, line) // one write: lines of parallel tests don't mix
	}
}
