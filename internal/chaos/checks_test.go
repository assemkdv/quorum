package chaos_test

import (
	"bytes"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/chaos"
)

// servers returns the names of the cluster's servers other than skip.
func serversExcept(c *chaos.Cluster, skip *chaos.Proc) []string {
	var out []string
	for _, s := range c.Servers {
		if s != skip {
			out = append(out, s.Name)
		}
	}
	return out
}

// The checks, under a few faults: clients keep working, every answer they
// get is linearizable, no GPU is ever used twice, and the cluster settles.
func TestChecksUnderFaults(t *testing.T) {
	c := chaos.Start(t, chaos.Config{})
	gpus := c.WatchGPUs()
	w := c.StartWorkload(chaos.WorkloadConfig{Seed: 1})
	time.Sleep(3 * time.Second)

	leader := c.Leader()
	c.Logf("partition: leader %s alone on one side", leader.Name)
	c.Net.Partition([]string{leader.Name}, serversExcept(c, leader))
	time.Sleep(4 * time.Second)
	c.Net.Heal()

	leader = c.Leader()
	if leader != nil {
		c.Logf("kill -9 leader %s", leader.Name)
		leader.Kill()
	}
	time.Sleep(3 * time.Second)

	a := c.Agents[0]
	c.Logf("isolate agent %s for longer than the worker timeout", a.Name)
	c.Net.Isolate(a.Name)
	time.Sleep(7 * time.Second) // the worker timeout is 5s

	c.Logf("recover")
	c.Recover(60 * time.Second)
	time.Sleep(2 * time.Second) // reads and writes after the faults too
	w.Check()
	c.CheckSettled(60 * time.Second)
	gpus.Check()
}

// A deliberately broken cluster (lists answered from each server's own
// copy, without the log) must fail the check: proof that the checker can
// see stale reads. One follower is cut off from the other servers, so its
// copy stops changing, while clients can still reach it. The check runs as
// the real command, `quorum cluster loadcheck`, which must exit 1.
func TestCheckerCatchesStaleReads(t *testing.T) {
	c := chaos.Start(t, chaos.Config{StaleReads: true})
	out := t.TempDir()
	cmd := c.Command("cluster", "loadcheck", "--servers", strings.Join(c.ClientURLs, ","),
		"--duration", "9s", "--seed", "2", "--out", out)
	var log bytes.Buffer
	cmd.Stdout, cmd.Stderr = &log, &log
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)
	var follower *chaos.Proc
	for _, s := range c.Servers {
		if s != c.Leader() {
			follower = s
			break
		}
	}
	c.Logf("cut %s off from the other servers (clients still reach it)", follower.Name)
	c.Net.Partition([]string{follower.Name}, serversExcept(c, follower))
	time.Sleep(5 * time.Second)
	c.Net.Heal()
	err := cmd.Wait()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 || !strings.Contains(log.String(), "NOT linearizable") {
		t.Fatalf("loadcheck on stale reads: %v; want exit 1 and NOT linearizable. Output:\n%s", err, log.String())
	}
	if _, err := os.Stat(filepath.Join(out, "linearizability.html")); err != nil {
		t.Errorf("no picture of the failed history: %v", err)
	}
}

// `quorum cluster loadcheck` on a healthy cluster: it passes, saves the
// history and the picture, starts from the sandboxes that already exist,
// and removes the ones it created (but not those).
func TestLoadcheckCommand(t *testing.T) {
	c := chaos.Start(t, chaos.Config{})
	cl := c.Client()
	before, err := cl.Create(ctxFor(t, 10*time.Second), gpuSpec(), 1)
	if err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	cmd := c.Command("cluster", "loadcheck", "--servers", strings.Join(c.ClientURLs, ","),
		"--duration", "6s", "--expect-progress", "5s", "--out", out)
	log, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(log), "PASS") {
		t.Fatalf("loadcheck on a healthy cluster: %v. Output:\n%s", err, log)
	}
	for _, f := range []string{"history.json", "linearizability.html"} {
		if _, err := os.Stat(filepath.Join(out, f)); err != nil {
			t.Errorf("%s not saved: %v", f, err)
		}
	}
	sbs, err := cl.List(ctxFor(t, 10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(sbs) != 1 || sbs[0].ID != before[0].ID {
		t.Errorf("after loadcheck: %d sandboxes, want only %s, which existed before it", len(sbs), before[0].ID)
	}
}
