package main

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/loadcheck"
)

// clusterLoadcheck runs "quorum cluster loadcheck": clients create, remove
// and list sandboxes for a while, then Porcupine checks every answer they
// got. Exit 0 if the history is linearizable, every write got an answer,
// and (with --expect-progress) writes kept completing; 1 otherwise.
//
// Meanwhile it asks every server who leads, every --leader-every, and
// reports the longest time without a ready leader (as a client sees it,
// to within about one round of asking).
//
// Nothing else may use the cluster meanwhile: sandboxes made by another
// client would look like sandboxes appearing from nowhere.
func clusterLoadcheck(flags *flag.FlagSet, servers *string, args []string) int {
	duration := flags.Duration("duration", 2*time.Minute, "how long the clients run")
	seed := flags.Uint64("seed", 0, "seed for the clients' choices (0: a new one)")
	writers := flags.Int("writers", 3, "how many writing clients (plus one reader per server)")
	out := flags.String("out", "", "folder for history.json and linearizability.html (default loadcheck-<time>)")
	progress := flags.Duration("expect-progress", 0, "fail if no write completes for longer than this (0: don't check)")
	image := flags.String("image", "alpine", "image for the sandboxes")
	keep := flags.Bool("keep", false, "don't remove the sandboxes the check created")
	leaderEvery := flags.Duration("leader-every", 100*time.Millisecond, "how often to ask the servers who leads, to measure the time without a leader (0: don't)")
	if flags.Parse(args) != nil {
		return 2
	}
	urls := serverList(*servers)
	if *seed == 0 {
		*seed = rand.Uint64N(1<<31) + 1
	}
	if *out == "" {
		*out = "loadcheck-" + time.Now().Format("20060102-150405")
	}
	if err := os.MkdirAll(*out, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "loadcheck:", err)
		return 1
	}
	logf := func(format string, args ...any) {
		fmt.Fprintf(os.Stderr, "%s "+format+"\n", append([]any{time.Now().Format("15:04:05.000")}, args...)...)
	}

	// The model starts from the sandboxes that exist now.
	cl := api.NewClient(urls)
	lctx, cancel := withTimeout(30 * time.Second)
	existing, err := cl.List(lctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadcheck: listing the sandboxes before starting:", err)
		return 1
	}
	var initial []string
	for _, sb := range existing {
		initial = append(initial, sb.ID)
	}

	logf("loadcheck: %d servers, %d writers, seed %d, %v; %d sandboxes exist already",
		len(urls), *writers, *seed, *duration, len(initial))
	var lw *loadcheck.LeaderWatch
	if *leaderEvery > 0 {
		lw = loadcheck.WatchLeader(urls, *leaderEvery, 500*time.Millisecond, logf)
	}
	w := loadcheck.Start(loadcheck.Config{Servers: urls, Writers: *writers, Seed: *seed,
		Initial: initial, Image: *image, Logf: logf})
	select {
	case <-time.After(*duration):
	case <-ctx.Done():
		logf("interrupted: stopping the clients and checking what they saw so far")
	}
	var leader loadcheck.LeaderReport
	if lw != nil {
		leader = lw.Stop()
	}
	res, errs := w.Verify()
	if lw != nil {
		r := leader
		logf("leader: longest time without a ready leader %v (%d time(s) without one, %d change(s); asked every %v, %d rounds)",
			r.Longest.Round(time.Millisecond), r.Outages, r.Changes, *leaderEvery, r.Rounds)
	}

	failed := false
	for _, err := range errs {
		logf("FAIL: %v", err)
		failed = true
	}
	if res != porcupine.Ok {
		logf("FAIL: the history is %s", loadcheck.Verdict(res))
		failed = true
	}
	if gap := w.MaxWriteGap(); *progress > 0 && gap > *progress {
		logf("FAIL: no write completed for %v (more than --expect-progress %v)", gap.Round(time.Millisecond), *progress)
		failed = true
	}
	for name, save := range map[string]func(string) error{"history.json": w.SaveHistory, "linearizability.html": w.SavePicture} {
		if err := save(filepath.Join(*out, name)); err != nil {
			logf("saving %s: %v", name, err)
		}
	}
	logf("history and picture saved in %s", *out)

	if !*keep {
		if live := w.Live(); len(live) > 0 {
			rctx, cancel := withTimeout(time.Minute)
			for _, id := range live {
				if err := cl.Remove(rctx, id); err != nil && !api.IsNotFound(err) {
					logf("removing %s: %v", id, err)
				}
			}
			cancel()
			logf("removed the %d sandboxes the check left", len(live))
		}
	}

	if failed {
		logf("replay the same client choices: quorum cluster loadcheck --seed %d --writers %d --duration %v", *seed, *writers, *duration)
		return 1
	}
	logf("PASS")
	return 0
}
