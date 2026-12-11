package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/assemkdv/quorum/internal/agentd"
	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/sandbox"
	"github.com/assemkdv/quorum/internal/server"
	"github.com/assemkdv/quorum/internal/snapshot"
)

// The multi-machine commands: "quorum server" (control plane), "quorum
// agent" (worker) and "quorum cluster ..." (client).

const defaultServers = "http://127.0.0.1:7001,http://127.0.0.1:7002,http://127.0.0.1:7003"

// serverList returns the servers a client or agent talks to: the flag if
// given, else $QUORUM_SERVERS, else three servers on localhost.
func serverList(flagValue string) []string {
	s := flagValue
	if s == "" {
		s = os.Getenv("QUORUM_SERVERS")
	}
	if s == "" {
		s = defaultServers
	}
	var out []string
	for _, u := range strings.Split(s, ",") {
		if u = strings.TrimSpace(u); u != "" {
			out = append(out, strings.TrimSuffix(u, "/"))
		}
	}
	return out
}

// parsePeers reads "1=http://host:7001,2=http://host:7002,...".
func parsePeers(s string) (map[int]string, error) {
	peers := map[int]string{}
	for _, part := range strings.Split(s, ",") {
		idStr, u, ok := strings.Cut(strings.TrimSpace(part), "=")
		id, err := strconv.Atoi(idStr)
		if !ok || err != nil || id < 1 {
			return nil, fmt.Errorf("bad peer %q (want id=url, like 1=http://127.0.0.1:7001)", part)
		}
		if _, err := url.Parse(u); err != nil {
			return nil, fmt.Errorf("bad peer url %q: %v", u, err)
		}
		peers[id] = strings.TrimSuffix(u, "/")
	}
	return peers, nil
}

// envOr returns $name if set, else def: every server setting can come from
// the environment, which is how Kubernetes passes it.
func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

// serverID reads --id: a number, or "from-hostname", which takes it from a
// hostname ending in -N as N+1 (Kubernetes names a StatefulSet's pods
// quorum-0, quorum-1, ...; server ids start at 1).
func serverID(s, hostname string) (int, error) {
	if s == "from-hostname" {
		i := strings.LastIndex(hostname, "-")
		n, err := strconv.Atoi(hostname[i+1:])
		if i < 0 || err != nil || n < 0 {
			return 0, fmt.Errorf("--id from-hostname: hostname %q doesn't end in -<number>", hostname)
		}
		return n + 1, nil
	}
	id, err := strconv.Atoi(s)
	if err != nil || id < 1 {
		return 0, fmt.Errorf("bad --id %q (want 1, 2, 3... or from-hostname)", s)
	}
	return id, nil
}

func quorumHome() string {
	if home := os.Getenv("QUORUM_HOME"); home != "" {
		return home
	}
	dir, err := os.UserHomeDir()
	if err != nil {
		return ".quorum"
	}
	return filepath.Join(dir, ".quorum")
}

// serve runs handler on addr until ctx is cancelled (Ctrl-C), then shuts
// the listener down.
func serve(addr string, handler http.Handler) error {
	srv := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutdown)
}

// serverCommand handles "quorum server".
func serverCommand(args []string) int {
	flags := flag.NewFlagSet("server", flag.ContinueOnError)
	idFlag := flags.String("id", envOr("QUORUM_ID", "1"),
		"this server's id: 1, 2, 3..., or from-hostname (pod quorum-0 is 1) ($QUORUM_ID)")
	peersFlag := flags.String("peers", envOr("QUORUM_PEERS", "1=http://127.0.0.1:7001,2=http://127.0.0.1:7002,3=http://127.0.0.1:7003"),
		"every server: id=url,... ($QUORUM_PEERS)")
	dataDir := flags.String("data", os.Getenv("QUORUM_DATA"), "where to keep the Raft log (default $QUORUM_HOME/server-<id>) ($QUORUM_DATA)")
	listen := flags.String("listen", os.Getenv("QUORUM_LISTEN"),
		"address to listen on, like 0.0.0.0:7000 (default: the host:port of this server's url) ($QUORUM_LISTEN)")
	timeout := flags.Duration("worker-timeout", 5*time.Second, "declare a worker dead after this long without a heartbeat")
	chaos := flags.Bool("chaos", false, "allow fault injection (for the chaos tests): POST /chaos/disk?delay=200ms slows every Raft write")
	staleReads := flags.Bool("chaos-stale-reads", false, "with --chaos: DELIBERATELY WRONG, any server answers sandbox lists "+
		"from its own copy without the Raft log (to prove the chaos checker catches it)")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	hostname, _ := os.Hostname()
	id, err := serverID(*idFlag, hostname)
	if err != nil {
		fmt.Fprintln(os.Stderr, "server:", err)
		return 2
	}
	peers, err := parsePeers(*peersFlag)
	if err != nil {
		fmt.Fprintln(os.Stderr, "server:", err)
		return 2
	}
	self, ok := peers[id]
	if !ok {
		fmt.Fprintf(os.Stderr, "server: id %d is not in --peers\n", id)
		return 2
	}
	if *listen == "" {
		u, _ := url.Parse(self)
		*listen = u.Host
	}
	if *dataDir == "" {
		*dataDir = filepath.Join(quorumHome(), fmt.Sprintf("server-%d", id))
	}
	if err := os.MkdirAll(*dataDir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "server:", err)
		return 1
	}

	logger := log.New(os.Stdout, fmt.Sprintf("server %d: ", id), log.Ltime)
	srv, err := server.Start(server.Config{ID: id, Peers: peers, Dir: *dataDir,
		WorkerTimeout: *timeout, Chaos: *chaos, StaleReads: *staleReads, Logf: logger.Printf})
	if err != nil {
		fmt.Fprintln(os.Stderr, "server:", err)
		return 1
	}
	defer srv.Stop()
	logger.Printf("listening on %s, data in %s", *listen, *dataDir)
	if err := serve(*listen, srv.Handler()); err != nil {
		logger.Print(err)
		return 1
	}
	return 0
}

// agentCommand handles "quorum agent".
func agentCommand(args []string) int {
	flags := flag.NewFlagSet("agent", flag.ContinueOnError)
	id := flags.String("id", "", "worker id (lowercase letters, digits, dashes)")
	listen := flags.String("listen", "127.0.0.1:8001", "address to listen on (for exec requests from the servers)")
	addr := flags.String("addr", "", "this agent's url as the servers can reach it (default http://<listen>)")
	servers := flags.String("servers", "", "control-plane servers (default $QUORUM_SERVERS or 3 on localhost)")
	cpus := flags.Float64("cpus", 4, "CPU cores to offer")
	memory := flags.Int("memory", 4096, "memory to offer, in MB")
	gpus := flags.Int("gpus", 0, "GPUs to offer")
	blobs := flags.String("blobs", "", "snapshot folder shared by every worker (default $QUORUM_HOME/blobs)")
	runtime := flags.String("runtime", "docker", "docker: sandboxes are Docker containers; fake: a STAND-IN that keeps "+
		"sandboxes in memory and runs no code (control-plane tests where there is no Docker, like GKE)")
	realGPUs := flags.Bool("real-gpus", false, "pass GPUs to Docker (--gpus; needs NVIDIA's container toolkit); "+
		"without it GPUs are only bookkept, and a sandbox sees its share in $QUORUM_GPU_DEVICES")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if *id == "" {
		fmt.Fprintln(os.Stderr, "agent: --id is required")
		return 2
	}
	if *addr == "" {
		host, port, err := net.SplitHostPort(*listen)
		if err != nil {
			fmt.Fprintln(os.Stderr, "agent: bad --listen:", err)
			return 2
		}
		if host == "" || host == "0.0.0.0" {
			host = "127.0.0.1"
		}
		*addr = "http://" + net.JoinHostPort(host, port)
	}

	var rt agentd.Runtime
	switch *runtime {
	case "docker":
		if *blobs == "" {
			*blobs = filepath.Join(quorumHome(), "blobs")
		}
		store, err := snapshot.Open(*blobs)
		if err != nil {
			fmt.Fprintln(os.Stderr, "agent:", err)
			return 1
		}
		rt = &agentd.Docker{Owner: *id, RealGPUs: *realGPUs, Blobs: store}
	case "fake":
		if *realGPUs {
			fmt.Fprintln(os.Stderr, "agent: --real-gpus needs --runtime docker")
			return 2
		}
		rt = agentd.NewFake(*gpus)
	default:
		fmt.Fprintf(os.Stderr, "agent: unknown --runtime %q (docker or fake)\n", *runtime)
		return 2
	}

	logger := log.New(os.Stdout, "agent "+*id+": ", log.Ltime)
	a := agentd.Start(agentd.Config{
		ID: *id, Addr: *addr, Servers: serverList(*servers),
		Capacity: cluster.Resources{MilliCPU: int(*cpus * 1000), MemoryMB: *memory, GPUs: *gpus},
		Runtime:  rt,
		Logf:     logger.Printf,
	})
	defer a.Stop()
	logger.Printf("listening on %s (%s), offering %.1f CPUs, %d MB, %d GPUs", *listen, *addr, *cpus, *memory, *gpus)
	if err := serve(*listen, a.Handler()); err != nil {
		logger.Print(err)
		return 1
	}
	return 0
}

func clusterUsage() {
	fmt.Fprint(os.Stderr, `usage:
  quorum cluster create [flags]                   create sandboxes (-n how many); prints their ids
  quorum cluster ls                               list sandboxes
  quorum cluster workers                          list workers
  quorum cluster exec <id> [flags] -- <command>   run a command in a sandbox
  quorum cluster rm <id>...                       remove sandboxes
  quorum cluster snapshot <id>                    save a sandbox's /workspace; prints the snapshot id
  quorum cluster snapshots                        list snapshots
  quorum cluster fork <snapshot-id> [flags]       start sandboxes from a snapshot, on any workers (-n how many)
  quorum cluster status                           show each server's Raft state
  quorum cluster loadcheck [flags]                run clients for a while and check every answer (linearizable)

Servers: --servers, or $QUORUM_SERVERS (default `+defaultServers+`).
`)
}

// clusterCommand handles "quorum cluster ...".
func clusterCommand(args []string) int {
	if len(args) == 0 {
		clusterUsage()
		return 2
	}
	sub, args := args[0], args[1:]
	flags := flag.NewFlagSet("cluster "+sub, flag.ContinueOnError)
	servers := flags.String("servers", "", "control-plane servers, comma-separated")

	switch sub {
	case "create", "fork":
		snap := ""
		defaultImage := "alpine:3.20"
		if sub == "fork" {
			if len(args) == 0 || strings.HasPrefix(args[0], "-") {
				fmt.Fprintln(os.Stderr, "fork: snapshot id must come first: quorum cluster fork <snapshot-id> [flags]")
				return 2
			}
			snap, args = args[0], args[1:]
			defaultImage = "" // the snapshotted sandbox's image
		}
		image := flags.String("image", defaultImage, "container image (must contain sh)")
		cpus := flags.Float64("cpus", 0.5, "CPU cores")
		memory := flags.Int("memory", 256, "memory in MB")
		gpus := flags.Int("gpus", 0, "GPUs per sandbox")
		pids := flags.Int("pids", 64, "max number of processes")
		ttl := flags.Duration("ttl", time.Hour, "lease: delete the sandbox after this long")
		n := flags.Int("n", 1, "how many sandboxes (all placed, or none)")
		wait := flags.Bool("wait", true, "wait until they run")
		if flags.Parse(args) != nil {
			return 2
		}
		return clusterCreate(api.NewClient(serverList(*servers)), cluster.SandboxSpec{
			Image: *image, TTL: *ttl, PidsLimit: *pids, Snapshot: snap,
			Resources: cluster.Resources{MilliCPU: int(*cpus * 1000), MemoryMB: *memory, GPUs: *gpus},
		}, *n, *wait)
	case "ls":
		if flags.Parse(args) != nil {
			return 2
		}
		return clusterLs(api.NewClient(serverList(*servers)))
	case "workers":
		if flags.Parse(args) != nil {
			return 2
		}
		return clusterWorkers(api.NewClient(serverList(*servers)))
	case "exec":
		if len(args) == 0 || strings.HasPrefix(args[0], "-") {
			fmt.Fprintln(os.Stderr, "exec: sandbox id must come first: quorum cluster exec <id> [flags] -- <command>")
			return 2
		}
		id := args[0]
		timeout := flags.Duration("timeout", 30*time.Second, "max run time")
		maxOutput := flags.Int("max-output", 1<<20, "max bytes of stdout (and of stderr) to keep")
		if flags.Parse(args[1:]) != nil {
			return 2
		}
		if flags.NArg() == 0 {
			fmt.Fprintln(os.Stderr, "exec: no command given")
			return 2
		}
		res, err := api.NewClient(serverList(*servers)).Exec(ctx, id,
			api.ExecRequest{Cmd: flags.Args(), Timeout: *timeout, MaxOutputBytes: *maxOutput})
		return report(sandbox.Result{Stdout: res.Stdout, Stderr: res.Stderr, ExitCode: res.ExitCode,
			TimedOut: res.TimedOut, OutputTruncated: res.OutputTruncated}, err, *timeout, *maxOutput)
	case "rm":
		if flags.Parse(args) != nil {
			return 2
		}
		return clusterRm(api.NewClient(serverList(*servers)), flags.Args())
	case "status":
		if flags.Parse(args) != nil {
			return 2
		}
		return clusterStatus(serverList(*servers))
	case "loadcheck":
		return clusterLoadcheck(flags, servers, args)
	case "snapshot":
		if flags.Parse(args) != nil {
			return 2
		}
		if flags.NArg() != 1 {
			fmt.Fprintln(os.Stderr, "usage: quorum cluster snapshot <sandbox-id>")
			return 2
		}
		cctx, cancel := withTimeout(10 * time.Minute) // a big workspace takes a while
		defer cancel()
		snap, err := api.NewClient(serverList(*servers)).Snapshot(cctx, flags.Arg(0))
		if err != nil {
			fmt.Fprintln(os.Stderr, "quorum:", err)
			return exitSandboxError
		}
		fmt.Fprintf(os.Stderr, "snapshot of %s on %s: %d bytes, sha256 %.12s...\n", snap.Sandbox, snap.Worker, snap.Size, snap.SHA256)
		fmt.Println(snap.ID)
		return 0
	case "snapshots":
		if flags.Parse(args) != nil {
			return 2
		}
		return clusterSnapshots(api.NewClient(serverList(*servers)))
	default:
		fmt.Fprintf(os.Stderr, "unknown cluster command %q\n", sub)
		clusterUsage()
		return 2
	}
}

// withTimeout bounds a client call: it retries through leader changes, but
// not forever.
func withTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, d)
}

func clusterCreate(c *api.Client, spec cluster.SandboxSpec, n int, wait bool) int {
	cctx, cancel := withTimeout(30 * time.Second)
	defer cancel()
	sbs, err := c.Create(cctx, spec, n)
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	code := 0
	for _, sb := range sbs {
		fmt.Fprintf(os.Stderr, "%s placed on %s, GPUs %v\n", sb.ID, sb.Worker, sb.GPUs)
		if wait {
			if err := waitRunning(c, sb.ID); err != nil {
				fmt.Fprintln(os.Stderr, "quorum:", err)
				code = exitSandboxError
				continue
			}
		}
		fmt.Println(sb.ID)
	}
	return code
}

// waitRunning polls until the sandbox runs (its agent created it) or fails.
func waitRunning(c *api.Client, id string) error {
	wctx, cancel := withTimeout(5 * time.Minute) // an image download can be slow
	defer cancel()
	for {
		sb, err := c.Get(wctx, id)
		if err != nil {
			return err
		}
		switch sb.Status {
		case cluster.SandboxRunning:
			return nil
		case cluster.SandboxFailed, cluster.SandboxLost:
			return fmt.Errorf("sandbox %s %s: %s", id, sb.Status, sb.Error)
		}
		select {
		case <-wctx.Done():
			return fmt.Errorf("sandbox %s still %s: %w", id, sb.Status, wctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func clusterLs(c *api.Client) int {
	cctx, cancel := withTimeout(30 * time.Second)
	defer cancel()
	sbs, err := c.List(cctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tSTATUS\tWORKER\tGPUS\tIMAGE\tNOTE")
	for _, sb := range sbs {
		gpus := "-"
		if len(sb.GPUs) > 0 {
			gpus = strings.Trim(fmt.Sprint(sb.GPUs), "[]")
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\n", sb.ID, sb.Status, sb.Worker, gpus, sb.Spec.Image, sb.Error)
	}
	w.Flush()
	return 0
}

func clusterWorkers(c *api.Client) int {
	cctx, cancel := withTimeout(30 * time.Second)
	defer cancel()
	ws, err := c.Workers(cctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "WORKER\tSTATUS\tEPOCH\tRUNTIME\tUSED / CAPACITY\tADDR")
	standIns := 0
	for _, wk := range ws {
		fmt.Fprintf(w, "%s\t%s\t%d\t%s\t%s / %s\t%s\n", wk.ID, wk.Status, wk.Epoch, workerRuntime(wk), wk.Used, wk.Capacity, wk.Addr)
		if wk.Runtime == cluster.RuntimeFake {
			standIns++
		}
	}
	w.Flush()
	if standIns > 0 {
		fmt.Printf("\n%d worker(s) run the STAND-IN runtime: their sandboxes exist only in memory; no code runs there.\n", standIns)
	}
	return 0
}

// workerRuntime names what runs a worker's sandboxes.
func workerRuntime(w cluster.Worker) string {
	if w.Runtime == cluster.RuntimeFake {
		return "fake (stand-in)"
	}
	return "docker"
}

func clusterRm(c *api.Client, ids []string) int {
	if len(ids) == 0 {
		fmt.Fprintln(os.Stderr, "rm: give at least one sandbox id")
		return 2
	}
	code := 0
	for _, id := range ids {
		cctx, cancel := withTimeout(30 * time.Second)
		err := c.Remove(cctx, id)
		cancel()
		if err != nil {
			fmt.Fprintln(os.Stderr, "quorum:", err)
			code = exitSandboxError
			continue
		}
		fmt.Println("removed", id)
	}
	return code
}

func clusterSnapshots(c *api.Client) int {
	cctx, cancel := withTimeout(30 * time.Second)
	defer cancel()
	snaps, err := c.Snapshots(cctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "quorum:", err)
		return exitSandboxError
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tFROM\tWORKER\tIMAGE\tSIZE\tCREATED")
	for _, s := range snaps {
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%s\n", s.ID, s.Sandbox, s.Worker, s.Image, s.Size,
			time.Unix(s.Created, 0).Format(time.DateTime))
	}
	w.Flush()
	return 0
}

// clusterStatus asks every server for its own view (no forwarding).
func clusterStatus(servers []string) int {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "SERVER\tID\tROLE\tTERM\tLEADER\tREADY\tAPPLIED")
	for _, s := range servers {
		var st api.Status
		c := api.NewClient([]string{s})
		cctx, cancel := withTimeout(2 * time.Second)
		err := c.Do(cctx, http.MethodGet, "/v1/status", nil, &st, true)
		cancel()
		if err != nil {
			reason := "down"
			if !errors.Is(err, context.DeadlineExceeded) {
				reason = err.Error()
			}
			fmt.Fprintf(w, "%s\t-\t%s\t\t\t\t\n", s, reason)
			continue
		}
		fmt.Fprintf(w, "%s\t%d\t%s\t%d\t%d\t%v\t%d\n", s, st.ID, st.Role, st.Term, st.Leader, st.Ready, st.Applied)
	}
	w.Flush()
	return 0
}
