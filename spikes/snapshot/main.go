// Command snapshot is a throwaway experiment (a "spike"). It measures how long
// it takes to snapshot and restore a sandbox workspace, in two ways:
//
//	A. tar + sha256: stream the workspace volume out as a tar file (what a node
//	   agent would upload to the blob store) and fsync it. Restore = verify the
//	   checksum, then unpack into a fresh volume.
//	B. docker commit: save the container's filesystem as a new image.
//	   Restore = create a container from that image. To move the snapshot to
//	   another machine, the image must be exported with "docker save".
//
// Run it with: go run ./spikes/snapshot
// It cleans up every volume, container, image and file it creates.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"
)

const (
	image  = "alpine:3.20"
	reps   = 3        // run each measurement this many times and keep the median
	prefix = "qspike" // every Docker object we create starts with this
)

// A workspace of `files` files, each fileKB kilobytes of random data.
// Random data can't be compressed, so this is a worst case for size.
type workspace struct {
	name   string
	files  int
	fileKB int
}

var workspaces = []workspace{
	{"empty", 0, 100},
	{"10 MB", 100, 100},
	{"100 MB", 1000, 100},
	{"1 GB", 10000, 100},
}

func main() {
	dir, err := os.MkdirTemp("", "quorum-spike-")
	check(err)
	defer os.RemoveAll(dir)
	defer cleanupDocker()

	fmt.Println(machineInfo())
	fmt.Println()
	fmt.Println("| Workspace | Files | A: tar+sha256 in VM | A: snapshot to host | A: restore | B: commit | B: create from image | B: docker save |")
	fmt.Println("|---|---|---|---|---|---|---|---|")
	for _, ws := range workspaces {
		a := measureTar(ws, dir)
		b := measureCommit(ws)
		fmt.Printf("| %s | %d | %s | %s | %s | %s | %s | %s |\n",
			ws.name, ws.files, a.inVM, a.snapshot, a.restore, b.commit, b.create, b.save)
	}
}

// ---------- A: tar + sha256 ----------

// inVM is tar + sha256 entirely inside Docker's Linux VM, with nothing copied
// to the Mac. On a real Linux worker there is no VM in between, so this is the
// closest to production cost. snapshot also includes copying out of the VM.
type tarResult struct{ inVM, snapshot, restore time.Duration }

func measureTar(ws workspace, dir string) tarResult {
	src := prefix + "-src"
	docker("volume", "create", src)
	defer docker("volume", "rm", "-f", src)
	fill(ws, "-v", src+":/w", image, "sh", "-c", fillScript(ws, "/w"))

	var inVMs, snaps, restores []time.Duration
	for i := range reps {
		inVMs = append(inVMs, timeIt(func() {
			docker("run", "--rm", "-v", src+":/w:ro", image, "sh", "-c", "tar -cf - -C /w . | sha256sum")
		}))

		file := filepath.Join(dir, fmt.Sprintf("snap-%d.tar", i))

		var sum string
		snaps = append(snaps, timeIt(func() { sum = snapshotTar(src, file) }))

		dst := fmt.Sprintf("%s-dst-%d", prefix, i)
		docker("volume", "create", dst)
		restores = append(restores, timeIt(func() { restoreTar(file, dst, sum) }))

		verifySameFiles(src, dst, ws.files)
		docker("volume", "rm", "-f", dst)
		os.Remove(file)
	}
	return tarResult{median(inVMs), median(snaps), median(restores)}
}

// snapshotTar streams the volume out as tar, hashing and saving it at the
// same time, and fsyncs the file so the snapshot would survive a crash.
func snapshotTar(vol, file string) string {
	f, err := os.Create(file)
	check(err)
	defer f.Close()
	h := sha256.New()

	cmd := exec.Command("docker", "run", "--rm", "-v", vol+":/w:ro", image, "tar", "-cf", "-", "-C", "/w", ".")
	cmd.Stdout = io.MultiWriter(f, h)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		fail("tar out: %v: %s", err, stderr.String())
	}
	check(f.Sync())
	return hex.EncodeToString(h.Sum(nil))
}

// restoreTar checks the file against its checksum first (never unpack a
// corrupted snapshot), then unpacks it into the volume.
func restoreTar(file, vol, wantSum string) {
	f, err := os.Open(file)
	check(err)
	defer f.Close()
	h := sha256.New()
	_, err = io.Copy(h, f)
	check(err)
	if got := hex.EncodeToString(h.Sum(nil)); got != wantSum {
		fail("checksum mismatch: got %s want %s", got, wantSum)
	}
	_, err = f.Seek(0, io.SeekStart)
	check(err)

	cmd := exec.Command("docker", "run", "--rm", "-i", "-v", vol+":/w", image, "tar", "-xf", "-", "-C", "/w")
	cmd.Stdin = f
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		fail("tar in: %v: %s", err, stderr.String())
	}
}

// verifySameFiles makes sure the restore really worked, so we're not timing
// something broken. It compares a checksum of every file in both volumes.
func verifySameFiles(src, dst string, wantFiles int) {
	list := func(vol string) string {
		return docker("run", "--rm", "-v", vol+":/w:ro", image, "sh", "-c", "cd /w && find . -type f | sort | xargs -r sha256sum")
	}
	a, b := list(src), list(dst)
	if a != b {
		fail("restored volume differs from the original")
	}
	if n := strings.Count(a, "\n"); n != wantFiles {
		fail("expected %d files, found %d", wantFiles, n)
	}
}

// ---------- B: docker commit ----------

type commitResult struct{ commit, create, save time.Duration }

func measureCommit(ws workspace) commitResult {
	src := prefix + "-commit-src"
	// Here the files live in the container's own writable layer (no volume),
	// because docker commit only saves that layer.
	fill(ws, "--name", src, image, "sh", "-c", "mkdir -p /workspace && "+fillScript(ws, "/workspace"))
	defer docker("rm", "-f", src)

	var commits, creates, saves []time.Duration
	for i := range reps {
		img := fmt.Sprintf("%s-img:%d", prefix, i)
		commits = append(commits, timeIt(func() { docker("commit", src, img) }))

		c := fmt.Sprintf("%s-restored-%d", prefix, i)
		creates = append(creates, timeIt(func() { docker("create", "--name", c, img, "true") }))
		docker("rm", "-f", c)

		saves = append(saves, timeIt(func() {
			cmd := exec.Command("docker", "save", img)
			cmd.Stdout = sha256.New() // read it all, like an upload would; keep nothing
			if err := cmd.Run(); err != nil {
				fail("docker save: %v", err)
			}
		}))
		docker("rmi", "-f", img)
	}
	return commitResult{median(commits), median(creates), median(saves)}
}

// ---------- helpers ----------

// fillScript writes ws.files random files into dir, using a single process
// ("split" cuts one random stream into files) so setup is fast.
func fillScript(ws workspace, dir string) string {
	if ws.files == 0 {
		return "true"
	}
	total := ws.files * ws.fileKB * 1024
	return fmt.Sprintf("head -c %d /dev/urandom | split -a 5 -b %dk - %s/f", total, ws.fileKB, dir)
}

func fill(ws workspace, args ...string) {
	run := append([]string{"run"}, args...)
	if !slices.Contains(args, "--name") {
		run = append([]string{"run", "--rm"}, args...)
	}
	docker(run...)
}

func docker(args ...string) string {
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		fail("docker %s: %v: %s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

// cleanupDocker removes anything left over, even after a failure.
func cleanupDocker() {
	for _, kind := range [][]string{
		{"ps", "-aq", "--filter", "name=" + prefix},
		{"volume", "ls", "-q", "--filter", "name=" + prefix},
		{"images", "-q", prefix + "-img"},
	} {
		out, _ := exec.Command("docker", kind...).Output()
		ids := strings.Fields(string(out))
		if len(ids) == 0 {
			continue
		}
		rm := map[string][]string{"ps": {"rm", "-f"}, "volume": {"volume", "rm", "-f"}, "images": {"rmi", "-f"}}[kind[0]]
		exec.Command("docker", append(rm, ids...)...).Run()
	}
}

func timeIt(f func()) time.Duration {
	start := time.Now()
	f()
	return time.Since(start).Round(time.Millisecond)
}

func median(ds []time.Duration) time.Duration {
	s := slices.Clone(ds)
	slices.Sort(s)
	return s[len(s)/2]
}

func machineInfo() string {
	docker := strings.TrimSpace(func() string {
		out, _ := exec.Command("docker", "info", "--format", "{{.OperatingSystem}}, {{.NCPU}} CPUs, {{.ServerVersion}}").Output()
		return string(out)
	}())
	return fmt.Sprintf("Machine: %s/%s, %d CPUs. Docker: %s. Median of %d runs.",
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), docker, reps)
}

func check(err error) {
	if err != nil {
		fail("%v", err)
	}
}

func fail(format string, args ...any) {
	cleanupDocker()
	fmt.Fprintf(os.Stderr, "spike failed: "+format+"\n", args...)
	os.Exit(1)
}
