# Snapshot spike: tar + checksum vs. docker commit

*December 2026. Program: [`spikes/snapshot`](../spikes/snapshot/main.go). Issue #3.*

## The question

Before building snapshot/fork (Phase 2), how fast is the planned approach, and
is a Docker-native approach better?

- **A. tar + sha256 (the plan).** Pack the sandbox's `/workspace` into a single
  tar file and compute its SHA-256 checksum. The node agent would upload that
  file to the blob store. To restore: check the checksum first (never unpack a
  corrupted file), then unpack it into a fresh, empty workspace.
- **B. docker commit.** Docker saves the container's files as a new image. To
  restore: create a new container from that image. To move the snapshot to
  another machine, the image has to be exported first with `docker save`.

## Results

Each workspace is made of 100 KB files of random data. Random data can't be
compressed, so this is the worst case for size. Every time is the median of 3
runs. After each restore, the program checked every file against the original.

| Workspace | A: tar + sha256 (in VM) | A: snapshot to host file | A: restore | B: commit | B: create from image | B: docker save |
|---|---|---|---|---|---|---|
| empty | 0.19 s | 0.20 s | 0.19 s | 0.06 s | 0.04 s | 0.09 s |
| 10 MB (100 files) | 0.25 s | 0.49 s | 0.29 s | 0.39 s | 0.06 s | 0.31 s |
| 100 MB (1,000 files) | **0.87 s** | 3.4 s | 1.6 s | 2.6 s | 0.19 s | 1.3 s |
| 1 GB (10,000 files) | **7.1 s** | 35 s | 11 s | 26 s | 0.30 s | 8.8 s |

**What the columns mean:**
- **tar + sha256 (in VM):** packing and checksumming only. The data never
  leaves Docker's Linux VM. This is the closest to the cost on a real Linux
  worker.
- **snapshot to host file:** the full approach A on a Mac. Pack the files,
  stream them out of the VM to a file on the Mac, checksum them, and `fsync`
  the file.
- **restore:** check the checksum, then unpack into a new Docker volume.

Machine: Apple M2 MacBook (8 CPUs), Docker Desktop 29.6.1 (a Linux VM with
4 GB of memory). No other containers were running.

## What we learned

1. **tar + sha256 is fast enough.** On Linux it runs at about **145 MB/s**, on
   top of roughly 0.2 s to start a helper container.
   - A typical agent workspace (code plus installed packages, 10–100 MB)
     snapshots in **under a second**.
   - A 1 GB workspace takes about 7 seconds.
2. **On a Mac, moving data out of Docker's VM is the bottleneck, not tar.**
   Streaming to the Mac runs at only about 30 MB/s, five times slower than tar
   itself. A Linux worker has no VM in between, so this cost doesn't exist in
   production. It only matters for local development.
3. **docker commit restores almost instantly (0.3 s even for 1 GB).** Docker
   doesn't copy the files: the new container simply reads from the saved layer.
   But it loses on everything else:
   - Saving a snapshot is slower than tar: 26 s vs. 7 s for 1 GB, because
     Docker writes and fingerprints a whole new image layer.
   - Moving it to another machine needs `docker save` as well (another 8.8 s
     for 1 GB), plus a `docker load` on the other side. That makes cross-machine
     fork slower than approach A.
   - It also only works with Docker. On GKE we plan to use containerd.
4. **Snapshot time grows linearly with workspace size.** There are no big
   surprises from file count at these sizes.

## Decision

**Use approach A (tar + sha256) for snapshot/fork.**
- It's simple and portable.
- It works the same on any runtime.
- Its checksum gives us the "snapshots are all-or-nothing" guarantee from the
  design doc almost for free.
- It is fast enough for the workspace sizes agents actually use.

**Keep approach B's idea for later.** A fork onto the *same machine* as the
snapshot could use copy-on-write layers (like `docker commit`, or overlayfs) to
start in about 0.3 s instead of unpacking. That's an optimization, not a
requirement, and it can wait until benchmarks (Phase 7) show it matters.

**One cost to remember.** The design pauses the sandbox while it is being
packed, so the pause lasts about as long as the tar step: under 1 s for 100 MB,
about 7 s for 1 GB. Snapshotting only the files that changed since the last
snapshot would shorten this. It's a possible improvement, not in v1.

## Caveats

- These were measured on a Mac through Docker Desktop's VM, not on a Linux
  server. The "in VM" column is our best estimate of Linux performance; we'll
  confirm it on EC2 in Phase 6.
- The data was random and the file sizes were uniform. Real code and packages
  compress well, so adding compression (for example zstd) could make uploads
  much smaller. We didn't measure that here.
- 3 runs per measurement on one machine. Good enough to choose a direction,
  not a formal benchmark.
- A first run was thrown away because other containers (about 29, from local
  Supabase stacks) were using most of Docker's CPU. Some of its times were
  5–6× slower and inconsistent.
