package snapshot

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/assemkdv/quorum/internal/sandbox"
)

// MaxForks is the most sandboxes one Fork call may create.
const MaxForks = 20

// Fork creates n new sandboxes whose /workspace matches the snapshot, and
// returns their ids.
//
// spec gives the new sandboxes' limits and lease. If spec.Image is empty, the
// snapshot's own image is used (the files may depend on it).
//
// It's all-or-nothing: either all n sandboxes are created and filled, or an
// error is returned and every sandbox this call created has been removed.
func Fork(ctx context.Context, rt sandbox.Runtime, store *Store, id string, n int, spec sandbox.SandboxSpec) ([]string, error) {
	if n < 1 || n > MaxForks {
		return nil, fmt.Errorf("number of forks must be between 1 and %d", MaxForks)
	}
	meta, err := store.Get(id)
	if err != nil {
		return nil, err
	}
	if spec.Image == "" {
		spec.Image = meta.Image
	}
	if err := spec.Validate(); err != nil {
		return nil, fmt.Errorf("invalid spec: %w", err)
	}

	// Check the checksum before creating anything: a corrupt snapshot must
	// not cost us n containers, or leave any behind.
	if err := store.Verify(id); err != nil {
		return nil, err
	}

	// Create and fill the n sandboxes at the same time, one goroutine each.
	//
	// A goroutine is a function running concurrently with the rest of the
	// program, started with "go f()". A WaitGroup counts running goroutines
	// so we can wait for all of them. Each goroutine writes only its own slot
	// of ids and errs, so they never touch the same memory and need no lock.
	//
	// If one fails, cancelling ctx tells the others to stop early.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ids := make([]string, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ids[i], errs[i] = forkOne(ctx, rt, store, id, spec)
			if errs[i] != nil {
				cancel()
			}
		}()
	}
	wg.Wait()

	if err := firstRealError(errs); err != nil {
		// All-or-nothing: remove every sandbox we made, including ones that
		// finished fine. Fresh context, since ctx may be cancelled.
		for _, sid := range ids {
			if sid != "" {
				_ = rt.Remove(context.WithoutCancel(ctx), sid)
			}
		}
		return nil, fmt.Errorf("fork failed, removed the %d sandbox(es) it had made: %w", countNonEmpty(ids), err)
	}
	return ids, nil
}

// forkOne creates one sandbox and unpacks the snapshot into it. On error it
// still returns the id of the sandbox it created (if any), so Fork can
// remove it.
func forkOne(ctx context.Context, rt sandbox.Runtime, store *Store, snapID string, spec sandbox.SandboxSpec) (string, error) {
	sid, err := rt.Create(ctx, spec)
	if err != nil {
		return "", err
	}
	r, _, err := store.Open(snapID)
	if err != nil {
		return sid, err
	}
	defer r.Close()
	if err := rt.ImportWorkspace(ctx, sid, r); err != nil {
		return sid, err
	}
	// tar may stop reading at its end-of-archive marker, before the end of
	// the file. Read the rest, so the reader reaches the end and checks the
	// checksum of everything. If the file changed since Verify, we find out
	// here (and Fork removes this sandbox, whatever tar already unpacked).
	if _, err := io.Copy(io.Discard, r); err != nil {
		return sid, err
	}
	return sid, nil
}

// firstRealError picks the error to report. When one goroutine fails, Fork
// cancels the others, and they fail with context.Canceled; that's a symptom,
// not the cause, so report a different error if there is one.
func firstRealError(errs []error) error {
	var cancelled error
	for _, err := range errs {
		switch {
		case err == nil:
		case errors.Is(err, context.Canceled):
			if cancelled == nil {
				cancelled = err
			}
		default:
			return err
		}
	}
	return cancelled
}

func countNonEmpty(ss []string) int {
	n := 0
	for _, s := range ss {
		if s != "" {
			n++
		}
	}
	return n
}
