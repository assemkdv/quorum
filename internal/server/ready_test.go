package server_test

import (
	"strings"
	"sync"
	"testing"
)

// readyz asks server id's GET /v1/ready: its status code and body.
func (c *testCluster) readyz(id int) (int, string) {
	code, body := get(c.t, c.peers[id]+"/v1/ready")
	return code, string(body)
}

// waitAllJoined waits until every running server answers 200 on /v1/ready.
func (c *testCluster) waitAllJoined() {
	c.t.Helper()
	c.waitFor("every running server joined", func() bool {
		for id, s := range c.servers {
			if s.srv == nil {
				continue
			}
			if code, _ := c.readyz(id); code != 200 {
				return false
			}
		}
		return true
	})
}

// Cold start: all three servers start at the same moment, first with empty
// disks, then again from their logs. Readiness depends only on Raft, never
// on another server being ready, so they must all join (no deadlock).
func TestColdStartAllJoin(t *testing.T) {
	c := newCluster(t, nil) // starts all three, empty disks
	c.waitAllJoined()

	for id := range c.servers {
		c.stopServer(id)
	}
	start := make(chan struct{})
	errs := make(chan error, len(c.servers))
	var wg sync.WaitGroup
	for id := range c.servers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- c.tryStartServer(id)
		}()
	}
	close(start) // all at once
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	c.waitAllJoined()
	for id := range c.servers {
		if st := c.status(id); !st.Joined {
			t.Errorf("server %d: /v1/ready says joined, /v1/status %+v doesn't", id, st)
		}
	}
}

// Readiness follows the cluster: a server is not ready while it has no
// working cluster to be part of, and ready again once it has rejoined.
func TestReadyMeansJoined(t *testing.T) {
	c := newCluster(t, nil)
	c.waitAllJoined()

	// The leader goes: the other two elect a new one (c.leader looks only
	// at running servers) and are both joined; the old leader, restarted,
	// rejoins. (Right after the stop the followers still count as joined:
	// they notice a missing leader within one election timeout.)
	old := c.leader()
	c.stopServer(old)
	c.leader()
	c.waitAllJoined()
	c.startServer(old)
	c.waitAllJoined()

	// Two servers go: the last one has no majority, so it can't be part of
	// a working cluster. It must say so, whatever its role was.
	alone := c.leader()
	for id := range c.servers {
		if id != alone {
			c.stopServer(id)
		}
	}
	c.waitFor("the lone server to stop being ready", func() bool {
		code, _ := c.readyz(alone)
		return code == 503
	})
	if _, body := c.readyz(alone); !strings.Contains(body, "not joined") {
		t.Errorf("lone server's answer %q, want the reason it isn't joined", body)
	}

	// Both come back: everyone rejoins.
	for id := range c.servers {
		if id != alone {
			c.startServer(id)
		}
	}
	c.waitAllJoined()
}
