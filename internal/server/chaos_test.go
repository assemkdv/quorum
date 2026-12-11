package server_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
	"github.com/assemkdv/quorum/internal/server"
)

// oneServer starts a one-server cluster and waits until it serves.
func oneServer(t *testing.T, chaos bool) string {
	t.Helper()
	var h swappable
	hs := httptest.NewServer(&h)
	t.Cleanup(hs.Close)
	srv, err := server.Start(server.Config{ID: 1, Peers: map[int]string{1: hs.URL}, Dir: t.TempDir(),
		TickInterval: 10 * time.Millisecond, Chaos: chaos})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Stop)
	h.set(srv.Handler())
	deadline := time.Now().Add(10 * time.Second)
	for {
		var st api.Status
		if code, body := get(t, hs.URL+"/v1/status"); code == http.StatusOK && json.Unmarshal(body, &st) == nil && st.Ready {
			return hs.URL
		}
		if time.Now().After(deadline) {
			t.Fatal("the server never became ready")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func get(t *testing.T, url string) (int, []byte) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body
}

// register writes one entry through the log and returns how long it took.
func register(t *testing.T, url string, seq uint64) time.Duration {
	t.Helper()
	start := time.Now()
	code, body := post(t, url+"/v1/register", api.RegisterRequest{Client: 7, Seq: seq,
		Worker: cluster.Worker{ID: "w1", Addr: "http://127.0.0.1:1", Capacity: cluster.Resources{MilliCPU: 1000, MemoryMB: 512}}})
	if code != http.StatusOK {
		t.Fatalf("register: %d %s", code, body)
	}
	return time.Since(start)
}

func TestChaosDiskDelay(t *testing.T) {
	url := oneServer(t, true)
	if code, body := get(t, url+server.ChaosDiskPath); code != http.StatusOK || !strings.Contains(string(body), `"0s"`) {
		t.Fatalf("GET %s: %d %s, want delay 0s", server.ChaosDiskPath, code, body)
	}
	if fast := register(t, url, 1); fast > 200*time.Millisecond {
		t.Fatalf("a write without delay took %v", fast)
	}

	if code, body := post(t, url+server.ChaosDiskPath+"?delay=300ms", nil); code != http.StatusOK || !strings.Contains(string(body), `"300ms"`) {
		t.Fatalf("set delay: %d %s", code, body)
	}
	// The entry is written (one wait), then the leader's commit and apply
	// follow; with one server, at least one delayed write per entry.
	if slow := register(t, url, 2); slow < 300*time.Millisecond {
		t.Fatalf("a write with a 300ms disk delay took %v", slow)
	}

	post(t, url+server.ChaosDiskPath+"?delay=0s", nil)
	if fast := register(t, url, 3); fast > 200*time.Millisecond {
		t.Fatalf("a write after removing the delay took %v", fast)
	}

	for _, bad := range []string{"", "?delay=abc", "?delay=-1s", "?delay=1h"} {
		if code, body := post(t, url+server.ChaosDiskPath+bad, nil); code != http.StatusBadRequest {
			t.Errorf("POST %s%s: %d %s, want 400", server.ChaosDiskPath, bad, code, body)
		}
	}
}

// Without Config.Chaos there is no fault injection at all.
func TestNoChaosWithoutFlag(t *testing.T) {
	url := oneServer(t, false)
	if code, _ := get(t, url+server.ChaosDiskPath); code != http.StatusNotFound {
		t.Fatalf("GET %s without chaos: %d, want 404", server.ChaosDiskPath, code)
	}
	if code, _ := post(t, url+server.ChaosDiskPath+"?delay=1s", nil); code != http.StatusNotFound {
		t.Fatalf("POST %s without chaos: %d, want 404", server.ChaosDiskPath, code)
	}
}
