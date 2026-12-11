package agentd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/assemkdv/quorum/internal/api"
	"github.com/assemkdv/quorum/internal/cluster"
)

func TestFakeKeepsSandboxesInMemory(t *testing.T) {
	f := NewFake(2)
	sb := cluster.Sandbox{ID: "a", GPUs: []int{1}, Spec: cluster.SandboxSpec{Image: "alpine", TTL: time.Hour}}
	if err := f.Create(sb); err != nil {
		t.Fatal(err)
	}
	list, err := f.List()
	if err != nil || len(list) != 1 || list[0].ID != "a" || !list[0].Running || list[0].GPUs[0] != 1 {
		t.Fatalf("List after create: %+v, %v", list, err)
	}

	res, err := f.Exec(context.Background(), "a", api.ExecRequest{Cmd: []string{"python", "train.py"}})
	if err != nil || res.ExitCode != 0 || !strings.HasPrefix(string(res.Stdout), FakeExecReply) ||
		!strings.Contains(string(res.Stdout), "python train.py") {
		t.Errorf("Exec: %q exit %d, %v; want the stand-in reply, exit 0", res.Stdout, res.ExitCode, err)
	}

	if err := f.Remove("a"); err != nil {
		t.Fatal(err)
	}
	if list, _ := f.List(); len(list) != 0 {
		t.Errorf("List after remove: %+v", list)
	}
	if err := f.Err(); err != nil {
		t.Errorf("machine check: %v", err)
	}
}

func TestFakeRefusesSnapshotAndFork(t *testing.T) {
	f := NewFake(0)
	fork := cluster.Sandbox{ID: "b", Spec: cluster.SandboxSpec{Image: "alpine", TTL: time.Hour, Snapshot: "snap-1"}}
	if err := f.Create(fork); !errors.Is(err, ErrStandIn) {
		t.Errorf("fork: %v, want ErrStandIn", err)
	}
	if list, _ := f.List(); len(list) != 0 {
		t.Errorf("a refused fork left %+v", list)
	}
	if _, err := f.Snapshot(context.Background(), cluster.Sandbox{ID: "b"}); !errors.Is(err, ErrStandIn) {
		t.Errorf("snapshot: %v, want ErrStandIn", err)
	}
}

// The pretend machine still catches a fake GPU given to two sandboxes.
func TestFakeCatchesGPUUsedTwice(t *testing.T) {
	f := NewFake(1)
	f.Create(cluster.Sandbox{ID: "a", GPUs: []int{0}})
	f.Create(cluster.Sandbox{ID: "b", GPUs: []int{0}})
	if f.Err() == nil {
		t.Error("two sandboxes on GPU 0, and no error")
	}
}

// The agent says it's a stand-in: when it registers, and in GET /v1/status.
func TestStandInAgentSaysSo(t *testing.T) {
	var mu sync.Mutex
	var logs []string
	a := Start(Config{ID: "f1", Addr: "http://127.0.0.1:1", Servers: []string{"http://127.0.0.1:1"},
		Runtime: NewFake(0), HeartbeatInterval: 50 * time.Millisecond,
		Logf: func(format string, args ...any) {
			mu.Lock()
			logs = append(logs, fmt.Sprintf(format, args...))
			mu.Unlock()
		}})
	defer a.Stop()
	mu.Lock()
	if len(logs) == 0 || !strings.Contains(logs[0], "STAND-IN RUNTIME") {
		t.Errorf("first log line %q, want the stand-in warning", logs)
	}
	mu.Unlock()
	if a.agent.RegisterCommand().Runtime != cluster.RuntimeFake {
		t.Errorf("registers with runtime %q, want %q", a.agent.RegisterCommand().Runtime, cluster.RuntimeFake)
	}
	srv := httptest.NewServer(a.Handler())
	defer srv.Close()
	resp, err := srv.Client().Get(srv.URL + "/v1/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var st Status
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if !st.StandIn || st.Runtime != cluster.RuntimeFake || st.ID != "f1" {
		t.Errorf("status %+v, want a stand-in", st)
	}
}

func TestDockerAgentIsNotAStandIn(t *testing.T) {
	if runtimeName(&Docker{}) != "" {
		t.Error("the Docker runtime registers as a stand-in")
	}
}
