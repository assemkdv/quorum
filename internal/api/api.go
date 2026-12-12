// Package api is the HTTP API of a Quorum cluster: the JSON types that
// clients, agents and servers exchange, and a client for them.
//
// Server endpoints (any server; followers forward to the leader):
//
//	POST   /v1/sandboxes              CreateRequest -> SandboxesResponse
//	GET    /v1/sandboxes              -> SandboxesResponse
//	GET    /v1/sandboxes/{id}         -> cluster.Sandbox
//	DELETE /v1/sandboxes/{id}?client=C&seq=S
//	POST   /v1/sandboxes/{id}/exec    ExecRequest -> ExecResponse (run by the sandbox's agent)
//	POST   /v1/sandboxes/{id}/snapshot SnapshotRequest -> cluster.Snapshot
//	GET    /v1/snapshots              -> SnapshotsResponse
//	GET    /v1/workers                -> WorkersResponse
//	POST   /v1/register               RegisterRequest -> RegisterResponse (agents)
//	POST   /v1/heartbeat              cluster.Heartbeat -> cluster.HeartbeatReply (agents)
//	GET    /v1/status                 -> Status (this server only, never forwarded)
//	GET    /chaos/disk                -> ChaosDisk (only with --chaos; this server only)
//	POST   /chaos/disk?delay=200ms    -> ChaosDisk
//
// Agent endpoint:
//
//	POST   /v1/exec/{id}              ExecRequest -> ExecResponse
//	POST   /v1/snapshot/{id}          cluster.Sandbox -> cluster.Snapshot
//
// Errors are an ErrorResponse with a status code: 400 bad request, 404 not
// found, 409 refused (no capacity, wrong state), 503 try again (no leader
// right now: the request was not carried out).
package api

import (
	"time"

	"github.com/assemkdv/quorum/internal/cluster"
)

// CreateRequest asks for Count sandboxes with the same spec. Client and Seq
// make retries safe: the server applies a (Client, Seq) pair only once, and
// a retry gets the first answer back (the same sandbox ids).
type CreateRequest struct {
	Client uint64              `json:"client"`
	Seq    uint64              `json:"seq"`
	Spec   cluster.SandboxSpec `json:"spec"`
	Count  int                 `json:"count"`
}

type SandboxesResponse struct {
	Sandboxes []cluster.Sandbox `json:"sandboxes"`
}

type WorkersResponse struct {
	Workers []cluster.Worker `json:"workers"`
}

// SnapshotRequest asks for a snapshot of a sandbox's workspace. A retry
// (same Client and Seq) gets the first snapshot back instead of a new one.
type SnapshotRequest struct {
	Client uint64 `json:"client"`
	Seq    uint64 `json:"seq"`
}

type SnapshotsResponse struct {
	Snapshots []cluster.Snapshot `json:"snapshots"`
}

// ExecRequest runs one command in a sandbox.
type ExecRequest struct {
	Cmd            []string      `json:"cmd"`
	Timeout        time.Duration `json:"timeout,omitempty"`
	MaxOutputBytes int           `json:"max_output_bytes,omitempty"`
}

type ExecResponse struct {
	Stdout          []byte `json:"stdout"`
	Stderr          []byte `json:"stderr"`
	ExitCode        int    `json:"exit_code"`
	TimedOut        bool   `json:"timed_out,omitempty"`
	OutputTruncated bool   `json:"output_truncated,omitempty"`
}

// RegisterRequest: an agent joining (or rejoining) the cluster. Client and
// Seq are the agent's own, so a retried registration doesn't give it two
// epochs.
type RegisterRequest struct {
	Client uint64         `json:"client"`
	Seq    uint64         `json:"seq"`
	Worker cluster.Worker `json:"worker"`
}

// RegisterResponse: the worker's new epoch, and the state index it was
// registered at (see cluster.Agent.Registered).
type RegisterResponse struct {
	Epoch uint64 `json:"epoch"`
	Index uint64 `json:"index"`
}

// Status is one server's view of the cluster.
type Status struct {
	ID     int    `json:"id"`
	Role   string `json:"role"`
	Term   uint64 `json:"term"`
	Leader int    `json:"leader"`
	Ready  bool   `json:"ready"` // leader, with every committed entry applied
	// Joined: the ready leader, or a follower caught up with the leader of
	// its term (what GET /v1/ready answers; Kubernetes readiness).
	Joined  bool   `json:"joined"`
	Applied uint64 `json:"applied"`
}

// ChaosDisk is a server's injected disk delay (only with quorum server
// --chaos, for the chaos tests).
type ChaosDisk struct {
	Delay string `json:"delay"`
}

type ErrorResponse struct {
	Error string `json:"error"`
}

// ForwardedHeader marks a request a follower forwarded to the leader. A
// forwarded request is never forwarded again (no loops while leadership
// moves): the server answers 503 and the client retries.
const ForwardedHeader = "X-Quorum-Forwarded"
