package cluster

import (
	"errors"
	"fmt"
	"slices"
	"sync"
)

// FakeMachine is a pretend worker machine with fake GPUs, for the simulator
// and tests. It implements AgentRuntime. It plays the part of the hardware:
// if two containers ever hold the same GPU at the same time, it records a
// violation (Err) instead of quietly allowing it, the way a real GPU would
// be silently shared by two jobs.
//
// It also catches a sandbox coming back: a sandbox that stopped being active
// never becomes active again, so once its container was deleted it must
// never be created again.
//
// It is safe for concurrent use (the real agent's HTTP tests call it from
// several goroutines).
type FakeMachine struct {
	mu         sync.Mutex
	gpus       []string // gpus[i]: the container holding GPU i, or ""
	containers map[string]Container
	deleted    map[string]bool // every container ever deleted
	err        error

	// FailCreate, if set, is asked before each create; a non-nil error makes
	// the create fail (to test failure handling).
	FailCreate func(sb Sandbox) error
	// FailList and FailRemove make List and Remove fail while true.
	FailList, FailRemove bool
	// Created counts creates, for tests.
	Created int
}

// NewFakeMachine returns a machine with n fake GPUs and no containers.
func NewFakeMachine(gpus int) *FakeMachine {
	return &FakeMachine{gpus: make([]string, gpus), containers: map[string]Container{}, deleted: map[string]bool{}}
}

// ErrFakeList is what List returns while FailList is set.
var ErrFakeList = errors.New("fake: list failed")

func (m *FakeMachine) List() ([]Container, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.FailList {
		return nil, ErrFakeList
	}
	var out []Container
	for _, id := range sortedKeys(m.containers) {
		c := m.containers[id]
		c.GPUs = slices.Clone(c.GPUs)
		out = append(out, c)
	}
	return out, nil
}

func (m *FakeMachine) Create(sb Sandbox) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.FailCreate != nil {
		if err := m.FailCreate(sb); err != nil {
			return err
		}
	}
	if _, ok := m.containers[sb.ID]; ok {
		return fmt.Errorf("fake: container %s already exists", sb.ID)
	}
	if m.deleted[sb.ID] && m.err == nil {
		m.err = fmt.Errorf("sandbox %s was created again after its container was deleted", sb.ID)
	}
	for _, g := range sb.GPUs {
		if g < 0 || g >= len(m.gpus) {
			return fmt.Errorf("fake: no GPU %d (machine has %d)", g, len(m.gpus))
		}
		if holder := m.gpus[g]; holder != "" && m.err == nil {
			m.err = fmt.Errorf("GPU %d used by two containers at once: %s and %s", g, holder, sb.ID)
		}
	}
	for _, g := range sb.GPUs {
		m.gpus[g] = sb.ID
	}
	m.containers[sb.ID] = Container{ID: sb.ID, GPUs: slices.Clone(sb.GPUs), Running: true}
	m.Created++
	return nil
}

func (m *FakeMachine) Remove(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.FailRemove {
		return errors.New("fake: remove failed")
	}
	c, ok := m.containers[id]
	if !ok {
		return nil
	}
	for _, g := range c.GPUs {
		if m.gpus[g] == id {
			m.gpus[g] = ""
		}
	}
	delete(m.containers, id)
	m.deleted[id] = true
	return nil
}

// Stop makes a container stop running (it crashed), without deleting it.
func (m *FakeMachine) Stop(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if c, ok := m.containers[id]; ok {
		c.Running = false
		m.containers[id] = c
	}
}

// Reboot deletes every container, as a machine losing power would.
func (m *FakeMachine) Reboot() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id := range m.containers {
		m.deleted[id] = true
	}
	m.containers = map[string]Container{}
	for i := range m.gpus {
		m.gpus[i] = ""
	}
}

// IDs returns the ids of the containers on the machine, sorted.
func (m *FakeMachine) IDs() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return sortedKeys(m.containers)
}

// Err returns the first violation (a GPU used twice, a sandbox back after
// being deleted), or nil.
func (m *FakeMachine) Err() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.err
}
