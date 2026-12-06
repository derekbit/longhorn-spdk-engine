package spdk

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	. "gopkg.in/check.v1"

	spdkclient "github.com/longhorn/go-spdk-helper/pkg/spdk/client"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	"github.com/longhorn/longhorn-spdk-engine/pkg/types"
)

func (s *TestSuite) TestSetReplicaTimeout(c *C) {
	fmt.Println("Testing the engine replica timeout and the NVMe controller timeouts derived from it")

	e := NewEngine("engine-a", "vol-a", types.FrontendEmpty, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	c.Assert(e.replicaTimeout, Equals, 8*time.Second)
	c.Assert(e.ctrlrLossTimeout, Equals, 16)
	c.Assert(e.fastIOFailTimeoutSec, Equals, 16)

	e.setReplicaTimeout(15)
	c.Assert(e.replicaTimeout, Equals, 15*time.Second)
	c.Assert(e.ctrlrLossTimeout, Equals, 30)
	c.Assert(e.fastIOFailTimeoutSec, Equals, 30)
	// The restore preflight outlasts the reconnection of the replica controllers.
	c.Assert(restorePreflightTimeoutFn(e), Equals, 60*time.Second)

	e.setReplicaTimeout(-1)
	c.Assert(e.replicaTimeout, Equals, 8*time.Second)
}

func (s *TestSuite) TestSelectTimedOutReplicas(c *C) {
	fmt.Println("Testing which replicas are failed once the engine replica timeout expires")

	now := time.Unix(1000, 0)
	timeout := 15 * time.Second
	down := func(seconds int) time.Time { return now.Add(-time.Duration(seconds) * time.Second) }

	testCases := []struct {
		name       string
		candidates []replicaTimeoutCandidate
		expected   []string
	}{
		{
			name: "healthy replicas are kept",
			candidates: []replicaTimeoutCandidate{
				{name: "a", mode: types.ModeRW},
				{name: "b", mode: types.ModeRW},
			},
			expected: []string{},
		},
		{
			name: "a replica that is down for less than the timeout is kept",
			candidates: []replicaTimeoutCandidate{
				{name: "a", mode: types.ModeRW, downSince: down(14)},
				{name: "b", mode: types.ModeRW},
			},
			expected: []string{},
		},
		{
			name: "a replica that is down for the timeout is failed when another RW replica exists",
			candidates: []replicaTimeoutCandidate{
				{name: "a", mode: types.ModeRW, downSince: down(15)},
				{name: "b", mode: types.ModeRW},
				{name: "c", mode: types.ModeRW, downSince: down(20)},
			},
			expected: []string{"a", "c"},
		},
		{
			name: "the last RW replica is kept when all replicas timed out together",
			candidates: []replicaTimeoutCandidate{
				{name: "c", mode: types.ModeRW, downSince: down(15)},
				{name: "a", mode: types.ModeRW, downSince: down(15)},
				{name: "b", mode: types.ModeRW, downSince: down(15)},
			},
			expected: []string{"a", "b"},
		},
		{
			name: "the RW replica that was healthy most recently is the one kept",
			candidates: []replicaTimeoutCandidate{
				{name: "a", mode: types.ModeRW, downSince: down(16)},
				{name: "b", mode: types.ModeRW, downSince: down(30)},
			},
			expected: []string{"b"},
		},
		{
			name: "the only RW replica is kept even after twice the timeout",
			candidates: []replicaTimeoutCandidate{
				{name: "a", mode: types.ModeRW, downSince: down(60)},
			},
			expected: []string{},
		},
		{
			name: "WO and ERR replicas are failed and do not count as the last RW replica",
			candidates: []replicaTimeoutCandidate{
				{name: "a", mode: types.ModeRW, downSince: down(20)},
				{name: "b", mode: types.ModeWO, downSince: down(20)},
				{name: "c", mode: types.ModeERR, downSince: down(20)},
			},
			expected: []string{"b", "c"},
		},
		{
			name: "a healthy WO replica does not make a timed out RW replica expendable",
			candidates: []replicaTimeoutCandidate{
				{name: "a", mode: types.ModeRW, downSince: down(20)},
				{name: "b", mode: types.ModeWO},
			},
			expected: []string{},
		},
	}

	for _, tc := range testCases {
		failed := selectTimedOutReplicas(tc.candidates, timeout, now)
		sort.Strings(failed)
		c.Assert(failed, DeepEquals, tc.expected, Commentf("test case: %s", tc.name))
	}
}

func (s *TestSuite) TestNvmeControllerHealthMap(c *C) {
	fmt.Println("Testing the health of NVMe bdev controllers by their state")

	healthMap := nvmeControllerHealthMap([]spdktypes.BdevNvmeControllerInfo{
		{Name: "enabled", Ctrlrs: []spdktypes.NvmeControllerInfo{{State: "enabled"}}},
		{Name: "resetting", Ctrlrs: []spdktypes.NvmeControllerInfo{{State: "resetting"}}},
		{Name: "delayed", Ctrlrs: []spdktypes.NvmeControllerInfo{{State: "reconnect_is_delayed"}}},
		{Name: "failed", Ctrlrs: []spdktypes.NvmeControllerInfo{{State: "failed"}}},
		{Name: "one-path-down", Ctrlrs: []spdktypes.NvmeControllerInfo{{State: "enabled"}, {State: "resetting"}}},
		{Name: "no-path"},
	})

	c.Assert(healthMap, DeepEquals, map[string]bool{
		"enabled":       true,
		"resetting":     false,
		"delayed":       false,
		"failed":        false,
		"one-path-down": false,
		"no-path":       false,
	})
}

// waitForDetaches waits for the detach goroutines started by the replica timeout checks.
func waitForDetaches(e *Engine) {
	state := &e.replicaTimeoutState
	for {
		state.detachLock.Lock()
		detaching := len(state.detaching)
		state.detachLock.Unlock()
		if detaching == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
}

func enforceReplicaTimeoutAndWait(e *Engine, controllerHealthMap map[string]bool, now time.Time) {
	e.enforceReplicaTimeout(nil, controllerHealthMap, now)
	waitForDetaches(e)
}

// fakeNvmeControllerDetacher replaces detachNvmeControllerFn and records the detached
// controllers. The returned function restores the original.
type fakeNvmeControllerDetacher struct {
	sync.Mutex
	detached []string
	err      error
}

func newFakeNvmeControllerDetacher() (detacher *fakeNvmeControllerDetacher, restore func()) {
	detacher = &fakeNvmeControllerDetacher{}
	original := detachNvmeControllerFn
	detachNvmeControllerFn = func(_ *spdkclient.Client, controllerName string) error {
		detacher.Lock()
		defer detacher.Unlock()
		detacher.detached = append(detacher.detached, controllerName)
		return detacher.err
	}
	return detacher, func() { detachNvmeControllerFn = original }
}

func (d *fakeNvmeControllerDetacher) setErr(err error) {
	d.Lock()
	defer d.Unlock()
	d.err = err
}

// list returns the detached controllers. The controllers detached by one check are
// detached concurrently, so each test step detaches at most one controller.
func (d *fakeNvmeControllerDetacher) list() []string {
	d.Lock()
	defer d.Unlock()
	return append([]string{}, d.detached...)
}

func newReplicaTimeoutTestEngine(replicaModes map[string]types.Mode) (*Engine, map[string]*fakeBackend) {
	e := NewEngine("engine-a", "vol-a", types.FrontendEmpty, 10, make(chan interface{}, 16), defaultTestSnapshotMaxCount, nil)
	e.setReplicaTimeout(15)
	e.State = types.InstanceStateRunning

	backends := map[string]*fakeBackend{}
	for name, mode := range replicaModes {
		backend := newFakeBackend(name, "10.0.0.1:1234")
		backend.SetMode(mode)
		backend.SetBdevName(name + "n1")
		backends[name] = backend
		e.backends[name] = backend
	}
	return e, backends
}

func (s *TestSuite) TestMarkReplicaERRUnlessLastRW(c *C) {
	fmt.Println("Testing that the last RW replica is not marked as ERR")

	e, backends := newReplicaTimeoutTestEngine(map[string]types.Mode{
		"a": types.ModeRW,
		"b": types.ModeRW,
		"c": types.ModeWO,
	})

	c.Assert(e.markReplicaERRUnlessLastRW(backends["c"]), Equals, true)
	c.Assert(backends["c"].Mode(), Equals, types.ModeERR)

	c.Assert(e.markReplicaERRUnlessLastRW(backends["a"]), Equals, true)
	c.Assert(backends["a"].Mode(), Equals, types.ModeERR)

	c.Assert(e.markReplicaERRUnlessLastRW(backends["b"]), Equals, false)
	c.Assert(backends["b"].Mode(), Equals, types.ModeRW)
}

func (s *TestSuite) TestInspectReplicaForInfoUpdateKeepsLastRWReplica(c *C) {
	fmt.Println("Testing that an unreachable replica service does not fail the last RW replica")

	e, backends := newReplicaTimeoutTestEngine(map[string]types.Mode{
		"a": types.ModeRW,
		"b": types.ModeRW,
	})
	for _, backend := range backends {
		backend.ViewErr = errors.New("replica service is unreachable")
	}

	_, ok := e.inspectReplicaForInfoUpdate("a", backends["a"], false, false)
	c.Assert(ok, Equals, false)
	c.Assert(backends["a"].Mode(), Equals, types.ModeERR)

	_, ok = e.inspectReplicaForInfoUpdate("b", backends["b"], false, false)
	c.Assert(ok, Equals, false)
	c.Assert(backends["b"].Mode(), Equals, types.ModeRW)
}

func (s *TestSuite) TestEnforceReplicaTimeout(c *C) {
	fmt.Println("Testing that the engine detaches timed out replicas except the last RW one")

	detacher, restore := newFakeNvmeControllerDetacher()
	defer restore()

	e, backends := newReplicaTimeoutTestEngine(map[string]types.Mode{
		"a": types.ModeRW,
		"b": types.ModeRW,
		"c": types.ModeRW,
	})
	start := time.Unix(1000, 0)
	at := func(seconds int) time.Time { return start.Add(time.Duration(seconds) * time.Second) }
	allDown := map[string]bool{"a": false, "b": false, "c": false}

	// Healthy controllers are left alone.
	enforceReplicaTimeoutAndWait(e, map[string]bool{"a": true, "b": true, "c": true}, at(0))
	c.Assert(detacher.list(), HasLen, 0)

	// Replica c goes down first, then all replicas are down.
	enforceReplicaTimeoutAndWait(e, map[string]bool{"a": true, "b": true, "c": false}, at(1))
	enforceReplicaTimeoutAndWait(e, allDown, at(2))
	enforceReplicaTimeoutAndWait(e, allDown, at(15))
	c.Assert(detacher.list(), HasLen, 0)

	// Replica b recovers and gets a fresh timeout when it goes down again.
	enforceReplicaTimeoutAndWait(e, map[string]bool{"a": false, "b": true, "c": false}, at(15))
	c.Assert(detacher.list(), HasLen, 0)

	// Replica c reaches the timeout while the other replicas are still within it. The
	// detach fails, so it is retried by the next check.
	detacher.setErr(errors.New("failed to detach"))
	enforceReplicaTimeoutAndWait(e, allDown, at(16))
	c.Assert(detacher.list(), DeepEquals, []string{"c"})
	c.Assert(backends["c"].Mode(), Equals, types.ModeERR)
	c.Assert(len(e.UpdateCh), Equals, 1)
	detacher.setErr(nil)
	enforceReplicaTimeoutAndWait(e, allDown, at(16))
	c.Assert(detacher.list(), DeepEquals, []string{"c", "c"})
	c.Assert(len(e.UpdateCh), Equals, 1)

	// Replica a reaches the timeout. Replica b is the last RW replica and is kept, no
	// matter how long it stays down.
	enforceReplicaTimeoutAndWait(e, map[string]bool{"a": false, "b": false}, at(17))
	c.Assert(detacher.list(), DeepEquals, []string{"c", "c", "a"})
	c.Assert(backends["a"].Mode(), Equals, types.ModeERR)
	enforceReplicaTimeoutAndWait(e, map[string]bool{"b": false}, at(100))
	c.Assert(detacher.list(), DeepEquals, []string{"c", "c", "a"})
	c.Assert(backends["b"].Mode(), Equals, types.ModeRW)
}

func (s *TestSuite) TestEnforceReplicaTimeoutByEngineState(c *C) {
	fmt.Println("Testing that the engine replica timeout is enforced while the engine lock is held, but not for an engine that is not running")

	testCases := []struct {
		name             string
		state            types.InstanceState
		lockBeforeExpiry bool
		expectedDetached []string
	}{
		{
			// The monitoring loop holds the engine lock while it waits for an unreachable replica.
			name:             "engine lock held",
			state:            types.InstanceStateRunning,
			lockBeforeExpiry: true,
			expectedDetached: []string{"a"},
		},
		{
			name:             "engine not running",
			state:            types.InstanceStateError,
			expectedDetached: []string{},
		},
	}
	for _, tc := range testCases {
		detacher, restore := newFakeNvmeControllerDetacher()

		e, _ := newReplicaTimeoutTestEngine(map[string]types.Mode{
			"a": types.ModeRW,
			"b": types.ModeRW,
		})
		e.State = tc.state
		start := time.Unix(1000, 0)
		health := map[string]bool{"a": false, "b": true}

		enforceReplicaTimeoutAndWait(e, health, start)
		if tc.lockBeforeExpiry {
			e.Lock()
		}
		enforceReplicaTimeoutAndWait(e, health, start.Add(15*time.Second))
		if tc.lockBeforeExpiry {
			e.Unlock()
		}
		c.Assert(detacher.list(), DeepEquals, tc.expectedDetached, Commentf("test case: %s", tc.name))

		restore()
	}
}

func (s *TestSuite) TestEnforceReplicaTimeoutDoesNotWaitForDetach(c *C) {
	fmt.Println("Testing that a slow detach neither blocks the replica timeout check nor is repeated")

	original := detachNvmeControllerFn
	defer func() { detachNvmeControllerFn = original }()
	started := make(chan string, 16)
	release := make(chan struct{})
	detachNvmeControllerFn = func(_ *spdkclient.Client, controllerName string) error {
		started <- controllerName
		<-release
		return nil
	}

	e, _ := newReplicaTimeoutTestEngine(map[string]types.Mode{
		"a": types.ModeRW,
		"b": types.ModeRW,
	})
	start := time.Unix(1000, 0)
	health := map[string]bool{"a": false, "b": true}

	e.enforceReplicaTimeout(nil, health, start)
	// These calls return although the detach they started is still blocked.
	e.enforceReplicaTimeout(nil, health, start.Add(15*time.Second))
	e.enforceReplicaTimeout(nil, health, start.Add(16*time.Second))
	c.Assert(<-started, Equals, "a")

	close(release)
	waitForDetaches(e)
	c.Assert(started, HasLen, 0)

	// The controller is still attached and unhealthy, so the detach is retried.
	enforceReplicaTimeoutAndWait(e, health, start.Add(17*time.Second))
	c.Assert(<-started, Equals, "a")
}
