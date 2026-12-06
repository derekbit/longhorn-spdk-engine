package spdk

import (
	"sort"
	"sync"
	"time"

	"github.com/sirupsen/logrus"

	"github.com/longhorn/go-spdk-helper/pkg/jsonrpc"

	spdkclient "github.com/longhorn/go-spdk-helper/pkg/spdk/client"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"
	helperutil "github.com/longhorn/go-spdk-helper/pkg/util"

	"github.com/longhorn/longhorn-spdk-engine/pkg/types"
)

// nvmeControllerStateEnabled is the only state of bdev_nvme_get_controllers in which a
// controller can serve I/O.
const nvmeControllerStateEnabled = "enabled"

// detachNvmeControllerFn is a variable so tests can replace it.
var detachNvmeControllerFn = func(spdkClient *spdkclient.Client, controllerName string) error {
	_, err := spdkClient.BdevNvmeDetachController(controllerName)
	return err
}

// replicaTimeoutState is what the replica timeout monitor remembers about one engine
// between two checks. Only the monitor goroutine uses it, except for detaching.
type replicaTimeoutState struct {
	// backends and active are copies of Engine.backends and of whether the engine is
	// running. The Engine lock is held for a long time while a replica is unreachable,
	// so they are refreshed only when the lock is free.
	backends map[string]Backend
	active   bool
	// downSince is when the NVMe controller of a replica was first seen unhealthy.
	downSince map[string]time.Time

	detachLock sync.Mutex
	// detaching holds the NVMe controllers that are being detached.
	detaching map[string]struct{}
}

// startDetaching returns false when a detach of the controller is already in progress.
func (state *replicaTimeoutState) startDetaching(controllerName string) bool {
	state.detachLock.Lock()
	defer state.detachLock.Unlock()

	if _, exists := state.detaching[controllerName]; exists {
		return false
	}
	if state.detaching == nil {
		state.detaching = map[string]struct{}{}
	}
	state.detaching[controllerName] = struct{}{}
	return true
}

func (state *replicaTimeoutState) finishDetaching(controllerName string) {
	state.detachLock.Lock()
	defer state.detachLock.Unlock()

	delete(state.detaching, controllerName)
}

// replicaTimeoutCandidate is a replica whose NVMe controller is attached.
type replicaTimeoutCandidate struct {
	name string
	mode types.Mode
	// downSince is when the controller was first seen unhealthy. Zero means healthy.
	downSince time.Time
}

// setReplicaTimeout sets how long the engine waits for an unreachable replica.
// timeoutSec is the engine-replica-timeout setting; 0 or less means the default.
func (e *Engine) setReplicaTimeout(timeoutSec int64) {
	if timeoutSec <= 0 {
		timeoutSec = defaultEngineReplicaTimeoutSec
	}
	lastReplicaTimeoutSec := int(timeoutSec) * lastReplicaTimeoutMultiplier

	e.replicaTimeout = time.Duration(timeoutSec) * time.Second
	e.ctrlrLossTimeout = lastReplicaTimeoutSec
	e.fastIOFailTimeoutSec = lastReplicaTimeoutSec
}

// markReplicaERRUnlessLastRW marks the replica as ERR and returns true, unless it is the
// only RW replica of the engine. The last RW replica fails only when its NVMe controller
// gives up. The caller must hold the Engine lock.
func (e *Engine) markReplicaERRUnlessLastRW(replica Backend) bool {
	e.replicaFailureLock.Lock()
	defer e.replicaFailureLock.Unlock()

	if replica.Mode() == types.ModeRW {
		hasOtherRWReplica := false
		for name, backend := range e.backends {
			if name != replica.Name() && backend.Mode() == types.ModeRW {
				hasOtherRWReplica = true
				break
			}
		}
		if !hasOtherRWReplica {
			return false
		}
	}

	replica.SetMode(types.ModeERR)
	return true
}

// selectTimedOutReplicas returns the replicas to fail: those whose NVMe controller has
// been unhealthy for the timeout or longer, except the last RW replica. When every RW
// replica timed out, the one that was healthy most recently is kept.
func selectTimedOutReplicas(candidates []replicaTimeoutCandidate, timeout time.Duration, now time.Time) []string {
	rwCount := 0
	timedOut := []replicaTimeoutCandidate{}
	for _, candidate := range candidates {
		if candidate.mode == types.ModeRW {
			rwCount++
		}
		if !candidate.downSince.IsZero() && now.Sub(candidate.downSince) >= timeout {
			timedOut = append(timedOut, candidate)
		}
	}

	// The replica that has been down the longest is failed first. The name makes the
	// order stable for replicas that went down together.
	sort.Slice(timedOut, func(i, j int) bool {
		if !timedOut[i].downSince.Equal(timedOut[j].downSince) {
			return timedOut[i].downSince.Before(timedOut[j].downSince)
		}
		return timedOut[i].name < timedOut[j].name
	})

	failed := []string{}
	for _, candidate := range timedOut {
		if candidate.mode == types.ModeRW {
			if rwCount <= 1 {
				continue
			}
			rwCount--
		}
		failed = append(failed, candidate.name)
	}
	return failed
}

// nvmeControllerHealthMap maps the name of each attached NVMe bdev controller to
// whether all of its paths are able to serve I/O.
func nvmeControllerHealthMap(controllers []spdktypes.BdevNvmeControllerInfo) map[string]bool {
	healthMap := make(map[string]bool, len(controllers))
	for _, controller := range controllers {
		healthy := len(controller.Ctrlrs) > 0
		for _, ctrlr := range controller.Ctrlrs {
			if ctrlr.State != nvmeControllerStateEnabled {
				healthy = false
				break
			}
		}
		healthMap[controller.Name] = healthy
	}
	return healthMap
}

// enforceReplicaTimeout fails the replicas whose NVMe controller has been unhealthy for
// the engine replica timeout, except the last RW replica, like a v1 engine does.
//
// bdev_nvme cannot change the timeouts of an attached controller, so every replica is
// attached with the timeout of the last replica and the others are detached here.
//
// This function must not wait for the Engine lock.
func (e *Engine) enforceReplicaTimeout(spdkClient *spdkclient.Client, controllerHealthMap map[string]bool, now time.Time) {
	state := &e.replicaTimeoutState

	if e.TryRLock() {
		state.backends = make(map[string]Backend, len(e.backends))
		for name, backend := range e.backends {
			state.backends[name] = backend
		}
		state.active = e.State == types.InstanceStateRunning
		e.RUnlock()
	}
	if state.downSince == nil {
		state.downSince = map[string]time.Time{}
	}
	if !state.active {
		clear(state.downSince)
		return
	}

	controllerNames := map[string]string{}
	for name, backend := range state.backends {
		controllerName := helperutil.GetNvmeControllerNameFromNamespaceName(backend.BdevName())
		healthy, attached := controllerHealthMap[controllerName]
		if controllerName == "" || !attached || healthy {
			delete(state.downSince, name)
		} else if _, exists := state.downSince[name]; !exists {
			state.downSince[name] = now
			e.log.Warnf("Engine found the NVMe controller %s of replica %s unhealthy, will fail the replica if it does not recover in %v, or in %v if it is the last RW replica",
				controllerName, name, e.replicaTimeout, e.replicaTimeout*lastReplicaTimeoutMultiplier)
		}
		if attached {
			controllerNames[name] = controllerName
		}
	}
	for name := range state.downSince {
		if _, exists := state.backends[name]; !exists {
			delete(state.downSince, name)
		}
	}
	if len(state.downSince) == 0 {
		return
	}

	// The modes are read and updated under replicaFailureLock, so that this function and
	// markReplicaERRUnlessLastRW cannot each fail one of the last two RW replicas.
	e.replicaFailureLock.Lock()
	candidates := make([]replicaTimeoutCandidate, 0, len(controllerNames))
	for name := range controllerNames {
		candidates = append(candidates, replicaTimeoutCandidate{
			name:      name,
			mode:      state.backends[name].Mode(),
			downSince: state.downSince[name],
		})
	}
	timedOutReplicas := selectTimedOutReplicas(candidates, e.replicaTimeout, now)
	updateRequired := false
	for _, name := range timedOutReplicas {
		if backend := state.backends[name]; backend.Mode() != types.ModeERR {
			backend.SetMode(types.ModeERR)
			updateRequired = true
		}
	}
	e.replicaFailureLock.Unlock()

	for _, name := range timedOutReplicas {
		controllerName := controllerNames[name]
		if !state.startDetaching(controllerName) {
			continue
		}

		log := e.log.WithFields(logrus.Fields{"replica": name, "controller": controllerName})
		log.Errorf("Engine detaches the NVMe controller of the replica and marks the replica as ERR, since the controller has been unhealthy for %v, which reaches the engine replica timeout %v",
			now.Sub(state.downSince[name]).Round(time.Second), e.replicaTimeout)

		// Detaching makes the RAID bdev drop this base bdev. SPDK can take seconds to
		// answer while I/O is queued on another unreachable replica, so the monitor does
		// not wait. On failure the controller stays attached and a later check retries.
		go func() {
			defer state.finishDetaching(controllerName)

			if err := detachNvmeControllerFn(spdkClient, controllerName); err != nil && !jsonrpc.IsJSONRPCRespErrorNoSuchDevice(err) {
				log.WithError(err).Error("Engine failed to detach the NVMe controller of the timed out replica, will retry")
			}
		}()
	}

	if updateRequired {
		// The monitor serves every engine, so it must not block here.
		select {
		case e.UpdateCh <- nil:
		default:
		}
	}
}

// monitorReplicaTimeouts is separate from the monitoring loop, which can be blocked for a
// long time by the RPCs to an unreachable replica.
func (s *Server) monitorReplicaTimeouts() {
	ticker := time.NewTicker(replicaTimeoutCheckInterval)
	defer ticker.Stop()

	queryFailed := false
	for {
		select {
		case <-s.ctx.Done():
			logrus.Info("spdk gRPC server: stopped monitoring replica timeouts due to the context done")
			return
		case <-ticker.C:
			err := s.enforceReplicaTimeouts()
			if err != nil && !queryFailed {
				logrus.WithError(err).Warn("spdk gRPC server: failed to check replica timeouts, will retry")
			}
			queryFailed = err != nil
		}
	}
}

func (s *Server) enforceReplicaTimeouts() error {
	s.RLock()
	spdkClient := s.spdkClient
	engines := make([]*Engine, 0, len(s.engineMap))
	for _, e := range s.engineMap {
		engines = append(engines, e)
	}
	s.RUnlock()

	if len(engines) == 0 {
		return nil
	}

	controllers, err := spdkClient.BdevNvmeGetControllers("")
	if err != nil {
		return err
	}
	controllerHealthMap := nvmeControllerHealthMap(controllers)

	now := time.Now()
	for _, e := range engines {
		e.enforceReplicaTimeout(spdkClient, controllerHealthMap, now)
	}
	return nil
}
