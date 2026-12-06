package spdk

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/cockroachdb/errors"
)

// frontendIOTimeoutMs is the I/O timeout of the kernel NVMe device of a frontend. An
// engine holds I/O while it waits for its last RW replica, for up to twice the maximum
// engine replica timeout (30s). The kernel default of 30s would give up on that I/O and
// fail the frontend first. A v1 engine sets the SCSI timeout of its frontend to 60s for
// the same reason.
//
// A ublk frontend needs no such setting. The kernel fails timed out ublk I/O only for an
// unprivileged device, which SPDK does not create.
const frontendIOTimeoutMs = 65000

// nvmeSysfsClassDir is a variable so tests can replace it.
var nvmeSysfsClassDir = "/sys/class/nvme"

// ensureNvmeControllerIOTimeout sets the I/O timeout of the namespaces of a kernel NVMe
// controller. A reconnect of the controller keeps the timeout, but a new connection
// starts with the kernel default.
func ensureNvmeControllerIOTimeout(controllerName string, timeoutMs int) error {
	paths, err := filepath.Glob(filepath.Join(nvmeSysfsClassDir, controllerName, "nvme*n*", "queue", "io_timeout"))
	if err != nil {
		return errors.Wrapf(err, "failed to find the namespaces of NVMe controller %s", controllerName)
	}

	timeout := strconv.Itoa(timeoutMs)
	for _, path := range paths {
		current, err := os.ReadFile(path)
		if err != nil {
			return errors.Wrapf(err, "failed to read %s", path)
		}
		if strings.TrimSpace(string(current)) == timeout {
			continue
		}
		if err := os.WriteFile(path, []byte(timeout), 0644); err != nil {
			return errors.Wrapf(err, "failed to set %s to %s", path, timeout)
		}
	}
	return nil
}

// ensureFrontendIOTimeout is called by every frontend validation, so it logs a failure
// only once.
func (ef *EngineFrontend) ensureFrontendIOTimeout() {
	controllerName := ef.initiator.GetControllerName()
	if controllerName == "" {
		return
	}

	err := ensureNvmeControllerIOTimeout(controllerName, frontendIOTimeoutMs)
	if err != nil && !ef.ioTimeoutFailed {
		ef.log.WithError(err).Warnf("Failed to set the I/O timeout of NVMe controller %s, I/O may fail while the engine waits for its last replica", controllerName)
	}
	ef.ioTimeoutFailed = err != nil
}
