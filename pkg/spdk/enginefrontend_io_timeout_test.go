package spdk

import (
	"fmt"
	"os"
	"path/filepath"

	. "gopkg.in/check.v1"
)

func (s *TestSuite) TestEnsureNvmeControllerIOTimeout(c *C) {
	fmt.Println("Testing that the I/O timeout is set on the namespaces of one NVMe controller only")

	original := nvmeSysfsClassDir
	defer func() { nvmeSysfsClassDir = original }()
	nvmeSysfsClassDir = c.MkDir()

	newNamespace := func(controllerName, namespaceName string) string {
		dir := filepath.Join(nvmeSysfsClassDir, controllerName, namespaceName, "queue")
		c.Assert(os.MkdirAll(dir, 0755), IsNil)
		path := filepath.Join(dir, "io_timeout")
		c.Assert(os.WriteFile(path, []byte("30000\n"), 0644), IsNil)
		return path
	}
	read := func(path string) string {
		content, err := os.ReadFile(path)
		c.Assert(err, IsNil)
		return string(content)
	}

	// With native NVMe multipath the queue belongs to the path device nvme5c5n1.
	multipath := newNamespace("nvme5", "nvme5c5n1")
	plain := newNamespace("nvme6", "nvme6n1")
	other := newNamespace("nvme50", "nvme50n1")

	c.Assert(ensureNvmeControllerIOTimeout("nvme5", 65000), IsNil)
	c.Assert(ensureNvmeControllerIOTimeout("nvme6", 65000), IsNil)
	c.Assert(read(multipath), Equals, "65000")
	c.Assert(read(plain), Equals, "65000")
	c.Assert(read(other), Equals, "30000\n")

	// A controller without namespaces, or one that is gone, is not an error.
	c.Assert(ensureNvmeControllerIOTimeout("nvme7", 65000), IsNil)

	c.Assert(os.Chmod(other, 0444), IsNil)
	if os.Geteuid() != 0 {
		c.Assert(ensureNvmeControllerIOTimeout("nvme50", 65000), NotNil)
	}
}
