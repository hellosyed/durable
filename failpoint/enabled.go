//go:build failpoints

package failpoint

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
)

var (
	target string
	left   atomic.Int64
)

func init() {
	spec := os.Getenv(EnvVar)
	if spec == "" {
		return
	}
	name, count, _ := strings.Cut(spec, ":")
	n, err := strconv.ParseInt(count, 10, 64)
	if err != nil || n < 1 {
		// Going on would turn a crash test into one that never crashes.
		fmt.Fprintf(os.Stderr, "failpoint: %s=%q, want name:count with count at least 1\n", EnvVar, spec)
		os.Exit(2)
	}
	target = name
	left.Store(n)
}

// Hit exits the process if this is the hit that DURABLE_FAILPOINT asks for.
func Hit(name string) {
	if name == target && left.Add(-1) == 0 {
		os.Exit(ExitCode)
	}
}
