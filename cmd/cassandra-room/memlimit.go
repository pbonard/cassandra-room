package main

import (
	"fmt"
	"math"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
)

// cgroupMemoryFiles are where a process finds its container's memory
// limit: cgroup v2, then v1.
var cgroupMemoryFiles = []string{"/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"}

// memoryLimitShare is the part of the container's memory the Go runtime
// keeps its memory under: the rest is for what the cgroup counts beyond it
// (memory not yet returned to the system, page cache). Loading a journal
// of 233,000 records under a 1 GiB container peaked at 954 MiB at 90%, 855
// MiB at 80%.
const memoryLimitShare = 0.8

// setMemoryLimit gives the Go runtime a soft memory limit (GOMEMLIMIT) of
// 80% of the container's, unless GOMEMLIMIT is set. Without it the runtime
// collects only once the heap doubled since the last collection, whatever
// the container allows: with a large live heap (a node loading a long
// Accord journal), the garbage made meanwhile took the process past its
// limit and the kernel killed it, at every start. It returns the limit set,
// 0 if none.
func setMemoryLimit() int64 {
	if os.Getenv("GOMEMLIMIT") != "" {
		return 0
	}
	limit := containerMemoryLimit(os.ReadFile)
	if limit <= 0 {
		return 0
	}
	soft := int64(float64(limit) * memoryLimitShare)
	debug.SetMemoryLimit(soft)
	return soft
}

// cgroupMemoryPaths returns the files holding the memory limit of the
// process's own cgroup, as /proc/self/cgroup names it: without a cgroup
// namespace (a host's systemd unit, a container sharing the host's), the
// root of /sys/fs/cgroup is the host's, unlimited.
func cgroupMemoryPaths(read func(string) ([]byte, error)) []string {
	b, err := read("/proc/self/cgroup")
	if err != nil {
		return nil
	}
	var out []string
	for _, line := range strings.Split(string(b), "\n") {
		// hierarchy-ID:controllers:path
		parts := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(parts) != 3 || parts[2] == "/" || !strings.HasPrefix(parts[2], "/") || strings.Contains(parts[2], "..") {
			continue
		}
		switch {
		case parts[0] == "0" && parts[1] == "":
			out = append(out, "/sys/fs/cgroup"+parts[2]+"/memory.max")
		case slices.Contains(strings.Split(parts[1], ","), "memory"):
			out = append(out, "/sys/fs/cgroup/memory"+parts[2]+"/memory.limit_in_bytes")
		}
	}
	return out
}

// containerMemoryLimit returns the memory limit of the process's cgroup, 0
// if none (not in a container, or "max": unlimited). The cgroup's own files
// first, then the root's (in a cgroup namespace, the process's cgroup).
func containerMemoryLimit(read func(string) ([]byte, error)) int64 {
	for _, f := range append(cgroupMemoryPaths(read), cgroupMemoryFiles...) {
		b, err := read(f)
		if err != nil {
			continue
		}
		v := strings.TrimSpace(string(b))
		if v == "max" {
			return 0
		}
		n, err := strconv.ParseInt(v, 10, 64)
		// cgroup v1 reports a huge number (about 2^63, rounded to pages)
		// when there is no limit.
		if err != nil || n <= 0 || n >= 1<<62 {
			return 0
		}
		return n
	}
	return 0
}

// accordCacheShare is the part of the node's memory Accord keeps its
// commands' full state in by default (Cassandra's accord.cache_size: 10% of
// the heap).
const accordCacheShare = 0.1

// accordCacheBytes resolves -accord-cache-size: "auto" is 10% of the
// container's memory limit, else of the Go runtime's (GOMEMLIMIT), else no
// limit (0); "0" no limit; otherwise a size in bytes, with an optional KiB,
// MiB or GiB suffix.
func accordCacheBytes(v string, containerLimit int64) (int64, error) {
	v = strings.TrimSpace(v)
	orig := v
	if v == "auto" {
		limit := containerLimit
		if limit <= 0 {
			if l := debug.SetMemoryLimit(-1); l > 0 && l < math.MaxInt64 {
				limit = l
			}
		}
		return int64(float64(limit) * accordCacheShare), nil
	}
	unit := int64(1)
	for suffix, u := range map[string]int64{"KiB": 1 << 10, "MiB": 1 << 20, "GiB": 1 << 30} {
		if n, ok := strings.CutSuffix(v, suffix); ok {
			v, unit = n, u
			break
		}
	}
	n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	if err != nil || n < 0 || n > math.MaxInt64/unit {
		return 0, fmt.Errorf("-accord-cache-size %q: auto, 0, or a size such as 64MiB", orig)
	}
	return n * unit, nil
}
