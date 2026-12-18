package main

import (
	"io/fs"
	"os"
	"path"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"

	"github.com/zsweiter/hydra/pkg/logger"
)

// setMemoryLimit gives the runtime a soft memory limit of a
// fraction of the process's cgroup limit (default 80%, past
// MEM_LIMIT_FRACTION), unless GOMEMLIMIT sets one. With it the
// GC runs less often while memory is plentiful and harder only
// near the limit, instead of being killed past it. Go sizes
// GOMAXPROCS to the CPU limit itself, not to memory.
//
// The cgroup is the process's own (/proc/self/cgroup), so the
// limit is found both in a container and under systemd
// (MemoryMax= on the unit, or on its slice).
func setMemoryLimit(log logger.Logger) {
	if os.Getenv("GOMEMLIMIT") != "" {
		return
	}

	limit, file := cgroupMemoryLimit(os.DirFS("/"))
	if limit <= 0 {
		return
	}

	soft := int64(float64(limit) * memoryFraction())
	debug.SetMemoryLimit(soft)
	log.Info("memory limit set from the cgroup", logger.Fields{"cgroup_bytes": limit, "limit_bytes": soft, "file": file, "fraction": memoryFraction()})
}

// defaultMemoryFraction is the part of the cgroup limit the GC
// aims for: below it the GC has room to work before the kernel
// would start reclaiming.
const defaultMemoryFraction = 0.8

// memoryFraction is the fraction of the cgroup limit the
// runtime aims for: MEM_LIMIT_FRACTION (0 exclusive, 1
// inclusive), 0.8 by default. An invalid or out-of-range value
// keeps the default.
func memoryFraction() float64 {
	f, err := strconv.ParseFloat(os.Getenv("MEM_LIMIT_FRACTION"), 64)
	if err != nil || f <= 0 || f > 1 {
		return defaultMemoryFraction
	}

	return f
}

// cgroupMemoryLimit returns the tightest memory limit on the
// process's cgroup and its ancestors, and the file it read it
// from, or 0 when there is none. root is the filesystem root (a
// parameter for tests).
func cgroupMemoryLimit(root fs.FS) (int64, string) {
	var candidates []string
	if raw, err := fs.ReadFile(root, "proc/self/cgroup"); err == nil {
		for line := range strings.SplitSeq(strings.TrimSpace(string(raw)), "\n") {
			// v2: "0::/system.slice/x.service"
			// v1: "4:memory:/docker/abc"
			parts := strings.SplitN(line, ":", 3)
			if len(parts) != 3 {
				continue
			}

			var dir, file string
			switch {
			case parts[0] == "0" && parts[1] == "":
				dir, file = "sys/fs/cgroup", "memory.max"
			case slices.Contains(strings.Split(parts[1], ","), "memory"):
				dir, file = "sys/fs/cgroup/memory", "memory.limit_in_bytes"
			default:
				continue
			}

			// The cgroup and each ancestor up to the root: a
			// limit on a slice applies to the units in it.
			for p := path.Clean("/" + parts[2]); ; p = path.Dir(p) {
				candidates = append(candidates, path.Join(dir, p, file))
				if p == "/" {
					break
				}
			}
		}
	}
	// A container without a cgroup namespace may list host
	// paths that are not mounted inside it: its own cgroup is
	// then mounted at the root.
	candidates = append(candidates, "sys/fs/cgroup/memory.max", "sys/fs/cgroup/memory/memory.limit_in_bytes")

	var best int64
	var from string
	for _, c := range candidates {
		raw, err := fs.ReadFile(root, c)
		if err != nil {
			continue
		}

		limit, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
		// "max" (v2) or a huge number (v1) mean no limit.
		if err != nil || limit <= 0 || limit >= 1<<60 {
			continue
		}
		if best == 0 || limit < best {
			best, from = limit, "/"+c
		}
	}

	return best, from
}
