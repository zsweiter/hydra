package main

import (
	"testing"
	"testing/fstest"
)

func TestCgroupMemoryLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files map[string]string
		want  int64
		from  string
	}{
		{
			name: "systemd unit with MemoryMax (v2)",
			files: map[string]string{
				"proc/self/cgroup": "0::/system.slice/hydra-scheduler.service\n",
				"sys/fs/cgroup/system.slice/hydra-scheduler.service/memory.max": "536870912\n",
				"sys/fs/cgroup/system.slice/memory.max":                         "max\n",
			},
			want: 536870912, from: "/sys/fs/cgroup/system.slice/hydra-scheduler.service/memory.max",
		},
		{
			name: "limit on the slice only (v2)",
			files: map[string]string{
				"proc/self/cgroup":                                             "0::/hydra.slice/hydra-scheduler.service\n",
				"sys/fs/cgroup/hydra.slice/memory.max":                         "1073741824\n",
				"sys/fs/cgroup/hydra.slice/hydra-scheduler.service/memory.max": "max\n",
			},
			want: 1073741824, from: "/sys/fs/cgroup/hydra.slice/memory.max",
		},
		{
			name: "container with a cgroup namespace (v2)",
			files: map[string]string{
				"proc/self/cgroup":         "0::/\n",
				"sys/fs/cgroup/memory.max": "268435456\n",
			},
			want: 268435456, from: "/sys/fs/cgroup/memory.max",
		},
		{
			name: "container listing host paths (v1)",
			files: map[string]string{
				"proc/self/cgroup":                           "12:cpu,cpuacct:/docker/abc\n4:memory:/docker/abc\n",
				"sys/fs/cgroup/memory/memory.limit_in_bytes": "268435456\n",
			},
			want: 268435456, from: "/sys/fs/cgroup/memory/memory.limit_in_bytes",
		},
		{
			name: "no limit",
			files: map[string]string{
				"proc/self/cgroup": "0::/user.slice/session-1.scope\n",
				"sys/fs/cgroup/user.slice/session-1.scope/memory.max": "max\n",
			},
		},
		{name: "no cgroup files", files: map[string]string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fsys := fstest.MapFS{}
			for name, data := range tc.files {
				fsys[name] = &fstest.MapFile{Data: []byte(data)}
			}
			got, from := cgroupMemoryLimit(fsys)
			if got != tc.want || from != tc.from {
				t.Fatalf("got %d from %q, want %d from %q", got, from, tc.want, tc.from)
			}
		})
	}
}
