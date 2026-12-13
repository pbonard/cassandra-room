package main

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestContainerMemoryLimit(t *testing.T) {
	files := func(m map[string]string) func(string) ([]byte, error) {
		return func(f string) ([]byte, error) {
			if v, ok := m[f]; ok {
				return []byte(v), nil
			}
			return nil, errors.New("no such file")
		}
	}
	require.Equal(t, int64(1<<30), containerMemoryLimit(files(map[string]string{"/sys/fs/cgroup/memory.max": "1073741824\n"})), "cgroup v2")
	require.Equal(t, int64(0), containerMemoryLimit(files(map[string]string{"/sys/fs/cgroup/memory.max": "max\n"})), "v2 unlimited")
	require.Equal(t, int64(512<<20), containerMemoryLimit(files(map[string]string{"/sys/fs/cgroup/memory/memory.limit_in_bytes": "536870912\n"})), "cgroup v1")
	require.Equal(t, int64(0), containerMemoryLimit(files(map[string]string{"/sys/fs/cgroup/memory/memory.limit_in_bytes": "9223372036854771712\n"})), "v1 unlimited")
	require.Equal(t, int64(0), containerMemoryLimit(files(nil)), "no cgroup")
	require.Equal(t, int64(0), containerMemoryLimit(files(map[string]string{"/sys/fs/cgroup/memory.max": "garbage"})))
	// Without a cgroup namespace: the process's own cgroup, not the root.
	require.Equal(t, int64(1<<30), containerMemoryLimit(files(map[string]string{
		"/proc/self/cgroup":                                   "0::/system.slice/room.service\n",
		"/sys/fs/cgroup/memory.max":                           "max\n",
		"/sys/fs/cgroup/system.slice/room.service/memory.max": "1073741824\n",
	})), "v2, host namespace")
	require.Equal(t, int64(512<<20), containerMemoryLimit(files(map[string]string{
		"/proc/self/cgroup": "12:cpu,cpuacct:/docker/abc\n4:memory:/docker/abc\n",
		"/sys/fs/cgroup/memory/docker/abc/memory.limit_in_bytes": "536870912\n",
	})), "v1, host namespace")
	require.Equal(t, int64(1<<30), containerMemoryLimit(files(map[string]string{
		"/proc/self/cgroup":         "0::/\n",
		"/sys/fs/cgroup/memory.max": "1073741824\n",
	})), "v2, own namespace")
	// A limit applies to everything below it, and is not copied there: the
	// smallest of the cgroup's and its ancestors'.
	require.Equal(t, int64(1<<30), containerMemoryLimit(files(map[string]string{
		"/proc/self/cgroup":                    "0::/init.scope\n",
		"/sys/fs/cgroup/init.scope/memory.max": "max\n",
		"/sys/fs/cgroup/memory.max":            "1073741824\n",
	})), "v2, own namespace, process in a child cgroup")
	require.Equal(t, int64(2<<30), containerMemoryLimit(files(map[string]string{
		"/proc/self/cgroup": "0::/room.slice/room.service\n",
		"/sys/fs/cgroup/room.slice/room.service/memory.max": "max\n",
		"/sys/fs/cgroup/room.slice/memory.max":              "2147483648\n",
	})), "v2, limited slice, unlimited unit")
	require.Equal(t, int64(256<<20), containerMemoryLimit(files(map[string]string{
		"/proc/self/cgroup": "0::/room.slice/room.service\n",
		"/sys/fs/cgroup/room.slice/room.service/memory.max": "4294967296\n",
		"/sys/fs/cgroup/room.slice/memory.max":              "268435456\n",
	})), "v2, a parent's lower limit")
	require.Equal(t, int64(512<<20), containerMemoryLimit(files(map[string]string{
		"/proc/self/cgroup": "4:memory:/kubepods/pod1/abc\n",
		"/sys/fs/cgroup/memory/kubepods/pod1/abc/memory.limit_in_bytes": "9223372036854771712\n",
		"/sys/fs/cgroup/memory/kubepods/pod1/memory.limit_in_bytes":     "536870912\n",
	})), "v1, the pod's limit")
}

func TestCgroupMemoryPaths(t *testing.T) {
	read := func(string) ([]byte, error) { return []byte("0::/a/b\n4:memory:/c\n2:cpu:/d\n"), nil }
	require.Equal(t, []string{
		"/sys/fs/cgroup/a/b/memory.max", "/sys/fs/cgroup/a/memory.max", "/sys/fs/cgroup/memory.max",
		"/sys/fs/cgroup/memory/c/memory.limit_in_bytes", "/sys/fs/cgroup/memory/memory.limit_in_bytes",
	}, cgroupMemoryPaths(read))
}

func TestAccordCacheBytes(t *testing.T) {
	for _, c := range []struct {
		v     string
		limit int64
		want  int64
	}{
		{"auto", 1 << 30, (1 << 30) / 10},
		{"0", 1 << 30, 0},
		{"64MiB", 0, 64 << 20},
		{"2GiB", 0, 2 << 30},
		{"512KiB", 0, 512 << 10},
		{"1048576", 0, 1 << 20},
	} {
		got, err := accordCacheBytes(c.v, c.limit)
		require.NoError(t, err, c.v)
		require.Equal(t, c.want, got, c.v)
	}
	for _, v := range []string{"lots", "-1", "1TB", "-1MiB", "9223372036854775807GiB"} {
		_, err := accordCacheBytes(v, 0)
		require.Error(t, err, v)
	}
	_, err := accordCacheBytes("-1MiB", 0)
	require.ErrorContains(t, err, `"-1MiB"`)
}
