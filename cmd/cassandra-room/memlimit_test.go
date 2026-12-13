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
	for _, v := range []string{"lots", "-1", "1TB"} {
		_, err := accordCacheBytes(v, 0)
		require.Error(t, err, v)
	}
}
