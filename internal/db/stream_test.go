package db

import (
	"context"
	"fmt"
	"testing"

	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

// streamedBytes is a node's count of streamed bytes, by direction and how.
func streamedBytes(d *DB, direction, how string) float64 {
	var m dto.Metric
	if err := d.metrics.streamed.WithLabelValues(direction, how).Write(&m); err != nil {
		panic(err)
	}
	return m.GetCounter().GetValue()
}

// localRows counts the keys of a table in a node's engine.
func engineKeys(t *testing.T, d *DB, ks, table string) int {
	t.Helper()
	lt, err := d.engine.Table(d.schema.Load().Keyspaces[ks].Tables[table].Storage)
	require.NoError(t, err)
	it, err := lt.NewIter(nil, nil)
	require.NoError(t, err)
	defer it.Close()
	n := 0
	for ok := it.First(); ok; ok = it.Next() {
		n++
	}
	require.NoError(t, it.Error())
	return n
}

// streamAll writes rows on node 0 alone (RF 1, its own ranges) and streams
// the whole table from node 0 to node 1.
func streamAll(t *testing.T, c *testCluster, rows int) int64 {
	c.ok(0, one, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	c.ok(0, one, "CREATE TABLE ks.kv (k int PRIMARY KEY, v text)")
	for i := 0; i < rows; i++ {
		c.ok(0, one, "INSERT INTO ks.kv (k, v) VALUES (?, ?)", i, fmt.Sprintf("value %d", i))
	}
	for _, d := range c.nodes {
		require.NoError(t, d.Flush())
	}
	want := engineKeys(t, c.nodes[0], "ks", "kv") + engineKeys(t, c.nodes[1], "ks", "kv")
	id := c.nodes[0].schema.Load().Keyspaces["ks"].Tables["kv"].Storage
	n, err := c.nodes[0].proxy.streamBetween(c.addrs[0], c.addrs[1], id, nil, nil)
	require.NoError(t, err)
	require.Positive(t, n)
	require.Equal(t, rows, engineKeys(t, c.nodes[1], "ks", "kv"), "node 1 has every row")
	require.LessOrEqual(t, want, rows)
	return n
}

// TestStreamZeroCopy checks that on disk, without TLS, streamed files go
// from file to socket and socket to file in the kernel (sendfile, splice)
// over a stream connection, not through messages.
func TestStreamZeroCopy(t *testing.T) {
	c := newTestClusterOnDisk(t, 2)
	n := streamAll(t, c, 300)
	require.Equal(t, float64(n), streamedBytes(c.nodes[0], "out", "sendfile"))
	require.Equal(t, float64(n), streamedBytes(c.nodes[1], "in", "splice"))
	require.Zero(t, streamedBytes(c.nodes[0], "out", "messages"))
	require.Zero(t, streamedBytes(c.nodes[1], "in", "messages"))
}

// TestStreamConnInMemory checks the stream connection with another file
// system (copied through user space), and the fallback to messages when
// there is no stream connection.
func TestStreamConnInMemory(t *testing.T) {
	c := newTestCluster(t, 2)
	n := streamAll(t, c, 200)
	require.Equal(t, float64(n), streamedBytes(c.nodes[0], "out", "copy"))
	require.Equal(t, float64(n), streamedBytes(c.nodes[1], "in", "copy"))
	require.Zero(t, streamedBytes(c.nodes[1], "in", "messages"))

	// Without a stream connection, in messages.
	c.nodes[0].proxy.testNoStreamConn.Store(true)
	id := c.nodes[0].schema.Load().Keyspaces["ks"].Tables["kv"].Storage
	m, err := c.nodes[0].proxy.streamBetween(c.addrs[1], c.addrs[0], id, nil, nil)
	require.NoError(t, err)
	require.Equal(t, float64(m), streamedBytes(c.nodes[0], "in", "messages"))
	require.Equal(t, 200, engineKeys(t, c.nodes[0], "ks", "kv"))
}

// TestStreamConnBadRequests checks that a stream connection refuses
// requests for files outside a session's directory, and stays usable.
func TestStreamConnBadRequests(t *testing.T) {
	c := newTestCluster(t, 2)
	sc, err := c.nodes[1].proxy.m.OpenStream(context.Background(), c.addrs[0])
	require.NoError(t, err)
	defer sc.Close()
	for _, name := range []string{"../schema.json", "", "a/b"} {
		err := c.nodes[1].proxy.receiveStreamed(sc, "abcd", "x", streamFile{Name: name, Size: 1})
		require.Error(t, err)
		require.NotErrorIs(t, err, errNoStream, "an error answer, not a broken connection")
	}
	err = c.nodes[1].proxy.receiveStreamed(sc, "abcd", "x", streamFile{Name: "missing", Size: 1})
	require.Error(t, err)
	require.NotErrorIs(t, err, errNoStream)
}
