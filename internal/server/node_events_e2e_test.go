package server

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"

	"github.com/pbonard/cassandra-room/internal/db"
)

// TestGocqlNodeEvents: gocql, connected to one node, learns from its
// TOPOLOGY_CHANGE and STATUS_CHANGE events of a node that joins, one that
// restarts serving clients (well before its own reconnection schedule,
// set to a minute here) and one that leaves.
func TestGocqlNodeEvents(t *testing.T) {
	lns, port, storage := clusterAddrs(t, 3)
	dbs := make([]*db.DB, 3)
	srvs := make([]*Server, 3)
	serve := func(i int, ln net.Listener) {
		srvs[i] = New(dbs[i])
		go func(srv *Server) { _ = srv.Serve(ln) }(srvs[i])
	}
	start := func(i int) {
		d, err := db.Open("db", db.Options{FS: vfs.NewMem(), Address: net.IPv4(127, 0, 0, byte(i+1)), Port: port,
			Cluster: &db.ClusterOptions{ListenAddress: storage[i], Seeds: []string{storage[0]}, NumTokens: 8,
				Membership: fastMembership()}})
		require.NoError(t, err)
		dbs[i] = d
		serve(i, lns[i])
	}
	t.Cleanup(func() {
		for i := range dbs {
			if srvs[i] != nil {
				_ = srvs[i].Shutdown(context.Background())
			}
			if dbs[i] != nil {
				_ = dbs[i].Close()
			}
		}
	})
	lns[2].Close() // node 2 starts later
	start(0)
	start(1)
	time.Sleep(500 * time.Millisecond) // gossip settles

	cfg := gocql.NewCluster("127.0.0.1")
	cfg.Port = port
	cfg.ProtoVersion = 4
	cfg.Timeout = 5 * time.Second
	cfg.ReconnectInterval = time.Minute
	cfg.ReconnectionPolicy = &gocql.ConstantReconnectionPolicy{MaxRetries: 1, Interval: time.Minute}
	s, err := cfg.CreateSession()
	require.NoError(t, err)
	defer s.Close()
	hosts := func() string {
		var up, down []string
		for _, h := range s.GetHosts() {
			if h.IsUp() {
				up = append(up, h.ConnectAddress().String())
			} else {
				down = append(down, h.ConnectAddress().String())
			}
		}
		return fmt.Sprintf("up %v down %v", sorted(up), sorted(down))
	}
	waitHosts := func(want, msg string, within time.Duration) {
		t.Helper()
		require.Eventually(t, func() bool { return hosts() == want }, within, 50*time.Millisecond, "%s: %s", msg, hosts())
	}
	waitHosts("up [127.0.0.1 127.0.0.2] down []", "two nodes", 10*time.Second)

	// Node 2 joins: NEW_NODE once it serves clients.
	l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.3:%d", port))
	require.NoError(t, err)
	lns[2] = l
	start(2)
	waitHosts("up [127.0.0.1 127.0.0.2 127.0.0.3] down []", "the new node is added", 10*time.Second)

	// Node 2 stops serving clients, then serves them again: UP brings the
	// driver back long before its minute-long reconnection schedule. (gocql
	// waits 10 s before acting on UP from versions it takes for older than
	// 2.2, which its check, minor >= 2, makes of 5.0 too.)
	require.NoError(t, srvs[2].Shutdown(context.Background()))
	waitHosts("up [127.0.0.1 127.0.0.2] down [127.0.0.3]", "the node is down", 10*time.Second)
	l, err = net.Listen("tcp", fmt.Sprintf("127.0.0.3:%d", port))
	require.NoError(t, err)
	serve(2, l)
	waitHosts("up [127.0.0.1 127.0.0.2 127.0.0.3] down []", "the node is up again", 20*time.Second)

	// Node 1 leaves the ring: REMOVED_NODE.
	require.NoError(t, dbs[1].Decommission())
	waitHosts("up [127.0.0.1 127.0.0.3] down []", "the node that left is removed", 10*time.Second)
}

func sorted(s []string) []string {
	out := append([]string(nil), s...)
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}
