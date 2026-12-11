package db

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/datastax/go-cassandra-native-protocol/primitive"
	"github.com/stretchr/testify/require"

	"github.com/pbonard/cassandra-room/internal/cluster"
)

func eventNode(ip string, status string, tokens ...int64) *cluster.Node {
	return &cluster.Node{Addr: ip + ":7000", NativeAddr: ip, NativePort: 9042, Status: status, Tokens: tokens}
}

func inet(ip string) *primitive.Inet {
	return &primitive.Inet{Addr: net.ParseIP(ip).To4(), Port: 9042}
}

// TestTopologyChanges: the ring changes announced between two metadata
// versions, as TCM's ClientNotificationListener derives them from node
// states.
func TestTopologyChanges(t *testing.T) {
	type nodes = map[string]*cluster.Node
	changes := func(old, next nodes) []string {
		var out []string
		for _, c := range topologyChanges(&Schema{Nodes: old}, &Schema{Nodes: next}) {
			out = append(out, fmt.Sprintf("%s %s %s", c.typ, c.hostID, c.addr.Addr))
		}
		return out
	}
	n := eventNode
	// Joining steps are not announced; entering the ring is.
	require.Empty(t, changes(nodes{}, nodes{"b": n("10.0.0.2", cluster.StatusRegistered)}))
	require.Empty(t, changes(nodes{"b": n("10.0.0.2", cluster.StatusRegistered)}, nodes{"b": n("10.0.0.2", cluster.StatusJoining, 1)}))
	require.Empty(t, changes(nodes{"b": n("10.0.0.2", cluster.StatusJoining, 1)}, nodes{"b": n("10.0.0.2", cluster.StatusMidJoin, 1)}))
	require.Equal(t, []string{"NEW_NODE b 10.0.0.2"},
		changes(nodes{"b": n("10.0.0.2", cluster.StatusMidJoin, 1)}, nodes{"b": n("10.0.0.2", cluster.StatusNormal, 1)}))
	// A node first seen in the ring (its join was missed) is new, even
	// when already leaving.
	require.Equal(t, []string{"NEW_NODE b 10.0.0.2"}, changes(nodes{}, nodes{"b": n("10.0.0.2", cluster.StatusLeaving, 1)}))
	// Leaving steps are not announced, nor a leave given up; leaving is.
	require.Empty(t, changes(nodes{"b": n("10.0.0.2", cluster.StatusNormal, 1)}, nodes{"b": n("10.0.0.2", cluster.StatusLeaving, 1)}))
	require.Empty(t, changes(nodes{"b": n("10.0.0.2", cluster.StatusLeaving, 1)}, nodes{"b": n("10.0.0.2", cluster.StatusNormal, 1)}))
	require.Equal(t, []string{"REMOVED_NODE b 10.0.0.2"},
		changes(nodes{"b": n("10.0.0.2", cluster.StatusMidLeave, 1)}, nodes{"b": n("10.0.0.2", cluster.StatusLeft, 1)}))
	require.Equal(t, []string{"REMOVED_NODE b 10.0.0.2"}, changes(nodes{"b": n("10.0.0.2", cluster.StatusNormal, 1)}, nodes{}))
	// A join given up never entered the ring.
	require.Empty(t, changes(nodes{"b": n("10.0.0.2", cluster.StatusJoining, 1)}, nodes{"b": n("10.0.0.2", cluster.StatusLeft, 1)}))
	// New tokens: moved (in any order: the same tokens are no move).
	require.Equal(t, []string{"MOVED_NODE b 10.0.0.2"},
		changes(nodes{"b": n("10.0.0.2", cluster.StatusNormal, 1, 2)}, nodes{"b": n("10.0.0.2", cluster.StatusNormal, 1, 3)}))
	require.Empty(t, changes(nodes{"b": n("10.0.0.2", cluster.StatusNormal, 1, 2)}, nodes{"b": n("10.0.0.2", cluster.StatusNormal, 2, 1)}))
	// A new client address: removed at the old one, new at the new one.
	require.Equal(t, []string{"REMOVED_NODE b 10.0.0.2", "NEW_NODE b 10.0.0.9"},
		changes(nodes{"b": n("10.0.0.2", cluster.StatusNormal, 1)}, nodes{"b": n("10.0.0.9", cluster.StatusNormal, 1)}))
	// A replacement at the same address: the replaced node goes first.
	require.Equal(t, []string{"REMOVED_NODE b 10.0.0.2", "NEW_NODE a 10.0.0.2"},
		changes(nodes{"b": n("10.0.0.2", cluster.StatusNormal, 1), "a": n("10.0.0.2", cluster.StatusJoining, 1)},
			nodes{"b": n("10.0.0.2", cluster.StatusLeft, 1), "a": n("10.0.0.2", cluster.StatusNormal, 1)}))
	// A node removed while another joined at its address: when it is
	// finally gone, the address stays in the ring, so it is not removed.
	require.Empty(t, changes(nodes{"b": n("10.0.0.2", cluster.StatusMidLeave, 1), "a": n("10.0.0.2", cluster.StatusNormal, 2)},
		nodes{"b": n("10.0.0.2", cluster.StatusLeft, 1), "a": n("10.0.0.2", cluster.StatusNormal, 2)}))
}

// TestNodeEventRules: the events of successive metadata about other nodes
// (not in gossip here, so neither up nor serving clients).
func TestNodeEventRules(t *testing.T) {
	c := newTestCluster(t, 1)
	d := c.nodes[0]
	var mu sync.Mutex
	var got []string
	d.OnNodeEvent(func(ev message.Message) {
		mu.Lock()
		defer mu.Unlock()
		switch ev := ev.(type) {
		case *message.TopologyChangeEvent:
			got = append(got, fmt.Sprintf("%s %s", ev.ChangeType, ev.Address.Addr))
		case *message.StatusChangeEvent:
			got = append(got, fmt.Sprintf("%s %s", ev.ChangeType, ev.Address.Addr))
		}
	})
	type nodes = map[string]*cluster.Node
	self := d.local.HostID
	with := func(ns nodes) *Schema {
		s := &Schema{Nodes: nodes{self: d.schema.Load().Nodes[self]}}
		for id, n := range ns {
			n.HostID = id
			s.Nodes[id] = n
		}
		return s
	}
	// drain waits for the events queued so far and returns them.
	drain := func() []string {
		require.Eventually(t, func() bool {
			d.nodeEvents.mu.Lock()
			defer d.nodeEvents.mu.Unlock()
			return !d.nodeEvents.sending
		}, time.Second, time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		out := got
		got = nil
		return out
	}
	install := func(old, next *Schema) []string {
		drain()
		d.notifyTopologyChanges(old, next)
		return drain()
	}
	n := eventNode
	// New, but held (with its status) until it serves clients.
	s1 := with(nodes{"x": n("10.0.0.5", cluster.StatusNormal, 1)})
	require.Empty(t, install(with(nil), s1))
	// Every move is announced, also a second one with no status change in
	// between (a pending node aside).
	d.nodeEvents.mu.Lock()
	delete(d.nodeEvents.pendingJoin, "x")
	d.nodeEvents.mu.Unlock()
	s2 := with(nodes{"x": n("10.0.0.5", cluster.StatusNormal, 2)})
	s3 := with(nodes{"x": n("10.0.0.5", cluster.StatusNormal, 3)})
	require.Equal(t, []string{"MOVED_NODE 10.0.0.5", "DOWN 10.0.0.5"}, install(s1, s2))
	require.Equal(t, []string{"MOVED_NODE 10.0.0.5"}, install(s2, s3))
	// A status event keeps the last topology event: no second REMOVED.
	drain()
	d.nodeEvents.mu.Lock()
	d.topologyEventLocked("x", primitive.TopologyChangeTypeRemovedNode, inet("10.0.0.5"))
	d.statusEventLocked("x", primitive.StatusChangeTypeUp, inet("10.0.0.5"))
	d.nodeEvents.mu.Unlock()
	require.Equal(t, []string{"REMOVED_NODE 10.0.0.5", "UP 10.0.0.5"}, drain())
	require.Equal(t, primitive.TopologyChangeTypeRemovedNode, d.nodeEvents.last["x"].topology)
	// A node not yet announced new is not announced moved.
	y1 := with(nodes{"y": n("10.0.0.6", cluster.StatusNormal, 4)})
	y2 := with(nodes{"y": n("10.0.0.6", cluster.StatusNormal, 5)})
	require.Empty(t, install(with(nil), y1))
	require.Empty(t, install(y1, y2))
	_, pending := d.nodeEvents.pendingJoin["y"]
	require.True(t, pending)

	// A leaving node whose address a NORMAL node took has no status events
	// of its own, and is no peer.
	z := with(nodes{"a": n("10.0.0.7", cluster.StatusNormal, 6), "b": n("10.0.0.7", cluster.StatusMidLeave, 7)})
	d.setSchema(z)
	var peers []string
	for _, p := range d.proxy.peers() {
		peers = append(peers, p.HostID)
	}
	require.Equal(t, []string{"a"}, peers)
	require.Equal(t, []string{"DOWN 10.0.0.7"}, install(z, z))
}

// TestClusterNodeEvents: a node tells its clients of the nodes that come
// up and go down (alive and serving clients, or not), join the ring (once
// they serve clients) and leave it, each change once.
func TestClusterNodeEvents(t *testing.T) {
	c := newTestCluster(t, 2)
	events := make(chan message.Message, 100)
	c.nodes[0].OnNodeEvent(func(ev message.Message) { events <- ev })
	next := func() message.Message {
		t.Helper()
		select {
		case ev := <-events:
			return ev
		case <-time.After(10 * time.Second):
			t.Fatal("no event")
			return nil
		}
	}
	none := func() {
		t.Helper()
		select {
		case ev := <-events:
			t.Fatalf("unexpected event %v", ev)
		case <-time.After(500 * time.Millisecond):
		}
	}
	status := func(st primitive.StatusChangeType, ip string) message.Message {
		return &message.StatusChangeEvent{ChangeType: st, Address: inet(ip)}
	}
	topology := func(tc primitive.TopologyChangeType, ip string) message.Message {
		return &message.TopologyChangeEvent{ChangeType: tc, Address: inet(ip)}
	}

	// Node 0 does not announce itself. Node 1 joined after node 0 started:
	// it is announced, and up, once it serves clients.
	c.nodes[0].SetServing(true)
	none()
	c.nodes[1].SetServing(true)
	require.Equal(t, topology(primitive.TopologyChangeTypeNewNode, "127.0.0.2"), next())
	require.Equal(t, status(primitive.StatusChangeTypeUp, "127.0.0.2"), next())
	c.nodes[1].SetServing(true)
	none()

	// Node 2 joins the ring: announced once it serves clients.
	c.start(c.add())
	c.waitConverged()
	require.Eventually(t, func() bool {
		return ringMember(c.nodes[0].schema.Load().Nodes[c.nodes[2].local.HostID].Status)
	}, 10*time.Second, 10*time.Millisecond)
	none()
	c.nodes[2].SetServing(true)
	require.Equal(t, topology(primitive.TopologyChangeTypeNewNode, "127.0.0.3"), next())
	require.Equal(t, status(primitive.StatusChangeTypeUp, "127.0.0.3"), next())

	// It stops serving clients (draining), then serves them again.
	c.nodes[2].SetServing(false)
	require.Equal(t, status(primitive.StatusChangeTypeDown, "127.0.0.3"), next())
	c.nodes[2].SetServing(true)
	require.Equal(t, status(primitive.StatusChangeTypeUp, "127.0.0.3"), next())

	// It dies: down once the failure detector convicts it.
	c.stop(2)
	require.Equal(t, status(primitive.StatusChangeTypeDown, "127.0.0.3"), next())
	none()

	// Node 1 leaves the ring.
	require.NoError(t, c.nodes[1].Decommission())
	require.Equal(t, topology(primitive.TopologyChangeTypeRemovedNode, "127.0.0.2"), next())
	c.stop(1)
	none()
}
