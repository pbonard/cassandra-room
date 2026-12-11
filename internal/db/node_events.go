package db

import (
	"net"
	"slices"
	"sync"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/datastax/go-cassandra-native-protocol/primitive"

	"github.com/pbonard/cassandra-room/internal/cluster"
)

// Topology and status events (the native protocol's TOPOLOGY_CHANGE and
// STATUS_CHANGE), as Cassandra's Server.EventNotifier and TCM's
// ClientNotificationListener send them, so that drivers add a node that
// joined, drop one that left, refresh their token map after a move, and
// reconnect to a node that came back without waiting for their own
// reconnection schedule:
//
//   - NEW_NODE, REMOVED_NODE and MOVED_NODE come from the cluster metadata
//     each node installs: a node entering the ring (NORMAL, or straight
//     to LEAVING when the step was missed), leaving it (LEFT), or whose
//     tokens or client address changed;
//   - UP and DOWN come from gossip: a ring member is up when it is alive
//     and accepts client connections (EndpointState.Serving, Cassandra's
//     RPC_READY), down otherwise. A node's own status is not announced.
//
// As in Cassandra, NEW_NODE waits until the node is up and serving
// clients (a driver told earlier would fail to connect to it), an event
// repeating the last one sent about a node is not sent again, and an
// event about another node whose client address is this node's own is
// not sent (CASSANDRA-10052). Events are about client (native) addresses
// and are delivered in the order they happen.

// ringMember reports whether a node with this status is in the ring as
// drivers see it.
func ringMember(status string) bool {
	return status == cluster.StatusNormal || status == cluster.StatusLeaving || status == cluster.StatusMidLeave
}

// lastNodeEvent is the last event sent about a node (Server.LatestEvent).
type lastNodeEvent struct {
	status   primitive.StatusChangeType
	topology primitive.TopologyChangeType
}

type nodeEvents struct {
	mu sync.Mutex
	f  func(message.Message)
	// last is the last event sent about each node, by host id.
	last map[string]lastNodeEvent
	// pendingJoin holds the nodes that joined the ring but were not yet up
	// and serving clients, by host id, with the address to announce.
	pendingJoin map[string]*primitive.Inet
	// queue holds the events not yet delivered; sending is set while a
	// goroutine delivers them.
	queue   []message.Message
	sending bool
	// announced is the last metadata whose ring changes were announced:
	// status changes are those of its ring members, so that a node is not
	// announced up before it is announced new.
	announced *Schema
}

// OnNodeEvent sets the function told the topology and status changes this
// node sees (nil: none), one event at a time, in order, outside of any
// lock of the database.
func (d *DB) OnNodeEvent(f func(message.Message)) {
	d.nodeEvents.mu.Lock()
	d.nodeEvents.f = f
	d.nodeEvents.mu.Unlock()
}

// SetServing records whether this node accepts client connections, and
// tells the other nodes (which then announce it up or down to their
// clients). The native protocol server sets it as it starts and stops.
func (d *DB) SetServing(serving bool) {
	if d.proxy == nil {
		return
	}
	g := d.proxy.g
	if g.Local().Serving != serving {
		g.Update(func(s *cluster.EndpointState) { s.Serving = serving })
		// Tell every node now rather than at the next gossip rounds: a node
		// that stops serving is usually about to stop, and its gossip with it.
		if serving {
			go g.Announce()
		} else {
			g.Announce()
		}
	}
	d.refreshNodeStatus()
}

// nodeServing reports whether a node is up and serving clients, as its
// own gossip state says (not that of another node at its address), and is
// not being replaced.
func (d *DB) nodeServing(n *cluster.Node) bool {
	return !d.proxy.replacedNode(n) && d.proxy.g.Serving(n.Addr, n.HostID)
}

// shadowed reports whether a ring member's client address is also that of
// another, NORMAL, ring member (a node that joined at the address of one
// still being removed): events are about addresses, which are the other
// node's.
func shadowed(s *Schema, id string, n *cluster.Node) bool {
	if n.Status == cluster.StatusNormal {
		return false
	}
	addr := nativeInet(n)
	for oid, o := range s.Nodes {
		if oid != id && o.Status == cluster.StatusNormal && (o.Addr == n.Addr || sameInet(addr, nativeInet(o))) {
			return true
		}
	}
	return false
}

// addressStaysInRing reports whether a node other than id has the client
// address addr in the ring both in old and in next: drivers keep knowing
// that address. (A node replacing id at its address in this very change is
// not one: drivers are told id left, then the replacement joined.)
func addressStaysInRing(old, next *Schema, id string, addr *primitive.Inet) bool {
	for oid, o := range next.Nodes {
		if oid == id || !ringMember(o.Status) || !sameInet(addr, nativeInet(o)) {
			continue
		}
		if p := old.Nodes[oid]; p != nil && ringMember(p.Status) && sameInet(addr, nativeInet(p)) {
			return true
		}
	}
	return false
}

// nativeInet is the client address of a node, or nil if it has none.
func nativeInet(n *cluster.Node) *primitive.Inet {
	ip := net.ParseIP(n.NativeAddr)
	if ip == nil || ip.IsUnspecified() || n.NativePort <= 0 {
		return nil
	}
	if v4 := ip.To4(); v4 != nil {
		ip = v4
	}
	return &primitive.Inet{Addr: ip, Port: int32(n.NativePort)}
}

func sameInet(a, b *primitive.Inet) bool {
	return a != nil && b != nil && a.Port == b.Port && a.Addr.Equal(b.Addr)
}

func sameTokens(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

// topologyChange is the change a node went through from prev to next
// (either nil if the node is not in that metadata), and the addresses to
// announce it at: a node whose client address changed is removed at the
// old one and added at the new one.
type topologyChange struct {
	hostID string
	typ    primitive.TopologyChangeType
	addr   *primitive.Inet
}

func topologyChanges(old, next *Schema) []topologyChange {
	var removed, added, moved []topologyChange
	for id, pn := range old.Nodes {
		nn := next.Nodes[id]
		pm := ringMember(pn.Status)
		nm := nn != nil && ringMember(nn.Status)
		switch {
		case pm && !nm:
			removed = append(removed, topologyChange{id, primitive.TopologyChangeTypeRemovedNode, nativeInet(pn)})
		case pm && nm && !sameInet(nativeInet(pn), nativeInet(nn)):
			removed = append(removed, topologyChange{id, primitive.TopologyChangeTypeRemovedNode, nativeInet(pn)})
			added = append(added, topologyChange{id, primitive.TopologyChangeTypeNewNode, nativeInet(nn)})
		case pm && nm && !sameTokens(pn.Tokens, nn.Tokens):
			moved = append(moved, topologyChange{id, primitive.TopologyChangeTypeMovedNode, nativeInet(nn)})
		}
	}
	for id, nn := range next.Nodes {
		if pn := old.Nodes[id]; ringMember(nn.Status) && (pn == nil || !ringMember(pn.Status)) {
			added = append(added, topologyChange{id, primitive.TopologyChangeTypeNewNode, nativeInet(nn)})
		}
	}
	// Removals first: a node replacing another at the same address is
	// announced after the one it replaces is gone. Host ids order the rest.
	// A node leaving an address another ring member already has (it was
	// being removed while a new node joined there) is not announced
	// removed: drivers would drop the address, which is still in the ring.
	removed = slices.DeleteFunc(removed, func(c topologyChange) bool { return addressStaysInRing(old, next, c.hostID, c.addr) })
	for _, l := range [][]topologyChange{removed, added, moved} {
		slices.SortFunc(l, func(a, b topologyChange) int {
			if a.hostID < b.hostID {
				return -1
			}
			if a.hostID > b.hostID {
				return 1
			}
			return 0
		})
	}
	return slices.Concat(removed, added, moved)
}

// notifyTopologyChanges announces the ring changes from old to next, the
// metadata this node just installed.
func (d *DB) notifyTopologyChanges(old, next *Schema) {
	if d.proxy == nil {
		return
	}
	e := &d.nodeEvents
	e.mu.Lock()
	defer e.mu.Unlock()
	e.announced = next
	if old == nil {
		return
	}
	for _, c := range topologyChanges(old, next) {
		if c.addr == nil {
			continue
		}
		switch c.typ {
		case primitive.TopologyChangeTypeNewNode:
			if !d.nodeServing(next.Nodes[c.hostID]) {
				// This node's own join is not held back (Cassandra announces
				// it too): its clients, once it serves them, find it in the
				// ring.
				if c.hostID == d.local.HostID {
					continue
				}
				if e.pendingJoin == nil {
					e.pendingJoin = map[string]*primitive.Inet{}
				}
				e.pendingJoin[c.hostID] = c.addr
				continue
			}
		case primitive.TopologyChangeTypeMovedNode:
			if _, ok := e.pendingJoin[c.hostID]; ok {
				continue // announced new, with its tokens, once it serves clients
			}
		case primitive.TopologyChangeTypeRemovedNode:
			delete(e.pendingJoin, c.hostID)
		}
		d.topologyEventLocked(c.hostID, c.typ, c.addr)
	}
	d.refreshNodeStatusLocked(next)
}

// refreshNodeStatus announces the ring members that came up or went down,
// and the pending joins of those now serving clients. It runs on each
// gossip change.
func (d *DB) refreshNodeStatus() {
	if d.proxy == nil {
		return
	}
	e := &d.nodeEvents
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.announced != nil {
		d.refreshNodeStatusLocked(e.announced)
	}
}

// initNodeEvents sets the metadata whose ring members are those whose status
// is announced, before gossip starts calling refreshNodeStatus: until then
// metadata installed is not yet announced.
func (d *DB) initNodeEvents() {
	e := &d.nodeEvents
	e.mu.Lock()
	if e.announced == nil {
		e.announced = d.schema.Load()
	}
	e.mu.Unlock()
}

func (d *DB) refreshNodeStatusLocked(s *Schema) {
	e := &d.nodeEvents
	ids := make([]string, 0, len(s.Nodes))
	for id, n := range s.Nodes {
		if ringMember(n.Status) && !shadowed(s, id, n) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		n := s.Nodes[id]
		addr := nativeInet(n)
		if addr == nil {
			continue
		}
		up := d.nodeServing(n)
		if pending, ok := e.pendingJoin[id]; ok {
			if !up {
				continue
			}
			delete(e.pendingJoin, id)
			d.topologyEventLocked(id, primitive.TopologyChangeTypeNewNode, pending)
		}
		if id == d.local.HostID {
			continue
		}
		st := primitive.StatusChangeTypeDown
		if up {
			st = primitive.StatusChangeTypeUp
		}
		d.statusEventLocked(id, st, addr)
	}
}

// topologyEventLocked sends a topology event about a node unless it
// repeats the last one (LatestEvent.forTopologyChange). A node removed is
// forgotten: if it comes back, it is announced again. Moves are always
// sent: each comes from tokens that changed in the metadata, and a driver
// that missed the second one would keep the first move's token map.
func (d *DB) topologyEventLocked(hostID string, t primitive.TopologyChangeType, addr *primitive.Inet) {
	e := &d.nodeEvents
	last, ok := e.last[hostID]
	if ok && last.topology == t && t != primitive.TopologyChangeTypeMovedNode {
		return
	}
	if t == primitive.TopologyChangeTypeRemovedNode {
		last.status = ""
	}
	last.topology = t
	d.setLastLocked(hostID, last)
	d.sendNodeEventLocked(hostID, addr, &message.TopologyChangeEvent{ChangeType: t, Address: addr})
}

// statusEventLocked sends a status event about a node unless it repeats
// the last one (LatestEvent.forStatusChange).
func (d *DB) statusEventLocked(hostID string, st primitive.StatusChangeType, addr *primitive.Inet) {
	e := &d.nodeEvents
	last, ok := e.last[hostID]
	if ok && last.status == st {
		return
	}
	last.status = st // the last topology event stays: it is still the last
	d.setLastLocked(hostID, last)
	d.sendNodeEventLocked(hostID, addr, &message.StatusChangeEvent{ChangeType: st, Address: addr})
}

func (d *DB) setLastLocked(hostID string, l lastNodeEvent) {
	e := &d.nodeEvents
	if e.last == nil {
		e.last = map[string]lastNodeEvent{}
	}
	e.last[hostID] = l
}

// sendNodeEventLocked queues an event about a node for delivery. An event
// about another node at this node's own client address is not sent
// (CASSANDRA-10052: a peer left at rpc_address localhost).
func (d *DB) sendNodeEventLocked(hostID string, addr *primitive.Inet, ev message.Message) {
	e := &d.nodeEvents
	if e.f == nil {
		return
	}
	if hostID != d.local.HostID {
		if self := d.schema.Load().Nodes[d.local.HostID]; self != nil && sameInet(addr, nativeInet(self)) {
			return
		}
	}
	e.queue = append(e.queue, ev)
	if e.sending {
		return
	}
	e.sending = true
	go d.deliverNodeEvents()
}

// deliverNodeEvents delivers the queued events in order, until none is left.
func (d *DB) deliverNodeEvents() {
	e := &d.nodeEvents
	for {
		e.mu.Lock()
		if len(e.queue) == 0 || e.f == nil {
			e.queue, e.sending = nil, false
			e.mu.Unlock()
			return
		}
		ev, f := e.queue[0], e.f
		e.queue = e.queue[1:]
		e.mu.Unlock()
		f(ev)
	}
}
