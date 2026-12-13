package db

import (
	"github.com/pbonard/cassandra-room/internal/accord"
	"github.com/pbonard/cassandra-room/internal/cluster"
)

// Accord knows nodes by host id, as Cassandra's Accord knows them by their
// NodeId (AccordTopology.tcmIdToAccord), not by address: a node restarted
// at another address (a recreated pod's new IP) is still the replica the
// topologies of earlier epochs name, and reaches their quorums. A message
// goes to the node's current address, looked up when it is sent
// (AccordEndpointMapper), and one received is from the node gossiping at
// the address it came from.
//
// Before, the ids were addresses: transaction ids in the journal written
// then, and those made by nodes of that version during a rolling upgrade,
// still carry one. Canonical maps them to the host id of the node that had
// the address at the transaction's epoch, and the privileged coordinator
// path stays off while any node may still use addresses (accordPrivileged):
// such a node could not tell whether a privileged transaction's coordinator
// is one of its replicas.

// accordID is a node's Accord id.
func accordID(n *cluster.Node) accord.NodeID { return accord.NodeID(n.HostID) }

// accordSelf is this node's Accord id.
func (p *proxy) accordSelf() accord.NodeID { return accord.NodeID(p.d.local.HostID) }

// gossipOf returns the gossip state of the latest start of the node with a
// host id, if any.
func (p *proxy) gossipOf(hostID string) (cluster.EndpointState, bool) {
	var out cluster.EndpointState
	found := false
	for _, st := range p.g.States() {
		if st.HostID == hostID && (!found || st.Generation > out.Generation) {
			out, found = st, true
		}
	}
	return out, found
}

// accordAddr returns the internode address an Accord node is reached at:
// its own for this node (the metadata may still name the one it had before
// it restarted), the one its latest start gossips, else the metadata's. An
// id of the older form (an address) is mapped to its node first; one of no
// node known is used as the address it is.
func (p *proxy) accordAddr(id accord.NodeID) string {
	if id == p.accordSelf() {
		return p.self
	}
	host := string(p.accordCanonical(id, 0))
	if st, ok := p.gossipOf(host); ok {
		return st.Addr
	}
	if n := p.d.schema.Load().Nodes[host]; n != nil {
		return n.Addr
	}
	return string(id)
}

// accordIDAt returns the Accord id of the node sending from an internode
// address: the node gossiping there (the latest to start at it), else the
// metadata's node at it. A sender known by neither keeps its address as
// its id.
func (p *proxy) accordIDAt(addr string) accord.NodeID {
	if addr == p.self {
		return p.accordSelf()
	}
	var best cluster.EndpointState
	for _, st := range p.g.States() {
		if st.Addr == addr && st.HostID != "" && st.Generation >= best.Generation {
			best = st
		}
	}
	if best.HostID != "" {
		return accord.NodeID(best.HostID)
	}
	if n := p.d.schema.Load().nodeByAddr(addr); n != nil {
		return accordID(n)
	}
	return accord.NodeID(addr)
}

// accordCanonical returns the host id for an Accord id (Config.Canonical):
// a host id as it is; an address (an id of the older form) mapped to the
// node that had it at epoch (0: now), from the metadata snapshots and log
// entries this node keeps, then the current metadata and gossip. An
// address no node is known to have had stays as it is.
func (p *proxy) accordCanonical(id accord.NodeID, epoch int64) accord.NodeID {
	s := p.d.schema.Load()
	if id == "" || s.Nodes[string(id)] != nil {
		return id
	}
	if _, ok := p.gossipOf(string(id)); ok {
		return id
	}
	addr := string(id)
	if epoch > 0 {
		if h := p.d.hostAtAddr(addr, epoch); h != "" {
			return accord.NodeID(h)
		}
	}
	if n := s.nodeByAddr(addr); n != nil {
		return accordID(n)
	}
	for _, st := range p.g.States() {
		if st.Addr == addr && st.HostID != "" {
			return accord.NodeID(st.HostID)
		}
	}
	if h := p.d.hostAtAddr(addr, 0); h != "" {
		return accord.NodeID(h)
	}
	return id
}

// hostAtAddr returns the host id of the node that had an internode address
// at an epoch (0: the latest to have it), from the address history (the
// metadata log entries kept at startup, then each metadata installed): ""
// if none is known to have had it by then. It takes no lock but the
// history's: Accord calls it while a metadata change may wait for Accord.
func (d *DB) hostAtAddr(addr string, epoch int64) string {
	h := &d.schemas
	h.mu.Lock()
	defer h.mu.Unlock()
	for i := len(h.addrs) - 1; i >= 0; i-- {
		if r := h.addrs[i]; r.Addr == addr && (epoch == 0 || r.Epoch <= epoch) {
			return r.Host
		}
	}
	return ""
}

// accordPrivileged reports whether this node may coordinate with the
// privileged coordinator path (Config.Privileged): only once every node of
// the metadata that has not left gossips that it knows Accord nodes by host
// id. A node of an older version, which knows them by address, would not
// recognise a privileged transaction's coordinator among its replicas, and
// would judge its fast path with the wrong quorum when it recovers it.
func (p *proxy) accordPrivileged() bool {
	for _, n := range p.d.schema.Load().Nodes {
		if n.Status == cluster.StatusLeft || n.HostID == p.d.local.HostID {
			continue
		}
		if st, ok := p.gossipOf(n.HostID); !ok || !st.AccordHostIDs {
			return false
		}
	}
	return true
}
