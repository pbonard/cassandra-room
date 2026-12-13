package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/pbonard/cassandra-room/internal/accord"
	"github.com/pbonard/cassandra-room/internal/cluster"
	"github.com/pbonard/cassandra-room/internal/storage/lsm"
)

// Topology changes: bootstrap (BootStrapper, RangeStreamer), decommission
// (StorageService.decommission) and repair (RepairJob with Merkle trees).

// keyRangesOf turns a ring range (start, end] into key ranges [lo, hi),
// two when it wraps; nil bounds are open.
func keyRangesOf(start, end int64) [][2][]byte {
	lo := func(t int64) []byte {
		if t == math.MaxInt64 {
			return nil
		}
		return appendToken(nil, t+1)
	}
	hi := func(t int64) []byte {
		if t == math.MaxInt64 {
			return nil
		}
		return appendToken(nil, t+1)
	}
	if start < end {
		return [][2][]byte{{lo(start), hi(end)}}
	}
	// Wrapping (or the whole ring): (start, max] and [min, end].
	out := [][2][]byte{{nil, hi(end)}}
	if start != math.MaxInt64 {
		out = append(out, [2][]byte{lo(start), nil})
	}
	return out
}

// userTables returns the tables of non-system keyspaces.
func (d *DB) userTables() []*Table {
	var out []*Table
	for _, k := range d.schema.Load().Keyspaces {
		if k.virtual {
			continue
		}
		for _, t := range k.Tables {
			out = append(out, t)
		}
	}
	return out
}

func containsAddr(nodes []*cluster.Node, addr string) bool {
	return slices.ContainsFunc(nodes, func(n *cluster.Node) bool { return n.Addr == addr })
}

// bootstrap streams to this joining node the ranges it will own, from
// their current replicas, then rebuilds its local indexes.
func (p *proxy) bootstrap() error {
	cur := p.ring.Load()
	// Accord's bootstrap: a sync point over the ranges it will own in every
	// table, applied at every
	// current replica, before streaming. The data streamed then holds every
	// transaction before it (later ones reach this node as a pending
	// replica), and this node does not wait for the earlier ones it never
	// saw.
	// It must succeed (else the join fails, and can be retried), except
	// where a range has no live quorum (a replica being replaced at RF 2):
	// no Accord transaction can commit there meanwhile, and this node
	// fetches the earlier transactions it does not know before using them.
	// The data is streamed only from replicas that applied it (one behind
	// the epoch, or cut off, may not have: it could still apply an earlier
	// transaction after its data left).
	// applied, when set, are the nodes the point applied at: the only
	// sources whose data holds every transaction before it.
	var applied func(*cluster.Node) bool
	if p.accord != nil && !cur.Empty() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		at, err := p.accord.Bootstrap(ctx, p.accordOwnedRanges(cluster.NewFutureRing(nodeList(p.d.schema.Load())), false))
		cancel()
		switch {
		case errors.Is(err, accord.ErrUnavailable):
		case err != nil:
			return fmt.Errorf("db: bootstrap: Accord sync point: %w", err)
		case at != nil:
			applied = func(n *cluster.Node) bool { return slices.Contains(at, accordID(n)) }
		}
	}
	future := cluster.NewFutureRing(nodeList(p.d.schema.Load()))
	for _, t := range p.d.userTables() {
		k := p.d.schema.Load().Keyspaces[t.Keyspace]
		for _, r := range future.Ranges() {
			if !containsAddr(future.Replicas(k.Replication, r[1]), p.self) {
				continue
			}
			// Every current replica is a possible source, the ones known
			// to be up first: a joining node's membership view may not
			// know yet who is alive, and skipping a range would lose data.
			var srcs []*cluster.Node
			for _, n := range cur.Replicas(k.Replication, r[1]) {
				if n.Addr != p.self && !p.replacedNode(n) && (applied == nil || applied(n)) {
					srcs = append(srcs, n)
				}
			}
			if len(srcs) == 0 && applied != nil {
				return fmt.Errorf("db: bootstrap: no replica of range (%d, %d] applied the Accord sync point", r[0], r[1])
			}
			slices.SortStableFunc(srcs, func(a, b *cluster.Node) int {
				ua, ub := p.up(a), p.up(b)
				switch {
				case ua && !ub:
					return -1
				case ub && !ua:
					return 1
				}
				return 0
			})
			var errs []error
			done := len(srcs) == 0
			for _, src := range srcs {
				err := func() error {
					for _, kr := range keyRangesOf(r[0], r[1]) {
						unit := progressUnit(t.Storage, kr[0], kr[1])
						if p.d.progress().done("bootstrap", unit) {
							continue // streamed before an interruption
						}
						if h := p.d.streamHook; h != nil {
							if err := h("bootstrap", unit); err != nil {
								return err
							}
						}
						if _, err := p.streamBetween(src.Addr, p.self, t.Storage, kr[0], kr[1]); err != nil {
							return err
						}
						if err := p.d.progress().mark("bootstrap", unit); err != nil {
							return err
						}
					}
					return nil
				}()
				if err == nil {
					done = true
					break
				}
				errs = append(errs, fmt.Errorf("%s: %w", src.Addr, err))
			}
			if !done {
				return fmt.Errorf("db: bootstrap streaming of range (%d, %d]: %w", r[0], r[1], errors.Join(errs...))
			}
		}
	}
	return nil
}

// movingRings are the old and future placements of the range movements
// in progress.
type movingRings struct{ old, future *cluster.Ring }

// pendingReplicas are the nodes a write must also reach, beyond the read
// replicas (current): while ranges move, the write placement is the old
// owners and the future ones together (see cluster's placements), so a
// read at any step of the movement meets a write at any neighbouring one.
func (p *proxy) pendingReplicas(k *Keyspace, token int64, current []*cluster.Node) []*cluster.Node {
	return p.pendingIn(p.place.Load(), k, token, current)
}

// pendingIn is pendingReplicas in the placements pl.
func (p *proxy) pendingIn(pl *placement, k *Keyspace, token int64, current []*cluster.Node) []*cluster.Node {
	m := pl.moving
	if m == nil {
		return nil
	}
	var out []*cluster.Node
	for _, ring := range []*cluster.Ring{m.old, m.future} {
		for _, n := range ring.Replicas(k.Replication, token) {
			// By host id: a replacement may reuse the dead node's address.
			has := func(c *cluster.Node) bool { return c.HostID == n.HostID }
			if !slices.ContainsFunc(current, has) && !slices.ContainsFunc(out, has) {
				out = append(out, n)
			}
		}
	}
	return out
}

// leaveTargetsDown lists the nodes that would take over this node's ranges
// in s (where this node is leaving) and are down.
func (p *proxy) leaveTargetsDown(s *Schema) []string {
	cur := p.ring.Load()
	future := cluster.NewFutureRing(nodeList(s))
	mine := movedBy(s, p.d.local.HostID)
	down := map[string]bool{}
	for _, t := range p.d.userTables() {
		k := p.d.schema.Load().Keyspaces[t.Keyspace]
		if k == nil {
			continue
		}
		for _, r := range cur.Ranges() {
			if !containsAddr(cur.Replicas(k.Replication, r[1]), p.self) || !mine(k.Name, r[0], r[1]) {
				continue
			}
			for _, n := range future.Replicas(k.Replication, r[1]) {
				if n.Addr != p.self && !containsAddr(cur.Replicas(k.Replication, r[1]), n.Addr) && !p.g.IsAlive(n.Addr) {
					down[n.Addr] = true
				}
			}
		}
	}
	out := make([]string, 0, len(down))
	for a := range down {
		out = append(out, a)
	}
	slices.Sort(out)
	return out
}

// Decommission streams this node's data to the nodes that take over its
// ranges and leaves the ring.
func (d *DB) Decommission() error {
	p := d.proxy
	if p == nil {
		return errors.New("db: not a cluster node")
	}
	if slices.Contains(p.cmsMembers(), p.self) {
		return errors.New("db: a member of the cluster metadata service cannot be decommissioned")
	}
	cur := d.schema.Load()
	if cur.Nodes[d.local.HostID].Status == cluster.StatusNormal {
		// A new leave (an earlier one may have been cancelled: what it
		// streamed then misses the writes since).
		if err := d.progress().clear("decommission"); err != nil {
			return err
		}
	}
	leaving := cur.clone()
	if n := leaving.Nodes[d.local.HostID]; n.Status == cluster.StatusNormal {
		n.Status = cluster.StatusLeaving
	}
	if err := movementConflict(leaving, d.local.HostID); err != nil {
		return err
	}
	// Like StorageService.decommission, refuse to leave fewer nodes than a
	// keyspace's replication factor (counting the other nodes leaving).
	if err := leavesReplication(leaving); err != nil {
		return err
	}
	// Every node taking over a range must be up to receive it: leaving
	// without streaming to one would leave it without the range's data
	// (and, with one replica, lose it). StorageService.unbootstrap fails
	// the same way.
	if down := p.leaveTargetsDown(leaving); len(down) > 0 {
		return fmt.Errorf("db: nodes taking over this node's ranges are down: %s; bring them up (or remove them) first", strings.Join(down, ", "))
	}
	if d.schema.Load().Nodes[d.local.HostID].Status != cluster.StatusMidLeave {
		if err := p.unbootstrap(); err != nil {
			return err
		}
	}
	// FinishLeave once no read uses the placements before MidLeave.
	if err := p.progressBarrier(d.local.HostID); err != nil {
		return err
	}
	p.replayHints()
	if err := p.setStatus("FINISH_LEAVE", cluster.StatusLeft); err != nil {
		return err
	}
	return d.progress().clear("decommission")
}

// leavesReplication checks that the nodes that remain once the leaving
// nodes of s have left are at least each keyspace's replication factor
// (per data center under NetworkTopologyStrategy).
func leavesReplication(s *Schema) error {
	remaining := map[string]int{}
	left := 0
	for _, n := range cluster.NewFutureRing(nodeList(s)).Nodes() {
		remaining[n.DataCenter]++
		left++
	}
	for _, k := range s.Keyspaces {
		if k.virtual {
			continue
		}
		total, perDC := cluster.ReplicationFactor(k.Replication)
		if len(perDC) == 0 && left < total {
			return fmt.Errorf("db: not enough live nodes to maintain replication factor %d of keyspace %s; reduce it first", total, k.Name)
		}
		for dc, rf := range perDC {
			if remaining[dc] < rf {
				return fmt.Errorf("db: not enough live nodes in %s to maintain replication factor %d of keyspace %s; reduce it first", dc, rf, k.Name)
			}
		}
	}
	return nil
}

// movedBy returns whether the movement of a node in s moves part of a
// range (start, end] of a keyspace (see movementRanges): a movement
// streams only its own ranges, not those another one in progress moves.
func movedBy(s *Schema, hostID string) func(ks string, start, end int64) bool {
	mine := movementRangesOf(s, hostID, false, "")[hostID]
	return func(ks string, start, end int64) bool {
		for tok := range mine[ks] {
			if containsToken(start, end, tok) {
				return true
			}
		}
		return false
	}
}

// unbootstrap starts this node's leave (PrepareLeave), streams its ranges
// to the nodes taking them over once every node writes to them too, then
// moves reads to them (MidLeave).
func (p *proxy) unbootstrap() error {
	d := p.d
	if err := p.startMovement("PREPARE_LEAVE", d.local.HostID, cluster.StatusLeaving); err != nil {
		return err
	}
	if err := p.progressBarrier(d.local.HostID); err != nil {
		return err
	}
	cur := p.ring.Load()
	future := cluster.NewFutureRing(nodeList(d.schema.Load()))
	// Accord: a sync point this node applies before streaming, so that the
	// data streamed holds every transaction before it (later ones reach
	// the nodes taking over as pending replicas); they learn it once they
	// have the data, and then do not wait for the earlier ones.
	handoff, applied, err := p.accordHandoff(p.gainedAccordRanges(cur, future, func(reps []*cluster.Node) bool { return containsAddr(reps, p.self) }))
	if err != nil {
		return fmt.Errorf("db: decommission: %w", err)
	}
	if !applied(p.d.local.HostID) {
		return errors.New("db: decommission: the Accord sync point did not apply here before streaming; retry")
	}
	mine := movedBy(d.schema.Load(), d.local.HostID)
	for _, t := range d.userTables() {
		k := d.schema.Load().Keyspaces[t.Keyspace]
		for _, r := range cur.Ranges() {
			if !containsAddr(cur.Replicas(k.Replication, r[1]), p.self) || !mine(k.Name, r[0], r[1]) {
				continue
			}
			for _, n := range future.Replicas(k.Replication, r[1]) {
				if containsAddr(cur.Replicas(k.Replication, r[1]), n.Addr) {
					continue
				}
				if !p.g.IsAlive(n.Addr) {
					// Still leaving: a retry resumes where this stopped.
					return fmt.Errorf("db: decommission: %s, which takes over a range, is down; retry once it is up", n.Addr)
				}
				for _, kr := range keyRangesOf(r[0], r[1]) {
					unit := n.HostID + "/" + progressUnit(t.Storage, kr[0], kr[1])
					if d.progress().done("decommission", unit) {
						continue
					}
					if _, err := p.streamBetween(p.self, n.Addr, t.Storage, kr[0], kr[1]); err != nil {
						return fmt.Errorf("db: decommission streaming to %s: %w", n.Addr, err)
					}
					if err := d.progress().mark("decommission", unit); err != nil {
						return err
					}
				}
			}
		}
	}
	handoff()
	return p.setStatus("MID_LEAVE", cluster.StatusMidLeave)
}

// ---- repair ----

const repairDepth = 10

// treeRequest is a VerbRepair request: a Merkle tree of a table's range
// (of an incremental session's pending set if Session is set), or a step
// of an incremental session (Op).
type treeRequest struct {
	Table       uint64
	First, Last uint64
	Op          string            `json:",omitempty"` // prepare, promise, finalize, fail, status
	Session     string            `json:",omitempty"`
	Tables      []repairTableSpec `json:",omitempty"` // prepare
	RepairedAt  int64             `json:",omitempty"` // promise, finalize
	// Of a prepare: the session's coordinator and participants.
	Coordinator  string   `json:",omitempty"`
	Participants []string `json:",omitempty"`
	// Set asks for the tree of a repair set alone (a preview): repaired
	// or unrepaired.
	Set string `json:",omitempty"`
}

func (p *proxy) handleRepair(ctx context.Context, _ string, payload []byte) ([]byte, error) {
	var r treeRequest
	if err := json.Unmarshal(payload, &r); err != nil {
		return nil, err
	}
	if r.Op != "" {
		return p.handleRepairStep(&r)
	}
	m, err := p.localSetTree(r.Session, r.Set, lsm.TableID(r.Table), lsm.TokenRange{First: r.First, Last: r.Last})
	if err != nil {
		return nil, err
	}
	return json.Marshal(m.Leaves)
}

// localTree returns this node's tree of a table's range: of all its data,
// or of an incremental session's pending set.
func (p *proxy) localTree(session string, id lsm.TableID, tr lsm.TokenRange) (*lsm.MerkleTree, error) {
	return p.localSetTree(session, "", id, tr)
}

// localSetTree is localTree, or with set the tree of a repair set alone.
func (p *proxy) localSetTree(session, set string, id lsm.TableID, tr lsm.TokenRange) (*lsm.MerkleTree, error) {
	lt, err := p.d.engine.Table(id)
	if err != nil {
		return nil, err
	}
	if set != "" {
		return lt.SetMerkleTree(set, tr, repairDepth)
	}
	if session == "" {
		return lt.MerkleTree(tr, repairDepth)
	}
	if err := p.touchRepair(session); err != nil {
		return nil, err
	}
	return lt.PendingMerkleTree(session, tr, repairDepth)
}

// RepairStats summarise a repair.
type RepairStats struct {
	Ranges     int   `json:"ranges"`
	Mismatches int   `json:"mismatches"`
	Streamed   int64 `json:"streamed"` // bytes
	// Of an incremental repair: the session, and the bytes of unrepaired
	// data its replicas validated (their pending sets).
	Session   string `json:"session,omitempty"`
	Validated int64  `json:"validated,omitempty"`
	// Repaired is whether the session marked its data repaired: not if
	// it failed, or was forced without some replicas.
	Repaired bool `json:"repaired,omitempty"`
	// Skipped are the replicas a forced repair or a preview left out,
	// being down.
	Skipped []string `json:"skipped,omitempty"`
	// Deferred are the replicas the finalize did not reach: they finalize
	// once they reach the others.
	Deferred []string `json:"deferred,omitempty"`
	// Preview is the preview's kind: Mismatches then counts the ranges
	// that differ, and nothing was streamed.
	Preview string `json:"preview,omitempty"`
}

// Repair synchronizes this node's ranges of a keyspace's tables (all user
// keyspaces if empty) with the other replicas: each side builds a Merkle
// tree of every range, and the leaves that differ are streamed both ways
// (nodetool repair).
func (d *DB) Repair(keyspace string) (RepairStats, error) {
	return d.repair(keyspace, "", nil)
}

// RepairRange repairs the part of the token range (start, end] this node
// replicates, for one table of a keyspace (or all its tables if table is
// empty): a segment of a scheduled repair (Reaper's subrange repair). start
// may be greater than end (a range wrapping around the ring).
func (d *DB) RepairRange(keyspace, table string, start, end int64) (RepairStats, error) {
	if keyspace == "" {
		return RepairStats{}, errors.New("db: a range repair needs a keyspace")
	}
	segment := tokenRangesOf(start, end)
	return d.repair(keyspace, table, segment)
}

// repair synchronizes this node's ranges of the tables, restricted to the
// token ranges of segment (all of them if nil).
func (d *DB) repair(keyspace, table string, segment []lsm.TokenRange) (RepairStats, error) {
	var st RepairStats
	p := d.proxy
	if p == nil {
		return st, errors.New("db: not a cluster node")
	}
	ring := p.ring.Load()
	found := false
	for _, t := range d.userTables() {
		if keyspace != "" && t.Keyspace != keyspace || table != "" && t.Name != table {
			continue
		}
		found = true
		k := d.schema.Load().Keyspaces[t.Keyspace]
		lt, err := d.engine.Table(t.Storage)
		if err != nil {
			continue
		}
		for _, r := range ring.Ranges() {
			reps := ring.Replicas(k.Replication, r[1])
			if !containsAddr(reps, p.self) {
				continue
			}
			for _, tr := range intersectTokenRanges(tokenRangesOf(r[0], r[1]), segment) {
				st.Ranges++
				mine, err := lt.MerkleTree(tr, repairDepth)
				if err != nil {
					return st, err
				}
				for _, peer := range reps {
					if peer.Addr == p.self || !p.g.IsAlive(peer.Addr) {
						continue
					}
					req, _ := json.Marshal(treeRequest{Table: uint64(t.Storage), First: tr.First, Last: tr.Last})
					ctx, cancel := context.WithTimeout(context.Background(), p.opts.ReadTimeout*4)
					b, err := p.m.Request(ctx, peer.Addr, cluster.VerbRepair, req)
					cancel()
					if err != nil {
						return st, fmt.Errorf("db: repair tree from %s: %w", peer.Addr, err)
					}
					theirs := &lsm.MerkleTree{Range: tr, Depth: repairDepth}
					if err := json.Unmarshal(b, &theirs.Leaves); err != nil {
						return st, err
					}
					diff, err := mine.Diff(theirs)
					if err != nil {
						return st, err
					}
					for _, dr := range diff {
						st.Mismatches++
						lo, hi := dr.Bounds()
						n, err := p.streamBetween(peer.Addr, p.self, t.Storage, lo, hi)
						if err != nil {
							return st, err
						}
						m, err := p.streamBetween(p.self, peer.Addr, t.Storage, lo, hi)
						if err != nil {
							return st, err
						}
						st.Streamed += n + m
					}
				}
			}
		}
	}
	if !found && (keyspace != "" || table != "") {
		return st, fmt.Errorf("db: no table %s.%s to repair", keyspace, table)
	}
	return st, nil
}

// intersectTokenRanges returns the parts of ranges within segment (all of
// ranges if segment is nil).
func intersectTokenRanges(ranges, segment []lsm.TokenRange) []lsm.TokenRange {
	if segment == nil {
		return ranges
	}
	var out []lsm.TokenRange
	for _, r := range ranges {
		for _, s := range segment {
			if first, last := max(r.First, s.First), min(r.Last, s.Last); first <= last {
				out = append(out, lsm.TokenRange{First: first, Last: last})
			}
		}
	}
	return out
}

// tokenRangesOf converts a ring range (start, end] to the engine's token
// ranges (unsigned, both ends inclusive).
func tokenRangesOf(start, end int64) []lsm.TokenRange {
	u := func(t int64) uint64 { return uint64(t) ^ (1 << 63) }
	if start < end {
		return []lsm.TokenRange{{First: u(start + 1), Last: u(end)}}
	}
	out := []lsm.TokenRange{{First: u(math.MinInt64), Last: u(end)}}
	if start != math.MaxInt64 {
		out = append(out, lsm.TokenRange{First: u(start + 1), Last: u(math.MaxInt64)})
	}
	return out
}

// Cleanup removes the data of ranges this node no longer replicates
// (nodetool cleanup), for one keyspace or all: after nodes join, the old
// replicas of their ranges keep the data until cleaned. Like
// CompactionManager.performCleanup it refuses while ranges are moving.
// It returns the number of tables cleaned.
func (d *DB) Cleanup(keyspace string) (int, error) {
	p := d.proxy
	if p == nil {
		return 0, nil // a single node owns everything
	}
	s := d.schema.Load()
	for _, n := range s.Nodes {
		if cluster.Moving(n.Status) {
			return 0, fmt.Errorf("db: node %s is %s: cleanup must wait until ranges stop moving", n.Addr, n.Status)
		}
	}
	ring := p.ring.Load()
	cleaned := 0
	for _, t := range d.userTables() {
		if keyspace != "" && t.Keyspace != keyspace {
			continue
		}
		k := s.Keyspaces[t.Keyspace]
		owned := map[int64]bool{} // by range end
		keep := func(tok int64) bool {
			end, _ := ring.RangeEnd(tok)
			o, ok := owned[end]
			if !ok {
				o = containsAddr(ring.Replicas(k.Replication, tok), p.self)
				owned[end] = o
			}
			return o
		}
		lt, err := d.engine.Table(t.Storage)
		if err != nil {
			return cleaned, err
		}
		// An sstable needs rewriting only if its token span touches a range
		// this node does not replicate.
		segs := p.tokenSegments()
		dirty := func(smallest, largest []byte) bool {
			if len(smallest) < 8 || len(largest) < 8 {
				return true
			}
			lo, hi := tokenOf(smallest), tokenOf(largest)
			for _, sg := range segs {
				if sg[1] >= lo && (sg[0] < hi || sg[0] == math.MinInt64) && !keep(sg[1]) {
					return true
				}
			}
			return false
		}
		if err := lt.Cleanup(func(key []byte) bool { return keep(tokenOf(key)) }, dirty); err != nil {
			return cleaned, err
		}
		cleaned++
	}
	return cleaned, nil
}

// CancelMovement gives up the range movement of a node (TCM's
// CancelInProgressSequence).
//
// A join (or replacement) of a node gone for good: its ranges stay with
// their owners and it is LEFT. From JOINING one commit does it: reads
// never moved to the node. From MID_JOIN the steps are undone in turn, as
// they were made: back to JOINING (reads return to the old owners; writes
// still reach both), a progress barrier, then LEFT. A node being replaced
// stays NORMAL, to be replaced again.
//
// A leave (a decommission, or a removenode), of a live or dead node, from
// any node: the node stays. From LEAVING one commit makes it NORMAL again
// (reads never left it); from MID_LEAVE it is first LEAVING again (reads
// return to it, writes still reach the nodes that were to take over), and
// NORMAL after a progress barrier. A decommission still running fails at
// its next step; one started again streams everything again.
func (d *DB) CancelMovement(target string) error {
	p := d.proxy
	if p == nil {
		return errors.New("db: not a cluster node")
	}
	n, err := findNode(d.schema.Load(), target, func(m *cluster.Node) bool { return cluster.Moving(m.Status) })
	if err != nil {
		return err
	}
	switch n.Status {
	case cluster.StatusLeaving, cluster.StatusMidLeave:
		return p.cancelLeave(n)
	case cluster.StatusJoining, cluster.StatusMidJoin:
	default:
		return fmt.Errorf("db: node %s is %s: no movement to cancel", target, n.Status)
	}
	switch {
	case n.HostID == d.local.HostID:
		return errors.New("db: a node cannot cancel its own join")
	case p.g.IsAlive(n.Addr):
		return fmt.Errorf("db: node %s is alive; stop it first", target)
	}
	if n.Status == cluster.StatusMidJoin {
		if err := p.setNodeStatus("CANCEL_MID_JOIN", n.HostID, cluster.StatusJoining); err != nil {
			return err
		}
		// LEFT once no read uses the placements of MID_JOIN, which read
		// from the node: until then writes still reach it.
		if err := p.progressBarrier(n.HostID, n.HostID); err != nil {
			return err
		}
	}
	_, err = d.change("CANCEL_JOIN", func(next *Schema) (message.Message, bool, error) {
		m := next.Nodes[n.HostID]
		if m == nil || m.Status != cluster.StatusJoining {
			return nil, false, nil
		}
		m.Status, m.Replaces = cluster.StatusLeft, ""
		next.logDetail = fmt.Sprintf("%s %s join cancelled", m.HostID, m.Addr)
		return nil, true, nil
	})
	return err
}

// cancelLeave undoes the steps of a node's leave (see CancelMovement).
func (p *proxy) cancelLeave(n *cluster.Node) error {
	if n.Status == cluster.StatusMidLeave {
		if err := p.setNodeStatus("CANCEL_MID_LEAVE", n.HostID, cluster.StatusLeaving); err != nil {
			return err
		}
		// NORMAL once no read uses the placements of MID_LEAVE, which do
		// not read from the node: until then writes still reach the nodes
		// that were to take over.
		if err := p.progressBarrier(n.HostID); err != nil {
			return err
		}
	}
	return p.setNodeStatus("CANCEL_LEAVE", n.HostID, cluster.StatusNormal)
}

// findNode returns the node of s, not LEFT, that target names: its host
// id, or else its address. A replacement may reuse the address of the
// node it replaces, so of several nodes on the address the one prefer
// selects is taken, and if that does not single one out, the host id is
// asked for.
func findNode(s *Schema, target string, prefer func(*cluster.Node) bool) (*cluster.Node, error) {
	var byAddr []*cluster.Node
	for _, n := range s.Nodes {
		if n.Status == cluster.StatusLeft {
			continue
		}
		if n.HostID == target {
			return n, nil
		}
		if n.Addr == target {
			byAddr = append(byAddr, n)
		}
	}
	if len(byAddr) > 1 {
		byAddr = slices.DeleteFunc(byAddr, func(n *cluster.Node) bool { return !prefer(n) })
	}
	switch len(byAddr) {
	case 0:
		return nil, fmt.Errorf("db: no node %s in the cluster", target)
	case 1:
		return byAddr[0], nil
	}
	slices.SortFunc(byAddr, func(a, b *cluster.Node) int { return strings.Compare(a.HostID, b.HostID) })
	var ids []string
	for _, n := range byAddr {
		ids = append(ids, n.HostID+" ("+n.Status+")")
	}
	return nil, fmt.Errorf("db: several nodes have address %s (%s): name one by its host id", target, strings.Join(ids, ", "))
}

// RemoveNode removes a dead node from the cluster (nodetool removenode):
// it is marked LEAVING, the nodes that become replicas of its ranges get
// their data from the surviving replicas, then it is LEFT.
func (d *DB) RemoveNode(target string) error {
	p := d.proxy
	if p == nil {
		return errors.New("db: not a cluster node")
	}
	// Of a node and its replacement on the same address, the one not
	// joining (removing a joiner is refused below).
	dead, err := findNode(d.schema.Load(), target, func(n *cluster.Node) bool {
		return n.Status != cluster.StatusJoining && n.Status != cluster.StatusMidJoin
	})
	if err != nil {
		return err
	}
	switch {
	case dead.HostID == d.local.HostID:
		return errors.New("db: a node cannot remove itself; use decommission")
	case p.g.IsAlive(dead.Addr):
		return fmt.Errorf("db: node %s is alive; decommission it instead", target)
	case slices.Contains(p.cmsMembers(), dead.Addr):
		return fmt.Errorf("db: node %s is a member of the cluster metadata service; reconfigure it first", target)
	case dead.Status == cluster.StatusJoining || dead.Status == cluster.StatusMidJoin:
		// Removing it would make it LEAVING: an owner its ranges are read
		// from, though it never had their data.
		return fmt.Errorf("db: node %s is %s; cancel its join instead", target, dead.Status)
	}
	op := "removenode-" + dead.HostID
	if dead.Status == cluster.StatusNormal {
		// A new removal (an earlier one may have been cancelled).
		if err := d.progress().clear(op); err != nil {
			return err
		}
	}
	if dead.Status != cluster.StatusMidLeave {
		if err := p.removeRanges(dead, op); err != nil {
			return err
		}
	}
	// FinishRemove once no read uses the placements before MidRemove.
	if err := p.progressBarrier(dead.HostID); err != nil {
		return err
	}
	if err := p.setNodeStatus("FINISH_REMOVE", dead.HostID, cluster.StatusLeft); err != nil {
		return err
	}
	return d.progress().clear(op)
}

// removeRanges marks a dead node LEAVING (PrepareRemove), streams its
// ranges from the surviving replicas to the nodes taking them over once
// every node writes to those too, then moves reads to them (MidRemove).
func (p *proxy) removeRanges(dead *cluster.Node, op string) error {
	d := p.d
	if err := p.startMovement("PREPARE_REMOVE", dead.HostID, cluster.StatusLeaving); err != nil {
		return err
	}
	if err := p.progressBarrier(dead.HostID); err != nil {
		return err
	}
	cur := p.ring.Load()
	future := cluster.NewFutureRing(nodeList(d.schema.Load()))
	// Accord, as for a decommission. The data is streamed from a live
	// replica of each range that applied the sync point.
	handoff, applied, err := p.accordHandoff(p.gainedAccordRanges(cur, future, func(reps []*cluster.Node) bool {
		return slices.ContainsFunc(reps, func(n *cluster.Node) bool { return n.HostID == dead.HostID })
	}))
	if err != nil {
		return fmt.Errorf("db: %s: %w", op, err)
	}
	mine := movedBy(d.schema.Load(), dead.HostID)
	for _, t := range d.userTables() {
		k := d.schema.Load().Keyspaces[t.Keyspace]
		for _, r := range cur.Ranges() {
			reps := cur.Replicas(k.Replication, r[1])
			if !containsAddr(reps, dead.Addr) || !mine(k.Name, r[0], r[1]) {
				continue
			}
			var src *cluster.Node
			for _, n := range reps {
				if n.HostID != dead.HostID && p.up(n) && applied(n.HostID) {
					src = n
					break
				}
			}
			for _, n := range future.Replicas(k.Replication, r[1]) {
				if slices.ContainsFunc(reps, func(c *cluster.Node) bool { return c.HostID == n.HostID }) {
					continue
				}
				if src == nil {
					return fmt.Errorf("db: no live replica left for range (%d, %d] of %s", r[0], r[1], k.Name)
				}
				for _, kr := range keyRangesOf(r[0], r[1]) {
					unit := n.HostID + "/" + progressUnit(t.Storage, kr[0], kr[1])
					if d.progress().done(op, unit) {
						continue
					}
					if _, err := p.streamBetween(src.Addr, n.Addr, t.Storage, kr[0], kr[1]); err != nil {
						return fmt.Errorf("db: removenode streaming from %s to %s: %w", src.Addr, n.Addr, err)
					}
					if err := d.progress().mark(op, unit); err != nil {
						return err
					}
				}
			}
		}
	}
	handoff()
	return p.setNodeStatus("MID_REMOVE", dead.HostID, cluster.StatusMidLeave)
}

// ReconfigureCMS sets the members of the cluster metadata service (TCM's
// nodetool cms reconfigure): they must be normal, live nodes. As TCM's
// PrepareCMSReconfiguration and AdvanceCMSReconfiguration, the target is
// first committed to the metadata (CMSTarget), then the service moves one
// member at a time, additions first, each its own epoch: a node is brought
// up to date with the log before it joins, and every majority of the
// members before a step shares a node with every majority after it. The
// step that reaches the target clears it. An interrupted reconfiguration
// is recorded, so any node can finish it (ResumeCMSReconfiguration) or
// give it up (CancelCMSReconfiguration); another one is refused meanwhile.
func (d *DB) ReconfigureCMS(members []string) error {
	p := d.proxy
	if p == nil {
		return errors.New("db: not a cluster node")
	}
	if len(members) == 0 {
		return errors.New("db: the metadata service needs at least one member")
	}
	if err := d.checkCMSMembers(members); err != nil {
		return err
	}
	members = slices.Clone(members)
	slices.Sort(members)
	members = slices.Compact(members)
	// This node may itself be behind the log: catch up first, so that new
	// members are brought up to the service's epoch, not a stale one.
	p.cms.CatchUpFromMembers()
	_, err := d.change("PREPARE_CMS_RECONFIGURATION", func(n *Schema) (message.Message, bool, error) {
		if len(n.CMSTarget) > 0 {
			if slices.Equal(n.CMSTarget, members) {
				return nil, false, nil // resumed
			}
			return nil, false, fmt.Errorf("db: a reconfiguration of the metadata service to %s is in progress; resume or cancel it first", strings.Join(n.CMSTarget, ", "))
		}
		have := slices.Clone(p.membersOf(n))
		slices.Sort(have)
		if slices.Equal(have, members) {
			return nil, false, nil
		}
		n.CMSTarget = members
		n.logDetail = "target " + strings.Join(members, ",")
		return nil, true, nil
	})
	if err != nil {
		return err
	}
	return d.advanceCMS()
}

// ResumeCMSReconfiguration finishes the reconfiguration of the metadata
// service recorded in the metadata, from any node (TCM's nodetool cms
// reconfigure --resume). Nothing is in progress: nothing to do.
func (d *DB) ResumeCMSReconfiguration() error {
	p := d.proxy
	if p == nil {
		return errors.New("db: not a cluster node")
	}
	p.cms.CatchUpFromMembers()
	if t := d.schema.Load().CMSTarget; len(t) > 0 {
		if err := d.checkCMSMembers(t); err != nil {
			return fmt.Errorf("%w; cancel the reconfiguration to %s instead", err, strings.Join(t, ", "))
		}
	}
	return d.advanceCMS()
}

// CancelCMSReconfiguration gives up the reconfiguration of the metadata
// service in progress (TCM's nodetool cms reconfigure --cancel): the
// members stay those of the last step, each step being complete in itself.
func (d *DB) CancelCMSReconfiguration() error {
	p := d.proxy
	if p == nil {
		return errors.New("db: not a cluster node")
	}
	p.cms.CatchUpFromMembers()
	_, err := d.change("CANCEL_CMS_RECONFIGURATION", func(n *Schema) (message.Message, bool, error) {
		if len(n.CMSTarget) == 0 {
			return nil, false, nil
		}
		n.logDetail = "target " + strings.Join(n.CMSTarget, ",") + " cancelled"
		n.CMSTarget = nil
		return nil, true, nil
	})
	return err
}

// checkCMSMembers checks that members are live normal nodes.
func (d *DB) checkCMSMembers(members []string) error {
	s := d.schema.Load()
	for _, m := range members {
		ok := false
		for _, n := range s.Nodes {
			if n.Addr == m && n.Status == cluster.StatusNormal && d.proxy.up(n) {
				ok = true
			}
		}
		if !ok {
			return fmt.Errorf("db: %s is not a live normal node", m)
		}
	}
	return nil
}

// membersOf returns the metadata service's members recorded in s (the
// initial ones before any).
func (p *proxy) membersOf(s *Schema) []string {
	if len(s.CMS) == 0 {
		return p.initialCMS
	}
	return s.CMS
}

// advanceCMS takes the steps of the reconfiguration recorded in the
// metadata until its target is reached (AdvanceCMSReconfiguration).
func (d *DB) advanceCMS() error {
	p := d.proxy
	upToDate := func(m string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		epoch, err := p.cms.Sync(ctx, m)
		if err != nil {
			return fmt.Errorf("db: bringing %s up to date with the metadata log: %w", m, err)
		}
		if epoch < d.schema.Load().Epoch {
			return fmt.Errorf("db: %s is behind the metadata log (epoch %d)", m, epoch)
		}
		return nil
	}
	for {
		s := d.schema.Load()
		target := s.CMSTarget
		if len(target) == 0 {
			return nil
		}
		cur := slices.Clone(p.membersOf(s))
		slices.Sort(cur)
		step, next, ok := cmsStep(cur, target)
		if ok {
			switch step[0] {
			case '+':
				if err := upToDate(step[1:]); err != nil {
					return err
				}
			case '-':
				// The members that remain must know the log up to here (the
				// additions included) before one leaves: otherwise one could
				// be left alone, believing the old members still serve.
				for _, m := range next {
					if err := upToDate(m); err != nil {
						return err
					}
				}
			}
		}
		_, err := d.change("RECONFIGURE_CMS", func(n *Schema) (message.Message, bool, error) {
			have := slices.Clone(p.membersOf(n))
			slices.Sort(have)
			if !slices.Equal(n.CMSTarget, target) || !slices.Equal(have, cur) {
				return nil, false, errCMSConcurrent
			}
			if !ok { // the target was reached by a step that did not clear it
				n.CMSTarget = nil
				n.logDetail = "done"
				return nil, true, nil
			}
			n.CMS = next
			if slices.Equal(next, target) {
				n.CMSTarget = nil
			}
			n.logDetail = step
			return nil, true, nil
		})
		if errors.Is(err, errCMSConcurrent) {
			// Another node advanced it (resuming it too) or cancelled it:
			// carry on from what is recorded now.
			p.cms.CatchUpFromMembers()
			if s2 := d.schema.Load(); s2.Epoch == s.Epoch {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
	}
}

// errCMSConcurrent is a step of a reconfiguration of the metadata service
// planned on members another step changed.
var errCMSConcurrent = errors.New("db: the metadata service was reconfigured concurrently")

// cmsStep returns the next step from the members cur to want ("+addr" or
// "-addr") and the members after it, or false when there is none.
func cmsStep(cur, want []string) (string, []string, bool) {
	for _, m := range want {
		if !slices.Contains(cur, m) {
			next := append(slices.Clone(cur), m)
			slices.Sort(next)
			return "+" + m, next, true
		}
	}
	for i, m := range cur {
		if !slices.Contains(want, m) {
			return "-" + m, slices.Delete(slices.Clone(cur), i, i+1), true
		}
	}
	return "", nil, false
}

// errRangeMovement refuses to start a range movement that would move
// ranges another one in progress moves (TCM's locked ranges).
var errRangeMovement = errors.New("db: a range movement in progress moves some of the same ranges; retry once it is done")

// movementRanges returns, per moving node of s and keyspace, the ranges
// (by their end token, in the ring of every token involved) whose
// replicas its movement may change, whatever the steps of the other
// movements: TCM's locked ranges. Movements whose ranges are disjoint
// never change the same range's replicas, so each range sees the
// placements of a single movement at every step.
//
// A range's replicas depend only on the nodes of the tokens its replica
// walk visits. Those of the nodes certain to own their tokens throughout
// (NORMAL ones, and a node being replaced standing for its replacement if
// they share a rack) give the longest walk any combination of the
// movements' steps can take (fewer nodes, and the racks of every node,
// moving ones too, only make it longer): only a movement with a token in
// that walk may change the range. The walk of each combination of those
// candidates' steps is then run over the bound's tokens (movementSearch),
// and a candidate moves the range if switching its step changes the
// replicas in some combination: the ranges are exactly those a movement
// moves.
func movementRanges(s *Schema) map[string]map[string]map[int64]bool {
	return movementRangesOf(s, "", false, "")
}

// movementRangesOf is movementRanges, of one keyspace's ranges if
// keyspace is not empty, and of focus's ranges alone if focus is not
// empty: then the other movements' ranges are only those they share with
// focus (none unless others), which is all a conflict check needs, at a
// fraction of the cost.
func movementRangesOf(s *Schema, focus string, others bool, keyspace string) map[string]map[string]map[int64]bool {
	var moving []*cluster.Node
	replaced := map[string]*cluster.Node{} // by the replacing node
	for _, n := range s.Nodes {
		if cluster.Moving(n.Status) {
			moving = append(moving, n)
			if r := s.Nodes[n.Replaces]; n.Replaces != "" && r != nil {
				replaced[n.HostID] = r
			}
		}
	}
	byNode := map[string]map[string]map[int64]bool{}
	if len(moving) == 0 {
		return byNode
	}
	for _, n := range moving {
		byNode[n.HostID] = map[string]map[int64]bool{}
	}
	isMoving := map[string]bool{}
	for _, n := range moving {
		isMoving[n.HostID] = true
	}
	isReplaced := map[string]bool{}
	for _, r := range replaced {
		isReplaced[r.HostID] = true
	}
	racks := map[string]map[string]bool{}
	addRack := func(n *cluster.Node) {
		if racks[n.DataCenter] == nil {
			racks[n.DataCenter] = map[string]bool{}
		}
		racks[n.DataCenter][n.Rack] = true
	}
	var certain []cluster.Node
	var tokens []int64
	for _, n := range s.Nodes {
		if n.Status == cluster.StatusLeft {
			continue
		}
		if isMoving[n.HostID] || isReplaced[n.HostID] || n.Status == cluster.StatusNormal {
			addRack(n)
			tokens = append(tokens, n.Tokens...)
		}
		if n.Status == cluster.StatusNormal && !isMoving[n.HostID] && !isReplaced[n.HostID] {
			c := *n
			certain = append(certain, c)
		}
	}
	// One of a replaced node and its replacement owns the tokens
	// throughout: the replaced one stands for both, on the same rack.
	touched := map[string][]int64{} // a movement's tokens
	for _, n := range moving {
		touched[n.HostID] = n.Tokens
		if r := replaced[n.HostID]; r != nil {
			// Once each: a replacement usually takes the same tokens.
			t := append(slices.Clone(n.Tokens), r.Tokens...)
			slices.Sort(t)
			touched[n.HostID] = slices.Compact(t)
			if r.DataCenter == n.DataCenter && r.Rack == n.Rack && slices.Equal(r.Tokens, n.Tokens) {
				c := *r
				c.Status = cluster.StatusNormal
				certain = append(certain, c)
			}
		}
	}
	slices.Sort(tokens)
	tokens = slices.Compact(tokens)
	ring := cluster.NewRing(certain)
	// owner of each token among the movements (several: a replacement
	// shares its replaced node's tokens).
	movers := map[int64][]string{}
	for id, toks := range touched {
		for _, t := range toks {
			movers[t] = append(movers[t], id)
		}
	}
	ex := newMovementSearch(s, moving, replaced)
	var walk []int64
	// Keyspaces with the same replication move the same ranges: each
	// replication is placed once.
	byReplication := map[string]map[int64][]string{}
	for name, k := range s.Keyspaces {
		if k.virtual || len(k.Replication) == 0 || keyspace != "" && name != keyspace {
			continue
		}
		rk := replicationKey(k.Replication)
		moved, done := byReplication[rk]
		if !done {
			moved = map[int64][]string{}
			for i, tok := range tokens {
				end, ok := ring.ReplicaWalkEnd(k.Replication, tok, racks)
				// The walk's tokens: from tok clockwise to end (all if !ok).
				var cand []string
				walk = walk[:0]
				for j := 0; j < len(tokens); j++ {
					t := tokens[(i+j)%len(tokens)]
					walk = append(walk, t)
					for _, id := range movers[t] {
						if !slices.Contains(cand, id) {
							cand = append(cand, id)
						}
					}
					if ok && t == end {
						break
					}
					if ok && j > 0 && pastEnd(tok, end, t) {
						break
					}
				}
				if focus == "" {
					if ids := ex.moves(k.Replication, walk, cand); len(ids) > 0 {
						moved[tok] = ids
					}
					continue
				}
				// The others only where focus moves the range, and only
				// if asked.
				if !slices.Contains(cand, focus) || !ex.movesRange(k.Replication, walk, focus, cand) {
					continue
				}
				ids := []string{focus}
				for _, id := range cand {
					if others && id != focus && ex.movesRange(k.Replication, walk, id, cand) {
						ids = append(ids, id)
					}
				}
				moved[tok] = ids
			}
			byReplication[rk] = moved
		}
		for tok, ids := range moved {
			for _, id := range ids {
				m := byNode[id]
				if m[name] == nil {
					m[name] = map[int64]bool{}
				}
				m[name][tok] = true
			}
		}
	}
	return byNode
}

// replicationKey names replication options, whatever their order.
func replicationKey(r map[string]string) string {
	keys := slices.Sorted(maps.Keys(r))
	var b strings.Builder
	for _, k := range keys {
		b.WriteString(k)
		b.WriteByte(0)
		b.WriteString(r[k])
		b.WriteByte(1)
	}
	return b.String()
}

// movementSearchBudget bounds the owners one computation of the
// movements' ranges feeds its searches, so a conflict check, run in a
// metadata commit, takes bounded time (about a second): once it is spent,
// every candidate left is taken to move its range, which is safe. Walks
// end after a few nodes and searches share states, so only dozens of
// movements crowding the same ranges reach it (a var for tests).
var movementSearchBudget = 1 << 20

// movementSearch tells which of the movements with tokens in a range's
// walk bound actually change its replicas.
type movementSearch struct {
	// owner of each token among the nodes that are not moving.
	base map[int64]*cluster.Node
	// The node a movement places before and after its step (nil: none).
	states map[string][2]*cluster.Node
	// The movements placing a node at each token, at either step.
	movers map[int64][]string
	// racks of the nodes that are not moving, by data center.
	racks map[string]map[string]bool
	// budget left (movementSearchBudget).
	budget int
}

func newMovementSearch(s *Schema, moving []*cluster.Node, replaced map[string]*cluster.Node) *movementSearch {
	ms := &movementSearch{base: map[int64]*cluster.Node{}, states: map[string][2]*cluster.Node{},
		movers: map[int64][]string{}, racks: map[string]map[string]bool{}, budget: movementSearchBudget}
	normal := func(n *cluster.Node) *cluster.Node {
		c := *n
		c.Status = cluster.StatusNormal
		return &c
	}
	isMoving := map[string]bool{}
	for _, n := range moving {
		isMoving[n.HostID] = true
		var st [2]*cluster.Node
		switch n.Status {
		case cluster.StatusJoining, cluster.StatusMidJoin:
			if r := replaced[n.HostID]; r != nil {
				isMoving[r.HostID] = true
				st[0] = normal(r)
			}
			st[1] = normal(n)
		default:
			st[0] = normal(n)
		}
		ms.states[n.HostID] = st
		for _, sn := range st {
			if sn == nil {
				continue
			}
			for _, t := range sn.Tokens {
				if !slices.Contains(ms.movers[t], n.HostID) {
					ms.movers[t] = append(ms.movers[t], n.HostID)
				}
			}
		}
	}
	for _, n := range s.Nodes {
		if n.Status == cluster.StatusNormal && !isMoving[n.HostID] {
			for _, t := range n.Tokens {
				ms.base[t] = n
			}
			if ms.racks[n.DataCenter] == nil {
				ms.racks[n.DataCenter] = map[string]bool{}
			}
			ms.racks[n.DataCenter][n.Rack] = true
		}
	}
	return ms
}

// moves returns the candidates (the movements with tokens in walk, the
// tokens of the range's walk bound in ring order) that change the
// range's replicas at some step, in some combination of the others'
// steps. The other movements are left out: a node past the walk's end is
// never visited, and a rack only such a node has would make the walk
// reach it, so they do not change the replicas.
func (ms *movementSearch) moves(replication map[string]string, walk []int64, cand []string) []string {
	var out []string
	for _, m := range cand {
		if ms.movesRange(replication, walk, m, cand) {
			out = append(out, m)
		}
	}
	return out
}

// movesRange tells whether movement m changes the replicas of the range
// whose walk bound is walk, for some steps of the other candidates. It
// walks the range twice in lockstep, with m before and after its step,
// and branches on another movement's step only where the walk meets one
// of its tokens: a branch ends once both walks are complete, or once
// they are in the same state with none of m's tokens left ahead, as the
// same owners then follow. NetworkTopologyStrategy counts the racks of
// the nodes placed, so the steps of movements bringing a rack the other
// nodes lack are chosen first.
func (ms *movementSearch) movesRange(replication map[string]string, walk []int64, m string, cand []string) bool {
	nts := strings.HasSuffix(replication["class"], "NetworkTopologyStrategy")
	newRack := func(n *cluster.Node) bool { return n != nil && !ms.racks[n.DataCenter][n.Rack] }
	var adders []string
	for _, id := range cand {
		if st := ms.states[id]; id != m && nts && (newRack(st[0]) || newRack(st[1])) {
			adders = append(adders, id)
		}
	}
	if len(adders) > 12 {
		return true
	}
	last := -1 // the last of m's tokens in the walk
	for i, t := range walk {
		if slices.Contains(ms.movers[t], m) {
			last = i
		}
	}
	// The last index of each candidate's tokens in the walk: a choice
	// matters only while some of its tokens are ahead.
	lastOf := map[string]int{}
	for i, t := range walk {
		for _, id := range ms.movers[t] {
			lastOf[id] = i
		}
	}
	if ms.budget < 0 {
		return true
	}
	for combo := range 1 << len(adders) {
		choice := map[string]int{}
		for k, id := range adders {
			choice[id] = combo >> k & 1
		}
		var sel [2]*cluster.ReplicaSelector
		for side := range sel {
			var racks map[string]map[string]bool
			if nts {
				racks = map[string]map[string]bool{}
				for dc, rs := range ms.racks {
					racks[dc] = maps.Clone(rs)
				}
				add := func(n *cluster.Node) {
					if n == nil {
						return
					}
					if racks[n.DataCenter] == nil {
						racks[n.DataCenter] = map[string]bool{}
					}
					racks[n.DataCenter][n.Rack] = true
				}
				for _, id := range adders {
					add(ms.states[id][choice[id]])
				}
				add(ms.states[m][side])
			}
			sel[side] = cluster.NewReplicaSelector(replication, racks)
		}
		b := &walkBranches{ms: ms, walk: walk, m: m, last: last, lastOf: lastOf, budget: &ms.budget, seen: map[string]bool{}}
		if b.differ(0, choice, sel) || ms.budget < 0 {
			return true
		}
	}
	return false
}

// walkBranches runs the lockstep walks of movesRange from one choice of
// the rack-bringing movements.
type walkBranches struct {
	ms     *movementSearch
	walk   []int64
	m      string
	last   int            // the last index of m's tokens
	lastOf map[string]int // the last index of each candidate's tokens
	budget *int
	// seen are the states already explored, none of which differ: the
	// index, both walks' states, and the choices still to matter. Two
	// branches reaching the same state see the same owners from there.
	seen map[string]bool
}

// differ continues the walks from walk[i], and reports whether they pick
// different replicas in some branch (or the budget ran out).
func (b *walkBranches) differ(i int, choice map[string]int, sel [2]*cluster.ReplicaSelector) bool {
	ms := b.ms
	for ; i < len(b.walk); i++ {
		if *b.budget--; *b.budget < 0 {
			return true
		}
		differ, same := cluster.PairState(sel[0], sel[1])
		if differ {
			return true
		}
		if sel[0].Done() && sel[1].Done() || i > b.last && same {
			return false
		}
		t := b.walk[i]
		for _, id := range ms.movers[t] {
			if _, ok := choice[id]; id == b.m || ok {
				continue
			}
			key := b.stateKey(i, cluster.PairKey(sel[0], sel[1]), choice)
			if b.seen[key] {
				return false
			}
			for c := range 2 {
				next := maps.Clone(choice)
				next[id] = c
				if b.differ(i, next, [2]*cluster.ReplicaSelector{sel[0].Clone(), sel[1].Clone()}) || *b.budget < 0 {
					return true
				}
			}
			b.seen[key] = true
			return false
		}
		for side := range sel {
			o := ms.base[t]
			for _, id := range ms.movers[t] {
				c := choice[id]
				if id == b.m {
					c = side
				}
				if n := ms.states[id][c]; o == nil && n != nil && slices.Contains(n.Tokens, t) {
					o = n
				}
			}
			if o != nil {
				sel[side].Add(o)
			}
		}
	}
	return replicaHosts(sel[0].Result()) != replicaHosts(sel[1].Result())
}

// stateKey names a branch's state at walk[i].
func (b *walkBranches) stateKey(i int, pair string, choice map[string]int) string {
	var ids []string
	for id := range choice {
		if b.lastOf[id] >= i {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	var s strings.Builder
	fmt.Fprintf(&s, "%d\x03%s\x03", i, pair)
	for _, id := range ids {
		fmt.Fprintf(&s, "%s=%d,", id, choice[id])
	}
	return s.String()
}

// replicaHosts names a replica set, in any order.
func replicaHosts(ns []*cluster.Node) string {
	hs := make([]string, len(ns))
	for i, n := range ns {
		hs[i] = n.HostID
	}
	slices.Sort(hs)
	return strings.Join(hs, ",")
}

// pastEnd reports whether token t, walking clockwise from start, is past
// end.
func pastEnd(start, end, t int64) bool {
	dist := func(x int64) uint64 { return uint64(x) - uint64(start) }
	return dist(t) > dist(end)
}

// replicationChangeConflict refuses to change a keyspace's replication
// while a range movement in progress moves ranges of the keyspace: it is
// checked on the metadata with the old replication and with the new one.
// The movement planned its streams and locked its ranges for the old
// placements, and the new ones could reach ranges another movement
// locked (Cassandra likewise refuses to alter the replication while nodes
// are joining or leaving). Movements elsewhere, such as in a data center
// the keyspace is not replicated to before or after, do not hold it up.
func replicationChangeConflict(s *Schema, keyspace string) error {
	for id, ranges := range movementRangesOf(s, "", false, keyspace) {
		if len(ranges[keyspace]) > 0 {
			n := s.Nodes[id]
			return configf("Cannot alter the replication of keyspace %s while node %s (%s) is %s and moves some of its ranges; retry once the range movement is done", keyspace, n.HostID, n.Addr, n.Status)
		}
	}
	return nil
}

// createKeyspaceConflict refuses to create a keyspace, in s, that the
// movements in progress could not all serve: two of them would move a
// same range of it (each range must see one movement's placements), or
// the leaves in progress would leave fewer nodes than its replication
// factor where there are enough now. A new keyspace has no data to
// stream, so otherwise it is created during movements, as in Cassandra.
func createKeyspaceConflict(s *Schema, keyspace string) error {
	byNode := movementRangesOf(s, "", false, keyspace)
	ids := slices.Sorted(maps.Keys(byNode))
	for i, a := range ids {
		for _, b := range ids[i+1:] {
			for tok := range byNode[a][keyspace] {
				if byNode[b][keyspace][tok] {
					return configf("Cannot create keyspace %s while nodes %s (%s) and %s (%s) are moving ranges it would share (the range ending at %d); retry once one of the movements is done",
						keyspace, a, s.Nodes[a].Status, b, s.Nodes[b].Status, tok)
				}
			}
		}
	}
	now, after := map[string]int{}, map[string]int{}
	nowAll, afterAll := 0, 0
	// Before the movements: a leave in MID_LEAVE, no longer read from,
	// still counts until it is done (it can be cancelled).
	for _, n := range cluster.NewOldRing(nodeList(s)).Nodes() {
		now[n.DataCenter]++
		nowAll++
	}
	for _, n := range cluster.NewFutureRing(nodeList(s)).Nodes() {
		after[n.DataCenter]++
		afterAll++
	}
	total, perDC := cluster.ReplicationFactor(s.Keyspaces[keyspace].Replication)
	if len(perDC) == 0 && nowAll >= total && afterAll < total {
		return configf("Cannot create keyspace %s with replication factor %d while nodes are leaving: %d would remain; retry once the leaves are done", keyspace, total, afterAll)
	}
	for dc, rf := range perDC {
		if now[dc] >= rf && after[dc] < rf {
			return configf("Cannot create keyspace %s with replication factor %d in %s while nodes are leaving it: %d would remain; retry once the leaves are done", keyspace, rf, dc, after[dc])
		}
	}
	return nil
}

// movementConflict returns errRangeMovement if, in next, the movement of
// node hostID moves a range another movement in progress moves too.
func movementConflict(next *Schema, hostID string) error {
	byNode := movementRangesOf(next, hostID, true, "")
	mine := byNode[hostID]
	for id, theirs := range byNode {
		if id == hostID {
			continue
		}
		for ks, toks := range mine {
			for tok := range toks {
				if theirs[ks][tok] {
					o := next.Nodes[id]
					return fmt.Errorf("%w (%s %s is %s; both move the range ending at %d of %s)", errRangeMovement, o.HostID, o.Addr, o.Status, tok, ks)
				}
			}
		}
	}
	return nil
}

// startMovement commits the first step of a range movement of a node
// (PrepareLeave's, PrepareRemove's): refused if another movement moves
// some of the same ranges.
func (p *proxy) startMovement(kind, hostID, status string) error {
	_, err := p.d.change(kind, func(next *Schema) (message.Message, bool, error) {
		n := next.Nodes[hostID]
		if n == nil || n.Status == status {
			return nil, false, nil
		}
		if n.Status != cluster.StatusNormal {
			return nil, false, fmt.Errorf("db: node %s %s is %s", n.HostID, n.Addr, n.Status)
		}
		n.Status = status
		if err := movementConflict(next, hostID); err != nil {
			return nil, false, err
		}
		if kind == "PREPARE_LEAVE" {
			// Checked again here: two leaves may have started meanwhile.
			if err := leavesReplication(next); err != nil {
				return nil, false, err
			}
		}
		next.logDetail = fmt.Sprintf("%s %s %s", n.HostID, n.Addr, status)
		return nil, true, nil
	})
	return err
}

// progressBarrier waits until the step just committed is known where it
// matters (TCM's ProgressBarrier): for every range whose owners change,
// enough of its old owners and of its new ones, in each data center, have
// reached this epoch, and finished the requests they admitted before it,
// that any quorum of them includes one. Those refuse requests planned
// with older placements (see fence.go), so a request planned before the
// step reaches no quorum, however late it arrives; a coordinator planning
// it again does so with this step's placements. So the placements of the
// requests that succeed are at most one step apart, and each step's read
// and write placements intersect at a quorum with its neighbours'.
//
// A node that does not answer is waited for, unless enough others did: a
// node cut off or paused, not only a crashed one, may come back.
//
// The ranges are those the movement of mover moves (see movementRanges):
// a step of one movement changes the placements of no other range, and
// does not wait for the replicas of ranges other movements move.
//
// abandoned are nodes a cancelled movement gives up (gone for good): they
// are not waited for, and a group needs at most its other hosts.
func (p *proxy) progressBarrier(mover string, abandoned ...string) error {
	s := p.d.schema.Load()
	epoch := s.Epoch
	groups := barrierGroups(s, mover, abandoned...)
	if len(groups) == 0 {
		return nil
	}
	byID := map[string]*cluster.Node{}
	for _, n := range s.Nodes {
		byID[n.HostID] = n
	}
	replaced := map[string]bool{}
	for _, n := range s.Nodes {
		if n.Replaces != "" {
			replaced[n.Replaces] = true // dead: its address may be its replacement's
		}
	}
	acked := map[string]bool{} // by host id
	met := func() bool {
		for _, g := range groups {
			n := 0
			for _, id := range g.hosts {
				if acked[id] {
					n++
				}
			}
			if n < g.need {
				return false
			}
		}
		return true
	}
	deadline := time.Now().Add(2 * time.Minute)
	for {
		// Ask every host of a group not met yet.
		type answer struct {
			id    string
			epoch int64
			err   error
		}
		asking := map[string]bool{}
		ch := make(chan answer, len(byID))
		for _, g := range groups {
			for _, id := range g.hosts {
				n := byID[id]
				if acked[id] || asking[id] || n == nil || replaced[id] {
					continue
				}
				asking[id] = true
				go func() {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					e, err := p.cms.Sync(ctx, n.Addr)
					ch <- answer{id, e, err}
				}()
			}
		}
		for range len(asking) {
			var a answer
			select {
			case a = <-ch:
			case <-p.stopCh:
				return errors.New("db: stopped")
			}
			if a.err == nil && a.epoch >= epoch {
				acked[a.id] = true
				if met() {
					return nil
				}
			}
		}
		if met() {
			return nil
		}
		if time.Now().After(deadline) {
			var missing []string
			for id, n := range byID {
				if !acked[id] && !replaced[id] && n.Status != cluster.StatusLeft {
					missing = append(missing, n.Addr)
				}
			}
			slices.Sort(missing)
			return fmt.Errorf("db: too few replicas of the moving ranges reached metadata epoch %d (not: %s)", epoch, strings.Join(missing, ", "))
		}
		select {
		case <-time.After(200 * time.Millisecond):
		case <-p.stopCh:
			return errors.New("db: stopped")
		}
	}
}

// barrierGroup is a set of a range's replicas (old or new owners, in a
// data center under NetworkTopologyStrategy) and how many of them must
// acknowledge a progress barrier: one more than may be left out of a
// quorum of them.
type barrierGroup struct {
	hosts []string
	need  int
}

// barrierGroups lists the groups of the ranges whose owners change, of
// those the movement of mover moves ("": every movement's).
func barrierGroups(s *Schema, mover string, abandoned ...string) []barrierGroup {
	mine := func(string, int64, int64) bool { return true }
	if mover != "" {
		mine = movedBy(s, mover)
	}
	nodes := nodeList(s)
	old, future := cluster.NewOldRing(nodes), cluster.NewFutureRing(nodes)
	var toks []int64
	for _, r := range []*cluster.Ring{old, future} {
		for _, rg := range r.Ranges() {
			toks = append(toks, rg[1])
		}
	}
	slices.Sort(toks)
	toks = slices.Compact(toks)
	seen := map[string]bool{}
	var out []barrierGroup
	for _, k := range s.Keyspaces {
		if k.virtual || len(k.Replication) == 0 {
			continue
		}
		total, perDC := cluster.ReplicationFactor(k.Replication)
		for i, tok := range toks {
			o, f := old.Replicas(k.Replication, tok), future.Replicas(k.Replication, tok)
			if sameHosts(o, f) || !mine(k.Name, toks[(i+len(toks)-1)%len(toks)], tok) {
				continue
			}
			for _, set := range [][]*cluster.Node{o, f} {
				byDC := map[string][]string{}
				for _, n := range set {
					dc := ""
					if len(perDC) > 0 {
						dc = n.DataCenter
					}
					byDC[dc] = append(byDC[dc], n.HostID)
				}
				for dc, hosts := range byDC {
					rf := total
					if len(perDC) > 0 {
						rf = perDC[dc]
					}
					need := len(hosts) - (rf/2 + 1) + 1
					if need <= 0 {
						continue // too few for a quorum: no quorum request succeeds
					}
					if len(abandoned) > 0 {
						hosts = slices.DeleteFunc(hosts, func(id string) bool { return slices.Contains(abandoned, id) })
						if need = min(need, len(hosts)); need == 0 {
							continue
						}
					}
					slices.Sort(hosts)
					key := fmt.Sprint(hosts, need)
					if !seen[key] {
						seen[key] = true
						out = append(out, barrierGroup{hosts: hosts, need: need})
					}
				}
			}
		}
	}
	return out
}

func sameHosts(a, b []*cluster.Node) bool {
	if len(a) != len(b) {
		return false
	}
	for _, n := range a {
		if !slices.ContainsFunc(b, func(m *cluster.Node) bool { return m.HostID == n.HostID }) {
			return false
		}
	}
	return true
}

// ownedRanges returns the ranges, (start, end], where self is a replica in
// any of rings, split at every ring's boundaries and merged where
// adjacent.
func ownedRanges(rings []*cluster.Ring, replication map[string]string, self string) [][2]int64 {
	var ends []int64
	for _, r := range rings {
		for _, rg := range r.Ranges() {
			ends = append(ends, rg[1])
		}
	}
	slices.Sort(ends)
	ends = slices.Compact(ends)
	var out [][2]int64
	for i, end := range ends {
		start := ends[(i+len(ends)-1)%len(ends)] // the first range wraps
		owned := false
		for _, r := range rings {
			if !r.Empty() && containsAddr(r.Replicas(replication, end), self) {
				owned = true
				break
			}
		}
		if !owned {
			continue
		}
		if n := len(out); n > 0 && out[n-1][1] == start {
			out[n-1][1] = end
			continue
		}
		out = append(out, [2]int64{start, end})
	}
	return out
}
