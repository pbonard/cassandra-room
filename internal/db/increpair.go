package db

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/pbonard/cassandra-room/internal/cluster"
	"github.com/pbonard/cassandra-room/internal/storage/lsm"
)

// Incremental repair (nodetool repair without --full, Cassandra 4's
// consistent incremental repair). The coordinator opens a session on
// every replica of its ranges, all of which must be up:
//
//  1. prepare: each replica anticompacts (lsm.Table.PrepareRepair) the
//     unrepaired data of the ranges it shares with the coordinator into
//     the session's pending set. Writes after it stay unrepaired.
//  2. validate and stream: Merkle trees of the pending sets alone are
//     compared, and the differing ranges stream between pending sets: first
//     from every replica to the coordinator, then from the coordinator to
//     every replica. The pending sets change only by these streams, so
//     afterwards every replica's set holds the same data.
//  3. finalize: the pending sets become repaired (repairedAt is the
//     session's start), on every replica; if any step fails, the session
//     fails instead and the pending sets become unrepaired again, to be
//     repaired by a later session.
//
// A later session validates only what was written since, instead of every
// row: repaired data is never compared again. A replica releases (as
// failed) the sessions it holds when it restarts, and those unused for
// repairSessionIdle.

// repairSessionIdle is how long a replica keeps an incremental session
// that is not used before releasing its pending set.
const repairSessionIdle = time.Hour

// finalizeAttempts bounds the attempts to finalize a session on a replica.
const finalizeAttempts = 3

// repairTableSpec is a table and the ranges of a session on one replica.
type repairTableSpec struct {
	Table  uint64
	Ranges []lsm.TokenRange
}

var errUnknownRepairSession = errors.New("db: unknown incremental repair session (released after a restart or a timeout)")

// touchRepair records the use of a session this node prepared.
func (p *proxy) touchRepair(session string) error {
	p.repairMu.Lock()
	defer p.repairMu.Unlock()
	if _, ok := p.repairUsed[session]; !ok {
		return errUnknownRepairSession
	}
	p.repairUsed[session] = time.Now()
	return nil
}

// expireRepairs releases the sessions unused for repairSessionIdle.
func (p *proxy) expireRepairs() {
	p.repairMu.Lock()
	var stale []string
	for s, at := range p.repairUsed {
		if time.Since(at) > repairSessionIdle {
			stale = append(stale, s)
			delete(p.repairUsed, s)
		}
	}
	p.repairMu.Unlock()
	for _, s := range stale {
		_, _ = p.d.finishRepairLocal(s, 0)
	}
}

// releasePendingRepairs puts back every pending set into unrepaired data,
// at startup: the sessions were lost with the restart.
func (d *DB) releasePendingRepairs() {
	for _, t := range d.userTables() {
		lt, err := d.engine.Table(t.Storage)
		if err != nil {
			continue
		}
		for _, s := range lt.PendingRepairs() {
			_, _ = lt.FinishRepair(s, 0)
		}
	}
}

// finishRepairLocal ends a session on every table of this node: repaired
// at repairedAt, or released with 0. It returns the number of sstables
// changed.
func (d *DB) finishRepairLocal(session string, repairedAt int64) (int, error) {
	var n int
	var errs []error
	for _, t := range d.userTables() {
		lt, err := d.engine.Table(t.Storage)
		if err != nil {
			continue
		}
		k, err := lt.FinishRepair(session, repairedAt)
		n += k
		if err != nil && !errors.Is(err, lsm.ErrUnknownTable) {
			errs = append(errs, err)
		}
	}
	return n, errors.Join(errs...)
}

// repairStepResult answers a prepare: the bytes of the pending sets.
type repairStepResult struct {
	Bytes int64
}

// handleRepairStep runs a step of an incremental session on this node.
func (p *proxy) handleRepairStep(r *treeRequest) ([]byte, error) {
	if r.Session == "" || !isHex(r.Session) {
		return nil, errors.New("db: bad repair session")
	}
	var res repairStepResult
	switch r.Op {
	case "prepare":
		p.expireRepairs()
		p.repairMu.Lock()
		if p.repairUsed == nil {
			p.repairUsed = map[string]time.Time{}
		}
		p.repairUsed[r.Session] = time.Now()
		p.repairMu.Unlock()
		for _, spec := range r.Tables {
			lt, err := p.d.engine.Table(lsm.TableID(spec.Table))
			if err != nil {
				return nil, err
			}
			st, err := lt.PrepareRepair(r.Session, spec.Ranges)
			if err != nil {
				return nil, fmt.Errorf("db: anticompaction: %w", err)
			}
			res.Bytes += st.Bytes
		}
	case "promise":
		// The session still holds its data here, and will be finalized:
		// asked of every replica before any finalizes, so that a replica
		// that lost the session fails it before any data is repaired.
		if err := p.touchRepair(r.Session); err != nil {
			return nil, err
		}
	case "finalize", "fail":
		p.repairMu.Lock()
		_, known := p.repairUsed[r.Session]
		delete(p.repairUsed, r.Session)
		p.repairMu.Unlock()
		at := r.RepairedAt
		if r.Op == "fail" {
			at = 0
		} else if !known {
			return nil, errUnknownRepairSession
		} else if at == 0 {
			return nil, errors.New("db: finalizing without a repair time")
		}
		if _, err := p.d.finishRepairLocal(r.Session, at); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("db: unknown repair step %q", r.Op)
	}
	return json.Marshal(res)
}

// repairStep runs a step of a session on a node, this one included.
func (p *proxy) repairStep(addr string, r treeRequest) (repairStepResult, error) {
	var res repairStepResult
	var b []byte
	var err error
	if addr == p.self {
		b, err = p.handleRepairStep(&r)
	} else {
		req, _ := json.Marshal(r)
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		b, err = p.m.Request(ctx, addr, cluster.VerbRepair, req)
		cancel()
	}
	if err != nil {
		return res, fmt.Errorf("db: incremental repair %s on %s: %w", r.Op, addr, err)
	}
	_ = json.Unmarshal(b, &res)
	return res, nil
}

// tree returns a node's tree of a table's range in a session.
func (p *proxy) tree(addr, session string, id lsm.TableID, tr lsm.TokenRange) (*lsm.MerkleTree, error) {
	if addr == p.self {
		return p.localTree(session, id, tr)
	}
	req, _ := json.Marshal(treeRequest{Table: uint64(id), First: tr.First, Last: tr.Last, Session: session})
	ctx, cancel := context.WithTimeout(context.Background(), p.opts.ReadTimeout*4)
	b, err := p.m.Request(ctx, addr, cluster.VerbRepair, req)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("db: repair tree from %s: %w", addr, err)
	}
	m := &lsm.MerkleTree{Range: tr, Depth: repairDepth}
	if err := json.Unmarshal(b, &m.Leaves); err != nil {
		return nil, err
	}
	return m, nil
}

// RepairIncremental repairs this node's ranges of a keyspace's tables (all
// user keyspaces if empty) incrementally: only the data no repair has
// covered yet is validated and streamed.
func (d *DB) RepairIncremental(keyspace string) (RepairStats, error) {
	return d.incrementalRepair(keyspace, "", nil)
}

// RepairRangeIncremental is RepairRange, incrementally.
func (d *DB) RepairRangeIncremental(keyspace, table string, start, end int64) (RepairStats, error) {
	if keyspace == "" {
		return RepairStats{}, errors.New("db: a range repair needs a keyspace")
	}
	return d.incrementalRepair(keyspace, table, tokenRangesOf(start, end))
}

// repairJob is a range of a table a session repairs, and its replicas.
type repairJob struct {
	id       lsm.TableID
	tr       lsm.TokenRange
	replicas []string
}

func (d *DB) incrementalRepair(keyspace, table string, segment []lsm.TokenRange) (RepairStats, error) {
	var st RepairStats
	p := d.proxy
	if p == nil {
		return st, errors.New("db: not a cluster node")
	}
	ring := p.ring.Load()
	found := false
	var jobs []repairJob
	// The ranges each replica prepares, by table.
	plan := map[string]map[lsm.TableID][]lsm.TokenRange{}
	for _, t := range d.userTables() {
		if keyspace != "" && t.Keyspace != keyspace || table != "" && t.Name != table {
			continue
		}
		found = true
		k := d.schema.Load().Keyspaces[t.Keyspace]
		if _, err := d.engine.Table(t.Storage); err != nil {
			continue
		}
		for _, r := range ring.Ranges() {
			reps := ring.Replicas(k.Replication, r[1])
			if !containsAddr(reps, p.self) {
				continue
			}
			var addrs []string
			for _, n := range reps {
				if n.Addr != p.self && !p.g.IsAlive(n.Addr) {
					return st, fmt.Errorf("db: incremental repair needs every replica up, and %s is down (repair it later, or run a full repair)", n.Addr)
				}
				addrs = append(addrs, n.Addr)
			}
			for _, tr := range intersectTokenRanges(tokenRangesOf(r[0], r[1]), segment) {
				jobs = append(jobs, repairJob{id: t.Storage, tr: tr, replicas: addrs})
				for _, a := range addrs {
					if plan[a] == nil {
						plan[a] = map[lsm.TableID][]lsm.TokenRange{}
					}
					plan[a][t.Storage] = append(plan[a][t.Storage], tr)
				}
			}
		}
	}
	if !found && (keyspace != "" || table != "") {
		return st, fmt.Errorf("db: no table %s.%s to repair", keyspace, table)
	}
	if len(jobs) == 0 {
		return st, nil
	}
	var sid [8]byte
	_, _ = rand.Read(sid[:])
	session := hex.EncodeToString(sid[:])
	st.Session = session
	started := time.Now().Unix()
	participants := make([]string, 0, len(plan))
	for a := range plan {
		participants = append(participants, a)
	}
	sort.Strings(participants)

	fail := func(err error) (RepairStats, error) {
		for _, a := range participants {
			_, _ = p.repairStep(a, treeRequest{Op: "fail", Session: session})
		}
		return st, err
	}

	// 1. Prepare everywhere, in parallel: anticompaction reads and writes
	// the replicas' unrepaired data of the ranges.
	var mu sync.Mutex
	var errs []error
	var wg sync.WaitGroup
	for _, a := range participants {
		req := treeRequest{Op: "prepare", Session: session}
		for id, rs := range plan[a] {
			req.Tables = append(req.Tables, repairTableSpec{Table: uint64(id), Ranges: rs})
		}
		slices.SortFunc(req.Tables, func(x, y repairTableSpec) int { return cmp.Compare(x.Table, y.Table) })
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := p.repairStep(a, req)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
			}
			st.Validated += res.Bytes
		}()
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return fail(err)
	}

	// 2. Validate and stream, range by range.
	for _, j := range jobs {
		st.Ranges++
		mine, err := p.tree(p.self, session, j.id, j.tr)
		if err != nil {
			return fail(err)
		}
		theirs := map[string]*lsm.MerkleTree{}
		pulled := false
		for _, a := range j.replicas {
			if a == p.self {
				continue
			}
			m, err := p.tree(a, session, j.id, j.tr)
			if err != nil {
				return fail(err)
			}
			theirs[a] = m
			diff, err := mine.Diff(m)
			if err != nil {
				return fail(err)
			}
			for _, dr := range diff {
				st.Mismatches++
				lo, hi := dr.Bounds()
				n, err := p.streamRepair(a, p.self, j.id, lo, hi, session)
				if err != nil {
					return fail(err)
				}
				st.Streamed += n
				pulled = true
			}
		}
		if pulled {
			if mine, err = p.tree(p.self, session, j.id, j.tr); err != nil {
				return fail(err)
			}
		}
		for _, a := range j.replicas {
			if a == p.self {
				continue
			}
			diff, err := mine.Diff(theirs[a])
			if err != nil {
				return fail(err)
			}
			for _, dr := range diff {
				lo, hi := dr.Bounds()
				n, err := p.streamRepair(p.self, a, j.id, lo, hi, session)
				if err != nil {
					return fail(err)
				}
				st.Streamed += n
			}
		}
	}

	// 3. Finalize everywhere, once every replica promises it still holds
	// the session (Cassandra's two-phase finalize: propose, then commit).
	// A commit that fails is retried: a replica left with the session
	// failed would compare its unrepaired copy against data the others
	// repaired, and stream all of it again.
	for _, a := range participants {
		if _, err := p.repairStep(a, treeRequest{Op: "promise", Session: session}); err != nil {
			return fail(err)
		}
	}
	var finalizeErr []error
	for _, a := range participants {
		var err error
		for attempt := 0; attempt < finalizeAttempts; attempt++ {
			if attempt > 0 {
				time.Sleep(time.Duration(attempt) * 200 * time.Millisecond)
			}
			if _, err = p.repairStep(a, treeRequest{Op: "finalize", Session: session, RepairedAt: started}); err == nil || strings.Contains(err.Error(), errUnknownRepairSession.Error()) {
				break
			}
		}
		if err != nil {
			finalizeErr = append(finalizeErr, err)
		}
	}
	if err := errors.Join(finalizeErr...); err != nil {
		// The replicas that finalized stay repaired; the others release.
		return fail(err)
	}
	return st, nil
}

// RepairStatus is the size of a table's repaired, unrepaired and pending
// data on this node.
type RepairStatus struct {
	Keyspace         string `json:"keyspace"`
	Table            string `json:"table"`
	RepairedBytes    int64  `json:"repaired_bytes"`
	UnrepairedBytes  int64  `json:"unrepaired_bytes"`
	PendingBytes     int64  `json:"pending_bytes"`
	OldestRepairedAt int64  `json:"oldest_repaired_at,omitempty"`
	// PercentRepaired is nodetool tablestats' "Percent repaired".
	PercentRepaired float64 `json:"percent_repaired"`
}

// RepairStatus returns the repair status of a keyspace's tables (all user
// keyspaces if empty) on this node.
func (d *DB) RepairStatus(keyspace string) []RepairStatus {
	var out []RepairStatus
	for _, t := range d.userTables() {
		if keyspace != "" && t.Keyspace != keyspace {
			continue
		}
		lt, err := d.engine.Table(t.Storage)
		if err != nil {
			continue
		}
		rs := lt.RepairState()
		s := RepairStatus{Keyspace: t.Keyspace, Table: t.Name, RepairedBytes: rs.RepairedBytes,
			UnrepairedBytes: rs.UnrepairedBytes, PendingBytes: rs.PendingBytes, OldestRepairedAt: rs.OldestRepairedAt}
		if total := rs.RepairedBytes + rs.UnrepairedBytes + rs.PendingBytes; total > 0 {
			s.PercentRepaired = 100 * float64(rs.RepairedBytes) / float64(total)
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Keyspace != out[j].Keyspace {
			return out[i].Keyspace < out[j].Keyspace
		}
		return out[i].Table < out[j].Table
	})
	return out
}
