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
// every replica of its ranges, all of which must be up (unless forced):
//
//  1. prepare: each replica records the session and anticompacts
//     (lsm.Table.PrepareRepair) the unrepaired data of the ranges it
//     shares with the coordinator into the session's pending set. Writes
//     after it stay unrepaired.
//  2. validate and stream: Merkle trees of the pending sets alone are
//     compared, and the differing ranges stream between pending sets: first
//     from every replica to the coordinator, then from the coordinator to
//     every replica. The pending sets change only by these streams, so
//     afterwards every replica's set holds the same data.
//  3. promise, then finalize: every replica promises it still holds the
//     session; once all have, the session is decided, and each replica's
//     pending set becomes repaired (repairedAt is the session's start). If
//     a step before the promises fails, the session fails instead and the
//     pending sets become unrepaired again, to be repaired by a later
//     session.
//
// A later session validates only what was written since, instead of every
// row: repaired data is never compared again.
//
// Each replica persists its sessions' states (repair-sessions.json), so a
// session outlives the restart of a replica or the loss of its
// coordinator. At startup, a replica fails the sessions it had only
// prepared and keeps those it promised. A janitor then fails prepared
// sessions whose coordinator is down or that idle for repairSessionIdle,
// and resolves promised sessions the coordinator did not finalize by
// asking the other participants (Cassandra's LocalSessions): one finalized
// finalizes it, one failed fails it, one only prepared makes it wait, a
// coordinator that no longer knows it fails it (its decision is lost),
// and otherwise (all promised, or lost by a participant other than the
// coordinator) it finalizes, as the coordinator would have.
//
// A forced session (nodetool repair --force) repairs with the replicas
// that are up; its data is synchronized but, if a replica was left out,
// not marked repaired: the session fails at the end, as Cassandra does. A
// preview (nodetool repair --preview, --validate) compares the trees of
// the unrepaired data, of the repaired data, or of all of it, and streams
// nothing; differences in repaired data count in
// repaired_data_mismatches_total.

// repairSessionIdle is how long a replica keeps a prepared session that is
// not used before failing it.
const repairSessionIdle = time.Hour

// Times of the janitor of sessions: how often it runs,
// how long a prepared session whose coordinator is down is kept, how long
// a promised session waits for its coordinator, and how long ended
// sessions are remembered to answer the other participants.
const (
	repairJanitorEvery     = time.Minute
	repairCoordinatorGrace = time.Minute
	repairResolveAfter     = 30 * time.Second
	repairSessionKeep      = 24 * time.Hour
)

// finalizeAttempts bounds the attempts to finalize a session on a replica.
const finalizeAttempts = 3

// repairSessionsFileName holds the sessions this node takes part in.
const repairSessionsFileName = "repair-sessions.json"

// States of a session on a participant.
const (
	sessionPrepared  = "prepared"
	sessionPromised  = "promised"
	sessionFinalized = "finalized"
	sessionFailed    = "failed"
)

// Previews of RepairOptions.
const (
	PreviewUnrepaired = "unrepaired"
	PreviewRepaired   = "repaired"
	PreviewAll        = "all"
)

// repairSession is a session on a participant.
type repairSession struct {
	ID           string
	Coordinator  string
	Participants []string
	State        string
	RepairedAt   int64 `json:",omitempty"`
	Updated      time.Time
	// used is when the session was last used, in memory.
	used time.Time
}

// repairTableSpec is a table and the ranges of a session on one replica.
type repairTableSpec struct {
	Table  uint64
	Ranges []lsm.TokenRange
}

var errUnknownRepairSession = errors.New("db: unknown incremental repair session (failed, finished or released)")

// saveRepairSessionsLocked persists the sessions. repairMu is held.
func (p *proxy) saveRepairSessionsLocked() error {
	list := make([]*repairSession, 0, len(p.repairSessions))
	for _, s := range p.repairSessions {
		list = append(list, s)
	}
	slices.SortFunc(list, func(a, b *repairSession) int { return cmp.Compare(a.ID, b.ID) })
	b, err := json.Marshal(list)
	if err != nil {
		return err
	}
	return p.d.writeFileAtomic(repairSessionsFileName, b)
}

// loadRepairSessions reads the sessions at startup and settles the
// pending sets: those of finalized sessions become repaired, those of
// prepared, failed or unknown sessions unrepaired; promised sessions keep
// theirs until resolved.
func (p *proxy) loadRepairSessions() error {
	d := p.d
	b, err := d.readFile(repairSessionsFileName)
	if err != nil {
		return err
	}
	var list []*repairSession
	if b != nil {
		if err := json.Unmarshal(b, &list); err != nil {
			return fmt.Errorf("db: reading %s: %w", repairSessionsFileName, err)
		}
	}
	now := time.Now()
	sessions := map[string]*repairSession{}
	for _, s := range list {
		s.used = now
		if s.State == sessionPrepared {
			s.State, s.Updated = sessionFailed, now
		}
		sessions[s.ID] = s
	}
	for _, t := range d.userTables() {
		lt, err := d.engine.Table(t.Storage)
		if err != nil {
			continue
		}
		for _, id := range lt.PendingRepairs() {
			s := sessions[id]
			switch {
			case s != nil && s.State == sessionPromised:
			case s != nil && s.State == sessionFinalized:
				_, _ = lt.FinishRepair(id, s.RepairedAt)
			default:
				_, _ = lt.FinishRepair(id, 0)
			}
		}
	}
	p.repairMu.Lock()
	defer p.repairMu.Unlock()
	p.repairSessions = sessions
	return p.saveRepairSessionsLocked()
}

// touchRepair records the use of a session this node prepared.
func (p *proxy) touchRepair(session string) error {
	p.repairMu.Lock()
	defer p.repairMu.Unlock()
	s := p.repairSessions[session]
	if s == nil || s.State != sessionPrepared && s.State != sessionPromised {
		return errUnknownRepairSession
	}
	s.used = time.Now()
	return nil
}

// endRepair ends a session on this node: finalized (repaired at
// repairedAt) or failed (repairedAt 0). The state is persisted before the
// pending sets change, so a restart in between finishes the change.
// Ending a session again the same way finishes it again (idempotent).
func (p *proxy) endRepair(session string, repairedAt int64) error {
	state := sessionFailed
	if repairedAt != 0 {
		state = sessionFinalized
	}
	p.repairMu.Lock()
	s := p.repairSessions[session]
	switch {
	case s == nil:
		p.repairMu.Unlock()
		if state == sessionFinalized {
			return errUnknownRepairSession
		}
	case s.State == sessionFinalized || s.State == sessionFailed:
		cur, at := s.State, s.RepairedAt
		p.repairMu.Unlock()
		if cur != state {
			if state == sessionFinalized {
				return errUnknownRepairSession
			}
			return nil // finalized data cannot fail any more
		}
		repairedAt = at
	case state == sessionFinalized && s.State != sessionPromised:
		p.repairMu.Unlock()
		return fmt.Errorf("db: finalizing session %s, which was not promised", session)
	default:
		prev := *s
		s.State, s.RepairedAt, s.Updated = state, repairedAt, time.Now()
		if err := p.saveRepairSessionsLocked(); err != nil {
			*s = prev
			p.repairMu.Unlock()
			return err
		}
		p.repairMu.Unlock()
	}
	_, err := p.d.finishRepairLocal(session, repairedAt)
	return err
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

// repairJanitor fails and resolves the sessions their coordinators left.
func (p *proxy) repairJanitor() {
	defer p.wg.Done()
	t := time.NewTicker(repairJanitorEvery)
	defer t.Stop()
	for {
		select {
		case <-p.stopCh:
			return
		case <-t.C:
		}
		p.resolveRepairs(time.Now())
	}
}

// resolveRepairs runs the janitor once, at now.
func (p *proxy) resolveRepairs(now time.Time) {
	var fail []string
	var resolve []repairSession
	p.repairMu.Lock()
	changed := false
	for id, s := range p.repairSessions {
		idle := now.Sub(s.used)
		switch s.State {
		case sessionPrepared:
			if idle > repairSessionIdle || idle > repairCoordinatorGrace && s.Coordinator != p.self && !p.g.IsAlive(s.Coordinator) {
				fail = append(fail, id)
			}
		case sessionPromised:
			if idle > repairResolveAfter {
				c := *s
				c.Participants = slices.Clone(s.Participants)
				resolve = append(resolve, c)
			}
		default:
			if now.Sub(s.Updated) > repairSessionKeep {
				delete(p.repairSessions, id)
				changed = true
			}
		}
	}
	if changed {
		_ = p.saveRepairSessionsLocked()
	}
	p.repairMu.Unlock()
	for _, id := range fail {
		_ = p.endRepair(id, 0)
	}
	for _, s := range resolve {
		p.resolveRepair(s)
	}
}

// resolveRepair settles a promised session its coordinator did not
// finalize, from the other participants' states: one finalized finalizes
// it, one failed fails it, and it waits while one is unreachable or only
// prepared.
//
// The coordinator is a participant, and records its decision first: it
// finalizes itself before the others, and a session it fails is failed
// on it too. So when it no longer knows the session (it lost its disk, or
// dropped the record after repairSessionKeep), the decision is unknown,
// and the session fails, which only costs repairing the data again: a
// session failed a day ago must not be finalized because its records
// expired. Another participant that does not know the session tells
// nothing (it may have finalized before losing its disk): the others then
// go by the rest, all promised finalizing, as the coordinator would have.
func (p *proxy) resolveRepair(s repairSession) {
	waiting := false
	failed := false
	for _, a := range s.Participants {
		if a == p.self {
			continue
		}
		res, err := p.repairStep(a, treeRequest{Op: "status", Session: s.ID})
		if err != nil {
			return
		}
		switch res.State {
		case sessionFinalized:
			_ = p.endRepair(s.ID, res.RepairedAt)
			return
		case sessionFailed:
			failed = true
		case sessionPrepared:
			waiting = true
		case "":
			if a == s.Coordinator {
				failed = true
			}
		}
	}
	switch {
	case failed:
		_ = p.endRepair(s.ID, 0)
	case !waiting:
		// Every participant promised, or lost the session: the
		// coordinator decided to finalize.
		_ = p.endRepair(s.ID, s.RepairedAt)
	default:
		p.repairMu.Lock()
		if cur := p.repairSessions[s.ID]; cur != nil {
			cur.used = time.Now()
		}
		p.repairMu.Unlock()
	}
}

// repairCrashAfterPromise, in tests, stops a session as a coordinator
// crash would, once n participants promised.
var repairCrashAfterPromise func(n int) bool

var errRepairCrash = errors.New("db: repair coordinator crashed (test)")

// repairStepResult answers a step: the bytes of the pending sets of a
// prepare, the state of a session for a status.
type repairStepResult struct {
	Bytes      int64  `json:",omitempty"`
	State      string `json:",omitempty"`
	RepairedAt int64  `json:",omitempty"`
}

// handleRepairStep runs a step of an incremental session on this node.
func (p *proxy) handleRepairStep(r *treeRequest) ([]byte, error) {
	if r.Session == "" || !isHex(r.Session) {
		return nil, errors.New("db: bad repair session")
	}
	var res repairStepResult
	switch r.Op {
	case "prepare":
		now := time.Now()
		p.repairMu.Lock()
		if p.repairSessions[r.Session] != nil {
			p.repairMu.Unlock()
			return nil, fmt.Errorf("db: repair session %s exists", r.Session)
		}
		p.repairSessions[r.Session] = &repairSession{ID: r.Session, Coordinator: r.Coordinator,
			Participants: r.Participants, State: sessionPrepared, Updated: now, used: now}
		err := p.saveRepairSessionsLocked()
		if err != nil {
			delete(p.repairSessions, r.Session)
		}
		p.repairMu.Unlock()
		if err != nil {
			return nil, err
		}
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
		if r.RepairedAt == 0 {
			return nil, errors.New("db: promising without a repair time")
		}
		p.repairMu.Lock()
		s := p.repairSessions[r.Session]
		var err error
		switch {
		case s == nil || s.State != sessionPrepared && s.State != sessionPromised:
			err = errUnknownRepairSession
		case s.State == sessionPrepared:
			prev := *s
			s.State, s.RepairedAt, s.Updated, s.used = sessionPromised, r.RepairedAt, time.Now(), time.Now()
			if err = p.saveRepairSessionsLocked(); err != nil {
				*s = prev
			}
		}
		p.repairMu.Unlock()
		if err != nil {
			return nil, err
		}
	case "finalize", "fail":
		at := r.RepairedAt
		if r.Op == "fail" {
			at = 0
		} else if at == 0 {
			return nil, errors.New("db: finalizing without a repair time")
		}
		if err := p.endRepair(r.Session, at); err != nil {
			return nil, err
		}
	case "status":
		p.repairMu.Lock()
		if s := p.repairSessions[r.Session]; s != nil {
			res.State, res.RepairedAt = s.State, s.RepairedAt
		}
		p.repairMu.Unlock()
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
		timeout := time.Hour // a prepare anticompacts
		if r.Op == "status" {
			timeout = p.opts.ReadTimeout
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		b, err = p.m.Request(ctx, addr, cluster.VerbRepair, req)
		cancel()
	}
	if err != nil {
		return res, fmt.Errorf("db: incremental repair %s on %s: %w", r.Op, addr, err)
	}
	_ = json.Unmarshal(b, &res)
	return res, nil
}

// tree returns a node's tree of a table's range: of all its data, of a
// session's pending set, or of a repair set (a preview).
func (p *proxy) tree(addr, session, set string, id lsm.TableID, tr lsm.TokenRange) (*lsm.MerkleTree, error) {
	if addr == p.self {
		return p.localSetTree(session, set, id, tr)
	}
	req, _ := json.Marshal(treeRequest{Table: uint64(id), First: tr.First, Last: tr.Last, Session: session, Set: set})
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

// RepairOptions are the options of an incremental repair.
type RepairOptions struct {
	// Keyspace is the keyspace (all user keyspaces if empty); Table one of
	// its tables (all if empty).
	Keyspace, Table string
	// Ranged restricts the repair to the token range (Start, End].
	Ranged     bool
	Start, End int64
	// Force repairs with the replicas that are up (nodetool repair
	// --force); if one is down, the data is synchronized but not marked
	// repaired.
	Force bool
	// Preview only compares the replicas' trees and streams nothing
	// (nodetool repair --preview, --validate): of their unrepaired data
	// (PreviewUnrepaired), repaired data (PreviewRepaired) or all of it
	// (PreviewAll).
	Preview string
}

// RepairIncremental repairs this node's ranges of a keyspace's tables (all
// user keyspaces if empty) incrementally: only the data no repair has
// covered yet is validated and streamed.
func (d *DB) RepairIncremental(keyspace string) (RepairStats, error) {
	return d.RepairIncrementalWith(RepairOptions{Keyspace: keyspace})
}

// RepairRangeIncremental is RepairRange, incrementally.
func (d *DB) RepairRangeIncremental(keyspace, table string, start, end int64) (RepairStats, error) {
	return d.RepairIncrementalWith(RepairOptions{Keyspace: keyspace, Table: table, Ranged: true, Start: start, End: end})
}

// RepairIncrementalWith runs an incremental repair, or a preview, with
// options.
func (d *DB) RepairIncrementalWith(o RepairOptions) (RepairStats, error) {
	if o.Ranged && o.Keyspace == "" {
		return RepairStats{}, errors.New("db: a range repair needs a keyspace")
	}
	if o.Table != "" && o.Keyspace == "" {
		return RepairStats{}, errors.New("db: a table repair needs a keyspace")
	}
	var segment []lsm.TokenRange
	if o.Ranged {
		segment = tokenRangesOf(o.Start, o.End)
	}
	switch o.Preview {
	case "":
		return d.incrementalRepair(o, segment)
	case PreviewUnrepaired, PreviewRepaired, PreviewAll:
		return d.previewRepair(o, segment)
	}
	return RepairStats{}, fmt.Errorf("db: unknown preview %q (unrepaired, repaired or all)", o.Preview)
}

// repairJob is a range of a table a session repairs, and its replicas.
type repairJob struct {
	id       lsm.TableID
	tr       lsm.TokenRange
	replicas []string
}

// repairJobs returns the ranges of the tables o names that this node
// replicates, and the ranges each replica takes part in, by table. A
// replica that is down fails it, unless skipDown leaves it out (returned
// in skipped).
func (d *DB) repairJobs(o RepairOptions, segment []lsm.TokenRange, skipDown bool) (jobs []repairJob, plan map[string]map[lsm.TableID][]lsm.TokenRange, skipped []string, err error) {
	p := d.proxy
	ring := p.ring.Load()
	found := false
	plan = map[string]map[lsm.TableID][]lsm.TokenRange{}
	down := map[string]bool{}
	for _, t := range d.userTables() {
		if o.Keyspace != "" && t.Keyspace != o.Keyspace || o.Table != "" && t.Name != o.Table {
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
					if !skipDown {
						return nil, nil, nil, fmt.Errorf("db: incremental repair needs every replica up, and %s is down (repair it later, force it, or run a full repair)", n.Addr)
					}
					down[n.Addr] = true
					continue
				}
				addrs = append(addrs, n.Addr)
			}
			if len(addrs) < 2 && len(addrs) < len(reps) {
				continue // left alone: nothing to compare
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
	if !found && (o.Keyspace != "" || o.Table != "") {
		return nil, nil, nil, fmt.Errorf("db: no table %s.%s to repair", o.Keyspace, o.Table)
	}
	for a := range down {
		skipped = append(skipped, a)
	}
	sort.Strings(skipped)
	return jobs, plan, skipped, nil
}

// previewRepair compares the trees of the replicas' ranges and streams
// nothing.
func (d *DB) previewRepair(o RepairOptions, segment []lsm.TokenRange) (RepairStats, error) {
	st := RepairStats{Preview: o.Preview}
	p := d.proxy
	if p == nil {
		return st, errors.New("db: not a cluster node")
	}
	jobs, _, skipped, err := d.repairJobs(o, segment, true)
	if err != nil {
		return st, err
	}
	st.Skipped = skipped
	set := o.Preview
	if set == PreviewAll {
		set = ""
	}
	for _, j := range jobs {
		st.Ranges++
		mine, err := p.tree(p.self, "", set, j.id, j.tr)
		if err != nil {
			return st, err
		}
		for _, a := range j.replicas {
			if a == p.self {
				continue
			}
			m, err := p.tree(a, "", set, j.id, j.tr)
			if err != nil {
				return st, err
			}
			diff, err := mine.Diff(m)
			if err != nil {
				return st, err
			}
			st.Mismatches += len(diff)
			if len(diff) > 0 && o.Preview == PreviewRepaired {
				d.metrics.repairedMismatches.Add(float64(len(diff)))
			}
		}
	}
	return st, nil
}

func (d *DB) incrementalRepair(o RepairOptions, segment []lsm.TokenRange) (RepairStats, error) {
	var st RepairStats
	p := d.proxy
	if p == nil {
		return st, errors.New("db: not a cluster node")
	}
	jobs, plan, skipped, err := d.repairJobs(o, segment, o.Force)
	if err != nil {
		return st, err
	}
	st.Skipped = skipped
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
		req := treeRequest{Op: "prepare", Session: session, Coordinator: p.self, Participants: participants}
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
		mine, err := p.tree(p.self, session, "", j.id, j.tr)
		if err != nil {
			return fail(err)
		}
		theirs := map[string]*lsm.MerkleTree{}
		pulled := false
		for _, a := range j.replicas {
			if a == p.self {
				continue
			}
			m, err := p.tree(a, session, "", j.id, j.tr)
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
			if mine, err = p.tree(p.self, session, "", j.id, j.tr); err != nil {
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

	// A forced session that left replicas out synchronized the others,
	// but its data is not repaired: those replicas may lack it.
	if len(skipped) > 0 {
		return fail(nil)
	}

	// 3. Finalize everywhere, once every replica promises it still holds
	// the session (Cassandra's two-phase finalize: propose, then commit).
	// Once all have promised, the session is decided: a replica the
	// finalize does not reach stays promised, and its janitor finalizes
	// it from the others' states. This node, a participant, promises
	// last and finalizes first: its record is then the decision the
	// others ask for, and it is promised only once all the others are
	// (so a coordinator restarted before deciding fails the session at
	// startup, and never finalizes it from peers that forgot it).
	others := slices.DeleteFunc(slices.Clone(participants), func(a string) bool { return a == p.self })
	for i, a := range append(slices.Clone(others), p.self) {
		if _, err := p.repairStep(a, treeRequest{Op: "promise", Session: session, RepairedAt: started}); err != nil {
			return fail(err)
		}
		if repairCrashAfterPromise != nil && repairCrashAfterPromise(i+1) {
			return st, errRepairCrash
		}
	}
	for _, a := range append([]string{p.self}, others...) {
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
			st.Deferred = append(st.Deferred, a)
		}
	}
	st.Repaired = true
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
