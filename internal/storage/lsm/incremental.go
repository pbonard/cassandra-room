package lsm

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"slices"

	"github.com/cockroachdb/pebble/sstable/block"
	"github.com/cockroachdb/pebble/vfs"
)

// Incremental repair (Cassandra's CASSANDRA-9143 design). Every sstable
// has a repair status (repairStatus): unrepaired, repaired at a time, or
// pending in an incremental repair session. A session:
//
//   - PrepareRepair anticompacts: the unrepaired data of the session's
//     ranges moves into the session's pending set; sstables wholly inside
//     the ranges are only marked, those across a bound are split into a
//     part inside (pending) and a part outside (unrepaired). Writes after
//     it go to new, unrepaired sstables, so the pending set is fixed.
//   - PendingMerkleTree validates the pending set alone, and the ranges
//     where replicas differ stream with ExportPending to ImportPending,
//     which adds what arrives to the receiver's pending set.
//   - FinishRepair moves the pending set to the repaired set (finalize),
//     or back to the unrepaired set (the session failed).
//
// Later sessions then validate and stream only what was written since the
// previous one, instead of all the data. The repaired, unrepaired and
// each pending set compact separately, so the sets stay apart (the output
// of a compaction of repaired sstables is repaired at the oldest of their
// times); with OnlyPurgeRepairedTombstones, deletions are purged only from
// repaired data, so a replica never forgets a deletion another may not
// have seen.

// ErrRepairSession is returned for an invalid session name.
var ErrRepairSession = errors.New("lsm: invalid repair session")

func (s repairStatus) repaired() bool { return s.repairedAt != 0 && s.pending == "" }

// repairSetOf names the repair set an sstable compacts in.
func repairSetOf(f *fileMeta) string {
	switch {
	case f.repair.pending != "":
		return "pending:" + f.repair.pending
	case f.repair.repairedAt != 0:
		return "repaired"
	}
	return ""
}

// repairSetsLocked splits the table's files by repair set, each in the
// table's order, unrepaired first.
func (t *Table) repairSetsLocked() [][]*fileMeta {
	idx := map[string]int{"": 0}
	sets := [][]*fileMeta{nil}
	for _, f := range t.files {
		k := repairSetOf(f)
		i, ok := idx[k]
		if !ok {
			i = len(sets)
			idx[k] = i
			sets = append(sets, nil)
		}
		sets[i] = append(sets[i], f)
	}
	if len(sets[0]) == 0 {
		sets = sets[1:]
	}
	return sets
}

// statusOfSet returns the repair status of the output of a compaction of
// files of one repair set: repaired at the oldest of their times.
func statusOfSet(files []*fileMeta) repairStatus {
	if len(files) == 0 {
		return repairStatus{}
	}
	s := files[0].repair
	for _, f := range files[1:] {
		if f.repair.pending != s.pending || (f.repair.repairedAt == 0) != (s.repairedAt == 0) {
			return repairStatus{} // mixed sets: unrepaired
		}
		s.repairedAt = min(s.repairedAt, f.repair.repairedAt)
	}
	return s
}

// purgesLocked reports whether deletions in a file may be purged: always,
// unless OnlyPurgeRepairedTombstones restricts it to repaired data.
func (t *Table) purgesLocked(f *fileMeta) bool {
	return !t.o().OnlyPurgeRepairedTombstones || f.repair.repaired()
}

// waitRepairIdleLocked waits until no compaction uses a file pred
// selects. Background compactions of the table must be paused.
func (t *Table) waitRepairIdleLocked(pred func(*fileMeta) bool) error {
	e := t.e
	for {
		if err := e.checkUsableLocked(); err != nil {
			return err
		}
		if t.dropped.Load() {
			return ErrUnknownTable
		}
		if !slices.ContainsFunc(t.files, func(f *fileMeta) bool { return f.compacting && pred(f) }) {
			return nil
		}
		e.mu.cond.Wait()
	}
}

// normalizeRanges sorts token ranges and merges those that overlap or
// touch.
func normalizeRanges(rs []TokenRange) []TokenRange {
	rs = slices.Clone(rs)
	slices.SortFunc(rs, func(a, b TokenRange) int { return cmp.Compare(a.First, b.First) })
	var out []TokenRange
	for _, r := range rs {
		if r.Last < r.First {
			continue
		}
		if n := len(out); n > 0 && (out[n-1].Last == ^uint64(0) || r.First <= out[n-1].Last+1) {
			out[n-1].Last = max(out[n-1].Last, r.Last)
			continue
		}
		out = append(out, r)
	}
	return out
}

// inRanges reports whether tok is in one of the (normalized) ranges.
func inRanges(rs []TokenRange, tok uint64) bool {
	i, _ := slices.BinarySearchFunc(rs, tok, func(r TokenRange, t uint64) int {
		switch {
		case r.Last < t:
			return -1
		case r.First > t:
			return 1
		}
		return 0
	})
	return i < len(rs) && rs[i].First <= tok && tok <= rs[i].Last
}

// rangeCover returns how the ranges cover a file's tokens: not at all,
// wholly, or in part.
func rangeCover(rs []TokenRange, f *fileMeta) (overlaps, whole bool) {
	lo, hi := keyToken(f.smallest.UserKey), keyToken(f.largest.UserKey)
	for _, r := range rs {
		if r.Last < lo || r.First > hi {
			continue
		}
		return true, r.First <= lo && hi <= r.Last
	}
	return false, false
}

// RepairPrepared summarises an anticompaction.
type RepairPrepared struct {
	// Marked sstables were wholly inside the ranges; Split ones were
	// rewritten into a pending and an unrepaired part.
	Marked, Split int
	// Bytes is the size of the pending set.
	Bytes int64
}

// PrepareRepair starts incremental repair session on the table's
// unrepaired data in ranges (Cassandra's anticompaction, at the prepare
// phase of a session): it flushes, waits for the compactions using that
// data, then puts it in the session's pending set, in one manifest edit.
// Preparing a session again adds what was written since.
func (t *Table) PrepareRepair(session string, ranges []TokenRange) (RepairPrepared, error) {
	var st RepairPrepared
	if session == "" {
		return st, ErrRepairSession
	}
	ranges = normalizeRanges(ranges)
	if err := t.Flush(); err != nil {
		return st, err
	}
	e := t.e
	e.mu.Lock()
	t.repairPause++
	unpause := func() {
		t.repairPause--
		e.maybeScheduleCompactionsLocked()
	}
	selected := func(f *fileMeta) bool {
		ok, _ := rangeCover(ranges, f)
		return ok && f.repair == (repairStatus{})
	}
	if err := t.waitRepairIdleLocked(selected); err != nil {
		unpause()
		e.mu.Unlock()
		return st, err
	}
	var whole, split []*fileMeta
	for _, f := range t.files {
		if !selected(f) {
			continue
		}
		if _, w := rangeCover(ranges, f); w {
			whole = append(whole, f)
		} else {
			split = append(split, f)
		}
		f.compacting = true
		f.refs.Add(1)
	}
	// The anticompaction counts as a compaction, which Close waits for:
	// it reads and writes sstables outside the lock.
	e.mu.compactions++
	e.compactWG.Add(1)
	unpause()
	e.mu.Unlock()
	used := append(slices.Clone(whole), split...)
	defer func() {
		e.mu.Lock()
		for _, f := range used {
			f.compacting = false
			f.unref()
		}
		e.mu.compactions--
		e.compactWG.Done()
		e.mu.cond.Broadcast()
		e.maybeScheduleCompactionsLocked()
		e.mu.Unlock()
	}()
	if len(used) == 0 {
		return st, nil
	}

	pending := repairStatus{pending: session}
	var outs []*fileMeta
	discard := func() {
		for _, f := range outs {
			f.reader.close()
			_ = e.fs.Remove(f.path)
		}
	}
	for _, f := range split {
		o, err := t.splitByRanges(f, ranges, pending)
		outs = append(outs, o...)
		if err != nil {
			discard()
			return st, err
		}
	}
	if len(outs) > 0 {
		if err := syncDir(e.fs, t.dir); err != nil {
			discard()
			return st, err
		}
	}

	e.manifestMu.Lock()
	defer e.manifestMu.Unlock()
	e.mu.Lock()
	if err := e.checkUsableLocked(); err != nil {
		e.mu.Unlock()
		discard()
		return st, err
	}
	if t.dropped.Load() {
		e.mu.Unlock()
		discard()
		return st, ErrUnknownTable
	}
	te := &tableEdit{id: t.id, added: outs}
	for _, f := range whole {
		te.repair = append(te.repair, repairMark{f.num, pending})
	}
	for _, f := range split {
		te.deleted = append(te.deleted, f.num)
	}
	manifest, nextFileNum := e.mu.manifest, e.mu.nextFileNum
	e.mu.Unlock()
	if err := manifest.write(&versionEdit{tables: []*tableEdit{te}, nextFileNum: nextFileNum}); err != nil {
		discard()
		// The manifest may end in a partial record: no edit may follow.
		e.setBackgroundError(fmt.Errorf("lsm: manifest write failed: %w", err))
		return st, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	gone := map[*fileMeta]bool{}
	for _, f := range split {
		gone[f] = true
		f.obsolete.Store(true)
	}
	for _, f := range whole {
		f.repair = pending
	}
	files := slices.Clone(outs)
	for _, f := range t.files {
		if !gone[f] {
			files = append(files, f)
		}
	}
	sortFilesNewestFirst(files)
	t.files = files
	t.publishLocked()
	st.Marked, st.Split = len(whole), len(split)
	for _, f := range t.files {
		if f.repair.pending == session {
			st.Bytes += int64(f.size)
		}
	}
	e.metrics.anticompactions.Add(int64(len(split)))
	return st, nil
}

// splitByRanges rewrites a file into the rows whose token is in ranges
// (with status in) and the others (unrepaired), keeping their sequence
// numbers. The outputs are open and unpublished.
func (t *Table) splitByRanges(f *fileMeta, ranges []TokenRange, in repairStatus) ([]*fileMeta, error) {
	e := t.e
	var bp block.BufferPool
	bp.Init(4, block.ForCompaction)
	defer bp.Release()
	src, err := newCompactionSource(f.reader, &bp)
	if err != nil {
		return nil, err
	}
	defer src.close()
	created := e.opts.Now().Unix()
	if f.stats.valid {
		created = f.stats.created
	}
	var builders [2]*sstBuilder // outside, inside
	abort := func() {
		for _, b := range builders {
			if b != nil {
				b.abort()
			}
		}
	}
	for k, v, tr, ok := src.first(); ok; k, v, tr, ok = src.next() {
		i := 0
		if inRanges(ranges, keyToken(k)) {
			i = 1
		}
		if builders[i] == nil {
			e.mu.Lock()
			num := e.mu.nextFileNum
			e.mu.nextFileNum++
			e.mu.Unlock()
			if builders[i], err = newSSTBuilder(e.fs, t.dir, num, t.writerOpts(), e.merger, true, created); err != nil {
				abort()
				return nil, err
			}
		}
		if err := builders[i].add(k, v, tr); err != nil {
			abort()
			return nil, err
		}
	}
	if err := src.err(); err != nil {
		abort()
		return nil, err
	}
	var out []*fileMeta
	fail := func(err error) ([]*fileMeta, error) {
		for _, m := range out {
			if m.reader != nil {
				m.reader.close()
			}
			_ = e.fs.Remove(e.fs.PathJoin(t.dir, tableFileName(m.num)))
		}
		return nil, err
	}
	for i, b := range builders {
		if b == nil {
			continue
		}
		builders[i] = nil
		m, err := b.finish()
		if err != nil {
			abort()
			return fail(err)
		}
		if m == nil {
			continue
		}
		if i == 1 {
			m.repair = in
		}
		out = append(out, m)
		if err := e.openFile(t, m); err != nil {
			abort()
			return fail(err)
		}
	}
	return out, nil
}

// pendingFilesLocked returns the session's sstables.
func (t *Table) pendingFilesLocked(session string) []*fileMeta {
	var out []*fileMeta
	for _, f := range t.files {
		if f.repair.pending == session {
			out = append(out, f)
		}
	}
	return out
}

// pendingState returns a read state of the session's sstables alone.
func (t *Table) pendingState(session string) (*readState, error) {
	if session == "" {
		return nil, ErrRepairSession
	}
	return t.setState(func(f *fileMeta) bool { return f.repair.pending == session })
}

// setState returns a read state of the sstables in selects.
func (t *Table) setState(in func(*fileMeta) bool) (*readState, error) {
	e := t.e
	e.mu.Lock()
	defer e.mu.Unlock()
	if t.dropped.Load() {
		return nil, ErrUnknownTable
	}
	var files []*fileMeta
	for _, f := range t.files {
		if in(f) {
			files = append(files, f)
		}
	}
	s := &readState{files: files}
	slices.SortStableFunc(s.files, func(a, b *fileMeta) int { return cmp.Compare(b.maxTS, a.maxTS) })
	for _, f := range s.files {
		f.refs.Add(1)
	}
	s.refs.Store(1)
	return s, nil
}

// PendingMerkleTree computes the tree of the session's pending set in r
// (Cassandra's validation of an incremental session): only the data the
// session prepared, and what it received.
func (t *Table) PendingMerkleTree(session string, r TokenRange, depth int) (*MerkleTree, error) {
	if err := checkTreeArgs(r, depth); err != nil {
		return nil, err
	}
	s, err := t.pendingState(session)
	if err != nil {
		return nil, err
	}
	part := map[uint64]bool{}
	for _, f := range s.files {
		part[f.num] = true
	}
	lower, upper := r.Bounds()
	it, err := t.newIterFromState(s, 0, lower, upper)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	return t.merkleTree(it, r, depth, !t.o().OnlyPurgeRepairedTombstones, part)
}

// Repair sets SetMerkleTree validates.
const (
	SetRepaired   = "repaired"
	SetUnrepaired = "unrepaired"
)

// SetMerkleTree computes the tree of the table's repaired or unrepaired
// set alone in r (Cassandra's preview repair): replicas whose repaired
// sets differ in r have lost or corrupted repaired data, or were repaired
// inconsistently.
func (t *Table) SetMerkleTree(set string, r TokenRange, depth int) (*MerkleTree, error) {
	if err := checkTreeArgs(r, depth); err != nil {
		return nil, err
	}
	var in func(*fileMeta) bool
	switch set {
	case SetRepaired:
		in = func(f *fileMeta) bool { return f.repair.repaired() }
	case SetUnrepaired:
		// Writes in memtables are unrepaired: flushed first, as a
		// validation does.
		if err := t.Flush(); err != nil {
			return nil, err
		}
		in = func(f *fileMeta) bool { return f.repair.pending == "" && f.repair.repairedAt == 0 }
	default:
		return nil, fmt.Errorf("lsm: unknown repair set %q", set)
	}
	s, err := t.setState(in)
	if err != nil {
		return nil, err
	}
	part := map[uint64]bool{}
	for _, f := range s.files {
		part[f.num] = true
	}
	lower, upper := r.Bounds()
	it, err := t.newIterFromState(s, 0, lower, upper)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	return t.merkleTree(it, r, depth, set == SetRepaired || !t.o().OnlyPurgeRepairedTombstones, part)
}

// ExportPending is ExportRange of the session's pending set: what an
// incremental repair streams.
func (t *Table) ExportPending(session string, lower, upper []byte, fs vfs.FS, dir string) ([]string, error) {
	s, err := t.pendingState(session)
	if err != nil {
		return nil, err
	}
	defer s.release()
	return t.exportFiles(s.files, lower, upper, fs, dir)
}

// ImportPending is Import into the session's pending set: what an
// incremental repair receives is repaired with the rest of the session.
func (t *Table) ImportPending(session string, fs vfs.FS, paths []string) error {
	if session == "" {
		return ErrRepairSession
	}
	return t.importAs(fs, paths, repairStatus{pending: session})
}

// FinishRepair ends the session on the table: its pending set becomes
// repaired at repairedAt (Unix seconds; Cassandra's finalize), or, with
// repairedAt 0, unrepaired again (a failed session). It waits for the
// compactions of the pending set. It returns the number of sstables
// changed.
func (t *Table) FinishRepair(session string, repairedAt int64) (int, error) {
	if session == "" {
		return 0, ErrRepairSession
	}
	status := repairStatus{repairedAt: repairedAt}
	e := t.e
	e.manifestMu.Lock()
	defer e.manifestMu.Unlock()
	e.mu.Lock()
	defer e.mu.Unlock()
	t.repairPause++
	defer func() {
		t.repairPause--
		e.maybeScheduleCompactionsLocked()
	}()
	// The manifest lock is held across the wait: a compaction installs
	// under it, so it is released while waiting.
	for {
		if err := e.checkUsableLocked(); err != nil {
			return 0, err
		}
		if t.dropped.Load() {
			return 0, ErrUnknownTable
		}
		if !slices.ContainsFunc(t.files, func(f *fileMeta) bool { return f.compacting && f.repair.pending == session }) {
			break
		}
		e.manifestMu.Unlock()
		e.mu.cond.Wait()
		e.mu.Unlock()
		e.manifestMu.Lock()
		e.mu.Lock()
	}
	files := t.pendingFilesLocked(session)
	if len(files) == 0 {
		return 0, nil
	}
	te := &tableEdit{id: t.id}
	for _, f := range files {
		te.repair = append(te.repair, repairMark{f.num, status})
	}
	// The edit is written with Engine.mu held: no file of the session can
	// change meanwhile, and the write is short.
	if err := e.mu.manifest.write(&versionEdit{tables: []*tableEdit{te}, nextFileNum: e.mu.nextFileNum}); err != nil {
		err = fmt.Errorf("lsm: manifest write failed: %w", err)
		e.setBackgroundErrorLocked(err)
		return 0, err
	}
	for _, f := range files {
		f.repair = status
	}
	return len(files), nil
}

// PendingRepairs returns the sessions holding sstables of the table.
func (t *Table) PendingRepairs() []string {
	e := t.e
	e.mu.Lock()
	defer e.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for _, f := range t.files {
		if p := f.repair.pending; p != "" && !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	slices.Sort(out)
	return out
}

// RepairState is the size of a table's repair sets.
type RepairState struct {
	RepairedBytes, UnrepairedBytes, PendingBytes int64
	Repaired, Unrepaired, Pending                int // sstables
	// OldestRepairedAt is the oldest repair time of repaired data (Unix
	// seconds), 0 if none.
	OldestRepairedAt int64
}

// RepairState returns the size of the table's repair sets.
func (t *Table) RepairState() RepairState {
	e := t.e
	e.mu.Lock()
	defer e.mu.Unlock()
	var st RepairState
	for _, f := range t.files {
		switch {
		case f.repair.pending != "":
			st.Pending++
			st.PendingBytes += int64(f.size)
		case f.repair.repairedAt != 0:
			st.Repaired++
			st.RepairedBytes += int64(f.size)
			if st.OldestRepairedAt == 0 || f.repair.repairedAt < st.OldestRepairedAt {
				st.OldestRepairedAt = f.repair.repairedAt
			}
		default:
			st.Unrepaired++
			st.UnrepairedBytes += int64(f.size)
		}
	}
	return st
}

// checkTreeArgs validates a Merkle tree's range and depth.
func checkTreeArgs(r TokenRange, depth int) error {
	if depth < 0 || depth > maxMerkleDepth {
		return fmt.Errorf("lsm: merkle tree depth %d out of [0, %d]", depth, maxMerkleDepth)
	}
	if r.Last < r.First {
		return fmt.Errorf("lsm: empty token range %+v", r)
	}
	return nil
}

// sortByStart sorts files by smallest key.
func sortByStart(files []*fileMeta) {
	slices.SortFunc(files, func(a, b *fileMeta) int { return bytes.Compare(a.smallest.UserKey, b.smallest.UserKey) })
}
