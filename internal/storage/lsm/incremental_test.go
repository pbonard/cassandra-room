package lsm

import (
	"encoding/binary"
	"sort"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

// tokKey returns a key with token hi<<56.
func tokKey(hi byte, suffix string) string {
	return string(binary.BigEndian.AppendUint64(nil, uint64(hi)<<56)) + suffix
}

// setKeys returns the keys of the table's sstables in each repair set
// ("" unrepaired, "repaired", "pending:<session>").
func setKeys(t *testing.T, e *Engine, tbl *Table) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	for _, f := range tableFileList(e, tbl) {
		e.mu.Lock()
		set := repairSetOf(f)
		e.mu.Unlock()
		s := &readState{files: []*fileMeta{f}}
		f.refs.Add(1)
		s.refs.Store(1)
		it, err := tbl.newIterFromState(s, 0, nil, nil)
		require.NoError(t, err)
		for ok := it.First(); ok; ok = it.Next() {
			out[set] = append(out[set], string(it.Key()))
		}
		require.NoError(t, it.Error())
		require.NoError(t, it.Close())
	}
	for _, v := range out {
		sort.Strings(v)
	}
	return out
}

func TestPrepareRepairAnticompacts(t *testing.T) {
	fs := vfs.NewMem()
	var clock atomic.Int64
	clock.Store(1_000_000)
	e, tbl := purgeEngine(t, fs, &clock, TableOptions{})
	for _, hi := range []byte{0x10, 0x50, 0x90, 0xd0} {
		putCell(t, e, tokKey(hi, "a"), liveCell(1, "v"))
	}
	require.NoError(t, tbl.Flush())
	putCell(t, e, tokKey(0x60, "a"), liveCell(1, "v")) // flushed by the prepare

	r := TokenRange{First: 0x40 << 56, Last: 0xa0 << 56}
	st, err := tbl.PrepareRepair("s1", []TokenRange{r})
	require.NoError(t, err)
	require.Equal(t, 1, st.Split)
	require.Equal(t, 1, st.Marked)
	in := []string{tokKey(0x50, "a"), tokKey(0x60, "a"), tokKey(0x90, "a")}
	out := []string{tokKey(0x10, "a"), tokKey(0xd0, "a")}
	require.Equal(t, map[string][]string{"pending:s1": in, "": out}, setKeys(t, e, tbl))
	require.Equal(t, int64(1), e.Metrics().Anticompactions)

	// Later writes stay out of the pending set.
	putCell(t, e, tokKey(0x70, "a"), liveCell(2, "v"))
	require.NoError(t, tbl.Flush())
	require.Equal(t, in, setKeys(t, e, tbl)["pending:s1"])
	require.Equal(t, []string{"s1"}, tbl.PendingRepairs())

	// The status survives a restart.
	require.NoError(t, e.Close())
	e, tbl = purgeEngine(t, fs, &clock, TableOptions{})
	require.Equal(t, in, setKeys(t, e, tbl)["pending:s1"])

	// Pending sets compact apart from the rest.
	require.NoError(t, tbl.Compact())
	sets := setKeys(t, e, tbl)
	require.Equal(t, in, sets["pending:s1"])
	require.Equal(t, append(out[:1:1], tokKey(0x70, "a"), out[1]), sets[""])

	n, err := tbl.FinishRepair("s1", 999)
	require.NoError(t, err)
	require.Positive(t, n)
	rs := tbl.RepairState()
	require.Zero(t, rs.Pending)
	require.Equal(t, int64(999), rs.OldestRepairedAt)
	require.Positive(t, rs.Repaired)

	// A new session takes only the unrepaired data; a failed one gives it
	// back.
	_, err = tbl.PrepareRepair("s2", []TokenRange{FullRing})
	require.NoError(t, err)
	sets = setKeys(t, e, tbl)
	require.Equal(t, in, sets["repaired"])
	require.Equal(t, []string{tokKey(0x10, "a"), tokKey(0x70, "a"), tokKey(0xd0, "a")}, sets["pending:s2"])
	_, err = tbl.FinishRepair("s2", 0)
	require.NoError(t, err)
	require.NoError(t, tbl.Compact())
	sets = setKeys(t, e, tbl)
	require.Equal(t, in, sets["repaired"])
	require.Len(t, sets[""], 3)
	require.Len(t, sets, 2)
	require.NoError(t, e.Close())
	e, tbl = purgeEngine(t, fs, &clock, TableOptions{})
	defer e.Close()
	require.Equal(t, sets, setKeys(t, e, tbl))
}

// TestPendingTreesAndStreaming repairs two replicas' pending sets: their
// trees differ, the difference streams into the pending set, and the trees
// then agree, while data written after the prepare is in no tree.
func TestPendingTreesAndStreaming(t *testing.T) {
	var clock atomic.Int64
	clock.Store(1_000_000)
	fsA, fsB := vfs.NewMem(), vfs.NewMem()
	a, ta := purgeEngine(t, fsA, &clock, TableOptions{})
	defer a.Close()
	b, tb := purgeEngine(t, fsB, &clock, TableOptions{})
	defer b.Close()
	for _, hi := range []byte{0x10, 0x50, 0x90} {
		putCell(t, a, tokKey(hi, "x"), liveCell(1, "v"))
		putCell(t, b, tokKey(hi, "x"), liveCell(1, "v"))
	}
	putCell(t, a, tokKey(0x30, "only-a"), liveCell(1, "v"))
	for _, tbl := range []*Table{ta, tb} {
		_, err := tbl.PrepareRepair("s", []TokenRange{FullRing})
		require.NoError(t, err)
	}
	putCell(t, b, tokKey(0x70, "late"), liveCell(1, "v"))
	require.NoError(t, tb.Flush())

	tree := func(tbl *Table) *MerkleTree {
		m, err := tbl.PendingMerkleTree("s", FullRing, 4)
		require.NoError(t, err)
		return m
	}
	diff, err := tree(ta).Diff(tree(tb))
	require.NoError(t, err)
	require.Len(t, diff, 1)
	lo, hi := diff[0].Bounds()
	require.NoError(t, fsA.MkdirAll("out", 0o755))
	paths, err := ta.ExportPending("s", lo, hi, fsA, "out")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	require.NoError(t, fsB.MkdirAll("in", 0o755))
	var in []string
	for _, p := range paths {
		dst := fsB.PathJoin("in", fsA.PathBase(p))
		require.NoError(t, vfs.CopyAcrossFS(fsA, p, fsB, dst))
		in = append(in, dst)
	}
	require.NoError(t, tb.ImportPending("s", fsB, in))
	diff, err = tree(ta).Diff(tree(tb))
	require.NoError(t, err)
	require.Empty(t, diff)
	require.Contains(t, setKeys(t, b, tb)["pending:s"], tokKey(0x30, "only-a"))
	require.NotContains(t, setKeys(t, b, tb)["pending:s"], tokKey(0x70, "late"))

	_, err = ta.PendingMerkleTree("", FullRing, 4)
	require.ErrorIs(t, err, ErrRepairSession)
}

// TestOnlyPurgeRepairedTombstones checks only_purge_repaired_tombstones:
// a deletion past gc_grace_seconds stays while it is unrepaired, and is
// purged once repaired.
func TestOnlyPurgeRepairedTombstones(t *testing.T) {
	var clock atomic.Int64
	clock.Store(1_000_000)
	o := TableOptions{GCGraceSeconds: 10, OnlyPurgeRepairedTombstones: true}
	e, tbl := purgeEngine(t, vfs.NewMem(), &clock, o)
	defer e.Close()
	putCell(t, e, tokKey(0x10, "dead"), tombCell(1, clock.Load()))
	putCell(t, e, tokKey(0x20, "live"), liveCell(1, "v"))
	require.NoError(t, tbl.Flush())
	putCell(t, e, tokKey(0x30, "live"), liveCell(1, "v"))
	require.NoError(t, tbl.Flush())
	clock.Add(100)

	e.mu.Lock()
	expired := tbl.fullyExpiredLocked(clock.Load())
	e.mu.Unlock()
	require.Empty(t, expired)
	require.NoError(t, tbl.Compact())
	require.Contains(t, rawRows(t, tbl), tokKey(0x10, "dead"), "unrepaired: kept")

	_, err := tbl.PrepareRepair("s", []TokenRange{FullRing})
	require.NoError(t, err)
	m, err := tbl.PendingMerkleTree("s", FullRing, 0)
	require.NoError(t, err)
	require.NotEqual(t, Hash{}, m.Root())
	_, err = tbl.FinishRepair("s", clock.Load())
	require.NoError(t, err)
	require.NoError(t, tbl.Compact())
	require.NotContains(t, rawRows(t, tbl), tokKey(0x10, "dead"), "repaired: purged")
	require.Len(t, rawRows(t, tbl), 2)
}

func TestNormalizeRanges(t *testing.T) {
	rs := normalizeRanges([]TokenRange{{10, 20}, {0, 5}, {21, 30}, {25, 26}, {40, 39}, {50, ^uint64(0)}, {60, 70}})
	require.Equal(t, []TokenRange{{0, 5}, {10, 30}, {50, ^uint64(0)}}, rs)
	for tok, want := range map[uint64]bool{0: true, 6: false, 10: true, 30: true, 31: false, 49: false, ^uint64(0): true} {
		require.Equal(t, want, inRanges(rs, tok), tok)
	}
}

// TestPendingTreeKeepsShadowingDeletion checks that a pending set's tree
// keeps a deletion past gc grace that shadows data of another set: purging
// it would hide from repair a deletion another replica lacks.
func TestPendingTreeKeepsShadowingDeletion(t *testing.T) {
	var clock atomic.Int64
	clock.Store(1_000_000)
	o := TableOptions{GCGraceSeconds: 10}
	e, tbl := purgeEngine(t, vfs.NewMem(), &clock, o)
	defer e.Close()
	k := tokKey(0x10, "k")
	putCell(t, e, k, liveCell(50, "v1"))
	_, err := tbl.PrepareRepair("s0", []TokenRange{FullRing})
	require.NoError(t, err)
	_, err = tbl.FinishRepair("s0", clock.Load())
	require.NoError(t, err)
	putCell(t, e, k, tombCell(100, clock.Load()))
	clock.Add(100)
	_, err = tbl.PrepareRepair("s1", []TokenRange{FullRing})
	require.NoError(t, err)
	m, err := tbl.PendingMerkleTree("s1", FullRing, 0)
	require.NoError(t, err)
	require.NotEqual(t, Hash{}, m.Root(), "the deletion is hashed")

	// Without the shadowed data, it is purged, as compaction would.
	e2, tbl2 := purgeEngine(t, vfs.NewMem(), &clock, o)
	defer e2.Close()
	putCell(t, e2, k, tombCell(100, clock.Load()-100))
	_, err = tbl2.PrepareRepair("s1", []TokenRange{FullRing})
	require.NoError(t, err)
	m, err = tbl2.PendingMerkleTree("s1", FullRing, 0)
	require.NoError(t, err)
	require.Equal(t, Hash{}, m.Root())
}

// TestTombstoneCompactionSeesOtherSets checks that a single-sstable
// tombstone compaction is not chosen when the deletions shadow data in
// another repair set, which it could not purge (it would be rewritten in a
// loop).
func TestTombstoneCompactionSeesOtherSets(t *testing.T) {
	var clock atomic.Int64
	clock.Store(1_000_000)
	o := TableOptions{GCGraceSeconds: 10, TombstoneCompactionInterval: -1}
	e, tbl := purgeEngine(t, vfs.NewMem(), &clock, o)
	defer e.Close()
	for i := 0; i < 20; i++ {
		putCell(t, e, tokKey(byte(0x10+i), "k"), liveCell(50, "v"))
	}
	_, err := tbl.PrepareRepair("s0", []TokenRange{FullRing})
	require.NoError(t, err)
	_, err = tbl.FinishRepair("s0", clock.Load())
	require.NoError(t, err)
	for i := 0; i < 20; i++ {
		putCell(t, e, tokKey(byte(0x10+i), "k"), tombCell(100, clock.Load()))
	}
	require.NoError(t, tbl.Flush())
	clock.Add(100)
	e.mu.Lock()
	p := tbl.nextCompactionLocked()
	e.mu.Unlock()
	require.Nil(t, p)
}

// TestSetMerkleTrees validates the repaired and the unrepaired sets apart:
// each tree covers its set alone, and repaired sets that diverge differ.
func TestSetMerkleTrees(t *testing.T) {
	var clock atomic.Int64
	clock.Store(1_000_000)
	a, ta := purgeEngine(t, vfs.NewMem(), &clock, TableOptions{})
	defer a.Close()
	b, tb := purgeEngine(t, vfs.NewMem(), &clock, TableOptions{})
	defer b.Close()
	for _, hi := range []byte{0x10, 0x50, 0x90} {
		putCell(t, a, tokKey(hi, "x"), liveCell(1, "v"))
		putCell(t, b, tokKey(hi, "x"), liveCell(1, "v"))
	}
	for _, tbl := range []*Table{ta, tb} {
		_, err := tbl.PrepareRepair("s", []TokenRange{FullRing})
		require.NoError(t, err)
		_, err = tbl.FinishRepair("s", 500)
		require.NoError(t, err)
	}
	putCell(t, a, tokKey(0x30, "new"), liveCell(2, "v"))
	require.NoError(t, ta.Flush())

	tree := func(tbl *Table, set string) *MerkleTree {
		m, err := tbl.SetMerkleTree(set, FullRing, 4)
		require.NoError(t, err)
		return m
	}
	diff, err := tree(ta, SetRepaired).Diff(tree(tb, SetRepaired))
	require.NoError(t, err)
	require.Empty(t, diff, "the new write is not repaired")
	diff, err = tree(ta, SetUnrepaired).Diff(tree(tb, SetUnrepaired))
	require.NoError(t, err)
	require.Len(t, diff, 1)

	// A repaired row only one side has: the repaired sets disagree.
	_, err = ta.PrepareRepair("s2", []TokenRange{FullRing})
	require.NoError(t, err)
	_, err = ta.FinishRepair("s2", 600)
	require.NoError(t, err)
	diff, err = tree(ta, SetRepaired).Diff(tree(tb, SetRepaired))
	require.NoError(t, err)
	require.Len(t, diff, 1)
	diff, err = tree(ta, SetUnrepaired).Diff(tree(tb, SetUnrepaired))
	require.NoError(t, err)
	require.Empty(t, diff)

	_, err = ta.SetMerkleTree("pending", FullRing, 4)
	require.Error(t, err)
}
