package lsm

import (
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/pbonard/cassandra-room/internal/storage/row"
	"github.com/stretchr/testify/require"
)

// twTable returns a table in hourly time windows for picker tests, and a
// maker of files in a window over a token range [lo, hi] of the 64 parts
// of the token space, of a given run.
func twTable(o TableOptions) (*Table, func(window int64, size uint64, lo, hi int, run uint64) *fileMeta) {
	tbl := &Table{}
	o.TimeWindow = time.Hour
	tbl.opts.Store(&o)
	tbl.o().ensureDefaults()
	h := time.Hour.Microseconds()
	num := uint64(1000)
	part := uint64(math.MaxUint64 / 64)
	return tbl, func(window int64, size uint64, lo, hi int, run uint64) *fileMeta {
		num++
		return &fileMeta{num: num, run: run, maxTS: window*h + int64(num), size: size,
			smallest: makeKey(string(tokenKey(uint64(lo) * part))), largest: makeKey(string(tokenKey(uint64(hi)*part + part - 1)))}
	}
}

// TestSealedPickMultiFileRuns: late runs of a sealed window that are each
// cut into many files (sharded or fragmented) are compacted together, at
// most MaxSSTablesToCompact over any key, never one run alone (which only
// rewrites it, forever: counting files rather than runs did that).
func TestSealedPickMultiFileRuns(t *testing.T) {
	tbl, f := twTable(TableOptions{FlushSizeOverride: 64 << 20})
	tbl.files = []*fileMeta{f(9, 1, 0, 63, 0)} // window 9 is newest
	tbl.observeWindowsLocked(tbl.files)
	delete(tbl.recentWindows, 5)
	// Three runs of window 5, each in 64 files of a sixty-fourth, and a
	// newer one-file run spanning them all, which ties every slice into one
	// bucket of 193 files, 4 over each key.
	for r := uint64(1); r <= 3; r++ {
		for i := 0; i < 64; i++ {
			tbl.files = append(tbl.files, f(5, 1<<10, i, i, r))
		}
	}
	tbl.files = append(tbl.files, f(5, 1<<10, 0, 63, 4))
	tbl.o().MaxSSTablesToCompact = 2
	p := tbl.pickCompactionLocked()
	require.NotEmpty(t, p)
	n, _ := maxOverlap(p)
	require.Equal(t, 2, n, "the pick overlaps, within the limit")
	runs := map[uint64]bool{}
	for _, x := range p {
		runs[x.run] = true
	}
	require.Greater(t, len(runs), 1)
}

// TestSealedPickNoBridge: a late run spanning a sealed window's shards does
// not pull them into one compaction: no key is covered by four runs.
func TestSealedPickNoBridge(t *testing.T) {
	tbl, f := twTable(TableOptions{FlushSizeOverride: 1 << 20})
	tbl.files = []*fileMeta{f(9, 1, 0, 63, 0)}
	tbl.observeWindowsLocked(tbl.files)
	// Window 5 sealed per shard: four runs of a quarter each, similar in
	// density, and one late run of the same density spanning them all.
	for i := 0; i < 4; i++ {
		tbl.files = append(tbl.files, f(5, 150<<20, 16*i, 16*i+15, uint64(10+i)))
	}
	tbl.files = append(tbl.files, f(5, 600<<20, 0, 63, 20))
	require.Nil(t, tbl.pickCompactionLocked())
	// Density, not size: a shard of a quarter of the token space and size
	// S counts as 4S, so a run of 4S over the whole space is in its
	// bucket; still only two runs over any key.
	require.False(t, tbl.recentWindows[5])
}

// TestSealedPickSmallRunsFloor: late runs of scattered small sizes, below a
// sixteenth of the flush size, are compacted together.
func TestSealedPickSmallRunsFloor(t *testing.T) {
	tbl, f := twTable(TableOptions{FlushSizeOverride: 64 << 20})
	tbl.files = []*fileMeta{f(9, 1, 0, 63, 0)}
	tbl.observeWindowsLocked(tbl.files)
	tbl.files = append(tbl.files, f(5, 1<<10, 0, 63, 0), f(5, 3<<10, 0, 63, 0), f(5, 10<<10, 0, 63, 0))
	require.Nil(t, tbl.pickCompactionLocked())
	tbl.files = append(tbl.files, f(5, 30<<10, 0, 63, 0))
	require.Len(t, tbl.pickCompactionLocked(), 4)
}

// TestSealingOnlyWhenWhole: a recent window is not sealed by a pick that
// leaves an overlapping file out (more than MaxSSTablesToCompact), nor
// while another compaction of the window runs.
func TestSealingOnlyWhenWhole(t *testing.T) {
	tbl, f := twTable(TableOptions{MaxSSTablesToCompact: 4})
	tbl.files = []*fileMeta{f(5, 1, 0, 63, 0)}
	tbl.observeWindowsLocked(tbl.files)
	for range 4 {
		tbl.files = append(tbl.files, f(5, 1, 0, 63, 0))
	}
	tbl.files = append(tbl.files, f(6, 1, 0, 63, 0)) // window 5 is now past
	p := tbl.pickCompactionLocked()
	require.Len(t, p, 4)
	require.True(t, tbl.recentWindows[5], "the fifth file overlaps the output")

	tbl, f = twTable(TableOptions{})
	tbl.files = []*fileMeta{f(5, 1, 0, 63, 0)}
	tbl.observeWindowsLocked(tbl.files)
	busy := f(5, 1, 0, 63, 0)
	busy.compacting = true
	tbl.files = append(tbl.files, busy, f(5, 1, 0, 63, 0), f(5, 1, 0, 63, 0), f(6, 1, 0, 63, 0))
	require.Len(t, tbl.pickCompactionLocked(), 3)
	require.True(t, tbl.recentWindows[5], "the running compaction's output may overlap")

	// A seal of another bucket of the window (another key range) does not
	// hold the window back: their outputs do not overlap.
	tbl, f = twTable(TableOptions{})
	tbl.files = []*fileMeta{f(5, 1, 0, 31, 0)}
	tbl.observeWindowsLocked(tbl.files)
	tbl.files = append(tbl.files, f(5, 1, 0, 31, 0), f(5, 1, 32, 63, 0), f(5, 1, 32, 63, 0), f(6, 1, 0, 63, 0))
	p = tbl.pickCompactionLocked()
	require.Len(t, p, 2)
	require.True(t, tbl.recentWindows[5], "the other bucket still overlaps")
	for _, x := range p {
		require.True(t, x.sealing)
		x.compacting = true
	}
	require.Len(t, tbl.pickCompactionLocked(), 2)
	require.False(t, tbl.recentWindows[5], "sealed with the first seal running")
}

// TestSkippedWindowRecent: a flush bringing two new windows at once makes
// both recent, so the older one is still sealed.
func TestSkippedWindowRecent(t *testing.T) {
	tbl, f := twTable(TableOptions{})
	tbl.files = []*fileMeta{f(28, 1, 0, 63, 0)}
	tbl.observeWindowsLocked(tbl.files)
	flushed := []*fileMeta{f(29, 1, 0, 63, 0), f(29, 1, 0, 63, 0), f(30, 1, 0, 63, 0)}
	tbl.files = append(tbl.files, flushed...)
	tbl.observeWindowsLocked(flushed)
	require.True(t, tbl.recentWindows[29])
	require.Len(t, tbl.pickCompactionLocked(), 2, "window 29 is sealed")
}

// TestSetOptionsResetsWindows: changing the window length forgets the
// windows of the old one, which would otherwise make every new window look
// old.
func TestSetOptionsResetsWindows(t *testing.T) {
	e, err := Open("db", &Options{FS: vfs.NewMem(), DisableCompactions: true,
		TableOptions: func(TableID) TableOptions { return TableOptions{TimeWindow: time.Hour} }})
	require.NoError(t, err)
	defer e.Close()
	tbl, _ := e.CreateTable(1)
	ts := int64(1_700_000_000) * 1_000_000
	putCell(t, e, "a", liveCell(ts, "v"))
	require.NoError(t, tbl.Flush())
	e.mu.Lock()
	require.Equal(t, ts/time.Hour.Microseconds(), tbl.highestWindowSeen)
	e.mu.Unlock()
	tbl.SetOptions(TableOptions{TimeWindow: 24 * time.Hour})
	e.mu.Lock()
	defer e.mu.Unlock()
	require.Equal(t, ts/(24*time.Hour).Microseconds(), tbl.highestWindowSeen)
	require.Equal(t, tbl.highestWindowSeen, tbl.shardFromWindow())
}

// TestWindowOverflowSameRow: past maxSegregatedWindows windows in one
// flush, the parts of a row that land in one kept window are merged (two
// parts of one key in an sstable fail the flush).
func TestWindowOverflowSameRow(t *testing.T) {
	e, err := Open("db", &Options{FS: vfs.NewMem(), DisableCompactions: true,
		TableOptions: func(TableID) TableOptions { return TableOptions{TimeWindow: time.Hour} }})
	require.NoError(t, err)
	defer e.Close()
	tbl, _ := e.CreateTable(1)
	h := time.Hour.Microseconds()
	for i := 0; i < maxSegregatedWindows; i++ {
		putCell(t, e, fmt.Sprintf("a%03d", i), liveCell(int64(1000+i)*h, "v"))
	}
	// After the cap: two cells in two windows older than every kept one.
	require.NoError(t, e.Put(1, []byte("z"), row.Append(nil, &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: row.NoTimestamp},
		Cells: []row.Cell{{Column: 1, Timestamp: 1 * h, LocalDeletionTime: row.NoDeletionTime, Value: []byte("x")},
			{Column: 2, Timestamp: 2 * h, LocalDeletionTime: row.NoDeletionTime, Value: []byte("y")}}}), NoSync))
	require.NoError(t, tbl.Flush())
	require.Len(t, tableFileList(e, tbl), maxSegregatedWindows)
	got := scanAll(t, tbl, nil, nil)
	require.Equal(t, "y", got["z"]) // both cells kept (scanAll keeps the last)
	require.Len(t, got, maxSegregatedWindows+1)
}

// TestOutputShardsPerWindow: a compaction of several windows (major
// compaction, cleanup) is sharded for one window's density, not all of
// them at once.
func TestOutputShardsPerWindow(t *testing.T) {
	tbl, f := twTable(TableOptions{BaseShardCount: 1, MinSSTableSize: -1, TargetSSTableSize: 100 << 20, SSTableGrowth: -1})
	one := []*fileMeta{f(5, 100<<20, 0, 63, 0)}
	n1 := len(tbl.outputShards(one))
	var many []*fileMeta
	for w := int64(0); w < 16; w++ {
		many = append(many, f(w, 100<<20, 0, 63, 0))
	}
	require.Equal(t, n1, len(tbl.outputShards(many)))
	tbl.opts.Store(&TableOptions{BaseShardCount: 1, MinSSTableSize: -1, TargetSSTableSize: 100 << 20, SSTableGrowth: -1})
	tbl.o().ensureDefaults()
	require.Greater(t, len(tbl.outputShards(many)), n1, "without windows: sharded for all")
}

// TestSealingTruncatedOrBridged: a seal compaction of part of a bucket (the
// oldest MaxSSTablesToCompact) holds the window back, as its output
// overlaps the rest of the bucket; one of a whole bucket that a late file
// now bridges to the rest of the window does not.
func TestSealingTruncatedOrBridged(t *testing.T) {
	tbl, f := twTable(TableOptions{MaxSSTablesToCompact: 4})
	tbl.files = []*fileMeta{f(5, 1, 0, 63, 0)}
	tbl.observeWindowsLocked(tbl.files)
	for range 6 {
		tbl.files = append(tbl.files, f(5, 1, 0, 63, 0))
	}
	tbl.files = append(tbl.files, f(6, 1, 0, 63, 0))
	p := tbl.pickCompactionLocked()
	require.Len(t, p, 4)
	for _, x := range p {
		require.False(t, x.sealing, "part of its bucket")
		x.compacting = true
	}
	require.Len(t, tbl.pickCompactionLocked(), 3)
	require.True(t, tbl.recentWindows[5], "the first compaction's output overlaps")

	tbl, f = twTable(TableOptions{})
	tbl.files = []*fileMeta{f(5, 1, 0, 31, 0)}
	tbl.observeWindowsLocked(tbl.files)
	tbl.files = append(tbl.files, f(5, 1, 0, 31, 0), f(5, 1, 32, 63, 0), f(5, 1, 32, 63, 0), f(6, 1, 0, 63, 0))
	p = tbl.pickCompactionLocked()
	require.Len(t, p, 2)
	for _, x := range p {
		require.True(t, x.sealing)
		x.compacting = true
	}
	// A late file spanning both buckets lands before the second is picked:
	// it is late data, like any landing after the seal, and the window is
	// sealed (holding it back made every late flush during a seal cause
	// another whole-window compaction).
	tbl.files = append(tbl.files, f(5, 1, 0, 63, 0))
	require.Len(t, tbl.pickCompactionLocked(), 3)
	require.False(t, tbl.recentWindows[5])
}

// TestRunSpanSingleKeyFiles: a run of single-partition files covers the
// sum of their spans, not each the whole token space (the fallback for a
// span too narrow to measure applies to the run).
func TestRunSpanSingleKeyFiles(t *testing.T) {
	var own *ownership
	k := tokenKey(1 << 40)
	require.Less(t, own.rawSpan(k, k), minTokenCoverage)
	require.Equal(t, 1.0, own.span(k, k))
	// Three runs, each a 4 MiB file over a quarter of the token space and
	// three single-partition files elsewhere: as dense as 16 MiB over the
	// whole space. Counting each single-partition file as the whole space
	// made them as sparse as the fourth run, 4 MiB over the whole space,
	// and the four were compacted together.
	tbl, f := twTable(TableOptions{FlushSizeOverride: 1 << 20})
	tbl.files = []*fileMeta{f(9, 1, 0, 63, 0)}
	tbl.observeWindowsLocked(tbl.files)
	for r := uint64(1); r <= 3; r++ {
		tbl.files = append(tbl.files, f(5, 4<<20, 0, 15, r))
		for i := 0; i < 3; i++ {
			x := f(5, 1<<10, 0, 0, r)
			x.smallest = makeKey(string(tokenKey(uint64(40+i) << 58)))
			x.largest = x.smallest
			tbl.files = append(tbl.files, x)
		}
	}
	tbl.files = append(tbl.files, f(5, 4<<20, 0, 63, 4))
	require.Nil(t, tbl.pickCompactionLocked(), "three dense runs, the sparse one apart")
}

// TestSealedFloorBeforeFlush: before the table's first flush (no flush
// size observed), small late runs still share the floor's bucket.
func TestSealedFloorBeforeFlush(t *testing.T) {
	tbl, f := twTable(TableOptions{})
	tbl.files = []*fileMeta{f(9, 1, 0, 63, 0)}
	tbl.observeWindowsLocked(tbl.files)
	tbl.files = append(tbl.files, f(5, 1<<10, 0, 63, 0), f(5, 3<<10, 0, 63, 0), f(5, 10<<10, 0, 63, 0), f(5, 30<<10, 0, 63, 0))
	require.Len(t, tbl.pickCompactionLocked(), 4)
}

// TestNewTableWindowsRecent: a new table's first flush bringing several
// windows makes them all recent (none was sealed), unlike a reopened one.
func TestNewTableWindowsRecent(t *testing.T) {
	fs := vfs.NewMem()
	open := func() (*Engine, *Table) {
		e, err := Open("db", &Options{FS: fs, DisableCompactions: true,
			TableOptions: func(TableID) TableOptions { return TableOptions{TimeWindow: time.Hour} }})
		require.NoError(t, err)
		tbl, err := e.CreateTable(1)
		if err != nil {
			tbl = e.mu.tables[1]
		}
		return e, tbl
	}
	e, tbl := open()
	h := time.Hour.Microseconds()
	for w := int64(1); w <= 5; w++ {
		putCell(t, e, fmt.Sprintf("k%d", w), liveCell(w*h, "v"))
	}
	require.NoError(t, tbl.Flush())
	e.mu.Lock()
	for w := int64(1); w <= 5; w++ {
		require.True(t, tbl.recentWindows[w], "window %d", w)
	}
	e.mu.Unlock()
	require.NoError(t, e.Close())
	e, tbl = open()
	defer e.Close()
	e.mu.Lock()
	defer e.mu.Unlock()
	require.True(t, tbl.recentWindows[5])
	require.True(t, tbl.recentWindows[4])
	require.False(t, tbl.recentWindows[3], "reopened: older windows taken as sealed")
}

// TestEmptyTableWindowsRecent: a table with no sstables yet is new to its
// windows on every path (reopened with its rows only in the WAL, or after
// an ALTER of the window length): its first flush makes all its windows
// recent.
func TestEmptyTableWindowsRecent(t *testing.T) {
	h := time.Hour.Microseconds()
	fs := vfs.NewCrashableMem()
	opts := &Options{FS: fs, DisableCompactions: true,
		TableOptions: func(TableID) TableOptions { return TableOptions{TimeWindow: time.Hour} }}
	e, err := Open("db", opts)
	require.NoError(t, err)
	_, err = e.CreateTable(1)
	require.NoError(t, err)
	for w := int64(1); w <= 5; w++ {
		putCell(t, e, fmt.Sprintf("k%d", w), liveCell(w*h, "v"))
	}
	require.NoError(t, e.SyncWAL())
	crashed := fs.CrashClone(vfs.CrashCloneCfg{})
	require.NoError(t, e.Close())

	// Reopened with the rows only in the WAL: the replay flushes them.
	opts.FS = crashed
	e, err = Open("db", opts)
	require.NoError(t, err)
	tbl := e.mu.tables[1]
	e.mu.Lock()
	for w := int64(1); w <= 5; w++ {
		require.True(t, tbl.recentWindows[w], "replayed: window %d", w)
	}
	e.mu.Unlock()
	require.NoError(t, e.Close())

	// ALTER before any flush.
	e, err = Open("db2", &Options{FS: vfs.NewMem(), DisableCompactions: true,
		TableOptions: func(TableID) TableOptions { return TableOptions{TimeWindow: time.Hour} }})
	require.NoError(t, err)
	defer e.Close()
	tbl, err = e.CreateTable(1)
	require.NoError(t, err)
	tbl.SetOptions(TableOptions{TimeWindow: 2 * time.Hour})
	for w := int64(1); w <= 5; w++ {
		putCell(t, e, fmt.Sprintf("k%d", w), liveCell(2*w*h, "v"))
	}
	require.NoError(t, tbl.Flush())
	e.mu.Lock()
	defer e.mu.Unlock()
	for w := int64(1); w <= 5; w++ {
		require.True(t, tbl.recentWindows[w], "after ALTER: window %d", w)
	}
}
