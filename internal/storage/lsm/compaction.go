package lsm

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/pbonard/cassandra-room/internal/storage/row"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/sstable/block"
)

// TableOptions configures a table's compaction (Cassandra's per-table
// compaction options for UnifiedCompactionStrategy).
type TableOptions struct {
	// RowFilter, if set, makes a filter for each compaction shard: it sees
	// every row the shard writes, in key order, after purging, and may
	// rewrite or drop it. The database uses it for deletions that span
	// several rows (partition deletions, range tombstones), which the
	// row-at-a-time merger cannot apply.
	RowFilter func() RowFilter
	// ScalingParameters are UCS's W per level; the last one applies to all
	// further levels. W < 0 is leveled, W > 0 tiered. Defaults to {2}, which
	// is Cassandra's T4 (scaling_parameters).
	ScalingParameters []int
	// MaxSSTablesToCompact caps the inputs of one compaction. Defaults to 64
	// (max_sstables_to_compact in cassandra_latest.yaml).
	MaxSSTablesToCompact int
	// FlushSizeOverride fixes UCS's flush size m. Zero uses the observed flush
	// size, rounded up to a MiB (flush_size_override).
	FlushSizeOverride int64

	// Sharding (UCS's base_shard_count, target_sstable_size,
	// min_sstable_size, sstable_growth). The defaults are Cassandra's: 4,
	// 1 GiB, 100 MiB and 0.333.
	BaseShardCount    int
	TargetSSTableSize int64
	// MinSSTableSize: zero uses the default; negative disables it.
	MinSSTableSize int64
	// SSTableGrowth is λ in [0, 1]: zero uses the default; a negative value
	// means 0 (shard count grows with density, sstable size stays at the
	// target).
	SSTableGrowth float64
	// SerialOutputShards writes a compaction's output shards one after the
	// other instead of in parallel (parallelize_output_shards: false).
	SerialOutputShards bool
	// Compression is the block compression of the table's new sstables
	// (its compression option); existing files keep theirs until they are
	// rewritten.
	Compression Compression

	// FragmentSize, if positive, cuts each shard's compaction output into
	// fragments of about this size and releases inputs as the compaction
	// goes, as ScyllaDB's incremental compaction strategy does
	// (sstable_size_in_mb, 1000 MiB there). Zero uses the default, 1 GiB;
	// negative disables it.
	FragmentSize int64

	// TimeWindow, if positive, partitions the table by time window for
	// insert-only TTL tables (what Cassandra's TimeWindowCompactionStrategy
	// is for): flushes and compactions split rows by the window of their
	// write timestamps (microseconds, as Cassandra's), so no sstable holds
	// two windows' data, and UCS runs inside each window on its own (its
	// levels, buckets and shards). A window that stops being the newest is
	// then compacted until no two of its sstables overlap (one run per
	// shard), so its sstables expire whole together. Zero is one window
	// holding everything: plain UCS. Cassandra's default window is one day.
	TimeWindow time.Duration
	// UnsafeAggressiveExpiration is TWCS's
	// unsafe_aggressive_sstable_expiration: with time windows, fully
	// expired sstables are dropped without checking overlapping data. Only
	// for tables written with TTLs and never deleted from or overwritten:
	// otherwise dropped deletions can resurrect data.
	UnsafeAggressiveExpiration bool

	// Purging (M5). GCGraceSeconds is gc_grace_seconds: zero uses the
	// default, 864000 (10 days); negative means 0.
	GCGraceSeconds int64
	// OnlyPurgeRepairedTombstones is only_purge_repaired_tombstones:
	// deletions are purged only from repaired sstables (see PrepareRepair),
	// so data a replica has not repaired yet keeps its deletions until
	// every replica has them.
	OnlyPurgeRepairedTombstones bool
	// UncheckedTombstoneCompaction is unchecked_tombstone_compaction: skip
	// the overlap check before compacting an sstable for its tombstones.
	UncheckedTombstoneCompaction bool
	// SpaceAmplificationGoal, if above 1, is ScyllaDB ICS's
	// space_amplification_goal (valid in (1, 2]): when the two highest
	// density levels exceed it ((S0+S1)/S0), they are compacted together.
	SpaceAmplificationGoal float64
	// TombstoneThreshold is tombstone_threshold: an sstable whose estimated
	// ratio of droppable tombstones exceeds it is compacted on its own when
	// nothing else is due. Zero uses the default, 0.2; negative disables it.
	TombstoneThreshold float64
	// TombstoneCompactionInterval is tombstone_compaction_interval: the
	// minimum age of an sstable compacted for its tombstones. Zero uses the
	// default, one day; negative means 0.
	TombstoneCompactionInterval time.Duration
	// ExpiredCheckInterval is expired_sstable_check_frequency_seconds: how
	// often fully expired sstables are looked for. Zero uses the default,
	// 10 minutes; negative checks at every opportunity.
	ExpiredCheckInterval time.Duration
}

func (o *TableOptions) ensureDefaults() {
	if len(o.ScalingParameters) == 0 {
		o.ScalingParameters = []int{2}
	}
	if o.MaxSSTablesToCompact <= 0 {
		o.MaxSSTablesToCompact = 64
	}
	if o.BaseShardCount <= 0 {
		o.BaseShardCount = 4
	}
	if o.TargetSSTableSize <= 0 {
		o.TargetSSTableSize = 1 << 30
	}
	if o.MinSSTableSize == 0 {
		o.MinSSTableSize = 100 << 20
	}
	if o.SSTableGrowth == 0 {
		o.SSTableGrowth = 0.333
	}
	if o.FragmentSize == 0 {
		o.FragmentSize = 1 << 30
	}
	if o.GCGraceSeconds == 0 {
		o.GCGraceSeconds = 864000
	}
	if o.TombstoneThreshold == 0 {
		o.TombstoneThreshold = 0.2
	}
	if o.TombstoneCompactionInterval == 0 {
		o.TombstoneCompactionInterval = 24 * time.Hour
	}
	if o.ExpiredCheckInterval == 0 {
		o.ExpiredCheckInterval = 10 * time.Minute
	}
}

// gcBefore returns the local deletion time before which tombstones may be
// purged.
func (o *TableOptions) gcBefore(nowSec int64) int64 { return nowSec - max(o.GCGraceSeconds, 0) }

// fragmentSize is the fragment size in effect.
func (o *TableOptions) fragmentSize() int64 { return max(o.FragmentSize, 0) }

// TimeSplitter is implemented by Mergers that can split a row by write
// timestamp (row.Merger does); time windows use it to keep each
// sstable within one window.
type TimeSplitter interface {
	SplitByTimestamp(v []byte, bucket func(ts int64) int64) ([]row.Part, error)
}

// windowOfTS returns the time window of timestamp ts (microseconds).
func (o *TableOptions) windowOfTS(ts int64) int64 {
	if ts == math.MinInt64 {
		return math.MinInt64
	}
	w := o.windowMicros()
	q := ts / w
	if ts%w < 0 {
		q--
	}
	return q
}

// windowMicros is the window length in microseconds, the timestamps' unit
// (at least one).
func (o *TableOptions) windowMicros() int64 { return max(o.TimeWindow.Microseconds(), 1) }

// timeSplitter returns the function splitting rows by time window, or nil
// when output is not segregated (no time windows, or a Merger that cannot
// split).
func (t *Table) timeSplitter() func(v []byte) ([]row.Part, error) {
	if t.o().TimeWindow <= 0 {
		return nil
	}
	sp, ok := t.e.merger.(TimeSplitter)
	if !ok {
		return nil
	}
	bucket := t.o().windowOfTS
	return func(v []byte) ([]row.Part, error) { return sp.SplitByTimestamp(v, bucket) }
}

func (o *TableOptions) sstableGrowth() float64 { return min(max(o.SSTableGrowth, 0), 1) }

func (o *TableOptions) scalingParameter(level int) int {
	return o.ScalingParameters[min(level, len(o.ScalingParameters)-1)]
}

// fanout and threshold follow UnifiedCompactionStrategy.fanoutFromScaling-
// Parameter and thresholdFromScalingParameter.
func (o *TableOptions) fanout(level int) int {
	w := o.scalingParameter(level)
	if w < 0 {
		return 2 - w
	}
	return 2 + w
}

func (o *TableOptions) threshold(level int) int {
	if o.scalingParameter(level) < 0 {
		return 2
	}
	return o.fanout(level)
}

// flushSizeBytes is Controller.getFlushSizeBytes: the override, or the
// observed flush size rounded up to a whole MiB.
func (t *Table) flushSizeBytesLocked() float64 {
	if t.o().FlushSizeOverride > 0 {
		return float64(t.o().FlushSizeOverride)
	}
	return math.Ceil(t.flushSize/(1<<20)) * (1 << 20)
}

// observeFlushLocked updates the moving average of flush sizes.
func (t *Table) observeFlushLocked(size uint64) {
	if t.flushSize == 0 {
		t.flushSize = float64(size)
		return
	}
	t.flushSize = 0.8*t.flushSize + 0.2*float64(size)
}

// ucsLevel is a band of densities, as in UnifiedCompactionStrategy.Level.
type ucsLevel struct {
	index    int
	min, max float64
	files    []*fileMeta
}

// formLevels follows UnifiedCompactionStrategy.formLevels: files sorted by
// density fall into consecutive bands, the first ending at base·F and each
// next one F times higher.
func (t *Table) formLevelsLocked(files []*fileMeta) []*ucsLevel {
	files = slices.Clone(files)
	own := t.own.Load()
	slices.SortFunc(files, func(a, b *fileMeta) int { return cmp.Compare(own.density(a), own.density(b)) })
	f0 := float64(t.o().fanout(0))
	base := max(1<<20, t.flushSizeBytesLocked()) * (1 - 0.9/f0)
	maxDensity := math.Floor(base * f0)
	levels := []*ucsLevel{}
	level := &ucsLevel{index: 0, min: 0, max: maxDensity}
	for _, f := range files {
		d := own.density(f)
		for d >= level.max {
			levels = append(levels, level)
			next := level.index + 1
			minDensity := level.max
			level = &ucsLevel{
				index: next, min: minDensity,
				max: math.Floor(minDensity * float64(t.o().fanout(next))),
			}
		}
		level.files = append(level.files, f)
	}
	return append(levels, level)
}

// byLargest is a min-heap of files by largest key.
type byLargest []*fileMeta

func (h byLargest) Len() int { return len(h) }
func (h byLargest) Less(i, j int) bool {
	return bytes.Compare(h[i].largest.UserKey, h[j].largest.UserKey) < 0
}
func (h byLargest) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *byLargest) Push(x any)   { *h = append(*h, x.(*fileMeta)) }
func (h *byLargest) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// overlapSets follows Overlaps.constructOverlapSets: the minimal list of
// sets, in key order, such that files that do not overlap never share a set
// and, for every key, some set holds every file covering it. The largest
// set's size is the read amplification UCS's threshold controls.
func overlapSets(files []*fileMeta) [][]*fileMeta {
	if len(files) == 0 {
		return nil
	}
	files = slices.Clone(files)
	slices.SortFunc(files, func(a, b *fileMeta) int { return bytes.Compare(a.smallest.UserKey, b.smallest.UserKey) })
	var sets [][]*fileMeta
	var active byLargest
	startsAfter := func(f, g *fileMeta) bool { return bytes.Compare(f.smallest.UserKey, g.largest.UserKey) > 0 }
	for _, f := range files {
		if len(active) > 0 && startsAfter(f, active[0]) {
			sets = append(sets, slices.Clone([]*fileMeta(active)))
			for len(active) > 0 && startsAfter(f, active[0]) {
				heap.Pop(&active)
			}
		}
		heap.Push(&active, f)
	}
	return append(sets, slices.Clone([]*fileMeta(active)))
}

// maxOverlap returns the largest number of files that cover a common key,
// and those files.
func maxOverlap(files []*fileMeta) (int, []*fileMeta) {
	var best []*fileMeta
	for _, s := range overlapSets(files) {
		if len(s) > len(best) {
			best = s
		}
	}
	return len(best), best
}

// ucsBucket is a set of overlap sections compacted together.
type ucsBucket struct {
	sets       [][]*fileMeta
	maxOverlap int
}

// assignBuckets follows Overlaps.assignOverlapsIntoBuckets with the
// TRANSITIVE inclusion method: every set reaching the threshold is extended
// with neighbouring sets that share a file with it, transitively. The
// resulting buckets share no file, so they can be compacted in parallel.
func assignBuckets(threshold int, sets [][]*fileMeta) []ucsBucket {
	var buckets []ucsBucket
	lastEnd := -1
	for i := 0; i < len(sets); i++ {
		if len(sets[i]) < threshold {
			continue
		}
		all := map[*fileMeta]bool{}
		for _, f := range sets[i] {
			all[f] = true
		}
		intersects := func(s []*fileMeta) bool {
			for _, f := range s {
				if all[f] {
					return true
				}
			}
			return false
		}
		j := i - 1
		for ; j > lastEnd && intersects(sets[j]); j-- {
			for _, f := range sets[j] {
				all[f] = true
			}
		}
		start := j + 1
		for j = i + 1; j < len(sets) && intersects(sets[j]); j++ {
			for _, f := range sets[j] {
				all[f] = true
			}
		}
		b := ucsBucket{sets: sets[start:j]}
		for _, s := range b.sets {
			b.maxOverlap = max(b.maxOverlap, len(s))
		}
		buckets = append(buckets, b)
		i = j - 1
		lastEnd = i
	}
	return buckets
}

// files returns the bucket's files, newest (by maximum timestamp) first, as
// Bucket.allSSTablesSorted.
func (b *ucsBucket) files() []*fileMeta {
	seen := map[*fileMeta]bool{}
	var out []*fileMeta
	for _, s := range b.sets {
		for _, f := range s {
			if !seen[f] {
				seen[f] = true
				out = append(out, f)
			}
		}
	}
	slices.SortStableFunc(out, func(a, b *fileMeta) int {
		if c := cmp.Compare(b.maxTS, a.maxTS); c != 0 {
			return c
		}
		return cmp.Compare(b.maxSeq, a.maxSeq)
	})
	return out
}

// pullOldest follows Overlaps.pullLastWithOverlapLimit: the oldest files
// such that no overlap section holds more than limit of them.
func (b *ucsBucket) pullOldest(limit int) []*fileMeta {
	all := b.files()
	selected := make([]int, len(b.sets))
	for n := 0; n < len(all); n++ {
		f := all[len(all)-1-n]
		for i, s := range b.sets {
			if slices.Contains(s, f) {
				if selected[i]++; selected[i] > limit {
					return all[len(all)-n:]
				}
			}
		}
	}
	return all
}

// constructPick follows Bucket.constructPick: compact the whole bucket,
// unless compaction is late, in which case pick the oldest files that
// preserve the hierarchy's structure.
func (t *Table) constructPick(index int, b *ucsBucket) []*fileMeta {
	count := b.maxOverlap
	fanout := t.o().fanout(index)
	maxToCompact := max(fanout, t.o().MaxSSTablesToCompact)
	switch {
	case count <= fanout:
		return b.files()
	case count <= fanout*t.o().fanout(index+1) || maxToCompact == fanout:
		if count <= maxToCompact {
			return b.files()
		}
		return b.pullOldest(maxToCompact)
	default:
		return b.pullOldest(t.selectPickSize(index, count, maxToCompact))
	}
}

// selectPickSize follows Bucket.selectPickSize: when compaction is far
// behind, compact as many sstables as needed to reach a level directly.
func (t *Table) selectPickSize(index, count, maxToCompact int) int {
	limit := min(maxToCompact, count)
	pickSize, nextStep := 0, t.o().fanout(index)
	for i := index; ; {
		pickSize = nextStep
		i++
		nextStep *= t.o().fanout(i)
		if nextStep > limit {
			break
		}
	}
	if t.o().scalingParameter(index) < 0 {
		pickSize *= limit / pickSize
	}
	return pickSize
}

// ucsPick chooses a compaction among files with UCS's rules
// (UnifiedCompactionStrategy.chooseCompactionPick and
// Level.getCompactionPick): in each level, a bucket chosen uniformly at
// random among those with the level's highest overlap (reservoir sampling,
// as Cassandra does); across levels, the highest overlap, ties going to the
// lower level.
//
// One deliberate difference: Cassandra compares levels by their maximum
// overlap even when it is below the level's threshold (no pick), which with
// per-level scaling parameters can discard a valid pick from a lower level;
// here only levels with a pick compete.
func (t *Table) ucsPickLocked(files []*fileMeta) []*fileMeta {
	p, _ := t.ucsPickScoredLocked(files)
	return p
}

// ucsPickScoredLocked is ucsPickLocked, also returning how far the pick's
// level is past its threshold (its overlap over the threshold), which
// ranks picks of different time windows.
func (t *Table) ucsPickScoredLocked(files []*fileMeta) ([]*fileMeta, float64) {
	var best []*fileMeta
	bestOverlap := 0
	score := 0.0
	for _, level := range t.formLevelsLocked(files) {
		threshold := t.o().threshold(level.index)
		var chosen *ucsBucket
		matching := 0
		buckets := assignBuckets(threshold, overlapSets(level.files))
		top := 0
		for i := range buckets {
			top = max(top, buckets[i].maxOverlap)
		}
		for i := range buckets {
			if buckets[i].maxOverlap == top {
				matching++
				if rand.IntN(matching) == 0 {
					chosen = &buckets[i]
				}
			}
		}
		if chosen == nil || chosen.maxOverlap <= bestOverlap {
			continue
		}
		bestOverlap = chosen.maxOverlap
		best = t.constructPick(level.index, chosen)
		score = float64(chosen.maxOverlap) / float64(threshold)
	}
	return best, score
}

// timeWindow returns the window of a file's newest data
// (TimeWindowCompactionStrategy.getWindowBoundsInMillis, by maximum
// timestamp in microseconds).
func (o *TableOptions) timeWindow(f *fileMeta) int64 { return o.windowOfTS(f.maxTS) }

// timeWindowPickLocked runs UCS inside each time window (TableOptions.
// TimeWindow): files are grouped by the window of their newest data, and
// each window gets its own UCS pick over its own levels, so data of
// different windows is never compacted together. Two kinds of windows
// differ:
//
//   - a past window still "recent" (it was the newest seen, which never
//     moves back, and has not been sealed since; ScyllaDB's
//     recent_active_windows) is compacted down to one run, the sstables
//     sharing a key with another all at once (UCS's buckets with a
//     threshold of 2), until no two of its sstables overlap; it is then
//     sealed, and expires whole;
//   - a sealed window (past, no longer recent) only receives late writes
//     (repair, hints, streaming): its runs are size-tiered
//     (sealedPickLocked), so late runs compact with runs of their size,
//     not with the window's sealed data;
//   - the newest window gets the table's UCS rules.
//
// Across windows, the pick furthest past its threshold wins (overlap, or
// runs, over threshold); ties go to the newer window, so ingestion never waits for an
// older window's compaction.
func (t *Table) timeWindowPickLocked(files []*fileMeta) []*fileMeta {
	windows := map[int64][]*fileMeta{}
	var keys []int64
	for _, f := range files {
		w := t.o().timeWindow(f)
		if windows[w] == nil {
			keys = append(keys, w)
		}
		windows[w] = append(windows[w], f)
	}
	if len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	slices.Reverse(keys)
	t.observeWindowsLocked(files)
	now := t.highestWindowSeen
	var best []*fileMeta
	bestScore := 0.0
	sealing, seal, sealed := false, false, int64(0)
	for _, w := range keys {
		fs := windows[w]
		if w >= now {
			t.recentWindows[w] = true
		}
		var pick []*fileMeta
		var score float64
		last, isSeal := false, false
		switch {
		case w < now && t.recentWindows[w]:
			pick, score, isSeal, last = t.sealPickLocked(fs)
			if pick == nil && !t.windowCompactingLocked(w, true) {
				delete(t.recentWindows, w) // sealed: one run
			}
		case w < now:
			pick, score = t.sealedPickLocked(fs)
		default:
			pick, score = t.ucsPickScoredLocked(fs)
		}
		if len(pick) >= 2 && score > bestScore {
			best, bestScore = pick, score
			// Not while a compaction other than a seal of another bucket
			// (a UCS one, started while the window was the newest) uses
			// the window's files: its output may overlap this one's.
			sealing, seal, sealed = last && !t.windowCompactingLocked(w, false), isSeal, w
		}
	}
	if seal {
		// A whole bucket: its output overlaps none of the window's other
		// buckets (windowCompactingLocked).
		for _, f := range best {
			f.sealing = true
		}
	}
	if sealing {
		// The pick seals the window: what lands in it from now on is late
		// data, size-tiered (sealedPickLocked), not another whole-window
		// compaction.
		delete(t.recentWindows, sealed)
	}
	return best
}

// observeWindowsLocked records the windows of files the table now holds
// (on open, flush, import and each pick). A window newer than the newest
// seen becomes the newest, and it and every window between the two are
// recent, to be sealed once past: a flush or import can bring several
// windows at once, and a window skipped over would never be sealed. The
// first time (an engine opening, or a table's first flush), the newest two
// windows are recent: the one before the newest may not have been sealed
// before a restart (recent windows are not kept across restarts); older
// ones are taken as sealed, as resealing each would rewrite them all with
// their late runs.
func (t *Table) observeWindowsLocked(files []*fileMeta) {
	if t.o().TimeWindow <= 0 || len(files) == 0 {
		return
	}
	if t.recentWindows == nil {
		t.recentWindows = map[int64]bool{}
	}
	var ws []int64
	for _, f := range files {
		if w := t.o().timeWindow(f); !slices.Contains(ws, w) {
			ws = append(ws, w)
		}
	}
	slices.Sort(ws)
	slices.Reverse(ws)
	if !t.windowSeen {
		for _, w := range ws[:min(2, len(ws))] {
			t.recentWindows[w] = true
		}
		t.highestWindowSeen, t.windowSeen = ws[0], true
	} else {
		for _, w := range ws {
			if w > t.highestWindowSeen {
				t.recentWindows[w] = true
			}
		}
		t.highestWindowSeen = max(t.highestWindowSeen, ws[0])
	}
	t.currentWindow.Store(t.highestWindowSeen)
	t.currentWindowSeen.Store(true)
}

// resetWindowsLocked forgets the windows seen, when the window length
// changes: window numbers of one length mean nothing in another.
func (t *Table) resetWindowsLocked() {
	for _, f := range t.files {
		f.sealing = false // of windows of the old length
	}
	// With no sstables, as a new table (newTable): all windows recent.
	t.highestWindowSeen, t.windowSeen, t.recentWindows = math.MinInt64, len(t.files) == 0, nil
	t.currentWindowSeen.Store(false)
	t.observeWindowsLocked(t.files)
}

// runID identifies the run f belongs to: the files one flush or compaction
// wrote together (a file written alone is its own run).
func (f *fileMeta) runID() uint64 {
	if f.run != 0 {
		return f.run
	}
	return f.num
}

// sealedPickLocked picks the late runs to compact in a sealed window. Late
// writes reach an old window in runs much smaller than a flush, which UCS
// would all put in its level 0 and merge regardless of size, again and
// again with the bigger runs made of earlier ones, and with the window's
// sealed data while the window is small. Instead runs (the files one flush
// or compaction wrote) are size-tiered as STCS buckets sstables: by
// density (size over the share of the token space the run covers, so a
// shard of a sealed window counts as the whole window), runs within 0.5
// to 1.5 times a bucket's average together, and every run below a floor
// (a sixteenth of the flush size, as STCS's min_sstable_size: 16 MiB for
// 256 MiB flushes) in one bucket, so late runs of scattered small sizes
// still merge. A higher floor merges the bigger runs made of earlier late
// runs with every few new ones again. In a bucket, the
// files of runs that cover a common key (UCS's overlap buckets) are
// compacted once that key is covered by the level-0 threshold's number of
// runs (4 with T4): a run spanning several shards of the sealed data does
// not pull them all in. Late data thus grows by that factor at each merge
// and meets the sealed data only once it is as dense. The score is that
// overlap over the threshold.
func (t *Table) sealedPickLocked(files []*fileMeta) ([]*fileMeta, float64) {
	type run struct {
		files      []*fileMeta
		size, span float64
	}
	own := t.own.Load()
	byID := map[uint64]*run{}
	var runs []*run
	for _, f := range files {
		r := byID[f.runID()]
		if r == nil {
			r = &run{}
			byID[f.runID()] = r
			runs = append(runs, r)
		}
		r.files = append(r.files, f)
		r.size += float64(f.size)
		r.span += own.rawSpan(f.smallest.UserKey, f.largest.UserKey)
	}
	for _, r := range runs {
		// The fallback for a span too narrow to measure (one partition)
		// applies to the run as a whole, not to each of its files: a run of
		// single-partition shards would otherwise count each as the whole
		// token space.
		if r.span = min(r.span, 1); r.span < minTokenCoverage {
			r.span = 1
		}
	}
	floor := max(1<<20, t.flushSizeBytesLocked()) / 16 // as formLevelsLocked, before any flush
	density := func(r *run) float64 { return max(r.size/r.span, floor) }
	slices.SortStableFunc(runs, func(a, b *run) int { return cmp.Compare(density(a), density(b)) })
	type bucket struct {
		runs []*run
		avg  float64
	}
	var buckets []*bucket
	for _, r := range runs {
		d := density(r)
		if n := len(buckets); n > 0 {
			if b := buckets[n-1]; d >= 0.5*b.avg && d <= 1.5*b.avg {
				b.avg = (b.avg*float64(len(b.runs)) + d) / float64(len(b.runs)+1)
				b.runs = append(b.runs, r)
				continue
			}
		}
		buckets = append(buckets, &bucket{runs: []*run{r}, avg: d})
	}
	// A run's files do not overlap each other, so the number of files over
	// a key is the number of runs over it.
	threshold := t.o().threshold(0)
	var best *ucsBucket
	for _, b := range buckets {
		if len(b.runs) < threshold {
			continue
		}
		var fs []*fileMeta
		for _, r := range b.runs {
			fs = append(fs, r.files...)
		}
		for _, ob := range assignBuckets(threshold, overlapSets(fs)) {
			if best == nil || ob.maxOverlap > best.maxOverlap {
				best = &ob
			}
		}
	}
	if best == nil {
		return nil, 0
	}
	return overlappingPick(best, max(2, t.o().MaxSSTablesToCompact)), float64(best.maxOverlap) / float64(threshold)
}

// sealPickLocked picks, among a window's files, the sstables to compact so
// that no two overlap: the bucket of overlapping sstables (threshold 2)
// with the most sstables over a common key, its oldest MaxSSTablesToCompact
// at most. Its score is that overlap over 2; whole reports that the pick is
// the whole bucket, and last that besides no two of the window's other
// files overlap: once it is compacted, the window is sealed (its buckets
// share no key, so their outputs do not overlap).
func (t *Table) sealPickLocked(files []*fileMeta) (pick []*fileMeta, score float64, whole, last bool) {
	var chosen *ucsBucket
	buckets := assignBuckets(2, overlapSets(files))
	for i := range buckets {
		if chosen == nil || buckets[i].maxOverlap > chosen.maxOverlap {
			chosen = &buckets[i]
		}
	}
	if chosen == nil {
		return nil, 0, false, false
	}
	pick = overlappingPick(chosen, max(2, t.o().MaxSSTablesToCompact))
	// Whole: the bucket is compacted whole, so its output overlaps no file
	// of the window's other buckets. Last only then: a file of the bucket
	// left out overlaps the output.
	whole = len(pick) == len(chosen.files())
	rest := slices.DeleteFunc(slices.Clone(files), func(f *fileMeta) bool { return slices.Contains(pick, f) })
	n, _ := maxOverlap(rest)
	return pick, float64(chosen.maxOverlap) / 2, whole, whole && n < 2
}

// overlappingPick returns a bucket's files or, when more than limit cover
// a key, its oldest files such that no key is covered by more than limit
// (as UCS bounds max_sstables_to_compact): with limit at least 2, that is
// files of two runs at least, which overlap.
func overlappingPick(b *ucsBucket, limit int) []*fileMeta {
	if b.maxOverlap <= limit {
		return b.files()
	}
	return b.pullOldest(limit)
}

// shardFromWindow is the oldest window whose flushed (or imported) rows
// are cut at shard boundaries: the newest window seen, or every window
// until one is.
func (t *Table) shardFromWindow() int64 {
	if !t.currentWindowSeen.Load() {
		return math.MinInt64
	}
	return t.currentWindow.Load()
}

// windowCompactingLocked reports whether a compaction is using a file of
// window w (the window cannot be told sealed from the other files alone);
// with seals false, a compaction sealing a whole bucket of the window does
// not count: its bucket shared no key with the window's others when it was
// picked, so their outputs do not overlap. A file flushed or imported into
// the window since may overlap its output, as late data does any sealed
// window's (and is size-tiered with the window's runs, as that is):
// waiting for it would make every late flush during a seal cause another
// whole-window compaction. A part of a bucket (the oldest
// MaxSSTablesToCompact) is not marked, as the rest of its bucket overlaps.
func (t *Table) windowCompactingLocked(w int64, seals bool) bool {
	return slices.ContainsFunc(t.files, func(f *fileMeta) bool {
		return f.compacting && (seals || !f.sealing) && t.o().timeWindow(f) == w
	})
}

// pickCompactionLocked chooses the next compaction for the table among the
// files no compaction is using, or returns nil.
func (t *Table) pickCompactionLocked() []*fileMeta {
	var candidates []*fileMeta
	for _, f := range t.files {
		if !f.compacting {
			candidates = append(candidates, f)
		}
	}
	if t.o().TimeWindow > 0 {
		return t.timeWindowPickLocked(candidates)
	}
	return t.ucsPickLocked(candidates)
}

// compactionPick is a compaction to run.
type compactionPick struct {
	inputs []*fileMeta
	// dropOnly deletes fully expired inputs without reading them.
	dropOnly bool
	// single is a compaction of one sstable for its droppable tombstones.
	single bool
	// keep, if set, drops every row whose key it rejects (cleanup).
	keep func(key []byte) bool
	// unreffed holds inputs whose reference the compaction dropped when it
	// released them early. Guarded by Engine.mu.
	unreffed map[*fileMeta]bool
	// repair is the repair status of the output: that of the inputs' set,
	// which cannot change while they compact.
	repair repairStatus
}

// nextCompactionLocked chooses the next compaction for the table: fully
// expired sstables first (checked every ExpiredCheckInterval), then UCS's
// pick (in each time window, with windows), then an sstable worth
// compacting for its tombstones.
//
// The repaired, the unrepaired and each pending repair set compact apart
// (Cassandra's CompactionStrategyManager holds a strategy for each): the
// pickers run on each set in turn, and the output keeps the set's status.
// Fully expired sstables are dropped from any set.
func (t *Table) nextCompactionLocked() *compactionPick {
	now := t.e.opts.Now()
	if t.o().ExpiredCheckInterval < 0 || now.Sub(t.lastExpiredCheck) >= t.o().ExpiredCheckInterval {
		t.lastExpiredCheck = now
		if expired := t.fullyExpiredLocked(now.Unix()); len(expired) > 0 {
			return &compactionPick{inputs: expired, dropOnly: true}
		}
	}
	sets := t.repairSetsLocked()
	if len(sets) > 1 {
		all := t.files
		t.allFiles = all
		defer func() { t.files, t.allFiles = all, nil }()
	}
	for _, set := range sets {
		t.files = set
		if p := t.nextInSetLocked(now); p != nil {
			p.repair = statusOfSet(p.inputs)
			return p
		}
	}
	return nil
}

// nextInSetLocked chooses the next compaction among t.files, for
// nextCompactionLocked.
func (t *Table) nextInSetLocked(now time.Time) *compactionPick {
	if inputs := t.pickCompactionLocked(); len(inputs) >= 2 {
		return &compactionPick{inputs: inputs}
	}
	if f := t.dueFileLocked(now.Unix()); f != nil {
		return &compactionPick{inputs: []*fileMeta{f}, single: true}
	}
	// ScyllaDB ICS's cross-tier jobs run only once the table has no other
	// compaction, as there.
	if t.o().TimeWindow <= 0 && !slices.ContainsFunc(t.files, func(f *fileMeta) bool { return f.compacting }) {
		if inputs := t.garbageCollectionJobLocked(now.Unix()); len(inputs) >= 2 {
			return &compactionPick{inputs: inputs, single: true}
		}
		if inputs := t.spaceAmplificationJobLocked(); len(inputs) >= 2 {
			return &compactionPick{inputs: inputs}
		}
	}
	return nil
}

// levelsWithFiles returns UCS's density levels that hold files, lowest
// density first.
func (t *Table) levelsWithFiles() []*ucsLevel {
	var out []*ucsLevel
	for _, l := range t.formLevelsLocked(t.files) {
		if len(l.files) > 0 {
			out = append(out, l)
		}
	}
	return out
}

// garbageCollectionJobLocked follows ScyllaDB ICS's
// find_garbage_collection_job: an sstable whose tombstones are worth
// dropping by age and ratio, but which worthDroppingTombstones rejects
// because overlapping sstables may hold the data they shadow, is compacted
// with its whole density level and the next one up (the next one down for
// the top level), so the tombstones meet that data and can be purged.
// Levels are searched from the top, as ICS searches tiers from the largest.
func (t *Table) garbageCollectionJobLocked(nowSec int64) []*fileMeta {
	if t.o().TombstoneThreshold < 0 {
		return nil
	}
	gcBefore := t.o().gcBefore(nowSec)
	levels := t.levelsWithFiles()
	for i := len(levels) - 1; i >= 0; i-- {
		want := false
		for _, f := range levels[i].files {
			if t.tombstoneCandidateLocked(f, nowSec, gcBefore) {
				// Blocked by overlapping data of the same repair set, which
				// compacting the levels together can meet; data of other
				// sets never is.
				if _, ok := t.worthDroppingTombstonesLocked(f, nowSec, gcBefore); !ok {
					if _, inSet := t.worthDroppingAmongLocked(f, nowSec, gcBefore, t.files); !inSet {
						want = true
						break
					}
				}
			}
		}
		if !want {
			continue
		}
		inputs := slices.Clone(levels[i].files)
		switch {
		case i+1 < len(levels):
			inputs = append(inputs, levels[i+1].files...)
		case i > 0:
			inputs = append(inputs, levels[i-1].files...)
		}
		return inputs
	}
	return nil
}

// spaceAmplificationJobLocked follows ScyllaDB ICS's space amplification
// goal: with SpaceAmplificationGoal set, if the two highest density levels
// hold more than that many times the highest level's size ((S0+S1)/S0),
// they are compacted together, bounding the space overwritten data takes.
func (t *Table) spaceAmplificationJobLocked() []*fileMeta {
	goal := t.o().SpaceAmplificationGoal
	if goal <= 0 {
		return nil
	}
	levels := t.levelsWithFiles()
	if len(levels) < 2 {
		return nil
	}
	size := func(l *ucsLevel) (n uint64) {
		for _, f := range l.files {
			n += f.size
		}
		return n
	}
	top, next := levels[len(levels)-1], levels[len(levels)-2]
	// The fragments of one run can fall in different density levels (a
	// shard's last fragment is smaller); compacting a single run with
	// itself would only rewrite it, again and again.
	runs := map[uint64]bool{}
	for _, f := range append(slices.Clone(top.files), next.files...) {
		runs[f.runID()] = true
	}
	if len(runs) < 2 {
		return nil
	}
	s0, s1 := size(top), size(next)
	if s0 == 0 || float64(s0+s1)/float64(s0) <= goal {
		return nil
	}
	return append(slices.Clone(top.files), next.files...)
}

// fullyExpiredLocked follows CompactionController.getFullyExpiredSSTables:
// candidates are sstables whose every part is deleted or expired before
// gcBefore (maximum local deletion time); the smallest timestamp of the
// overlapping sstables that still hold data (maximum local deletion time at
// or after gcBefore) and of the memtables bounds what they could shadow;
// candidates whose newest data is older than that are dropped without being
// read. Cassandra takes each memtable's minimum timestamp as a whole; the
// engine scans the memtables over the candidate's key range (bounded, and
// treated as holding the oldest data past the bound), which is never less
// strict for the keys concerned.
func (t *Table) fullyExpiredLocked(nowSec int64) []*fileMeta {
	gcBefore := t.o().gcBefore(nowSec)
	expiredBy := func(f *fileMeta) bool {
		return f.stats.valid && f.stats.maxLDT < gcBefore && f.stats.maxLDT <= nowSec
	}
	var expired []*fileMeta
	aggressive := t.o().TimeWindow > 0 && t.o().UnsafeAggressiveExpiration
	for _, c := range t.files {
		if c.compacting || !expiredBy(c) || !t.purgesLocked(c) {
			continue
		}
		if aggressive {
			// getFullyExpiredSSTables with ignoreOverlaps: no check of the
			// data the sstable's deletions might shadow elsewhere.
			expired = append(expired, c)
			continue
		}
		minOther := t.memtableMinTSLocked(c.smallest.UserKey, c.largest.UserKey)
		for _, f := range t.files {
			if f == c || expiredBy(f) ||
				bytes.Compare(f.largest.UserKey, c.smallest.UserKey) < 0 ||
				bytes.Compare(f.smallest.UserKey, c.largest.UserKey) > 0 {
				continue
			}
			minOther = min(minOther, f.minTS)
		}
		if c.maxTS < minOther {
			expired = append(expired, c)
		}
	}
	return expired
}

// memtableScanLimit bounds the memtable entries memtableMinTSLocked reads;
// past it the memtables are assumed to hold arbitrarily old data.
const memtableScanLimit = 4096

// memtableMinTSLocked returns the smallest timestamp of the memtables'
// entries in [lo, hi], math.MaxInt64 if there are none, or math.MinInt64 if
// that cannot be told cheaply.
func (t *Table) memtableMinTSLocked(lo, hi []byte) int64 {
	mems := []*memTable{t.mem}
	for _, im := range t.imm {
		mems = append(mems, im.mem)
	}
	minTS, n := int64(math.MaxInt64), 0
	for _, m := range mems {
		for nd := m.seekGE(lo, math.MaxUint64); nd != nil && bytes.Compare(nd.key, hi) <= 0; nd = nd.next() {
			if n++; n > memtableScanLimit {
				return math.MinInt64
			}
			ts, _, ok, err := t.e.merger.Timestamps(nd.value)
			if err != nil {
				return math.MinInt64
			}
			if ok {
				minTS = min(minTS, ts)
			}
		}
	}
	return minTS
}

// worthDroppingTombstonesLocked follows
// AbstractCompactionStrategy.worthDroppingTombstones: the sstable must be
// older than TombstoneCompactionInterval and its estimated ratio of
// droppable tombstones to cells above TombstoneThreshold; then, unless
// UncheckedTombstoneCompaction, either nothing overlaps it, or it is fully
// expired, or the share of its keys outside the overlapping sstables'
// token ranges, times the ratio, is still above the threshold (Cassandra
// estimates that share from index samples; the engine assumes keys spread
// evenly over the sstable's token span).
func (t *Table) worthDroppingTombstonesLocked(f *fileMeta, nowSec, gcBefore int64) (float64, bool) {
	return t.worthDroppingAmongLocked(f, nowSec, gcBefore, t.everyFileLocked())
}

// everyFileLocked returns every sstable of the table, while the pickers see
// only one repair set in t.files: data a deletion may shadow can be in
// any set.
func (t *Table) everyFileLocked() []*fileMeta {
	if t.allFiles != nil {
		return t.allFiles
	}
	return t.files
}

// worthDroppingAmongLocked is worthDroppingTombstonesLocked with the
// overlapping sstables taken from files.
func (t *Table) worthDroppingAmongLocked(f *fileMeta, nowSec, gcBefore int64, files []*fileMeta) (float64, bool) {
	o := t.o()
	if !f.stats.valid {
		return 0, false
	}
	// Cassandra: now < created + interval means not yet. The engine also
	// never picks a file written in the current second, so a file whose
	// tombstones cannot be dropped yet is not rewritten in a loop when the
	// interval is 0.
	if nowSec < f.stats.created+int64(max(o.TombstoneCompactionInterval, 0)/time.Second) || f.stats.created >= nowSec {
		return 0, false
	}
	if !t.tombstoneCandidateLocked(f, nowSec, gcBefore) {
		return 0, false
	}
	ratio := f.stats.droppableRatio(gcBefore)
	if o.UncheckedTombstoneCompaction {
		return ratio, true
	}
	var overlaps []*fileMeta
	for _, g := range files {
		if g != f && bytes.Compare(g.largest.UserKey, f.smallest.UserKey) >= 0 &&
			bytes.Compare(g.smallest.UserKey, f.largest.UserKey) <= 0 {
			overlaps = append(overlaps, g)
		}
	}
	if len(overlaps) == 0 {
		return ratio, true
	}
	if f.stats.maxLDT < gcBefore && f.stats.maxLDT <= nowSec {
		minOther := t.memtableMinTSLocked(f.smallest.UserKey, f.largest.UserKey)
		for _, g := range overlaps {
			if !(g.stats.valid && g.stats.maxLDT < gcBefore) {
				minOther = min(minOther, g.minTS)
			}
		}
		if f.maxTS < minOther {
			return ratio, true
		}
	}
	remaining := uncoveredTokenShare(f, overlaps)
	return ratio, remaining*ratio > o.TombstoneThreshold
}

// tombstoneCandidateLocked is the first half of worthDroppingTombstones:
// old enough, and enough droppable tombstones.
func (t *Table) tombstoneCandidateLocked(f *fileMeta, nowSec, gcBefore int64) bool {
	o := t.o()
	if !f.stats.valid || !t.purgesLocked(f) {
		return false
	}
	if nowSec < f.stats.created+int64(max(o.TombstoneCompactionInterval, 0)/time.Second) || f.stats.created >= nowSec {
		return false
	}
	return f.stats.droppableRatio(gcBefore) > o.TombstoneThreshold
}

// uncoveredTokenShare returns the share of f's token span that no overlap's
// token range covers.
func uncoveredTokenShare(f *fileMeta, overlaps []*fileMeta) float64 {
	lo, hi := keyToken(f.smallest.UserKey), keyToken(f.largest.UserKey)
	type span struct{ a, b uint64 }
	var spans []span
	for _, g := range overlaps {
		a, b := max(keyToken(g.smallest.UserKey), lo), min(keyToken(g.largest.UserKey), hi)
		if a <= b {
			spans = append(spans, span{a, b})
		}
	}
	slices.SortFunc(spans, func(x, y span) int { return cmp.Compare(x.a, y.a) })
	total := float64(hi-lo) + 1
	covered, next := 0.0, lo
	for _, s := range spans {
		a := max(s.a, next)
		if a > s.b {
			continue
		}
		covered += float64(s.b-a) + 1
		if s.b == math.MaxUint64 {
			break
		}
		next = s.b + 1
	}
	return max(0, 1-covered/total)
}

// dueFileLocked returns an sstable worth compacting on its own for its
// tombstones (worthDroppingTombstonesLocked): with time windows the one
// holding the oldest data, as ScyllaDB's TWCS picks; otherwise
// the largest, as SizeTieredCompactionStrategy picks. Cassandra 5.0's UCS
// has no single-sstable tombstone compactions; the engine adds them to UCS
// tables, as this design's due-file picking.
func (t *Table) dueFileLocked(nowSec int64) *fileMeta {
	if t.o().TombstoneThreshold < 0 {
		return nil
	}
	gcBefore := t.o().gcBefore(nowSec)
	var best *fileMeta
	for _, f := range t.files {
		if f.compacting {
			continue
		}
		if _, ok := t.worthDroppingTombstonesLocked(f, nowSec, gcBefore); !ok {
			continue
		}
		switch {
		case best == nil:
			best = f
		case t.o().TimeWindow > 0 && f.minTS < best.minTS:
			best = f // ScyllaDB's TWCS: the oldest data first
		case t.o().TimeWindow <= 0 && f.size > best.size:
			best = f
		}
	}
	return best
}

// maybeScheduleCompactionsLocked starts compactions, round-robin across
// tables, up to MaxConcurrentCompactions. A table may run several at once:
// each pick excludes files other compactions use, and UCS's buckets do not
// share files.
func (e *Engine) maybeScheduleCompactionsLocked() {
	if e.mu.bgErr != nil || e.mu.closed || e.opts.DisableCompactions {
		return
	}
	ids := make([]TableID, 0, len(e.mu.tables))
	for id := range e.mu.tables {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for progress := true; progress; {
		progress = false
		for _, id := range ids {
			if e.mu.compactions >= e.opts.MaxConcurrentCompactions {
				return
			}
			t := e.mu.tables[id]
			if t.majorPending || t.repairPause > 0 {
				continue
			}
			p := t.nextCompactionLocked()
			if p == nil {
				continue
			}
			for _, f := range p.inputs {
				f.compacting = true
				f.refs.Add(1)
			}
			e.mu.compactions++
			e.compactWG.Add(1)
			go e.runCompaction(t, p)
			progress = true
		}
	}
}

func (e *Engine) runCompaction(t *Table, p *compactionPick) {
	defer e.compactWG.Done()
	err := e.compact(t, p)
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, f := range p.inputs {
		f.compacting, f.sealing = false, false
		if !p.unreffed[f] {
			f.unref()
		}
	}
	e.mu.compactions--
	if err != nil && !e.mu.closed && !t.dropped.Load() {
		e.setBackgroundErrorLocked(fmt.Errorf("lsm: compaction failed: %w", err))
	}
	e.mu.cond.Broadcast()
	e.maybeScheduleCompactionsLocked()
}

// Compact runs a major compaction of the table (Cassandra's nodetool
// compact): it flushes, waits for the table's running compactions, then
// merges all of its sstables, purging what the purge rule allows, into one
// set of shards. Background compactions of the table pause meanwhile.
func (t *Table) Compact() error { return t.majorCompaction(nil, nil) }

// Cleanup rewrites the table without the rows whose key keep rejects
// (nodetool cleanup: data of ranges the node no longer replicates). Rows
// written meanwhile are not affected. If dirty is set, only the sstables
// it reports may hold rejected keys (given their smallest and largest
// keys) are rewritten, as Cassandra's cleanup skips sstables fully in the
// node's ranges.
func (t *Table) Cleanup(keep func(key []byte) bool, dirty func(smallest, largest []byte) bool) error {
	return t.majorCompaction(keep, dirty)
}

func (t *Table) majorCompaction(keep func(key []byte) bool, dirty func(smallest, largest []byte) bool) error {
	if err := t.Flush(); err != nil {
		return err
	}
	e := t.e
	e.mu.Lock()
	t.majorPending = true
	defer func() {
		e.mu.Lock()
		t.majorPending = false
		e.maybeScheduleCompactionsLocked()
		e.mu.Unlock()
	}()
	for {
		if err := e.checkUsableLocked(); err != nil {
			e.mu.Unlock()
			return err
		}
		if t.dropped.Load() {
			e.mu.Unlock()
			return ErrUnknownTable
		}
		if !slices.ContainsFunc(t.files, func(f *fileMeta) bool { return f.compacting }) {
			break
		}
		e.mu.cond.Wait()
	}
	files := slices.Clone(t.files)
	if dirty != nil {
		files = slices.DeleteFunc(files, func(f *fileMeta) bool { return !dirty(f.smallest.UserKey, f.largest.UserKey) })
	}
	if len(files) == 0 {
		e.mu.Unlock()
		return nil
	}
	// Each repair set compacts on its own. Every input is marked first, so
	// no repair step changes a set meanwhile.
	all := t.files
	t.files = files
	sets := t.repairSetsLocked()
	t.files = all
	var picks []*compactionPick
	for _, set := range sets {
		for _, f := range set {
			f.compacting = true
			f.refs.Add(1)
		}
		picks = append(picks, &compactionPick{inputs: set, keep: keep, repair: statusOfSet(set)})
		e.mu.compactions++
		e.compactWG.Add(1)
	}
	e.mu.Unlock()
	for _, p := range picks {
		e.runCompaction(t, p)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.checkUsableLocked()
}

// errCompactionAborted stops a compaction when the engine closes or the
// table is dropped.
var errCompactionAborted = errors.New("lsm: compaction aborted")

// outputShards returns the key ranges, [lower, upper) with nil for open
// ends, of the shards a compaction of inputs writes: UCS splits output at
// fixed token boundaries chosen from the output's estimated density, so a
// partition is never split and shards can be written in parallel.
func (t *Table) outputShards(inputs []*fileMeta) [][2][]byte {
	lo, hi := inputs[0].smallest.UserKey, inputs[0].largest.UserKey
	for _, f := range inputs {
		if bytes.Compare(f.smallest.UserKey, lo) < 0 {
			lo = f.smallest.UserKey
		}
		if bytes.Compare(f.largest.UserKey, hi) > 0 {
			hi = f.largest.UserKey
		}
	}
	own := t.own.Load()
	density := own.combinedDensity(inputs)
	if t.o().TimeWindow > 0 {
		// Output is split by window too, so each window's output is what
		// the shards divide: a major compaction or cleanup of every window
		// would otherwise be cut into shards sized for all of them at once.
		byWindow := map[int64][]*fileMeta{}
		for _, f := range inputs {
			w := t.o().timeWindow(f)
			byWindow[w] = append(byWindow[w], f)
		}
		density = 0
		for _, fs := range byWindow {
			density = max(density, own.combinedDensity(fs))
		}
	}
	bounds := own.boundaries(t.o().numShards(density))
	var out [][2][]byte
	var lower []byte
	for _, b := range bounds {
		if bytes.Compare(b, lo) <= 0 {
			lower = b
			continue
		}
		out = append(out, [2][]byte{lower, b})
		lower = b
		if bytes.Compare(b, hi) > 0 {
			return out
		}
	}
	return append(out, [2][]byte{lower, nil})
}

// compact merges the inputs into sstables, one run per output shard, and
// installs them. Fragments of each key are merged with the Merger, and what
// the purge rule allows is dropped (see compactShard). A drop-only pick
// installs no output.
//
// With FragmentSize, each shard's output is cut into fragments of about that
// size (at partition boundaries), and inputs are released as the compaction
// goes, as ScyllaDB's incremental compaction does: once every shard covering
// an input has sealed output past the input's last key, the sealed outputs
// and the exhausted inputs are swapped in one manifest edit, and the
// inputs' space can be reclaimed before the compaction ends. Inputs that
// contributed to a row whose deletion was purged are released together
// only, so a purged tombstone never disappears while older data it shadowed
// is still stored in an input (Scylla keeps such tombstones in side
// sstables instead). Every edit leaves a complete table: a crash or failure
// keeps what was installed, and the rest of the inputs.
func (e *Engine) compact(t *Table, p *compactionPick) error {
	c := &compaction{e: e, t: t, p: p, inputs: p.inputs}
	if !p.dropOnly {
		c.shards = t.outputShards(p.inputs)
	}
	c.init()
	errs := make([]error, len(c.shards))
	run := func(i int) {
		e.compactionSem <- struct{}{}
		defer func() { <-e.compactionSem }()
		errs[i] = c.compactShard(i)
		c.shardFinished(i, errs[i])
	}
	if t.o().SerialOutputShards || len(c.shards) <= 1 {
		for i := range c.shards {
			if run(i); errs[i] != nil {
				break
			}
		}
	} else {
		var wg sync.WaitGroup
		for i := range c.shards {
			wg.Add(1)
			go func() { defer wg.Done(); run(i) }()
		}
		wg.Wait()
	}
	if err := errors.Join(errs...); err != nil {
		c.discardPending()
		if errors.Is(err, errCompactionAborted) {
			return nil
		}
		return err
	}
	// Install what is left: the remaining outputs and inputs.
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.installLocked(true); err != nil {
		c.discardPendingLocked()
		return err
	}
	switch {
	case p.dropOnly:
		e.metrics.expiredDropped.Add(int64(len(p.inputs)))
	case p.single:
		e.metrics.tombstoneCompactions.Add(1)
	default:
		e.metrics.compactions.Add(1)
	}
	return nil
}

// compaction is the state of one running compaction, shared by its shard
// tasks.
type compaction struct {
	e      *Engine
	t      *Table
	p      *compactionPick
	inputs []*fileMeta
	shards [][2][]byte
	nums   map[uint64]bool // input file numbers

	mu sync.Mutex
	// Per shard: finished, and the key below which all of its output is
	// sealed.
	done     []bool
	progress [][]byte
	// pending holds sealed outputs not yet installed.
	pending []*fileMeta
	// released marks inputs already swapped out.
	released []bool
	// group is a union-find over inputs: inputs that contributed to a row
	// whose deletion was purged are released together.
	group []int
	// installs counts manifest edits made by this compaction.
	installs int
	// runs maps output buckets to run identifiers (see fileMeta.run).
	runs map[int64]uint64
}

func (c *compaction) init() {
	c.nums = map[uint64]bool{}
	for _, f := range c.inputs {
		c.nums[f.num] = true
	}
	c.done = make([]bool, len(c.shards))
	c.progress = make([][]byte, len(c.shards))
	c.released = make([]bool, len(c.inputs))
	c.group = make([]int, len(c.inputs))
	for i := range c.group {
		c.group[i] = i
	}
}

// runID returns the run identifier of the compaction's output in bucket
// (one run per time window, one in all otherwise): the number of its first
// file.
func (c *compaction) runID(bucket int64, num uint64) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.runs == nil {
		c.runs = map[int64]uint64{}
	}
	if c.runs[bucket] == 0 {
		c.runs[bucket] = num
	}
	return c.runs[bucket]
}

func (c *compaction) find(i int) int {
	for c.group[i] != i {
		c.group[i] = c.group[c.group[i]]
		i = c.group[i]
	}
	return i
}

// tie puts the given inputs in one release group.
func (c *compaction) tie(inputs []int) {
	if len(inputs) < 2 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.find(inputs[0])
	for _, i := range inputs[1:] {
		c.group[c.find(i)] = r
	}
}

// exhaustedLocked reports whether every shard covering input i has sealed
// output past its last key, or finished.
func (c *compaction) exhaustedLocked(i int) bool {
	f := c.inputs[i]
	for s, b := range c.shards {
		if (b[1] != nil && bytes.Compare(f.smallest.UserKey, b[1]) >= 0) ||
			(b[0] != nil && bytes.Compare(f.largest.UserKey, b[0]) < 0) {
			continue // shard s does not cover f
		}
		if c.done[s] {
			continue
		}
		// progress[s] is an exclusive bound: every row below it is sealed.
		if c.progress[s] == nil || bytes.Compare(f.largest.UserKey, c.progress[s]) >= 0 {
			return false
		}
	}
	return true
}

// sealed records an output fragment of shard s, after which every row of
// the shard below bound is in sealed output, and releases inputs it
// completes.
func (c *compaction) sealed(s int, out *fileMeta, bound []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.pending = append(c.pending, out)
	c.progress[s] = bound
	before := c.installs
	err := c.installLocked(false)
	if err == nil && c.installs > before && c.e.testAfterEarlyRelease != nil {
		c.e.testAfterEarlyRelease()
	}
	return err
}

func (c *compaction) shardFinished(s int, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err == nil {
		c.done[s] = true
	}
}

// installLocked swaps sealed outputs for released inputs in one manifest
// edit. With final, every remaining input is released; otherwise only
// release groups whose inputs are all exhausted, and nothing happens if
// there are none.
func (c *compaction) installLocked(final bool) error {
	e, t := c.e, c.t
	var release []int
	if final {
		for i := range c.inputs {
			if !c.released[i] {
				release = append(release, i)
			}
		}
	} else {
		if t.o().fragmentSize() <= 0 {
			return nil
		}
		ready := map[int]bool{}
		for i := range c.inputs {
			if c.released[i] {
				continue
			}
			r := c.find(i)
			ok, seen := ready[r]
			if !seen {
				ok = true
				for j := range c.inputs {
					if c.find(j) == r && !c.released[j] && !c.exhaustedLocked(j) {
						ok = false
						break
					}
				}
				ready[r] = ok
			}
			if ok {
				release = append(release, i)
			}
		}
		if len(release) == 0 {
			return nil
		}
	}
	out := c.pending
	if len(out) > 0 {
		if err := syncDir(e.fs, t.dir); err != nil {
			return err
		}
	}
	e.manifestMu.Lock()
	defer e.manifestMu.Unlock()
	e.mu.Lock()
	if e.mu.closed || t.dropped.Load() {
		e.mu.Unlock()
		return errCompactionAborted
	}
	for _, f := range out {
		f.repair = c.p.repair
	}
	te := &tableEdit{id: t.id, added: out}
	for _, i := range release {
		te.deleted = append(te.deleted, c.inputs[i].num)
	}
	manifest, nextFileNum := e.mu.manifest, e.mu.nextFileNum
	e.mu.Unlock()
	if err := manifest.write(&versionEdit{tables: []*tableEdit{te}, nextFileNum: nextFileNum}); err != nil {
		return err
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	gone := map[*fileMeta]bool{}
	for _, i := range release {
		gone[c.inputs[i]] = true
		c.released[i] = true
	}
	if !final {
		// Drop the compaction's reference on inputs released early, so
		// their space is reclaimed once readers finish with them. Every
		// shard's source on them is closed: a shard covering an exhausted
		// input either finished, or has sealed output past its last key,
		// which its source had to be advanced past (and closed) first.
		for _, i := range release {
			f := c.inputs[i]
			f.obsolete.Store(true)
			if c.p.unreffed == nil {
				c.p.unreffed = map[*fileMeta]bool{}
			}
			c.p.unreffed[f] = true
			f.unref()
		}
	}
	files := slices.Clone(out)
	var size uint64
	for _, f := range out {
		size += f.size
	}
	for _, f := range t.files {
		if !gone[f] {
			files = append(files, f)
		}
	}
	sortFilesNewestFirst(files)
	t.files = files
	for f := range gone {
		f.obsolete.Store(true)
	}
	t.publishLocked()
	e.metrics.bytesCompacted.Add(int64(size))
	if !final {
		e.metrics.earlyReleases.Add(int64(len(release)))
	}
	c.pending = nil
	c.installs++
	return nil
}

func (c *compaction) discardPending() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.discardPendingLocked()
}

func (c *compaction) discardPendingLocked() {
	for _, f := range c.pending {
		f.reader.close()
		_ = c.e.fs.Remove(f.path)
	}
	c.pending = nil
}

// compactShard merges the inputs' rows in shard s into sstables: one, or a
// run of fragments of about FragmentSize cut at partition boundaries.
//
// Rows are purged (row.PurgeAndSummarize) when some input may hold a
// deletion older than gcBefore; otherwise rows are copied without being
// decoded, and the output's timestamps and summary are bounded by the
// inputs'.
func (c *compaction) compactShard(s int) error {
	e, t := c.e, c.t
	lower, upper := c.shards[s][0], c.shards[s][1]
	var in []*fileMeta
	var inIdx []int // index in c.inputs
	for i, f := range c.inputs {
		if (upper == nil || bytes.Compare(f.smallest.UserKey, upper) < 0) &&
			(lower == nil || bytes.Compare(f.largest.UserKey, lower) >= 0) {
			in = append(in, f)
			inIdx = append(inIdx, i)
		}
	}
	if len(in) == 0 {
		return nil
	}
	// The buffer pool is released after the iterators that use it close
	// (deferred calls run last-in, first-out).
	var bp block.BufferPool
	bp.Init(2*len(in)+4, block.ForCompaction)
	defer bp.Release()
	mi := mergingIter{merger: e.merger, upper: upper, closeExhausted: true}
	defer mi.close()
	srcInput := map[source]int{}
	// The output's timestamp range is the union of the inputs': merging only
	// keeps or drops existing cells and deletions, so the union bounds the
	// output's range. A wider range is safe: reads stop early only below a
	// file's maxTS, and purging treats minTS as possibly-older data.
	minTS, maxTS := int64(math.MaxInt64), int64(math.MinInt64)
	for j, f := range in {
		src, err := newCompactionSource(f.reader, &bp)
		if err != nil {
			return err
		}
		mi.sources = append(mi.sources, src)
		srcInput[src] = inIdx[j]
		minTS, maxTS = min(minTS, f.minTS), max(maxTS, f.maxTS)
	}

	nowSec := e.opts.Now().Unix()
	gcBefore := t.o().gcBefore(nowSec)
	if t.o().OnlyPurgeRepairedTombstones && !c.p.repair.repaired() {
		gcBefore = math.MinInt64 // only_purge_repaired_tombstones
	}
	purger, _ := e.merger.(Purger)
	purge := false
	if purger != nil {
		for _, f := range in {
			// Files without a summary may hold anything. Rows are decoded
			// to purge deletions past gcBefore, and to drop the values of
			// expired cells.
			if !f.stats.valid || (f.stats.minLDT < gcBefore && f.stats.minLDT <= nowSec) ||
				(f.stats.minValueExpiry != row.NoDeletionTime && f.stats.minValueExpiry <= nowSec) {
				purge = true
			}
		}
	}
	var lookup *purgeLookup
	if purge {
		lookup = &purgeLookup{e: e, t: t, inputs: c.nums}
		defer lookup.close()
	}

	// Output builders, one per bucket: the time window of the data with
	// time windows (rows split by timestamp), a single bucket otherwise.
	split := t.timeSplitter()
	type outBuilder struct {
		b                 *sstBuilder
		firstKey, lastKey []byte
	}
	builders := map[int64]*outBuilder{}
	var windows windowCap // windows this shard writes
	var buckets []int64   // open buckets, for a deterministic order
	decode := purge || split != nil
	start := func(bucket int64) (*outBuilder, error) {
		e.mu.Lock()
		num := e.mu.nextFileNum
		e.mu.nextFileNum++
		e.mu.Unlock()
		sb, err := newSSTBuilder(e.fs, t.dir, num, t.writerOpts(), e.merger, decode, nowSec)
		if err != nil {
			return nil, err
		}
		if !decode {
			sb.minTS, sb.maxTS = minTS, maxTS
			if purger != nil {
				sb.stats = unionStats(nowSec, in)
			} else {
				sb.stats = fileStats{}
			}
		}
		ob := &outBuilder{b: sb}
		builders[bucket] = ob
		buckets = append(buckets, bucket)
		slices.Sort(buckets)
		return ob, nil
	}
	// seal finishes bucket's builder. next is the key about to be written
	// (nil at the end): every row below it, and below the first key of every
	// other open builder, is then in sealed output.
	seal := func(bucket int64, next []byte) error {
		ob := builders[bucket]
		delete(builders, bucket)
		buckets = slices.DeleteFunc(buckets, func(x int64) bool { return x == bucket })
		out, err := ob.b.finish()
		path := ob.b.path
		if err != nil || out == nil {
			return err
		}
		if err := e.openFile(t, out); err != nil {
			_ = e.fs.Remove(path)
			return err
		}
		out.run = c.runID(bucket, out.num)
		bound := next
		for _, o := range builders {
			if bound == nil || bytes.Compare(o.firstKey, bound) < 0 {
				bound = o.firstKey
			}
		}
		if bound == nil {
			// Nothing pending and no next row: everything is sealed.
			bound = append(slices.Clone(ob.lastKey), 0)
		}
		return c.sealed(s, out, slices.Clone(bound))
	}
	fail := func(err error) error {
		for _, ob := range builders {
			ob.b.abort()
		}
		return err
	}
	fragment := uint64(t.o().fragmentSize())
	// Inputs can only be released early if some shard seals a fragment
	// before the end; below one fragment's worth of input there is nothing
	// to release, so purged rows need not tie their inputs.
	var inSize uint64
	for _, f := range in {
		inSize += f.size
	}
	incremental := fragment > 0 && inSize > fragment
	var filter RowFilter
	var filterEnv *FilterEnv
	if t.o().RowFilter != nil {
		filter = t.o().RowFilter()
		filterEnv = &FilterEnv{NowSec: nowSec, GCBefore: gcBefore, MaxPurgeable: func(lo, hi []byte, minTS, maxTS int64) (int64, error) {
			if lookup == nil {
				lookup = &purgeLookup{e: e, t: t, inputs: c.nums}
			}
			return lookup.maxPurgeableRange(lo, hi, minTS, maxTS)
		}}
		defer func() {
			if lookup != nil && !purge {
				lookup.close()
			}
		}()
	}
	var purged []byte
	var contrib []int
	// The inputs that hold entries of the filter's current group (a
	// partition): the filter may drop an entry because of another one of
	// the group, held by another input (a row shadowed by a partition or
	// range deletion), and if that deletion is purged, the two inputs must
	// be released together, or the row would come back while the other
	// input stays live.
	var group []int
	grouping := false // the filter calls Group
	inGroup := make([]bool, len(c.inputs))
	addToGroup := func() {
		for _, ent := range mi.cur {
			if i := srcInput[ent.src]; !inGroup[i] {
				inGroup[i] = true
				group = append(group, i)
			}
		}
	}
	if filterEnv != nil && incremental {
		filterEnv.Group = func() {
			grouping = true
			for _, i := range group {
				inGroup[i] = false
			}
			group = group[:0]
			addToGroup()
		}
	}
	var hist ldtHistogram // deletion times of the current row, if not split
	ok := false
	if lower == nil {
		ok = mi.first()
	} else {
		ok = mi.seekGE(lower)
	}
	for n := 1; ok; ok, n = mi.next(), n+1 {
		if n%1024 == 0 && (e.unusable.Load() || t.dropped.Load()) {
			return fail(errCompactionAborted)
		}
		if c.p.keep != nil && !c.p.keep(mi.key) {
			continue
		}
		value := mi.value
		var rs *row.Stats
		if filter != nil && incremental {
			addToGroup()
		}
		if purge {
			// One decoding purges the row and yields its statistics.
			key := mi.key
			hist = ldtHistogram{}
			out, changed, purgedSome, empty, st, err := purger.PurgeAndSummarize(purged[:0], value, nowSec, gcBefore, func(minTS, maxTS int64) (int64, error) {
				return lookup.maxPurgeable(key, minTS, maxTS)
			}, func(ldt int64) { hist.add(ldt, 1) })
			if err != nil {
				return fail(err)
			}
			if purgedSome && incremental && len(mi.cur) > 1 {
				// The inputs holding this row's fragments are released
				// together: a purged deletion may have shadowed data in
				// another of them. Dropping an expired cell's value does
				// not tie them: the cell stays and shadows what it did.
				contrib = contrib[:0]
				for _, ent := range mi.cur {
					contrib = append(contrib, srcInput[ent.src])
				}
				c.tie(contrib)
			}
			if empty {
				continue
			}
			if changed {
				purged, value = out, out
			}
			rs = &st
		}
		if filter != nil {
			out, drop, err := filter.Filter(mi.key, value, filterEnv)
			if err != nil {
				return fail(err)
			}
			if (drop || out != nil) && incremental {
				// The entry's own inputs and, if the filter groups
				// entries, the group's.
				contrib = contrib[:0]
				for _, ent := range mi.cur {
					contrib = append(contrib, srcInput[ent.src])
				}
				if grouping {
					contrib = append(contrib, group...)
				}
				c.tie(contrib)
			}
			if drop {
				continue
			}
			if out != nil {
				value, rs = out, nil
				if decode {
					st, err := e.merger.(Purger).Summarize(value, nil)
					if err != nil {
						return fail(err)
					}
					rs = &st
				}
			}
		}
		parts := []row.Part{{Value: value}}
		if split != nil {
			var err error
			if parts, err = split(value); err != nil {
				return fail(err)
			}
			if parts, err = windows.capParts(parts, e.merger); err != nil {
				return fail(err)
			}
			if len(parts) > 1 {
				rs = nil // statistics per part, computed by the builders
			}
		}
		for _, part := range parts {
			ob := builders[part.Bucket]
			// Cut a fragment at a partition boundary once it is large.
			if ob != nil && fragment > 0 && ob.b.w.EstimatedSize() >= fragment && keyToken(mi.key) != keyToken(ob.lastKey) {
				if err := seal(part.Bucket, mi.key); err != nil {
					return fail(err)
				}
				ob = nil
			}
			if ob == nil {
				var err error
				if ob, err = start(part.Bucket); err != nil {
					return fail(err)
				}
				ob.firstKey = slices.Clone(mi.key)
			}
			var err error
			if rs != nil {
				for i := range hist.points {
					ob.b.stats.hist.add(hist.points[i], hist.counts[i])
				}
				err = ob.b.addSummarized(mi.key, part.Value, mi.trailer, rs)
			} else {
				err = ob.b.add(mi.key, part.Value, mi.trailer)
			}
			if err != nil {
				return fail(err)
			}
			ob.lastKey = append(ob.lastKey[:0], mi.key...)
		}
	}
	if mi.e != nil {
		return fail(mi.e)
	}
	for len(buckets) > 0 {
		if err := seal(buckets[0], nil); err != nil {
			return fail(err)
		}
	}
	return nil
}

// RowFilter rewrites or drops rows during a compaction (TableOptions).
type RowFilter interface {
	// Filter returns the row to write instead of value (nil to keep
	// value), or drop true to write nothing.
	Filter(key, value []byte, env *FilterEnv) (out []byte, drop bool, err error)
}

// FilterEnv is what a RowFilter may consult.
type FilterEnv struct {
	NowSec, GCBefore int64
	// MaxPurgeable is the smallest timestamp of the data in [lo, hi)
	// outside the compaction: a deletion of that range older than it
	// shadows nothing that survives the compaction.
	MaxPurgeable func(lo, hi []byte, minTS, maxTS int64) (int64, error)
	// Group, when not nil, is for a filter whose decisions depend on
	// earlier entries (a partition's deletions): it calls it at the first
	// entry of each group of entries that depend on each other. Dropping
	// or changing an entry then keeps every sstable holding entries of its
	// group until all of them are compacted (when a large compaction
	// releases its inputs as it goes).
	Group func()
}

// maxPurgeable returns the smallest timestamp of key's data outside a
// compaction (DeletionPurger's maxPurgeableTimestamp): in every memtable,
// including entries not yet visible to readers, and in every sstable of the
// table's current state other than the compaction's inputs. A deletion
// older than that cannot shadow anything stored elsewhere.
//
// Only the decision for deletions with timestamps in [minTS, maxTS]
// matters: sources whose data is all newer than maxTS are skipped, and once
// a source at or below minTS is found nothing can be purged, so it returns
// math.MinInt64.
//
// As in Cassandra, a write arriving later with an older timestamp than a
// purged deletion is not shadowed by it: gc_grace_seconds is the bound on
// how late such writes (hints, repair) may arrive.
func (e *Engine) maxPurgeable(t *Table, inputs map[uint64]bool, key []byte, minTS, maxTS int64) (int64, error) {
	p := purgeLookup{e: e, t: t, inputs: inputs}
	defer p.close()
	return p.maxPurgeable(key, minTS, maxTS)
}

// purgeLookup answers maxPurgeable for the rows of one compaction shard,
// which come in key order. It keeps one point iterator per sstable it has
// looked in (holding a reference on the file), instead of creating one per
// row, so repeated lookups reuse the iterator and its loaded blocks. Each
// lookup still reads the table's current state, so sstables and memtables
// that appeared since earlier rows are seen.
type purgeLookup struct {
	e      *Engine
	t      *Table
	inputs map[uint64]bool
	iters  map[uint64]*lookupIter
}

type lookupIter struct {
	f  *fileMeta
	it sstable.Iterator
}

func (p *purgeLookup) close() {
	for _, li := range p.iters {
		_ = li.it.Close()
		li.f.unref()
	}
	p.iters = nil
}

// iter returns the cached iterator for f, creating it.
func (p *purgeLookup) iter(f *fileMeta) (sstable.Iterator, error) {
	if li := p.iters[f.num]; li != nil {
		return li.it, nil
	}
	it, err := f.reader.r.NewPointIter(context.Background(), sstable.IterOptions{
		FilterBlockSizeLimit: sstable.AlwaysUseFilterBlock,
		Env:                  sstable.NoReadEnv,
		ReaderProvider:       sstable.MakeTrivialReaderProvider(f.reader.r),
	})
	if err != nil {
		return nil, err
	}
	f.refs.Add(1) // keeps the file open while the iterator lives
	if p.iters == nil {
		p.iters = map[uint64]*lookupIter{}
	}
	p.iters[f.num] = &lookupIter{f: f, it: it}
	return it, nil
}

// maxPurgeableRange is maxPurgeable for every key in [lo, hi) (a whole
// partition): the smallest timestamp of the range's data outside the
// compaction. In an sstable it reads up to rangeScanLimit rows of the
// range, then falls back to the file's smallest timestamp.
func (p *purgeLookup) maxPurgeableRange(lo, hi []byte, minTS, maxTS int64) (int64, error) {
	e, t, inputs := p.e, p.t, p.inputs
	s := t.acquireState()
	defer s.release()
	limit := int64(math.MaxInt64)
	note := func(v []byte) error {
		lo, _, ok, err := e.merger.Timestamps(v)
		if ok {
			limit = min(limit, lo)
		}
		return err
	}
	for _, m := range s.mems {
		for n := m.seekGE(lo, math.MaxUint64); n != nil && bytes.Compare(n.key, hi) < 0; n = n.next() {
			if err := note(n.value); err != nil {
				return 0, err
			}
		}
		if limit <= minTS {
			return math.MinInt64, nil
		}
	}
	for _, f := range s.files {
		if inputs[f.num] || f.minTS >= limit || f.minTS > maxTS ||
			bytes.Compare(hi, f.smallest.UserKey) <= 0 || bytes.Compare(lo, f.largest.UserKey) > 0 {
			continue
		}
		var src tableSource
		if err := src.init(f.reader, lo, hi, false); err != nil {
			return 0, err
		}
		n := 0
		kv := src.it.SeekGE(lo, 0)
		for ; kv != nil; kv = src.it.Next() {
			if n++; n > rangeScanLimit {
				limit = min(limit, f.minTS)
				break
			}
			v, _, err := kv.Value(nil)
			if err == nil {
				err = note(v)
			}
			if err != nil {
				_ = src.it.Close()
				return 0, err
			}
		}
		err := src.it.Error()
		if cerr := src.it.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return 0, err
		}
		if limit <= minTS {
			return math.MinInt64, nil
		}
	}
	return limit, nil
}

// rangeScanLimit bounds the rows maxPurgeableRange reads per sstable.
const rangeScanLimit = 256

func (p *purgeLookup) maxPurgeable(key []byte, minTS, maxTS int64) (int64, error) {
	e, t, inputs := p.e, p.t, p.inputs
	s := t.acquireState()
	defer s.release()
	limit := int64(math.MaxInt64)
	note := func(v []byte) error {
		lo, _, ok, err := e.merger.Timestamps(v)
		if ok {
			limit = min(limit, lo)
		}
		return err
	}
	for _, m := range s.mems {
		// Every fragment of the key, unmerged: only their smallest
		// timestamp matters.
		for n := m.get(key, math.MaxUint64>>8); n != nil && bytes.Equal(n.key, key); n = n.next() {
			if err := note(n.value); err != nil {
				return 0, err
			}
		}
		if limit <= minTS {
			return math.MinInt64, nil
		}
	}
	for _, f := range s.files {
		if inputs[f.num] || f.minTS >= limit || f.minTS > maxTS || !f.mayContain(key) {
			continue
		}
		it, err := p.iter(f)
		if err != nil {
			return 0, err
		}
		if kv := it.SeekPrefixGE(key, key, 0); kv != nil && bytes.Equal(kv.K.UserKey, key) {
			v, _, verr := kv.Value(nil)
			if verr == nil {
				verr = note(v)
			}
			if verr != nil {
				return 0, verr
			}
		} else if err := it.Error(); err != nil {
			return 0, err
		}
		if limit <= minTS {
			return math.MinInt64, nil
		}
	}
	return limit, nil
}

// openFile opens an sstable of the table and fills in its runtime fields.
func (e *Engine) openFile(t *Table, f *fileMeta) error {
	r, err := openTable(e.fs, t.dir, f.num, e.readerOpts)
	if err != nil {
		return err
	}
	f.reader, f.fs, f.path = r, e.fs, e.fs.PathJoin(t.dir, tableFileName(f.num))
	return nil
}
