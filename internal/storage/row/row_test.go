package row

import (
	"bytes"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

func live(col uint32, ts int64, v string) Cell {
	return Cell{Column: col, Timestamp: ts, LocalDeletionTime: NoDeletionTime, Value: []byte(v)}
}

func tombstone(col uint32, ts, ldt int64) Cell {
	return Cell{Column: col, Timestamp: ts, LocalDeletionTime: ldt}
}

func expiring(col uint32, ts, expiresAt int64, ttl uint32, v string) Cell {
	return Cell{Column: col, Timestamp: ts, LocalDeletionTime: expiresAt, TTL: ttl, Value: []byte(v)}
}

// dropped is an expired cell whose value was dropped.
func dropped(col uint32, ts, expiresAt int64, ttl uint32) Cell {
	c := expiring(col, ts, expiresAt, ttl, "")
	c.dropValue()
	return c
}

func enc(r Row) []byte {
	if r.Deletion == (Deletion{}) {
		r.Deletion.MarkedForDeleteAt = NoTimestamp
	}
	return Append(nil, &r)
}

func merge(t *testing.T, a, b []byte) *Row {
	t.Helper()
	m, err := Merge(nil, a, b)
	require.NoError(t, err)
	r, err := Decode(m)
	require.NoError(t, err)
	return r
}

// TestReconcile checks Cassandra's Cells.resolveRegular rules.
func TestReconcile(t *testing.T) {
	for _, tc := range []struct {
		name  string
		a, b  Cell
		wantA bool
	}{
		{"higher timestamp wins", live(1, 10, "a"), live(1, 9, "b"), true},
		{"tombstone beats live at same timestamp", tombstone(1, 10, 100), live(1, 10, "z"), true},
		{"expiring beats live at same timestamp", expiring(1, 10, 200, 60, "a"), live(1, 10, "z"), true},
		{"tombstone beats expiring at same timestamp", tombstone(1, 10, 100), expiring(1, 10, 200, 60, "a"), true},
		{"later local deletion time wins", tombstone(1, 10, 101), tombstone(1, 10, 100), true},
		{"lower TTL wins for equal expiry", expiring(1, 10, 200, 30, "a"), expiring(1, 10, 200, 60, "a"), true},
		{"greater value wins otherwise", live(1, 10, "b"), live(1, 10, "a"), true},
		// A dropped value is the empty value, and the flag is not consulted
		// before it. Values are dropped only once a cell has expired, so
		// dropping never lets an expired cell beat a cell it did not already
		// beat, and no live cell's outcome changes.
		{"later expiry beats dropped value", expiring(1, 10, 200, 60, "a"), dropped(1, 10, 100, 60), true},
		{"dropped value with later expiry wins", dropped(1, 10, 200, 60), expiring(1, 10, 100, 60, "a"), true},
		{"tombstone beats dropped value", tombstone(1, 10, 100), dropped(1, 10, 200, 60), true},
		{"value beats dropped value", expiring(1, 10, 200, 60, "a"), dropped(1, 10, 200, 60), true},
		{"kept empty value beats dropped value", expiring(1, 10, 200, 60, ""), dropped(1, 10, 200, 60), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, swap := range []bool{false, true} {
				a, b := tc.a, tc.b
				if swap {
					a, b = b, a
				}
				got := reconcile(&a, &b)
				want := tc.a
				require.Equal(t, want, *got)
			}
		})
	}
}

func TestMergeRowDeletion(t *testing.T) {
	a := enc(Row{Cells: []Cell{live(1, 5, "old"), live(2, 20, "new")}})
	b := enc(Row{Deletion: Deletion{MarkedForDeleteAt: 10, LocalDeletionTime: 1000}})
	r := merge(t, a, b)
	require.Equal(t, int64(10), r.Deletion.MarkedForDeleteAt)
	require.Equal(t, []Cell{live(2, 20, "new")}, r.Cells, "cells at or below the deletion are shadowed")

	// The superseding deletion wins (DeletionTime.supersedes).
	c := enc(Row{Deletion: Deletion{MarkedForDeleteAt: 10, LocalDeletionTime: 2000}})
	require.Equal(t, int64(2000), merge(t, b, c).Deletion.LocalDeletionTime)
}

func TestLiveAndTimestamps(t *testing.T) {
	r := Row{Deletion: Deletion{MarkedForDeleteAt: NoTimestamp}, Cells: []Cell{
		live(1, 3, "a"), tombstone(2, 7, 50), expiring(3, 5, 100, 10, "c"),
	}}
	require.Equal(t, []Cell{live(1, 3, "a"), expiring(3, 5, 100, 10, "c")}, r.Live(99))
	require.Equal(t, []Cell{live(1, 3, "a")}, r.Live(100))
	// A dropped value is dead whatever the reader's clock.
	r.Cells[2] = dropped(3, 5, 100, 10)
	require.Equal(t, []Cell{live(1, 3, "a")}, r.Live(0))
	minTS, maxTS, ok, err := Timestamps(Append(nil, &r))
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(3), minTS)
	require.Equal(t, int64(7), maxTS)
}

func randomRow(rng *rand.Rand) []byte {
	r := Row{Deletion: Deletion{MarkedForDeleteAt: NoTimestamp}}
	if rng.IntN(5) == 0 {
		r.Deletion = Deletion{MarkedForDeleteAt: int64(rng.IntN(20)), LocalDeletionTime: int64(rng.IntN(3))}
	}
	for col := uint32(0); col < 6; col++ {
		if rng.IntN(2) == 0 {
			continue
		}
		ts := int64(rng.IntN(20))
		switch rng.IntN(4) {
		case 0:
			r.Cells = append(r.Cells, tombstone(col, ts, int64(rng.IntN(3))))
		case 1:
			c := expiring(col, ts, int64(rng.IntN(3)), uint32(1+rng.IntN(2)), string(rune('a'+rng.IntN(3))))
			if rng.IntN(4) == 0 {
				c.dropValue()
			}
			r.Cells = append(r.Cells, c)
		default:
			r.Cells = append(r.Cells, live(col, ts, string(rune('a'+rng.IntN(3)))))
		}
	}
	return Append(nil, &r)
}

func mustMerge(t *testing.T, a, b []byte) []byte {
	m, err := Merge(nil, a, b)
	require.NoError(t, err)
	return m
}

// TestMergeAlgebra checks that Merge is commutative and associative, which
// lets the engine combine row fragments in any order.
func TestMergeAlgebra(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 20000; i++ {
		a, b, c := randomRow(rng), randomRow(rng), randomRow(rng)
		require.True(t, bytes.Equal(mustMerge(t, a, b), mustMerge(t, b, a)), "commutative")
		l := mustMerge(t, mustMerge(t, a, b), c)
		r := mustMerge(t, a, mustMerge(t, b, c))
		require.True(t, bytes.Equal(l, r), "associative")
		require.True(t, bytes.Equal(mustMerge(t, l, l), l), "idempotent")
	}
}

func TestCorrupt(t *testing.T) {
	_, err := Merge(nil, []byte{9}, enc(Row{}))
	require.ErrorIs(t, err, ErrCorrupt)
	_, err = Decode([]byte{version, 0, 1, 1})
	require.ErrorIs(t, err, ErrCorrupt)
}

// TestCanonical checks that a fragment's own row deletion shadows its older
// cells, in its encoding and in Live, so a single fragment and its merge
// with itself are identical.
func TestCanonical(t *testing.T) {
	r := Row{Deletion: Deletion{MarkedForDeleteAt: 10, LocalDeletionTime: 1},
		Cells: []Cell{live(1, 5, "old"), live(2, 20, "new")}}
	enc := Append(nil, &r)
	d, err := Decode(enc)
	require.NoError(t, err)
	require.Equal(t, []Cell{live(2, 20, "new")}, d.Cells)
	require.True(t, bytes.Equal(enc, mustMerge(t, enc, enc)))
	require.Equal(t, []Cell{live(2, 20, "new")}, r.Live(0))
}

// TestPurgeInvisible checks the purge rule on random rows: purging a
// compaction's merged row a, against data b stored elsewhere (maxPurgeable
// is b's smallest timestamp), never changes the cells reads see once a and b
// are merged, at any time from now on.
func TestPurgeInvisible(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 6))
	visible := func(v []byte, now int64) []Cell {
		if v == nil {
			return nil
		}
		r, err := Decode(v)
		require.NoError(t, err)
		return r.Live(now)
	}
	purged := 0
	for i := 0; i < 50000; i++ {
		a, b := randomRow(rng), randomRow(rng)
		hasB := rng.IntN(3) != 0
		now := int64(rng.IntN(6))
		gcBefore := now - int64(rng.IntN(3))
		limit := int64(math.MaxInt64)
		if hasB {
			lo, _, ok, err := Timestamps(b)
			require.NoError(t, err)
			if ok {
				limit = lo
			}
		}
		calls := 0
		p, changed, empty, err := Purge(nil, a, now, gcBefore, func(minTS, maxTS int64) (int64, error) {
			calls++
			// Exercise the allowed shortcut: nothing purgeable.
			if limit <= minTS && rng.IntN(2) == 0 {
				return math.MinInt64, nil
			}
			return limit, nil
		})
		require.NoError(t, err)
		require.LessOrEqual(t, calls, 1)
		if !changed {
			require.True(t, bytes.Equal(p, a))
		} else {
			purged++
		}
		if empty {
			p = nil
		}
		for _, at := range []int64{now, now + 1, now + 10} {
			want, got := visible(a, at), visible(p, at)
			if hasB {
				want = visible(mustMerge(t, a, b), at)
				if p == nil {
					got = visible(b, at)
				} else {
					got = visible(mustMerge(t, p, b), at)
				}
			}
			require.Equal(t, want, got, "row %d at %d", i, at)
		}
		s, err := Summarize(a, nil)
		require.NoError(t, err)
		if changed {
			// Something was purged, or only values of expired cells dropped.
			require.True(t, s.MinLDT < gcBefore || s.MinValueExpiry <= now, "purged before the earliest deletion time")
		}
	}
	require.Greater(t, purged, 1000)
}

// TestDropExpiredValues checks that dropping the values of expired cells is
// invisible to reads from then on, merged with any other fragment, and that
// it makes a replica that compacted a row (dropping values at an earlier
// time, or purging) return the same bytes as one that did not.
func TestDropExpiredValues(t *testing.T) {
	rng := rand.New(rand.NewPCG(13, 14))
	visible := func(v []byte, now int64) []Cell {
		r, err := Decode(v)
		require.NoError(t, err)
		return r.Live(now)
	}
	changed := 0
	for i := 0; i < 50000; i++ {
		a, b := randomRow(rng), randomRow(rng)
		now := int64(rng.IntN(6))
		d, err := DropExpiredValues(nil, a, now)
		require.NoError(t, err)
		if !bytes.Equal(d, a) {
			changed++
		}
		again, err := DropExpiredValues(nil, d, now)
		require.NoError(t, err)
		require.True(t, bytes.Equal(again, d), "idempotent")
		for _, at := range []int64{now, now + 1, now + 10} {
			require.Equal(t, visible(a, at), visible(d, at), "row %d at %d", i, at)
			require.Equal(t, visible(mustMerge(t, a, b), at), visible(mustMerge(t, d, b), at), "row %d at %d", i, at)
		}

		// A replica that compacted a at an earlier time (dropping values,
		// purging nothing) answers a read at now with the same bytes.
		before := now - int64(rng.IntN(3))
		c, _, _, err := Purge(nil, a, before, math.MinInt64, func(int64, int64) (int64, error) { return math.MinInt64, nil })
		require.NoError(t, err)
		dc, err := DropExpiredValues(nil, c, now)
		require.NoError(t, err)
		da, err := DropExpiredValues(nil, a, now)
		require.NoError(t, err)
		require.True(t, bytes.Equal(dc, da), "row %d", i)
	}
	require.Greater(t, changed, 1000)
}

// TestPurgeAndSummarize checks that the stats PurgeAndSummarize returns are
// Summarize's of its output, with the same reported deletion times, and
// that purged reports exactly that a deletion or a cell was removed (not
// only values dropped).
func TestPurgeAndSummarize(t *testing.T) {
	rng := rand.New(rand.NewPCG(8, 9))
	valueOnly := 0
	for i := 0; i < 20000; i++ {
		a := randomRow(rng)
		now := int64(rng.IntN(6))
		limit := int64(rng.IntN(25))
		var got []int64
		out, changed, purged, empty, st, err := PurgeAndSummarize(nil, a, now, now-int64(rng.IntN(3)),
			func(int64, int64) (int64, error) { return limit, nil }, func(t int64) { got = append(got, t) })
		require.NoError(t, err)
		ra, err := Decode(a)
		require.NoError(t, err)
		removed := empty
		if !empty {
			ro, err := Decode(out)
			require.NoError(t, err)
			removed = len(ro.Cells) < len(ra.Cells) || ro.Deletion != ra.Deletion
		}
		require.Equal(t, removed, purged, "row %d", i)
		if purged {
			require.True(t, changed)
		}
		if changed && !purged {
			valueOnly++
		}
		if empty {
			require.Zero(t, st.Cells)
			require.Empty(t, got)
			continue
		}
		var want []int64
		ws, err := Summarize(out, func(t int64) { want = append(want, t) })
		require.NoError(t, err)
		require.Equal(t, ws, st)
		require.Equal(t, want, got)
	}
	require.Positive(t, valueOnly, "rows changed only by dropping values")
}

// TestSplitByTimestamp checks that a row's parts land in the buckets of
// their timestamps and merge back to the row, byte for byte.
func TestSplitByTimestamp(t *testing.T) {
	rng := rand.New(rand.NewPCG(11, 12))
	bucket := func(ts int64) int64 {
		if ts == math.MinInt64 {
			return math.MinInt64
		}
		return ts / 5
	}
	split := 0
	for i := 0; i < 20000; i++ {
		v := randomRow(rng)
		parts, err := SplitByTimestamp(v, bucket)
		require.NoError(t, err)
		require.NotEmpty(t, parts)
		if len(parts) > 1 {
			split++
		}
		merged := parts[0].Value
		for _, p := range parts {
			lo, hi, ok, err := Timestamps(p.Value)
			require.NoError(t, err)
			if ok {
				require.Equal(t, p.Bucket, bucket(lo))
				require.Equal(t, p.Bucket, bucket(hi))
			}
		}
		for _, p := range parts[1:] {
			merged = mustMerge(t, merged, p.Value)
		}
		require.True(t, bytes.Equal(v, merged), "row %d", i)
	}
	require.Greater(t, split, 5000)
}

// randomComplexRow adds multi-cell columns (paths, complex deletions) and
// counter cells to random rows.
func randomComplexRow(rng *rand.Rand) []byte {
	r := Row{Deletion: Deletion{MarkedForDeleteAt: NoTimestamp}}
	if rng.IntN(6) == 0 {
		r.Deletion = Deletion{MarkedForDeleteAt: int64(rng.IntN(20)), LocalDeletionTime: int64(rng.IntN(3))}
	}
	for col := uint32(0); col < 4; col++ {
		switch col {
		case 0: // simple
			if rng.IntN(2) == 0 {
				r.Cells = append(r.Cells, live(col, int64(rng.IntN(20)), string(rune('a'+rng.IntN(3)))))
			}
		case 1, 2: // multi-cell
			if rng.IntN(3) == 0 {
				r.Cells = append(r.Cells, Cell{Column: col, ComplexDeletion: true, Timestamp: int64(rng.IntN(20)), LocalDeletionTime: int64(rng.IntN(3))})
			}
			for p := 0; p < 3; p++ {
				if rng.IntN(2) == 0 {
					continue
				}
				c := live(col, int64(rng.IntN(20)), string(rune('a'+rng.IntN(3))))
				if rng.IntN(4) == 0 {
					c = tombstone(col, c.Timestamp, int64(rng.IntN(3)))
				}
				c.Path = []byte{byte('k' + p)}
				r.Cells = append(r.Cells, c)
			}
		case 3: // counter
			if rng.IntN(2) == 0 {
				var id [16]byte
				id[0] = byte(rng.IntN(3))
				ctx := CounterContext(id, int64(rng.IntN(5)), int64(rng.IntN(100)))
				r.Cells = append(r.Cells, Cell{Column: col, Counter: true, Timestamp: int64(rng.IntN(20)), LocalDeletionTime: NoDeletionTime, Value: ctx})
			}
		}
	}
	return Append(nil, &r)
}

func TestMergeAlgebraComplex(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for i := 0; i < 20000; i++ {
		a, b, c := randomComplexRow(rng), randomComplexRow(rng), randomComplexRow(rng)
		require.True(t, bytes.Equal(mustMerge(t, a, b), mustMerge(t, b, a)), "commutative")
		l := mustMerge(t, mustMerge(t, a, b), c)
		r := mustMerge(t, a, mustMerge(t, b, c))
		require.True(t, bytes.Equal(l, r), "associative")
		require.True(t, bytes.Equal(mustMerge(t, l, l), l), "idempotent")
	}
}

func TestComplexDeletionShadows(t *testing.T) {
	old := Append(nil, &Row{Deletion: Deletion{MarkedForDeleteAt: NoTimestamp}, Cells: []Cell{
		{Column: 1, Path: []byte("a"), Timestamp: 5, LocalDeletionTime: NoDeletionTime, Value: []byte("x")},
		{Column: 1, Path: []byte("b"), Timestamp: 5, LocalDeletionTime: NoDeletionTime, Value: []byte("y")},
	}})
	// Overwriting the collection: complex deletion at 9, new element at 10.
	repl := Append(nil, &Row{Deletion: Deletion{MarkedForDeleteAt: NoTimestamp}, Cells: []Cell{
		{Column: 1, ComplexDeletion: true, Timestamp: 9, LocalDeletionTime: 100},
		{Column: 1, Path: []byte("c"), Timestamp: 10, LocalDeletionTime: NoDeletionTime, Value: []byte("z")},
	}})
	r := merge(t, old, repl)
	require.Len(t, r.Cells, 2)
	require.True(t, r.Cells[0].ComplexDeletion)
	require.Equal(t, "c", string(r.Cells[1].Path))
}

func TestCounterContext(t *testing.T) {
	a, b := [16]byte{1}, [16]byte{2}
	x := CounterContext(a, 1, 5)
	y := MergeCounter(CounterContext(b, 1, 7), CounterContext(a, 2, 8))
	m := MergeCounter(x, y)
	require.EqualValues(t, 15, CounterValue(m))
	clock, count, ok := CounterShard(m, a)
	require.True(t, ok)
	require.EqualValues(t, 2, clock)
	require.EqualValues(t, 8, count)
}
