// Package row encodes Cassandra rows as storage-engine values and reconciles
// them with Cassandra's rules (db/rows/Cells.java, db/DeletionTime.java in
// Cassandra 5.0).
//
// A row value holds an optional row deletion and a list of cells sorted by
// column. Every write is a row fragment; fragments of the same row are merged
// with Merge, which is commutative and associative, so the storage engine can
// combine them in any order.
//
// Encoding (version 4):
//
//	row  := version(1) | flags(1) | [deletion] | uvarint numCells | cell...
//	deletion := varint markedForDeleteAt | varint localDeletionTime
//	cell := uvarint (column << 4 | cellFlags) | [uvarint len | path]
//	        | varint timestamp
//	        | (unless cellLive) varint localDeletionTime
//	          | uvarint (ttl << 1 | valueDropped)
//	        | (live or expiring, unless valueDropped) uvarint len | value
//
// localDeletionTime is NoDeletionTime for live cells, the expiry time for
// expiring cells, and the deletion time for tombstones. A live cell without
// TTL (most cells) has the cellLive flag and stores neither: they would take
// 11 of its bytes. An expired cell whose value was dropped (see
// Cell.ValueDropped) has the valueDropped bit and no value; the bit is in
// the TTL field, which only tombstones and expiring cells store, rather than
// in cellFlags, which would make every cell header of columns 4 to 7 a byte
// longer. Version 3, read but no longer written, stores the TTL alone;
// version 2 has no cellLive flag either (column << 3 | cellFlags) and always
// stores both; version 1 has no cell flags, paths or counters either.
//
// Multi-cell (complex) columns, such as non-frozen collections, have one
// cell per element, identified by its path (the element's byte-comparable
// key), and optionally a complex deletion: a tombstone without path that
// sorts first in the column and shadows the column's older cells (Cassandra's
// ComplexColumnData.complexDeletion). Counter cells hold a counter context
// (see CounterContext) and are merged by context, not by timestamp.
package row

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"sync"
)

const (
	version         = 4
	flagHasDeletion = 1

	cellHasPath         = 1
	cellCounter         = 2
	cellComplexDeletion = 4
	// cellLive marks a live cell without TTL: no local deletion time or
	// TTL follows (version 3).
	cellLive = 8
	// ttlValueDropped is the bit of the TTL field marking an expired cell
	// whose value was dropped: no value follows (version 4).
	ttlValueDropped = 1
	// NoDeletionTime marks a live cell, as Cassandra's Cell.NO_DELETION_TIME.
	NoDeletionTime = math.MaxInt64
	// NoTimestamp means "no deletion" for a row deletion.
	NoTimestamp = math.MinInt64
)

// ErrCorrupt is returned for a value that is not a valid row.
var ErrCorrupt = errors.New("row: corrupt value")

// Cell is one column value of a row, or one element of a multi-cell column.
type Cell struct {
	Column uint32
	// Path identifies an element of a multi-cell column; nil for a simple
	// column.
	Path []byte
	// ComplexDeletion marks a multi-cell column's deletion (a tombstone).
	ComplexDeletion bool
	// Counter marks a counter cell, whose value is a counter context.
	Counter           bool
	Timestamp         int64
	LocalDeletionTime int64 // NoDeletionTime for live cells
	TTL               uint32
	Value             []byte
	// ValueDropped marks an expiring cell that has expired and whose value
	// was dropped (by compaction, or by a replica answering a read): it is
	// dead whatever the clock of whoever reads it, and its Value is nil.
	// Cassandra turns such cells into tombstones instead, but a tombstone
	// beats an expiring cell of the same timestamp, so the conversion can
	// hide a later-expiring cell stored elsewhere; reconcile does not look
	// at this flag, except to break a tie that the values do not.
	ValueDropped bool
}

// Compare orders cells within a row: by column, a column's complex
// deletion first, then by path.
func Compare(a, b *Cell) int {
	switch {
	case a.Column < b.Column:
		return -1
	case a.Column > b.Column:
		return 1
	case a.ComplexDeletion != b.ComplexDeletion:
		if a.ComplexDeletion {
			return -1
		}
		return 1
	}
	return bytes.Compare(a.Path, b.Path)
}

// IsTombstone reports whether the cell is a deletion.
func (c *Cell) IsTombstone() bool { return c.LocalDeletionTime != NoDeletionTime && c.TTL == 0 }

// IsExpiring reports whether the cell has a TTL.
func (c *Cell) IsExpiring() bool { return c.TTL != 0 }

// IsLive reports whether the cell is visible at nowInSec (Cassandra's
// AbstractCell.isLive). A cell whose value was dropped is not.
func (c *Cell) IsLive(nowInSec int64) bool {
	return c.LocalDeletionTime == NoDeletionTime || (c.TTL != 0 && !c.ValueDropped && nowInSec < c.LocalDeletionTime)
}

// canDropValue reports whether the cell is expired at nowInSec and still
// holds its value.
func (c *Cell) canDropValue(nowInSec int64) bool {
	return c.TTL != 0 && !c.ValueDropped && c.LocalDeletionTime <= nowInSec
}

// dropValue marks an expired cell's value as dropped.
func (c *Cell) dropValue() { c.Value, c.ValueDropped = nil, true }

// Deletion is a row deletion: every cell with a timestamp at or below
// MarkedForDeleteAt is deleted.
type Deletion struct {
	MarkedForDeleteAt int64 // NoTimestamp if the row is not deleted
	LocalDeletionTime int64
}

// IsLive reports whether there is no deletion.
func (d Deletion) IsLive() bool { return d.MarkedForDeleteAt == NoTimestamp }

// Deletes reports whether the deletion shadows data written at ts.
func (d Deletion) Deletes(ts int64) bool { return ts <= d.MarkedForDeleteAt }

// supersedes is Cassandra's DeletionTime.supersedes.
func (d Deletion) supersedes(o Deletion) bool {
	return d.MarkedForDeleteAt > o.MarkedForDeleteAt ||
		(d.MarkedForDeleteAt == o.MarkedForDeleteAt && d.LocalDeletionTime > o.LocalDeletionTime)
}

// Row is a decoded row.
type Row struct {
	Deletion Deletion
	Cells    []Cell // sorted by Column, unique
}

// Live returns the cells visible at nowInSec: live, and not shadowed by the
// row deletion.
func (r *Row) Live(nowInSec int64) []Cell {
	var out []Cell
	for i := range r.Cells {
		if r.Cells[i].IsLive(nowInSec) && !r.Deletion.Deletes(r.Cells[i].Timestamp) {
			out = append(out, r.Cells[i])
		}
	}
	return out
}

// Append encodes r and appends it to dst. Cells must be sorted by column.
// Cells shadowed by the row deletion are dropped, so every row has one
// encoding and Merge(a, a) == a.
func Append(dst []byte, r *Row) []byte {
	flags := byte(0)
	if !r.Deletion.IsLive() {
		flags |= flagHasDeletion
	}
	dst = append(dst, version, flags)
	if flags&flagHasDeletion != 0 {
		dst = binary.AppendVarint(dst, r.Deletion.MarkedForDeleteAt)
		dst = binary.AppendVarint(dst, r.Deletion.LocalDeletionTime)
	}
	keep := func(i int, cd *complexShadow) bool {
		c := &r.Cells[i]
		if r.Deletion.Deletes(c.Timestamp) || c.Counter && !r.Deletion.IsLive() {
			return false
		}
		return cd.keep(c)
	}
	n := 0
	var cd complexShadow
	for i := range r.Cells {
		if keep(i, &cd) {
			n++
		}
	}
	dst = binary.AppendUvarint(dst, uint64(n))
	cd = complexShadow{}
	for i := range r.Cells {
		if keep(i, &cd) {
			dst = appendCell(dst, &r.Cells[i])
		}
	}
	return dst
}

// complexShadow tracks the complex deletion of the column being written,
// which shadows the column's cells at or below its timestamp.
type complexShadow struct {
	set    bool
	column uint32
	ts     int64
}

// keep notes a complex deletion and reports whether c survives.
func (s *complexShadow) keep(c *Cell) bool {
	if c.ComplexDeletion {
		s.set, s.column, s.ts = true, c.Column, c.Timestamp
		return true
	}
	return !(s.set && s.column == c.Column && c.Path != nil && c.Timestamp <= s.ts)
}

func appendCell(dst []byte, c *Cell) []byte {
	flags := uint64(0)
	if c.Path != nil {
		flags |= cellHasPath
	}
	if c.Counter {
		flags |= cellCounter
	}
	if c.ComplexDeletion {
		flags |= cellComplexDeletion
	}
	live := c.LocalDeletionTime == NoDeletionTime && c.TTL == 0
	if live {
		flags |= cellLive
	}
	dst = binary.AppendUvarint(dst, uint64(c.Column)<<4|flags)
	if c.Path != nil {
		dst = binary.AppendUvarint(dst, uint64(len(c.Path)))
		dst = append(dst, c.Path...)
	}
	dst = binary.AppendVarint(dst, c.Timestamp)
	if !live {
		dst = binary.AppendVarint(dst, c.LocalDeletionTime)
		t := uint64(c.TTL) << 1
		if c.ValueDropped {
			t |= ttlValueDropped
		}
		dst = binary.AppendUvarint(dst, t)
	}
	if !c.IsTombstone() && !c.ValueDropped {
		dst = binary.AppendUvarint(dst, uint64(len(c.Value)))
		dst = append(dst, c.Value...)
	}
	return dst
}

// decoder reads an encoded row without allocating; cell values alias the
// input.
type decoder struct {
	b        []byte
	deletion Deletion
	n        uint64
	err      error
	ver      byte
}

func newDecoder(b []byte) decoder {
	d := decoder{deletion: Deletion{MarkedForDeleteAt: NoTimestamp}}
	if len(b) < 2 || b[0] < 1 || b[0] > version {
		d.err = ErrCorrupt
		return d
	}
	d.ver = b[0]
	flags := b[1]
	d.b = b[2:]
	if flags&flagHasDeletion != 0 {
		d.deletion.MarkedForDeleteAt = d.varint()
		d.deletion.LocalDeletionTime = d.varint()
	}
	d.n = d.uvarint()
	return d
}

func (d *decoder) varint() int64 {
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.err = ErrCorrupt
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) uvarint() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = ErrCorrupt
		return 0
	}
	d.b = d.b[n:]
	return v
}

// next decodes the next cell into c. It returns false at the end or on error.
func (d *decoder) next(c *Cell) bool {
	if d.err != nil || d.n == 0 {
		return false
	}
	d.n--
	c.Path, c.Counter, c.ComplexDeletion, c.ValueDropped = nil, false, false, false
	live := false
	if d.ver == 1 {
		c.Column = uint32(d.uvarint())
	} else {
		h := d.uvarint()
		if d.ver == 2 {
			c.Column = uint32(h >> 3)
		} else {
			c.Column, live = uint32(h>>4), h&cellLive != 0
		}
		c.Counter, c.ComplexDeletion = h&cellCounter != 0, h&cellComplexDeletion != 0
		if h&cellHasPath != 0 {
			l := d.uvarint()
			if d.err == nil && uint64(len(d.b)) < l {
				d.err = ErrCorrupt
				return false
			}
			c.Path = d.b[:l:l]
			d.b = d.b[l:]
		}
	}
	c.Timestamp = d.varint()
	if live {
		c.LocalDeletionTime, c.TTL = NoDeletionTime, 0
	} else {
		c.LocalDeletionTime = d.varint()
		t := d.uvarint()
		if d.ver >= 4 {
			c.ValueDropped, t = t&ttlValueDropped != 0, t>>1
		}
		c.TTL = uint32(t)
	}
	c.Value = nil
	if c.ValueDropped && c.TTL == 0 {
		d.err = ErrCorrupt // only expiring cells drop their value
		return false
	}
	if !c.IsTombstone() && !c.ValueDropped {
		l := d.uvarint()
		if d.err == nil && uint64(len(d.b)) < l {
			d.err = ErrCorrupt
		}
		if d.err != nil {
			return false
		}
		c.Value = d.b[:l:l]
		d.b = d.b[l:]
	}
	return d.err == nil
}

// Decode decodes a row. Cell values alias b.
func Decode(b []byte) (*Row, error) {
	r := &Row{}
	if err := decodeInto(r, b); err != nil {
		return nil, err
	}
	return r, nil
}

// decodeInto decodes a row into r, reusing r.Cells' storage.
func decodeInto(r *Row, b []byte) error {
	d := newDecoder(b)
	r.Deletion, r.Cells = d.deletion, r.Cells[:0]
	var c Cell
	for d.next(&c) {
		r.Cells = append(r.Cells, c)
	}
	return d.err
}

// rowPool holds rows for decoding scratch.
var rowPool = sync.Pool{New: func() any { return new(Row) }}

// reconcile returns the cell that wins between two cells of the same column
// (Cassandra's Cells.resolveRegular).
func reconcile(l, r *Cell) *Cell {
	// A counter deletion is final: it wins over live counter cells whatever
	// their timestamps (Cassandra documents that a deleted counter cannot be
	// reused), which keeps merging associative with merged contexts.
	if l.Counter && !l.IsTombstone() && r.IsTombstone() {
		return r
	}
	if r.Counter && !r.IsTombstone() && l.IsTombstone() {
		return l
	}
	if l.Counter && r.Counter && !l.IsTombstone() && !r.IsTombstone() {
		// Live counter cells merge their contexts (Cells.resolveCounter).
		out := *l
		out.Timestamp = max(l.Timestamp, r.Timestamp)
		out.Value = MergeCounter(l.Value, r.Value)
		return &out
	}
	if l.Timestamp != r.Timestamp {
		if l.Timestamp > r.Timestamp {
			return l
		}
		return r
	}
	lDel, rDel := l.LocalDeletionTime != NoDeletionTime, r.LocalDeletionTime != NoDeletionTime
	if lDel || rDel {
		// Tombstones and expiring cells win over live cells of the same
		// timestamp, regardless of the clock (CASSANDRA-14592).
		if lDel != rDel {
			if lDel {
				return l
			}
			return r
		}
		lTomb, rTomb := !l.IsExpiring(), !r.IsExpiring()
		if lTomb != rTomb {
			if lTomb {
				return l
			}
			return r
		}
		if l.LocalDeletionTime != r.LocalDeletionTime {
			if l.LocalDeletionTime > r.LocalDeletionTime {
				return l
			}
			return r
		}
		if !lTomb && l.TTL != r.TTL {
			if l.TTL < r.TTL {
				return l
			}
			return r
		}
	}
	if c := bytes.Compare(l.Value, r.Value); c != 0 {
		if c > 0 {
			return l
		}
		return r
	}
	// Equal values: a cell that kept its (empty) value beats one that
	// dropped it, so merging is commutative and a reader whose clock is
	// behind still sees the value.
	if r.ValueDropped && !l.ValueDropped {
		return l
	}
	if l.ValueDropped && !r.ValueDropped {
		return r
	}
	return l
}

// Merge reconciles two fragments of the same row and appends the result to
// dst. It is commutative and associative.
func Merge(dst, a, b []byte) ([]byte, error) {
	da, db := newDecoder(a), newDecoder(b)
	if da.err != nil || db.err != nil {
		return nil, ErrCorrupt
	}
	del := da.deletion
	if db.deletion.supersedes(del) {
		del = db.deletion
	}
	flags := byte(0)
	if !del.IsLive() {
		flags |= flagHasDeletion
	}
	dst = append(dst, version, flags)
	if flags&flagHasDeletion != 0 {
		dst = binary.AppendVarint(dst, del.MarkedForDeleteAt)
		dst = binary.AppendVarint(dst, del.LocalDeletionTime)
	}
	// The cell count is not known until the cells are merged; reserve the
	// largest uvarint the count can need and compact afterwards.
	countAt := len(dst)
	dst = append(dst, make([]byte, binary.MaxVarintLen32)...)
	var count uint64
	var cd complexShadow
	emit := func(c *Cell) {
		// A row deletion deletes counters for good, like a counter
		// tombstone (see reconcile).
		if del.Deletes(c.Timestamp) || c.Counter && !del.IsLive() || !cd.keep(c) {
			return
		}
		dst = appendCell(dst, c)
		count++
	}
	var ca, cb Cell
	okA, okB := da.next(&ca), db.next(&cb)
	for okA || okB {
		var c int
		if okA && okB {
			c = Compare(&ca, &cb)
		}
		switch {
		case okA && (!okB || c < 0):
			emit(&ca)
			okA = da.next(&ca)
		case okB && (!okA || c > 0):
			emit(&cb)
			okB = db.next(&cb)
		default:
			emit(reconcile(&ca, &cb))
			okA, okB = da.next(&ca), db.next(&cb)
		}
	}
	if da.err != nil || db.err != nil {
		return nil, ErrCorrupt
	}
	var tmp [binary.MaxVarintLen32]byte
	n := binary.PutUvarint(tmp[:], count)
	copy(dst[countAt:], tmp[:n])
	dst = append(dst[:countAt+n], dst[countAt+binary.MaxVarintLen32:]...)
	return dst, nil
}

// Timestamps returns the smallest and largest timestamps in a row value,
// counting the row deletion. ok is false for an empty row.
func Timestamps(v []byte) (minTS, maxTS int64, ok bool, err error) {
	d := newDecoder(v)
	minTS, maxTS = math.MaxInt64, math.MinInt64
	if !d.deletion.IsLive() {
		minTS, maxTS, ok = d.deletion.MarkedForDeleteAt, d.deletion.MarkedForDeleteAt, true
	}
	var c Cell
	for d.next(&c) {
		minTS, maxTS, ok = min(minTS, c.Timestamp), max(maxTS, c.Timestamp), true
	}
	return minTS, maxTS, ok, d.err
}

// DeletedAt returns the row deletion's MarkedForDeleteAt, or NoTimestamp.
func DeletedAt(v []byte) (int64, error) {
	d := newDecoder(v)
	return d.deletion.MarkedForDeleteAt, d.err
}

// Merger implements the storage engine's lsm.Merger with Cassandra's rules.
type Merger struct{}

// Merge implements lsm.Merger.
func (Merger) Merge(dst, a, b []byte) ([]byte, error) { return Merge(dst, a, b) }

// Timestamps implements lsm.Merger.
func (Merger) Timestamps(v []byte) (minTS, maxTS int64, ok bool, err error) {
	return Timestamps(v)
}

// DeletedAt implements lsm.Merger.
func (Merger) DeletedAt(v []byte) (int64, error) { return DeletedAt(v) }

// Stats summarises a row for sstable metadata (Cassandra's
// MetadataCollector: timestamps, local deletion times, tombstones).
type Stats struct {
	// MinTS and MaxTS are the smallest and largest timestamps, counting the
	// row deletion; HasTS is false for an empty row.
	MinTS, MaxTS int64
	HasTS        bool
	// MaxLDT is the largest local deletion time, NoDeletionTime if the row
	// has a live (non-expiring) cell: once MaxLDT is in the past, every part
	// of the row is deleted or expired.
	MaxLDT int64
	// Tombstones counts cell tombstones, expiring cells and the row
	// deletion: the parts that become droppable at their local deletion
	// time (the expiry time, for expiring cells).
	Tombstones int
	// MinLDT is the earliest local deletion time of those parts, or
	// NoDeletionTime if there are none: nothing in the row can be purged
	// before MinLDT.
	MinLDT int64
	// Cells counts the row's cells, live or not (Cassandra's cell count,
	// the denominator of the droppable tombstone ratio).
	Cells int
	// MinValueExpiry is the earliest expiry time of an expiring cell that
	// still holds its value, or NoDeletionTime if there is none: purging
	// drops no value before it.
	MinValueExpiry int64
}

func newStats() Stats {
	return Stats{MinTS: math.MaxInt64, MaxTS: math.MinInt64, MaxLDT: math.MinInt64, MinLDT: NoDeletionTime, MinValueExpiry: NoDeletionTime}
}

// addCell accounts for c; droppable is called with the local deletion time
// of a droppable part.
func (s *Stats) addCell(c *Cell, droppable func(int64)) {
	s.Cells++
	s.MinTS, s.MaxTS, s.HasTS = min(s.MinTS, c.Timestamp), max(s.MaxTS, c.Timestamp), true
	if c.LocalDeletionTime == NoDeletionTime {
		s.MaxLDT = NoDeletionTime
		if t, ok := markerTime(c); ok {
			droppable(t)
		}
		return
	}
	droppable(c.LocalDeletionTime)
	if c.TTL != 0 && !c.ValueDropped {
		s.MinValueExpiry = min(s.MinValueExpiry, c.LocalDeletionTime)
	}
}

// Summarize returns the row's Stats. If ldt is not nil, it is called with
// the local deletion time of every tombstone, expiring cell and row deletion
// (for the tombstone drop-time histogram).
func Summarize(v []byte, ldt func(int64)) (Stats, error) {
	d := newDecoder(v)
	s := newStats()
	droppable := func(t int64) {
		s.Tombstones++
		s.MinLDT = min(s.MinLDT, t)
		s.MaxLDT = max(s.MaxLDT, t)
		if ldt != nil {
			ldt(t)
		}
	}
	if !d.deletion.IsLive() {
		s.MinTS, s.MaxTS, s.HasTS = d.deletion.MarkedForDeleteAt, d.deletion.MarkedForDeleteAt, true
		droppable(d.deletion.LocalDeletionTime)
	}
	var c Cell
	for d.next(&c) {
		s.addCell(&c, droppable)
	}
	return s, d.err
}

// Purge drops from row v what Cassandra's compaction purges
// (AbstractCell.purge, DeletionPurger.shouldPurge): tombstones, expired
// cells and a row deletion whose local deletion time is before gcBefore and
// whose timestamp is below maxPurgeable, the smallest timestamp of the row's
// data outside the compaction. Such a deletion cannot shadow anything still
// stored elsewhere, so dropping it never changes what reads return.
// maxPurgeable is called at most once, only if something is a candidate,
// with the smallest and largest candidate timestamps: it may skip data newer
// than maxTS (it decides nothing), and may return math.MinInt64 as soon as
// it finds data at or below minTS (then nothing can be purged).
//
// Expired cells that cannot be purged yet lose their value (see
// Cell.ValueDropped), as Cassandra turns them into tombstones; that does not
// change what reads return either.
//
// It appends the result to dst; empty reports that purging left nothing (no
// cells and no row deletion), so the row can be dropped. If nothing is
// purged, it returns v itself, and changed and empty are false.
func Purge(dst, v []byte, nowSec, gcBefore int64, maxPurgeable func(minTS, maxTS int64) (int64, error)) (out []byte, changed, empty bool, err error) {
	out, changed, _, empty, _, err = PurgeAndSummarize(dst, v, nowSec, gcBefore, maxPurgeable, nil)
	return out, changed, empty, err
}

// PurgeAndSummarize is Purge that also returns the Stats of the result (as
// Summarize would, reporting its local deletion times to ldt), from the
// same single decoding of v.
//
// purged reports that a deletion or a cell was removed, not only values
// dropped: a dropped value keeps its cell (timestamp, local deletion time,
// TTL), which still shadows all it shadowed, so only purged can let older
// data stored elsewhere come back (compaction releases inputs together for
// it). empty implies purged.
func PurgeAndSummarize(dst, v []byte, nowSec, gcBefore int64, maxPurgeable func(minTS, maxTS int64) (int64, error), ldt func(int64)) (out []byte, changed, purged, empty bool, st Stats, err error) {
	d := newDecoder(v)
	candidate := func(ldt int64) bool { return ldt < gcBefore && ldt <= nowSec }
	cand := false
	minTS, maxTS := int64(math.MaxInt64), int64(math.MinInt64)
	note := func(ts int64) { cand, minTS, maxTS = true, min(minTS, ts), max(maxTS, ts) }
	st = newStats()
	var ldtBuf [8]int64
	ldts := ldtBuf[:0]
	droppable := func(t int64) {
		st.Tombstones++
		st.MinLDT, st.MaxLDT = min(st.MinLDT, t), max(st.MaxLDT, t)
		ldts = append(ldts, t)
	}
	if !d.deletion.IsLive() {
		st.MinTS, st.MaxTS, st.HasTS = d.deletion.MarkedForDeleteAt, d.deletion.MarkedForDeleteAt, true
		droppable(d.deletion.LocalDeletionTime)
		if candidate(d.deletion.LocalDeletionTime) {
			note(d.deletion.MarkedForDeleteAt)
		}
	}
	drop := false // some expired cell still holds its value
	var c Cell
	for d.next(&c) {
		st.addCell(&c, droppable)
		if c.LocalDeletionTime == NoDeletionTime {
			continue
		}
		if !c.IsLive(nowSec) && candidate(c.LocalDeletionTime) {
			note(c.Timestamp)
		}
		drop = drop || c.canDropValue(nowSec)
	}
	if d.err != nil {
		return nil, false, false, false, Stats{}, d.err
	}
	unchanged := func() ([]byte, bool, bool, bool, Stats, error) {
		if ldt != nil {
			for _, t := range ldts {
				ldt(t)
			}
		}
		return v, false, false, false, st, nil
	}
	if !cand && !drop {
		return unchanged()
	}
	limit := int64(math.MinInt64) // nothing to purge
	if cand {
		if limit, err = maxPurgeable(minTS, maxTS); err != nil {
			return nil, false, false, false, Stats{}, err
		}
	}
	shouldPurge := func(ts, ldt int64) bool { return candidate(ldt) && ts < limit }
	r := rowPool.Get().(*Row)
	defer func() {
		clear(r.Cells) // drop references into v
		rowPool.Put(r)
	}()
	if err := decodeInto(r, v); err != nil {
		return nil, false, false, false, Stats{}, err
	}
	if !r.Deletion.IsLive() && shouldPurge(r.Deletion.MarkedForDeleteAt, r.Deletion.LocalDeletionTime) {
		r.Deletion = Deletion{MarkedForDeleteAt: NoTimestamp}
		changed, purged = true, true
	}
	kept := r.Cells[:0]
	for _, c := range r.Cells {
		if c.LocalDeletionTime != NoDeletionTime && !c.IsLive(nowSec) && shouldPurge(c.Timestamp, c.LocalDeletionTime) {
			changed, purged = true, true
			continue
		}
		if c.canDropValue(nowSec) {
			c.dropValue()
			changed = true
		}
		kept = append(kept, c)
	}
	r.Cells = kept
	if !changed {
		return unchanged()
	}
	empty = len(r.Cells) == 0 && r.Deletion.IsLive()
	if empty {
		return dst, true, true, true, newStats(), nil
	}
	return Append(dst, r), true, purged, false, statsOf(r, ldt), nil
}

// statsOf is Summarize of a decoded row.
func statsOf(r *Row, ldt func(int64)) Stats {
	s := newStats()
	droppable := func(t int64) {
		s.Tombstones++
		s.MinLDT, s.MaxLDT = min(s.MinLDT, t), max(s.MaxLDT, t)
		if ldt != nil {
			ldt(t)
		}
	}
	if !r.Deletion.IsLive() {
		s.MinTS, s.MaxTS, s.HasTS = r.Deletion.MarkedForDeleteAt, r.Deletion.MarkedForDeleteAt, true
		droppable(r.Deletion.LocalDeletionTime)
	}
	for i := range r.Cells {
		s.addCell(&r.Cells[i], droppable)
	}
	return s
}

// DropExpiredValues drops the values of the cells of row v that are expired
// at nowSec (see Cell.ValueDropped), as a replica does to a row it returns
// for a read, so that replicas that compacted it and replicas that did not
// return the same bytes (Cassandra purges read responses the same way, with
// the coordinator's time). It appends the result to dst, or returns v itself
// if no cell is expired with its value.
func DropExpiredValues(dst, v []byte, nowSec int64) ([]byte, error) {
	d := newDecoder(v)
	drop := false
	var c Cell
	for !drop && d.next(&c) {
		drop = c.canDropValue(nowSec)
	}
	if d.err != nil {
		return nil, d.err
	}
	if !drop {
		return v, nil
	}
	r := rowPool.Get().(*Row)
	defer func() {
		clear(r.Cells) // drop references into v
		rowPool.Put(r)
	}()
	if err := decodeInto(r, v); err != nil {
		return nil, err
	}
	for i := range r.Cells {
		if r.Cells[i].canDropValue(nowSec) {
			r.Cells[i].dropValue()
		}
	}
	return Append(dst, r), nil
}

// DeletionMarkerColumn is the column of a deletion marker: a live cell
// recording a deletion of other rows (a partition deletion, a range
// tombstone), whose value starts with its local deletion time (8 bytes,
// big endian). Purge leaves it alone (only the database knows which rows
// it covers), but summaries count it as a droppable tombstone, so it
// counts towards the tombstone thresholds that schedule compactions.
const DeletionMarkerColumn = 0xFFFFFFFF

func markerTime(c *Cell) (int64, bool) {
	if c.Column != DeletionMarkerColumn || len(c.Value) < 8 {
		return 0, false
	}
	return int64(binary.BigEndian.Uint64(c.Value)), true
}

// Summarize implements lsm.Purger.
func (Merger) Summarize(v []byte, ldt func(int64)) (Stats, error) { return Summarize(v, ldt) }

// PurgeAndSummarize implements lsm.Purger.
func (Merger) PurgeAndSummarize(dst, v []byte, nowSec, gcBefore int64, maxPurgeable func(minTS, maxTS int64) (int64, error), ldt func(int64)) ([]byte, bool, bool, bool, Stats, error) {
	return PurgeAndSummarize(dst, v, nowSec, gcBefore, maxPurgeable, ldt)
}

// Part is the share of a row that falls in one bucket.
type Part struct {
	Bucket int64
	Value  []byte
}

// SplitByTimestamp splits row v by the bucket of each part's timestamp
// (ScyllaDB's segregate_by_timestamp): every cell goes to the bucket of its
// timestamp, the row deletion to the bucket of its MarkedForDeleteAt. The
// parts merge back to v (Merge is commutative and v holds no cell its
// deletion shadows), so writing them to separate sstables changes nothing
// reads see. A row within one bucket comes back as a single part holding v
// itself; an empty row as one part in bucket(math.MinInt64).
func SplitByTimestamp(v []byte, bucket func(ts int64) int64) ([]Part, error) {
	lo, hi, ok, err := Timestamps(v)
	if err != nil {
		return nil, err
	}
	if !ok {
		return []Part{{Bucket: bucket(math.MinInt64), Value: v}}, nil
	}
	if bucket(lo) == bucket(hi) {
		return []Part{{Bucket: bucket(lo), Value: v}}, nil
	}
	r, err := Decode(v)
	if err != nil {
		return nil, err
	}
	rows := map[int64]*Row{}
	var order []int64
	get := func(b int64) *Row {
		p := rows[b]
		if p == nil {
			p = &Row{Deletion: Deletion{MarkedForDeleteAt: NoTimestamp}}
			rows[b] = p
			order = append(order, b)
		}
		return p
	}
	if !r.Deletion.IsLive() {
		get(bucket(r.Deletion.MarkedForDeleteAt)).Deletion = r.Deletion
	}
	for _, c := range r.Cells {
		p := get(bucket(c.Timestamp))
		p.Cells = append(p.Cells, c)
	}
	slices.Sort(order)
	parts := make([]Part, 0, len(order))
	for _, b := range order {
		parts = append(parts, Part{Bucket: b, Value: Append(nil, rows[b])})
	}
	return parts, nil
}

// SplitByTimestamp implements lsm.TimeSplitter.
func (Merger) SplitByTimestamp(v []byte, bucket func(ts int64) int64) ([]Part, error) {
	return SplitByTimestamp(v, bucket)
}

// Counter contexts (CounterContext, with global shards only): one shard per
// node that updated the counter, sorted by node id, each with a logical
// clock and the node's total. Two contexts merge shard by shard, the higher
// clock winning; the counter's value is the sum of the shards' totals.
//
//	shard := id (16 bytes) | clock (8 bytes) | count (8 bytes)

const counterShardSize = 32

// CounterContext returns a context with one shard.
func CounterContext(id [16]byte, clock, count int64) []byte {
	out := make([]byte, 0, counterShardSize)
	out = append(out, id[:]...)
	out = binary.BigEndian.AppendUint64(out, uint64(clock))
	return binary.BigEndian.AppendUint64(out, uint64(count))
}

// CounterValue returns a context's value.
func CounterValue(ctx []byte) int64 {
	var v int64
	for i := 0; i+counterShardSize <= len(ctx); i += counterShardSize {
		v += int64(binary.BigEndian.Uint64(ctx[i+24:]))
	}
	return v
}

// CounterShard returns a node's shard of a context.
func CounterShard(ctx []byte, id [16]byte) (clock, count int64, ok bool) {
	for i := 0; i+counterShardSize <= len(ctx); i += counterShardSize {
		if bytes.Equal(ctx[i:i+16], id[:]) {
			return int64(binary.BigEndian.Uint64(ctx[i+16:])), int64(binary.BigEndian.Uint64(ctx[i+24:])), true
		}
	}
	return 0, 0, false
}

// MergeCounter merges two contexts.
func MergeCounter(a, b []byte) []byte {
	out := make([]byte, 0, max(len(a), len(b)))
	for len(a) >= counterShardSize || len(b) >= counterShardSize {
		var c int
		switch {
		case len(a) < counterShardSize:
			c = 1
		case len(b) < counterShardSize:
			c = -1
		default:
			c = bytes.Compare(a[:16], b[:16])
		}
		switch {
		case c < 0:
			out, a = append(out, a[:counterShardSize]...), a[counterShardSize:]
		case c > 0:
			out, b = append(out, b[:counterShardSize]...), b[counterShardSize:]
		default:
			ca, cb := int64(binary.BigEndian.Uint64(a[16:])), int64(binary.BigEndian.Uint64(b[16:]))
			win := a
			if cb > ca || cb == ca && bytes.Compare(b[24:32], a[24:32]) > 0 {
				win = b
			}
			out = append(out, win[:counterShardSize]...)
			a, b = a[counterShardSize:], b[counterShardSize:]
		}
	}
	return out
}
