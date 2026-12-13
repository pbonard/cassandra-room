package accord

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/cockroachdb/pebble/vfs"
)

// SegmentJournal is a segmented, append-only binary journal (Cassandra's
// org.apache.cassandra.journal, behind AccordJournal). Records go to the
// active segment, each batch with one sync; a full segment is sealed and a
// new one started. An index in memory maps each command to its latest
// record. Sealed segments holding mostly superseded records are compacted
// in the background into one segment of their live records.
//
// A record is framed as
//
//	length (4 bytes) | crc32c of the payload (4 bytes) | payload
//
// with payload = kind (put or delete) | command id | encoded command. A torn
// record at the end of the last segment (a crash mid-write) is cut off when
// the journal opens; anywhere else it is corruption.
//
// Segment files are named by (id, generation): new segments take the next
// id, and a compaction's output takes the largest id it replaces and the
// next generation, so it replays after its inputs. Its inputs are then
// removed oldest first: replaying what is left after a crash at any point
// gives the same state, deleted commands included (a deletion's record goes
// only after the records it deletes).
type SegmentJournal struct {
	fs  vfs.FS
	dir string
	// segmentSize is the size past which the active segment is sealed.
	segmentSize int64

	mu       sync.Mutex
	segs     map[segName]*segment
	active   *segment
	index    map[recKey]recLoc
	closed   bool
	compact  bool
	compactC *sync.Cond
	// failCompaction, if set, is returned by compactions (for tests).
	failCompaction error
}

type segName struct{ id, gen uint64 }

func (n segName) less(o segName) bool {
	return n.id < o.id || n.id == o.id && n.gen < o.gen
}

func (n segName) file() string { return fmt.Sprintf("%016x-%04x.seg", n.id, n.gen) }

func parseSegName(s string) (segName, bool) {
	base, ok := strings.CutSuffix(s, ".seg")
	if !ok {
		return segName{}, false
	}
	a, b, ok := strings.Cut(base, "-")
	if !ok {
		return segName{}, false
	}
	id, err1 := strconv.ParseUint(a, 16, 64)
	gen, err2 := strconv.ParseUint(b, 16, 64)
	return segName{id, gen}, err1 == nil && err2 == nil
}

type segment struct {
	name segName
	f    vfs.File
	// size is where the segment's good records end; written, how far a
	// write may have reached (a failed write leaves bytes past size).
	size, written int64
	// broken: f is closed (reopening the active segment failed); the next
	// write reopens it first.
	broken bool
	// live is the size of the records the index points to here.
	live int64
}

// recLoc is where a command's latest record is.
type recLoc struct {
	seg segName
	off int64
	n   int64 // framed size
	del bool
}

const (
	// recPut and recDelete are records of store 0 (the first format);
	// recPutIn and recDeleteIn name their command store.
	recPut byte = iota
	recDelete
	recPutIn
	recDeleteIn
	frameHeader = 8
	// DefaultSegmentSize is the size past which a segment is sealed.
	DefaultSegmentSize = 32 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// OpenSegmentJournal opens (or creates) a journal in dir. segmentSize <= 0
// means DefaultSegmentSize.
func OpenSegmentJournal(fs vfs.FS, dir string, segmentSize int64) (*SegmentJournal, error) {
	if segmentSize <= 0 {
		segmentSize = DefaultSegmentSize
	}
	if err := fs.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	// The directory's own entry too: a crash must not lose it.
	if d, err := fs.OpenDir(fs.PathDir(dir)); err == nil {
		err = d.Sync()
		d.Close()
		if err != nil {
			return nil, err
		}
	}
	j := &SegmentJournal{fs: fs, dir: dir, segmentSize: segmentSize, segs: map[segName]*segment{}, index: map[recKey]recLoc{}}
	j.compactC = sync.NewCond(&j.mu)
	names, err := fs.List(dir)
	if err != nil {
		return nil, err
	}
	var segs []segName
	for _, s := range names {
		if n, ok := parseSegName(s); ok {
			segs = append(segs, n)
		} else if strings.HasSuffix(s, ".tmp") {
			_ = fs.Remove(fs.PathJoin(dir, s)) // an unfinished compaction
		}
	}
	slices.SortFunc(segs, func(a, b segName) int {
		if a.less(b) {
			return -1
		}
		if b.less(a) {
			return 1
		}
		return 0
	})
	next := uint64(1)
	for i, n := range segs {
		if err := j.replaySegment(n, i == len(segs)-1); err != nil {
			j.closeFiles()
			return nil, err
		}
		next = max(next, n.id+1)
	}
	if err := j.startSegment(segName{id: next}); err != nil {
		j.closeFiles()
		return nil, err
	}
	// What a node left to compact (it stopped before, or never wrote enough
	// since) is compacted in the background.
	j.mu.Lock()
	j.maybeCompactLocked()
	j.mu.Unlock()
	return j, nil
}

func (j *SegmentJournal) path(n segName) string { return j.fs.PathJoin(j.dir, n.file()) }

// replaySegment indexes a segment's records. A torn tail of the last
// segment is cut off (rewritten without it).
func (j *SegmentJournal) replaySegment(n segName, last bool) error {
	f, err := j.fs.Open(j.path(n))
	if err != nil {
		return err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return err
	}
	size := st.Size()
	s := &segment{name: n, f: f}
	j.segs[n] = s
	var off int64
	hdr := make([]byte, frameHeader)
	var payload []byte
	for off < size {
		ok := false
		if size-off >= frameHeader {
			if _, err := f.ReadAt(hdr, off); err != nil {
				return err
			}
			plen := int64(binary.BigEndian.Uint32(hdr))
			if plen > 0 && off+frameHeader+plen <= size {
				payload = slices.Grow(payload[:0], int(plen))[:plen]
				if _, err := f.ReadAt(payload, off+frameHeader); err != nil {
					return err
				}
				if crc32.Checksum(payload, crcTable) == binary.BigEndian.Uint32(hdr[4:]) {
					if key, del, _, err := decodeRecordHead(payload); err == nil {
						j.indexLocked(key, recLoc{seg: n, off: off, n: frameHeader + plen, del: del})
						ok = true
						off += frameHeader + plen
					}
				}
			}
		}
		if !ok {
			if !last {
				return fmt.Errorf("accord: journal segment %s is corrupt at offset %d", n.file(), off)
			}
			break // torn by a crash
		}
	}
	s.size = off
	if off < size {
		return j.truncateSegment(s, off, false)
	}
	return nil
}

// truncateSegment rewrites a segment with its first n bytes only.
func (j *SegmentJournal) truncateSegment(s *segment, n int64, writable bool) error {
	buf := make([]byte, n)
	if _, err := s.f.ReadAt(buf, 0); err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	tmp := j.path(s.name) + ".tmp"
	if err := j.writeFile(tmp, buf); err != nil {
		return err
	}
	if err := j.fs.Rename(tmp, j.path(s.name)); err != nil {
		return err
	}
	if err := j.syncDir(); err != nil {
		return err
	}
	// The file holds n bytes now, whatever happens to the handle.
	s.written = n
	// The new handle first. If it cannot be opened, a read-only segment
	// keeps the old one: the replaced file reads the same up to n. A
	// writable one does not: its writes would go to the replaced file,
	// gone from the directory, and be lost on restart; it fails instead.
	var f vfs.File
	var err error
	if writable {
		f, err = j.fs.OpenReadWrite(j.path(s.name), vfs.WriteCategoryUnspecified)
	} else {
		f, err = j.fs.Open(j.path(s.name))
	}
	if err != nil {
		if writable {
			s.f.Close()
			s.broken = true
		}
		return err
	}
	s.f.Close()
	s.f = f
	return nil
}

func (j *SegmentJournal) writeFile(name string, b []byte) error {
	f, err := j.fs.Create(name, vfs.WriteCategoryUnspecified)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func (j *SegmentJournal) syncDir() error {
	d, err := j.fs.OpenDir(j.dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// indexLocked points a command at its latest record.
func (j *SegmentJournal) indexLocked(id recKey, l recLoc) {
	if old, ok := j.index[id]; ok && !old.del {
		if s := j.segs[old.seg]; s != nil {
			s.live -= old.n
		}
	}
	j.index[id] = l
	if !l.del {
		j.segs[l.seg].live += l.n
	}
}

func (j *SegmentJournal) startSegment(n segName) error {
	f, err := j.fs.Create(j.path(n), vfs.WriteCategoryUnspecified)
	if err != nil {
		return err
	}
	if err := j.syncDir(); err != nil {
		f.Close()
		return err
	}
	s := &segment{name: n, f: f}
	j.segs[n] = s
	j.active = s
	return nil
}

// appendRecord frames a record.
func appendRecord(buf []byte, store int, id TxnID, data []byte) []byte {
	start := len(buf)
	buf = append(buf, make([]byte, frameHeader)...)
	kind := recPutIn
	if data == nil {
		kind = recDeleteIn
	}
	buf = append(buf, kind)
	buf = binary.AppendUvarint(buf, uint64(store))
	buf = binary.AppendVarint(buf, id.Epoch)
	buf = binary.AppendVarint(buf, id.HLC)
	buf = appendBytes(buf, []byte(id.Node))
	k := uint64(id.Kind) << 1
	if id.Privileged {
		k |= 1
	}
	buf = binary.AppendUvarint(buf, k)
	buf = append(buf, data...)
	payload := buf[start+frameHeader:]
	binary.BigEndian.PutUint32(buf[start:], uint32(len(payload)))
	binary.BigEndian.PutUint32(buf[start+4:], crc32.Checksum(payload, crcTable))
	return buf
}

// decodeRecordHead decodes a payload's command store and id, whether it
// deletes the command, and returns the encoded command after them.
func decodeRecordHead(p []byte) (recKey, bool, []byte, error) {
	if len(p) == 0 || p[0] > recDeleteIn {
		return recKey{}, false, nil, errCorrupt
	}
	d := &decoder{b: p[1:]}
	store := 0
	if p[0] >= recPutIn {
		store = int(d.uvarint())
	}
	var id TxnID
	id.Epoch = d.varint()
	id.HLC = d.varint()
	id.Node = NodeID(d.bytes())
	k := d.uvarint()
	id.Kind, id.Privileged = Kind(k>>1), k&1 != 0
	if d.err != nil {
		return recKey{}, false, nil, errCorrupt
	}
	return recKey{store, id}, p[0] == recDelete || p[0] == recDeleteIn, d.b, nil
}

// AppendBatch writes records (nil Data deletes a command) with one sync.
func (j *SegmentJournal) AppendBatch(recs []Record) error {
	if len(recs) == 0 {
		return nil
	}
	var buf []byte
	offs := make([]int64, len(recs)+1)
	for i, r := range recs {
		offs[i] = int64(len(buf))
		buf = appendRecord(buf, r.Store, r.ID, r.Data)
	}
	offs[len(recs)] = int64(len(buf))
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return errStopped
	}
	// At the end of the good records, not the file's: a write that failed
	// (no space, an I/O error) may have left part of its batch, which the
	// retry (the group commit retries until written) overwrites.
	s := j.active
	if err := j.reopenLocked(s); err != nil {
		return err
	}
	s.written = max(s.written, s.size+int64(len(buf)))
	if _, err := s.f.WriteAt(buf, s.size); err != nil {
		return err
	}
	if err := s.f.Sync(); err != nil {
		return err
	}
	base := s.size
	s.size += int64(len(buf))
	for i, r := range recs {
		j.indexLocked(recKey{r.Store, r.ID}, recLoc{seg: s.name, off: base + offs[i], n: offs[i+1] - offs[i], del: r.Data == nil})
	}
	// Sealed when full, or when mostly records that no longer count (a burst
	// of deletions: their index entries stay until the segment is compacted).
	// If it could not roll, the batch is written all the same: the active
	// segment grows until it can.
	if s.size >= j.segmentSize || j.mostlyDeadLocked(s) {
		_ = j.rollLocked()
	}
	// After every batch, not only when a segment fills: deleting what sealed
	// segments hold writes little, and the journal kept 30 segments (580 MB)
	// of deleted records for good, with an index entry for each in memory.
	j.maybeCompactLocked()
	return nil
}

// mostlyDeadLocked reports whether the active segment is a quarter of the
// segment size or more, at least three quarters of it records no command
// points to (superseded ones, and deletions).
func (j *SegmentJournal) mostlyDeadLocked(s *segment) bool {
	return s.size >= j.segmentSize/4 && 4*(s.size-s.live) >= 3*s.size
}

// rollLocked seals the active segment and starts the next. Bytes a failed
// write left past its good records are cut off first: only the last
// segment may end torn (replay cuts it off; elsewhere it is corruption).
// On failure the segment stays active.
func (j *SegmentJournal) rollLocked() error {
	s := j.active
	// Not sealed with its handle closed: compactions read sealed segments.
	if err := j.reopenLocked(s); err != nil {
		return err
	}
	if s.written > s.size {
		if err := j.truncateSegment(s, s.size, true); err != nil {
			return err
		}
		s.written = s.size
	}
	return j.startSegment(segName{id: s.name.id + 1})
}

// maybeCompactLocked starts a compaction of the sealed segments once they
// hold more superseded records than live ones. Called after every batch
// and at open: it only sums a few segments' sizes.
func (j *SegmentJournal) maybeCompactLocked() {
	if j.compact || j.closed {
		return
	}
	var size, live int64
	n := 0
	for name, s := range j.segs {
		if name != j.active.name {
			size += s.size
			live += s.live
			n++
		}
	}
	if n < 2 && size-live < j.segmentSize/2 || size < 2*live {
		return
	}
	j.compact = true
	go func() {
		err := j.compactSealed()
		j.mu.Lock()
		j.compact = false
		j.compactC.Broadcast()
		// What was deleted meanwhile (the checks were skipped while it ran)
		// is compacted next; not after a failure, retried at a later batch.
		if err == nil {
			j.maybeCompactLocked()
		}
		j.mu.Unlock()
	}()
}

// Compact does nothing: the journal keeps itself compact (SelfCompacting),
// so the stores never call it.
func (j *SegmentJournal) Compact([]*Command) error { return nil }

// KeepsItselfCompact marks the journal SelfCompacting.
func (*SegmentJournal) KeepsItselfCompact() {}

// CompactNow seals the active segment and compacts every sealed one (for
// tests and tools).
func (j *SegmentJournal) CompactNow() error {
	j.mu.Lock()
	for j.compact {
		j.compactC.Wait()
	}
	if j.closed {
		j.mu.Unlock()
		return errStopped
	}
	j.compact = true
	err := j.rollLocked()
	j.mu.Unlock()
	if err == nil {
		err = j.compactSealed()
	}
	j.mu.Lock()
	j.compact = false
	j.compactC.Broadcast()
	j.mu.Unlock()
	return err
}

// compactSealed rewrites the live records of every sealed segment into
// one, then removes those segments.
func (j *SegmentJournal) compactSealed() error {
	j.mu.Lock()
	if j.failCompaction != nil {
		j.mu.Unlock()
		return j.failCompaction
	}
	var inputs []*segment
	out := segName{}
	for name, s := range j.segs {
		if name != j.active.name {
			inputs = append(inputs, s)
			if out.less(name) {
				out = name
			}
		}
	}
	if len(inputs) == 0 {
		j.mu.Unlock()
		return nil
	}
	in := map[segName]bool{}
	for _, s := range inputs {
		in[s.name] = true
	}
	var live []liveRecord
	for id, l := range j.index {
		if in[l.seg] && !l.del {
			live = append(live, liveRecord{id, l})
		}
	}
	files := map[segName]vfs.File{}
	for _, s := range inputs {
		files[s.name] = s.f
	}
	j.mu.Unlock()
	// The input segments are immutable: read them without the lock.
	slices.SortFunc(live, func(a, b liveRecord) int {
		if c := strings.Compare(a.loc.seg.file(), b.loc.seg.file()); c != 0 {
			return c
		}
		return int(a.loc.off - b.loc.off)
	})
	out.gen++
	// Copied record by record, not gathered in memory first: a compaction
	// while most records are still live (a backlog being forgotten) would
	// hold hundreds of megabytes at once.
	tmp := j.path(out) + ".tmp"
	newLocs := make([]recLoc, len(live))
	size, err := j.copyRecords(tmp, live, files, out, newLocs)
	if err != nil {
		return err
	}
	if err := j.fs.Rename(tmp, j.path(out)); err != nil {
		return err
	}
	if err := j.syncDir(); err != nil {
		return err
	}
	f, err := j.fs.Open(j.path(out))
	if err != nil {
		return err
	}
	j.mu.Lock()
	j.segs[out] = &segment{name: out, f: f, size: size}
	for i, e := range live {
		// Unless a newer record replaced it meanwhile.
		if cur, ok := j.index[e.id]; ok && cur == e.loc {
			j.indexLocked(e.id, newLocs[i])
		}
	}
	for id, l := range j.index {
		if in[l.seg] {
			delete(j.index, id) // deleted: nothing older is left to delete
		}
	}
	// A map keeps the space of what it held: rebuilt, the index of a
	// journal that forgot most of its commands shrinks with it.
	j.index = compactMap(j.index)
	for _, s := range inputs {
		delete(j.segs, s.name)
	}
	j.mu.Unlock()
	// Oldest first, each removal durable before the next.
	slices.SortFunc(inputs, func(a, b *segment) int {
		if a.name.less(b.name) {
			return -1
		}
		return 1
	})
	for _, s := range inputs {
		s.f.Close()
		if err := j.fs.Remove(j.path(s.name)); err != nil {
			return err
		}
		if err := j.syncDir(); err != nil {
			return err
		}
	}
	return nil
}

func (j *SegmentJournal) Append(c *Command) error {
	return j.AppendBatch([]Record{{ID: c.ID, Store: c.Store, Data: encodeCommand(c)}})
}

func (j *SegmentJournal) Delete(store int, id TxnID) error {
	return j.AppendBatch([]Record{{ID: id, Store: store}})
}

// Load returns the latest record of every command.
func (j *SegmentJournal) Load() ([]*Command, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil, errStopped
	}
	if err := j.reopenLocked(j.active); err != nil {
		return nil, err
	}
	out := make([]*Command, 0, len(j.index))
	var buf []byte
	for key, l := range j.index {
		if l.del {
			continue
		}
		buf = slices.Grow(buf[:0], int(l.n))[:l.n]
		if _, err := j.segs[l.seg].f.ReadAt(buf, l.off); err != nil {
			return nil, err
		}
		_, _, data, err := decodeRecordHead(buf[frameHeader:])
		if err != nil {
			return nil, err
		}
		c, err := decodeCommand(data)
		if err != nil {
			return nil, err
		}
		c.Store = key.store
		out = append(out, c)
	}
	return out, nil
}

// Segments returns the number of segment files (for tests).
func (j *SegmentJournal) Segments() int {
	j.mu.Lock()
	defer j.mu.Unlock()
	return len(j.segs)
}

// Close waits for a compaction in progress and closes the files.
func (j *SegmentJournal) Close() error {
	j.mu.Lock()
	for j.compact {
		j.compactC.Wait()
	}
	j.closed = true
	j.closeFiles()
	j.mu.Unlock()
	return nil
}

// reopenLocked reopens a segment whose handle was closed when cutting it
// back (broken): every use of the active segment goes through it.
func (j *SegmentJournal) reopenLocked(s *segment) error {
	if !s.broken {
		return nil
	}
	f, err := j.fs.OpenReadWrite(j.path(s.name), vfs.WriteCategoryUnspecified)
	if err != nil {
		return err
	}
	s.f, s.broken = f, false
	return nil
}

func (j *SegmentJournal) closeFiles() {
	for _, s := range j.segs {
		if !s.broken {
			s.f.Close()
		}
	}
}

// LoadCommand reads a command's latest record (CommandLoader).
func (j *SegmentJournal) LoadCommand(store int, id TxnID) (*Command, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.closed {
		return nil, errStopped
	}
	l, ok := j.index[recKey{store, id}]
	if !ok || l.del {
		return nil, nil
	}
	return j.readLocked(recKey{store, id}, l)
}

// readLocked decodes the record at l.
func (j *SegmentJournal) readLocked(key recKey, l recLoc) (*Command, error) {
	s := j.segs[l.seg]
	if err := j.reopenLocked(s); err != nil {
		return nil, err
	}
	buf := make([]byte, l.n)
	if _, err := s.f.ReadAt(buf, l.off); err != nil {
		return nil, err
	}
	// Checked again: the disk may have corrupted it since it was indexed.
	if crc32.Checksum(buf[frameHeader:], crcTable) != binary.BigEndian.Uint32(buf[4:frameHeader]) {
		return nil, fmt.Errorf("accord journal: record %v in segment %v at %d: checksum mismatch", key.id, l.seg, l.off)
	}
	_, _, data, err := decodeRecordHead(buf[frameHeader:])
	if err != nil {
		return nil, err
	}
	c, err := decodeCommand(data)
	if err != nil {
		return nil, err
	}
	c.Store = key.store
	return c, nil
}

// LoadEach calls f with the latest record of every command, one at a time
// (CommandLoader): a long journal is replayed without holding every record
// decoded at once. The journal is not locked while f runs (f may lock a
// store, whose handlers lock the journal): a record replaced meanwhile is
// read at its latest place, one deleted meanwhile skipped.
func (j *SegmentJournal) LoadEach(f func(*Command) error) error {
	j.mu.Lock()
	locked := true
	defer func() {
		if locked {
			j.mu.Unlock()
		}
	}()
	if j.closed {
		return errStopped
	}
	// In file order: each segment read front to back.
	type entry struct {
		key recKey
		loc recLoc
	}
	all := make([]entry, 0, len(j.index))
	for k, l := range j.index {
		if !l.del {
			all = append(all, entry{k, l})
		}
	}
	slices.SortFunc(all, func(a, b entry) int {
		if a.loc.seg != b.loc.seg {
			if a.loc.seg.less(b.loc.seg) {
				return -1
			}
			return 1
		}
		return int(a.loc.off - b.loc.off)
	})
	for _, e := range all {
		if j.closed {
			return errStopped
		}
		l, ok := j.index[e.key]
		if !ok || l.del {
			continue
		}
		c, err := j.readLocked(e.key, l)
		if err != nil {
			return err
		}
		j.mu.Unlock()
		locked = false
		err = f(c)
		j.mu.Lock()
		locked = true
		if err != nil {
			return err
		}
	}
	return nil
}

// liveRecord is a command's latest record, compacted into a new segment.
type liveRecord struct {
	id  recKey
	loc recLoc
}

// copyRecords writes the records live (in file order) from the segments'
// files to a new file name, synced, through a small buffer; it sets each
// record's place in the new segment out and returns its size.
func (j *SegmentJournal) copyRecords(name string, live []liveRecord, files map[segName]vfs.File, out segName, newLocs []recLoc) (int64, error) {
	f, err := j.fs.Create(name, vfs.WriteCategoryUnspecified)
	if err != nil {
		return 0, err
	}
	w := bufio.NewWriterSize(f, 1<<20)
	var size int64
	var rec []byte
	for i, e := range live {
		rec = slices.Grow(rec[:0], int(e.loc.n))[:e.loc.n]
		if _, err := files[e.loc.seg].ReadAt(rec, e.loc.off); err != nil {
			f.Close()
			return 0, err
		}
		if _, err := w.Write(rec); err != nil {
			f.Close()
			return 0, err
		}
		newLocs[i] = recLoc{seg: out, off: size, n: e.loc.n}
		size += e.loc.n
	}
	if err := w.Flush(); err != nil {
		f.Close()
		return 0, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return 0, err
	}
	return size, f.Close()
}
