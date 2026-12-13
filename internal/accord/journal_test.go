package accord

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/stretchr/testify/require"
)

func randTS(r *rand.Rand) Timestamp {
	nodes := []NodeID{"", "n1", "n2", "10.0.0.3:7000"}
	return Timestamp{Epoch: r.Int64N(5), HLC: r.Int64N(1 << 50), Node: nodes[r.IntN(len(nodes))]}
}

func randID(r *rand.Rand) TxnID {
	return TxnID{Timestamp: randTS(r), Kind: Kind(r.IntN(3)), Privileged: r.IntN(2) == 0}
}

func randBytes(r *rand.Rand) []byte {
	switch r.IntN(3) {
	case 0:
		return nil
	case 1:
		return []byte{}
	}
	b := make([]byte, r.IntN(20))
	for i := range b {
		b[i] = byte(r.IntN(256))
	}
	return b
}

func randDeps(r *rand.Rand) Deps {
	if r.IntN(3) == 0 {
		return nil
	}
	d := Deps{}
	for range r.IntN(4) {
		k := Key{Token: r.Int64() - r.Int64(), ID: string(randBytes(r))}
		for range 1 + r.IntN(5) {
			d.add(k, randID(r))
		}
	}
	return d
}

func randCommand(r *rand.Rand) *Command {
	c := &Command{ID: randID(r), Status: Status(r.IntN(10)), Promised: randTS(r), Accepted: randTS(r), ExecuteAt: randTS(r),
		UniqueHLC: r.Int64N(100), HLCBallot: randTS(r), Deps: randDeps(r), LocalDeps: randDeps(r), FastVote: r.IntN(2) == 0,
		Result: randBytes(r), Execute: r.IntN(2) == 0, Durable: r.IntN(2) == 0, Redundant: r.IntN(2) == 0, Bootstrap: r.IntN(2) == 0, SyncedEpoch: r.Int64N(3)}
	if r.IntN(2) == 0 {
		c.Txn = &Txn{Kind: Kind(r.IntN(3)), Read: randBytes(r), Update: randBytes(r), Blind: r.IntN(2) == 0}
		for range r.IntN(3) {
			c.Txn.Keys = append(c.Txn.Keys, Key{Token: r.Int64(), ID: "t" + fmt.Sprint(r.IntN(9))})
			c.Txn.Ranges = append(c.Txn.Ranges, Range{Prefix: "p", Lo: -r.Int64N(9), Hi: r.Int64N(9)})
		}
	}
	for range r.IntN(3) {
		c.Keys = append(c.Keys, Key{Token: r.Int64(), ID: "k"})
	}
	if r.IntN(2) == 0 {
		c.Writes = Writes{}
		for range r.IntN(3) {
			c.Writes[fmt.Sprint(r.IntN(50))] = randBytes(r)
		}
	}
	switch r.IntN(3) {
	case 0:
		c.Scope = []Key{}
	case 1:
		c.Scope = []Key{{Token: 3, ID: "s"}}
	}
	for range r.IntN(3) {
		c.Bounds = append(c.Bounds, bound{R: Range{Prefix: "x", Lo: 1, Hi: 2}, TS: randTS(r), MaxHLC: r.Int64N(9)})
	}
	return c
}

// normalized drops what the codec does not tell apart: a zero-length
// list or map present or absent.
func normalized(c *Command) *Command {
	n := *c
	if len(n.Keys) == 0 {
		n.Keys = nil
	}
	if len(n.Bounds) == 0 {
		n.Bounds = nil
	}
	if n.Txn != nil {
		t := *n.Txn
		if len(t.Keys) == 0 {
			t.Keys = nil
		}
		if len(t.Ranges) == 0 {
			t.Ranges = nil
		}
		n.Txn = &t
	}
	return &n
}

func TestCodecRoundTrip(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	for i := range 5000 {
		c := randCommand(r)
		b := encodeCommand(c)
		got, err := decodeCommand(b)
		if err != nil {
			t.Fatalf("%d: %v", i, err)
		}
		if want := normalized(c); !reflect.DeepEqual(normalized(got), want) {
			t.Fatalf("%d: round trip\n got %+v\nwant %+v", i, got, want)
		}
		// Truncated and corrupted records are refused or decode to
		// something, never panic.
		for cut := 0; cut < len(b); cut += 1 + len(b)/7 {
			_, _ = decodeCommand(b[:cut])
		}
		bad := append([]byte(nil), b...)
		bad[r.IntN(len(bad))] ^= byte(1 + r.IntN(255))
		_, _ = decodeCommand(bad)
	}
}

// TestCodecTruncatedRanges: a transaction cut within its ranges is refused,
// and its ranges are not decoded (nor allocated) for nothing.
func TestCodecTruncatedRanges(t *testing.T) {
	txn := &Txn{Kind: SyncPoint, Ranges: []Range{{Prefix: "ks.t", Lo: -100, Hi: 100}, {Prefix: "ks.u", Lo: 5, Hi: 9}}}
	var e encoder
	e.txn(txn)
	whole := (&decoder{b: e.buf}).txn()
	require.Equal(t, txn.Ranges, whole.Ranges)
	var noRanges encoder
	noRanges.txn(&Txn{Kind: SyncPoint})
	rangesAt := len(noRanges.buf) - 2 // before the empty Read and Update
	for cut := rangesAt + 1; cut < len(e.buf)-2; cut++ {
		d := &decoder{b: e.buf[:cut]}
		got := d.txn()
		require.Error(t, d.err, "cut at %d", cut)
		require.Nil(t, got.Ranges, "cut at %d", cut)
	}
}

func TestCodecReadsJSON(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for range 200 {
		c := randCommand(r)
		j, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeCommand(j)
		if err != nil {
			t.Fatal(err)
		}
		var want Command
		_ = json.Unmarshal(j, &want)
		if !reflect.DeepEqual(got, &want) {
			t.Fatalf("json\n got %+v\nwant %+v", got, &want)
		}
	}
}

func TestCodecSmallerThanJSON(t *testing.T) {
	d := Deps{}
	for k := range 4 {
		for i := range 20 {
			d.add(Key{Token: int64(k), ID: "table/pk"}, TxnID{Timestamp: Timestamp{Epoch: 3, HLC: 1_700_000_000_000_000 + int64(i*37), Node: "10.0.0.1:7000"}})
		}
	}
	c := &Command{ID: TxnID{Timestamp: Timestamp{Epoch: 3, HLC: 1_700_000_000_001_000, Node: "10.0.0.2:7000"}}, Status: Stable, Deps: d,
		ExecuteAt: Timestamp{Epoch: 3, HLC: 1_700_000_000_001_000, Node: "10.0.0.2:7000"}}
	j, _ := json.Marshal(c)
	b := encodeCommand(c)
	if len(b)*4 > len(j) {
		t.Fatalf("binary %d bytes, json %d", len(b), len(j))
	}
}

// model is what a journal must hold: the latest record of each command.
type model map[TxnID]*Command

func checkJournal(t *testing.T, j Journal, want model) {
	t.Helper()
	got, err := j.Load()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("loaded %d commands, want %d", len(got), len(want))
	}
	for _, c := range got {
		if w := want[c.ID]; w == nil || !reflect.DeepEqual(normalized(c), normalized(w)) {
			t.Fatalf("command %v:\n got %+v\nwant %+v", c.ID, c, w)
		}
	}
}

func TestSegmentJournal(t *testing.T) {
	fs := vfs.NewMem()
	j, err := OpenSegmentJournal(fs, "j", 4<<10)
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(5, 6))
	want := model{}
	var ids []TxnID
	for i := range 3000 {
		var recs []Record
		for range 1 + r.IntN(4) {
			if len(ids) > 0 && r.IntN(4) == 0 {
				id := ids[r.IntN(len(ids))]
				recs = append(recs, Record{ID: id})
				delete(want, id)
				continue
			}
			c := randCommand(r)
			if len(ids) > 0 && r.IntN(2) == 0 {
				c.ID = ids[r.IntN(len(ids))]
			} else {
				ids = append(ids, c.ID)
			}
			want[c.ID] = c
			recs = append(recs, Record{ID: c.ID, Data: encodeCommand(c)})
		}
		if err := j.AppendBatch(recs); err != nil {
			t.Fatal(err)
		}
		if i%500 == 0 {
			checkJournal(t, j, want)
		}
	}
	checkJournal(t, j, want)
	if err := j.CompactNow(); err != nil {
		t.Fatal(err)
	}
	if n := j.Segments(); n != 2 {
		t.Fatalf("%d segments after compacting, want 2 (compacted and active)", n)
	}
	checkJournal(t, j, want)
	j.Close()
	if j, err = OpenSegmentJournal(fs, "j", 4<<10); err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	checkJournal(t, j, want)
}

// TestSegmentJournalCrash takes crash images of the filesystem (unsynced
// writes lost at random) while background compactions run: each must
// reopen with every acknowledged record, deletions included.
func TestSegmentJournalCrash(t *testing.T) {
	fs := vfs.NewCrashableMem()
	j, err := OpenSegmentJournal(fs, "j", 2<<10)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	r := rand.New(rand.NewPCG(7, 8))
	want := model{}
	var ids []TxnID
	for i := range 2000 {
		c := randCommand(r)
		rec := Record{ID: c.ID, Data: encodeCommand(c)}
		switch {
		case len(ids) > 0 && r.IntN(3) == 0:
			rec = Record{ID: ids[r.IntN(len(ids))]}
			delete(want, rec.ID)
		case len(ids) > 0 && r.IntN(2) == 0:
			c.ID = ids[r.IntN(len(ids))]
			rec = Record{ID: c.ID, Data: encodeCommand(c)}
			want[c.ID] = c
		default:
			ids = append(ids, c.ID)
			want[c.ID] = c
		}
		if err := j.AppendBatch([]Record{rec}); err != nil {
			t.Fatal(err)
		}
		if i%40 == 0 {
			crashed := fs.CrashClone(vfs.CrashCloneCfg{UnsyncedDataPercent: 50, RNG: rand.New(rand.NewPCG(uint64(i), 9))})
			cj, err := OpenSegmentJournal(crashed, "j", 2<<10)
			if err != nil {
				t.Fatalf("reopen after crash %d: %v", i, err)
			}
			checkJournal(t, cj, want)
			cj.Close()
		}
	}
	// Compactions kept superseded records at most about as large as the
	// live ones (over 300 segments of 2 KiB were sealed).
	j.mu.Lock()
	defer j.mu.Unlock()
	for j.compact {
		j.compactC.Wait()
	}
	var size, live int64
	for _, s := range j.segs {
		size, live = size+s.size, live+s.live
	}
	if size > 2*live+2*j.segmentSize {
		t.Fatalf("%d bytes in %d segments for %d live: compaction did not keep up", size, len(j.segs), live)
	}
}

func TestSegmentJournalTornTail(t *testing.T) {
	fs := vfs.NewMem()
	j, err := OpenSegmentJournal(fs, "j", 0)
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(9, 10))
	want := model{}
	for range 10 {
		c := randCommand(r)
		want[c.ID] = c
		if err := j.Append(c); err != nil {
			t.Fatal(err)
		}
	}
	name := j.path(j.active.name)
	j.Close()
	// A record half written by a crash.
	f, err := fs.OpenReadWrite(name, vfs.WriteCategoryUnspecified)
	if err != nil {
		t.Fatal(err)
	}
	st, _ := f.Stat()
	torn := appendRecord(nil, 0, randID(r), encodeCommand(randCommand(r)))
	if _, err := f.WriteAt(torn[:len(torn)-3], st.Size()); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if j, err = OpenSegmentJournal(fs, "j", 0); err != nil {
		t.Fatal(err)
	}
	checkJournal(t, j, want)
	c := randCommand(r)
	want[c.ID] = c
	if err := j.Append(c); err != nil {
		t.Fatal(err)
	}
	j.Close()
	// The torn segment was cut: it is no longer the last one, and opening
	// again does not see it as corrupt.
	if j, err = OpenSegmentJournal(fs, "j", 0); err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	checkJournal(t, j, want)
}

func TestSegmentJournalCorrupt(t *testing.T) {
	fs := vfs.NewMem()
	j, err := OpenSegmentJournal(fs, "j", 0)
	if err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewPCG(11, 12))
	for range 5 {
		_ = j.Append(randCommand(r))
	}
	name := j.path(j.active.name)
	j.Close()
	j, _ = OpenSegmentJournal(fs, "j", 0) // the segment is no longer the last
	_ = j.Append(randCommand(r))
	j.Close()
	f, _ := fs.OpenReadWrite(name, vfs.WriteCategoryUnspecified)
	_, _ = f.WriteAt([]byte{0xff}, 20)
	f.Close()
	if _, err := OpenSegmentJournal(fs, "j", 0); err == nil {
		t.Fatal("a corrupt sealed segment was accepted")
	}
}

// faultFS is a disk that fills up while armed: every write stores half its
// bytes and fails, until disarmed.
type faultFS struct {
	vfs.FS
	armed *bool
	// noReopen, if set and true, fails opening a file for writing.
	noReopen *bool
}

type faultFile struct {
	vfs.File
	armed *bool
}

func (fs faultFS) Create(name string, c vfs.DiskWriteCategory) (vfs.File, error) {
	f, err := fs.FS.Create(name, c)
	return faultFile{f, fs.armed}, err
}

func (fs faultFS) OpenReadWrite(name string, c vfs.DiskWriteCategory, opts ...vfs.OpenOption) (vfs.File, error) {
	if fs.noReopen != nil && *fs.noReopen {
		return nil, errors.New("too many open files")
	}
	f, err := fs.FS.OpenReadWrite(name, c, opts...)
	return faultFile{f, fs.armed}, err
}

var errDiskFull = errors.New("no space left on device")

func (f faultFile) WriteAt(p []byte, off int64) (int, error) {
	if *f.armed {
		n, _ := f.File.WriteAt(p[:len(p)/2], off)
		return n, errDiskFull
	}
	return f.File.WriteAt(p, off)
}

func (f faultFile) Write(p []byte) (int, error) {
	if *f.armed {
		n, _ := f.File.Write(p[:len(p)/2])
		return n, errDiskFull
	}
	return f.File.Write(p)
}

// TestSegmentJournalFailedWrite: batches half written while the disk is
// full leave torn bytes in the active segment. The batches after overwrite
// them (they are written at the end of the good records, not the file's),
// and a segment is cut back to its good records before it is sealed: the
// journal reopens with every acknowledged record. It used to start a new
// segment and then copy the torn one without its tail, which a full disk
// refused, so the torn segment was no longer the last and the journal
// failed to open as corrupt.
func TestSegmentJournalFailedWrite(t *testing.T) {
	for _, closeAfter := range []bool{true, false} {
		mem := vfs.NewMem()
		armed := false
		fs := faultFS{mem, &armed, nil}
		j, err := OpenSegmentJournal(fs, "j", 4<<10)
		require.NoError(t, err)
		r := rand.New(rand.NewPCG(13, 14))
		want := model{}
		add := func() error {
			c := randCommand(r)
			if err := j.Append(c); err != nil {
				return err
			}
			want[c.ID] = c
			return nil
		}
		for range 5 {
			require.NoError(t, add())
		}
		armed = true
		require.Error(t, add())
		require.Error(t, add(), "still full")
		armed = false
		if !closeAfter {
			// Enough to roll several segments past the torn one.
			for range 200 {
				require.NoError(t, add())
			}
		}
		checkJournal(t, j, want)
		j.Close()
		j, err = OpenSegmentJournal(mem, "j", 4<<10)
		require.NoError(t, err, "reopen (closed right after the failure: %v)", closeAfter)
		checkJournal(t, j, want)
		j.Close()
	}
}

// TestSegmentJournalReopenFails: the active segment, cut back to its good
// records before it is sealed, cannot be reopened (no file descriptors
// left). Its writes then fail rather than go to the replaced file (gone
// from the directory, so lost on restart), and once it can be reopened
// the journal goes on: every acknowledged record survives.
func TestSegmentJournalReopenFails(t *testing.T) {
	mem := vfs.NewMem()
	armed, noReopen := false, false
	j, err := OpenSegmentJournal(faultFS{mem, &armed, &noReopen}, "j", 2<<10)
	require.NoError(t, err)
	r := rand.New(rand.NewPCG(15, 16))
	want := model{}
	add := func() error {
		c := randCommand(r)
		if err := j.Append(c); err != nil {
			return err
		}
		want[c.ID] = c
		return nil
	}
	require.NoError(t, add())
	armed = true
	require.Error(t, add()) // torn bytes past the good records
	armed, noReopen = false, true
	require.Error(t, j.CompactNow(), "the segment cannot be cut back and reopened")
	require.Error(t, add(), "no write to the replaced file")
	_, err = j.Load()
	require.Error(t, err, "nor a read of the closed handle")
	require.Error(t, j.CompactNow(), "nor sealed with its handle closed")
	noReopen = false
	// Each recovers on its own, with no write first.
	got, err := j.Load()
	require.NoError(t, err)
	require.Len(t, got, len(want))
	require.NoError(t, j.CompactNow())
	checkJournal(t, j, want)
	for range 50 {
		require.NoError(t, add())
	}
	checkJournal(t, j, want)
	j.Close()
	j, err = OpenSegmentJournal(mem, "j", 2<<10)
	require.NoError(t, err)
	defer j.Close()
	checkJournal(t, j, want)
}

// journalSize returns the bytes of a journal's segment files.
func journalSize(t *testing.T, fs vfs.FS, dir string) int64 {
	t.Helper()
	names, err := fs.List(dir)
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	for _, name := range names {
		st, err := fs.Stat(fs.PathJoin(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		n += st.Size()
	}
	return n
}

// waitCompacted waits for the journal's background compaction to end.
func waitCompacted(j *SegmentJournal) {
	j.mu.Lock()
	for j.compact {
		j.compactC.Wait()
	}
	j.mu.Unlock()
}

// TestSegmentJournalCompactsDeletions: deleting most commands (a node
// forgetting a backlog of records) writes little, filling no segment; the
// segments of what was deleted are compacted all the same, while running
// and when the journal opens, and the index forgets the deletions. A node
// kept 30 segments (580 MB) of deleted records, and an index entry for
// each, for good.
func TestSegmentJournalCompactsDeletions(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprint("reopen=", reopen), func(t *testing.T) {
			fs := vfs.NewMem()
			const seg = 64 << 10
			j, err := OpenSegmentJournal(fs, "j", seg)
			if err != nil {
				t.Fatal(err)
			}
			r := rand.New(rand.NewPCG(7, 8))
			want := model{}
			var ids []TxnID
			for len(ids) < 4000 {
				c := randCommand(r)
				if _, dup := want[c.ID]; dup {
					continue
				}
				ids = append(ids, c.ID)
				want[c.ID] = c
				if err := j.AppendBatch([]Record{{ID: c.ID, Data: encodeCommand(c)}}); err != nil {
					t.Fatal(err)
				}
			}
			waitCompacted(j)
			full := journalSize(t, fs, "j")
			// Forget all but 20, in batches as the stores do.
			for i := 20; i < len(ids); i += 100 {
				var recs []Record
				for _, id := range ids[i:min(i+100, len(ids))] {
					recs = append(recs, Record{ID: id})
					delete(want, id)
				}
				if err := j.AppendBatch(recs); err != nil {
					t.Fatal(err)
				}
			}
			if reopen {
				j.Close()
				if j, err = OpenSegmentJournal(fs, "j", seg); err != nil {
					t.Fatal(err)
				}
			}
			defer j.Close()
			waitCompacted(j)
			checkJournal(t, j, want)
			if size := journalSize(t, fs, "j"); size > full/4 {
				t.Fatalf("journal %d bytes after deleting all but 20 of 4000 commands, %d before", size, full)
			}
			j.mu.Lock()
			entries := len(j.index)
			j.mu.Unlock()
			if entries > 1000 {
				t.Fatalf("%d index entries for 20 commands", entries)
			}
		})
	}
}
