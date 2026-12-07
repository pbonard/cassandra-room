package db

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/pbonard/cassandra-room/internal/cluster"
	"github.com/pbonard/cassandra-room/internal/storage/lsm"
)

// Streaming moves key ranges of tables between nodes as sstable files, as
// Cassandra's entire-sstable streaming does (CASSANDRA-14556): the source
// exports the range (lsm.Table.ExportRange hard-links sstables wholly
// inside it and writes the sections of the others), the receiver pulls the
// files over a stream connection of their own and imports them
// (hard-linked into the table, not rewritten). The receiver always pulls;
// a node that must push a range asks the receiver to pull it.
//
// A stream connection (cluster.OpenStream) carries raw bytes after the
// messaging handshake: the receiver asks for a file from an offset, the
// source answers with its length and its bytes. On the engine's own file
// system and without TLS the source hands the file to the kernel
// (sendfile, through net.TCPConn.ReadFrom) and the receiver writes the
// socket to the file the same way (splice), as Cassandra's zero-copy
// streaming does: the bytes never reach user space. With TLS they are
// copied once each way. The frames' checksum is not there to check them:
// the import reads every block of every file, whose checksums the sstable
// reader verifies, and refuses a file that fails. A receiver that cannot
// open a stream connection pulls the file in chunks of messages over the
// large-message connection instead.
//
// Bootstrap, decommission and removenode record each range they finish,
// so an interrupted operation resumes where it stopped instead of
// streaming everything again (Cassandra's resumable bootstrap and
// system.available_ranges).

const streamChunk = 4 << 20

// streamRequest is a VerbStreamFile request (to the source) or a
// VerbStreamPush request (to a receiver: pull this range from From).
type streamRequest struct {
	Op      string // prepare, chunk, done (to the source)
	Session string
	Table   uint64
	Lo, Hi  []byte
	Name    string `json:",omitempty"`
	Offset  int64  `json:",omitempty"`
	From    string `json:",omitempty"`
	// Repair names an incremental repair session: the source sends its
	// pending set, and the receiver adds the files to its own.
	Repair string `json:",omitempty"`
}

type streamFile struct {
	Name string
	Size int64
}

func (d *DB) streamDir(kind, session string) string {
	return d.fs.PathJoin(d.dir, "streaming", kind+"-"+session)
}

// cleanStreaming removes what interrupted streams left.
func (d *DB) cleanStreaming() {
	_ = d.fs.RemoveAll(d.fs.PathJoin(d.dir, "streaming"))
}

// handleStreamFile serves a range's files to a receiver.
func (p *proxy) handleStreamFile(ctx context.Context, _ string, payload []byte) ([]byte, error) {
	var r streamRequest
	if err := json.Unmarshal(payload, &r); err != nil {
		return nil, err
	}
	if r.Session == "" || !isHex(r.Session) {
		return nil, errors.New("db: bad stream session")
	}
	d := p.d
	dir := d.streamDir("out", r.Session)
	p.touchStream(r.Session, r.Op == "done")
	switch r.Op {
	case "prepare":
		p.expireStreams()
		lt, err := d.engine.Table(lsm.TableID(r.Table))
		if err != nil {
			return nil, err
		}
		if err := d.fs.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		hi := r.Hi
		if len(hi) == 0 {
			hi = nil
		}
		var paths []string
		if r.Repair != "" {
			if err = p.touchRepair(r.Repair); err == nil {
				paths, err = lt.ExportPending(r.Repair, r.Lo, hi, d.fs, dir)
			}
		} else {
			paths, err = lt.ExportRange(r.Lo, hi, d.fs, dir)
		}
		if err != nil {
			_ = d.fs.RemoveAll(dir)
			return nil, err
		}
		var files []streamFile
		for _, path := range paths {
			st, err := d.fs.Stat(path)
			if err != nil {
				return nil, err
			}
			files = append(files, streamFile{Name: d.fs.PathBase(path), Size: st.Size()})
		}
		return json.Marshal(files)
	case "chunk":
		if r.Name != d.fs.PathBase(r.Name) {
			return nil, errors.New("db: bad stream file name")
		}
		f, err := d.fs.Open(d.fs.PathJoin(dir, r.Name))
		if err != nil {
			return nil, err
		}
		defer f.Close()
		buf := make([]byte, streamChunk)
		n, err := f.ReadAt(buf, r.Offset)
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		p.streamed.WithLabelValues("out", "messages").Add(float64(n))
		return buf[:n], nil
	case "done":
		return nil, d.fs.RemoveAll(dir)
	}
	return nil, fmt.Errorf("db: unknown stream operation %q", r.Op)
}

// streamIdle is how long an outbound session may go unused before its
// files (hard links pinning sstables) are removed: a receiver that crashed
// never says "done".
const streamIdle = 30 * time.Minute

// touchStream records a session's use (or its end).
func (p *proxy) touchStream(session string, done bool) {
	p.streamMu.Lock()
	defer p.streamMu.Unlock()
	if p.streamUsed == nil {
		p.streamUsed = map[string]time.Time{}
	}
	if done {
		delete(p.streamUsed, session)
		return
	}
	p.streamUsed[session] = time.Now()
}

// expireStreams removes the files of sessions idle past streamIdle.
func (p *proxy) expireStreams() {
	p.streamMu.Lock()
	var stale []string
	for s, at := range p.streamUsed {
		if time.Since(at) > streamIdle {
			stale = append(stale, s)
			delete(p.streamUsed, s)
		}
	}
	p.streamMu.Unlock()
	for _, s := range stale {
		_ = p.d.fs.RemoveAll(p.d.streamDir("out", s))
	}
}

func isHex(s string) bool {
	_, err := hex.DecodeString(s)
	return err == nil
}

// handleStreamPush is a request to pull a range from another node.
func (p *proxy) handleStreamPush(ctx context.Context, _ string, payload []byte) ([]byte, error) {
	var r streamRequest
	if err := json.Unmarshal(payload, &r); err != nil {
		return nil, err
	}
	n, err := p.fetchFiles(ctx, r.From, lsm.TableID(r.Table), r.Lo, r.Hi, r.Repair)
	if err != nil {
		return nil, err
	}
	return []byte(strconv.FormatInt(n, 10)), nil
}

// fetchFiles pulls a key range of a table from a node as files and
// imports them (into the pending set of the incremental repair session
// repair, if set); it returns the bytes received.
func (p *proxy) fetchFiles(ctx context.Context, from string, id lsm.TableID, lo, hi []byte, repair string) (int64, error) {
	d := p.d
	t := d.schema.Load().byStorage[id]
	if t == nil {
		return 0, invalidf("a table was dropped while it was streamed")
	}
	lt, err := d.engine.Table(id)
	if err != nil {
		return 0, err
	}
	var sid [8]byte
	_, _ = rand.Read(sid[:])
	session := hex.EncodeToString(sid[:])
	request := func(r streamRequest, timeout time.Duration) ([]byte, error) {
		r.Session, r.Table = session, uint64(id)
		b, _ := json.Marshal(r)
		rctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return p.m.Request(rctx, from, cluster.VerbStreamFile, b)
	}
	if repair != "" {
		if err := p.touchRepair(repair); err != nil {
			return 0, err
		}
	}
	b, err := request(streamRequest{Op: "prepare", Lo: lo, Hi: hi, Repair: repair}, 5*time.Minute)
	if err != nil {
		return 0, fmt.Errorf("db: preparing a stream from %s: %w", from, err)
	}
	defer func() { _, _ = request(streamRequest{Op: "done"}, 10*time.Second) }()
	var files []streamFile
	if err := json.Unmarshal(b, &files); err != nil {
		return 0, err
	}
	in := d.streamDir("in", session)
	if err := d.fs.MkdirAll(in, 0o755); err != nil {
		return 0, err
	}
	defer func() { _ = d.fs.RemoveAll(in) }()
	var paths []string
	var total int64
	var sc *cluster.StreamConn
	if len(files) > 0 && !p.testNoStreamConn.Load() {
		if sc, err = p.m.OpenStream(ctx, from); err != nil {
			sc = nil // pulled in messages instead
		} else {
			defer sc.Close()
		}
	}
	for _, sf := range files {
		path := d.fs.PathJoin(in, d.fs.PathBase(sf.Name))
		err := errNoStream
		if sc != nil {
			err = p.receiveStreamed(sc, session, path, sf)
			if errors.Is(err, errNoStream) {
				sc.Close()
				sc = nil
			}
		}
		if errors.Is(err, errNoStream) {
			err = receiveFile(d.fs, path, sf, func(off int64) ([]byte, error) {
				b, err := request(streamRequest{Op: "chunk", Name: sf.Name, Offset: off}, time.Minute)
				p.streamed.WithLabelValues("in", "messages").Add(float64(len(b)))
				return b, err
			})
		}
		if err != nil {
			return total, fmt.Errorf("db: streaming %s from %s: %w", sf.Name, from, err)
		}
		paths = append(paths, path)
		total += sf.Size
	}
	if len(paths) > 0 {
		if repair != "" {
			err = lt.ImportPending(repair, d.fs, paths)
			// The session may have ended (failed, or idled out) during the
			// transfer, after its release: give back what arrived, which no
			// one would release otherwise. A release removes the session
			// before releasing its files, so one of the two sees them.
			if err == nil && p.touchRepair(repair) != nil {
				_, _ = lt.FinishRepair(repair, 0)
				err = errUnknownRepairSession
			}
		} else {
			err = lt.Import(d.fs, paths)
		}
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

// errNoStream means a stream connection failed before the file's bytes
// started: the file is pulled in messages instead.
var errNoStream = errors.New("db: no stream connection")

// streamTimeout bounds the transfer of n bytes over a stream connection.
func streamTimeout(n int64) time.Duration { return 30*time.Second + time.Duration(n>>20)*time.Second }

// maxStreamRequest bounds a request read from a stream connection.
const maxStreamRequest = 64 << 10

// Stream connection status bytes.
const (
	streamOK  = 0
	streamErr = 1
)

// receiveStreamed pulls a file over a stream connection into path.
func (p *proxy) receiveStreamed(sc *cluster.StreamConn, session, path string, sf streamFile) error {
	d := p.d
	req, _ := json.Marshal(streamRequest{Op: "file", Session: session, Name: sf.Name})
	_ = sc.SetDeadline(time.Now().Add(streamTimeout(sf.Size)))
	defer sc.SetDeadline(time.Time{})
	if _, err := sc.Write(append(binary.AppendUvarint(nil, uint64(len(req))), req...)); err != nil {
		return fmt.Errorf("%w: %v", errNoStream, err)
	}
	// The header is read unbuffered: the bytes after it go from the
	// socket to the file directly.
	var status [1]byte
	if _, err := io.ReadFull(sc, status[:]); err != nil {
		return fmt.Errorf("%w: %v", errNoStream, err)
	}
	if status[0] != streamOK {
		n, err := binary.ReadUvarint(byteReader{sc})
		if err != nil || n > maxStreamRequest {
			return fmt.Errorf("%w: bad error from the source", errNoStream)
		}
		msg := make([]byte, n)
		if _, err := io.ReadFull(sc, msg); err != nil {
			return fmt.Errorf("%w: %v", errNoStream, err)
		}
		return errors.New(string(msg))
	}
	var size [8]byte
	if _, err := io.ReadFull(sc, size[:]); err != nil {
		return fmt.Errorf("%w: %v", errNoStream, err)
	}
	if n := int64(binary.BigEndian.Uint64(size[:])); n != sf.Size {
		return fmt.Errorf("db: the source sends %d bytes of %s, not %d", n, sf.Name, sf.Size)
	}
	var (
		dst  io.Writer
		sync func() error
		how  = "copy"
	)
	if d.fs == vfs.Default {
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()
		dst, sync = f, f.Sync
		if _, tcp := sc.Conn.(*net.TCPConn); tcp {
			how = "splice"
		}
	} else {
		f, err := d.fs.Create(path, vfs.WriteCategoryUnspecified)
		if err != nil {
			return err
		}
		defer f.Close()
		dst, sync = f, f.Sync
	}
	// The connection's bytes cannot be resynchronized after a partial
	// file: an error closes it (and fails the stream).
	// From the connection itself: os.File.ReadFrom splices only from a
	// *net.TCPConn.
	n, err := io.CopyN(dst, sc.Conn, sf.Size)
	p.streamed.WithLabelValues("in", how).Add(float64(n))
	if err != nil {
		sc.Close()
		return err
	}
	return sync()
}

// byteReader reads a reader a byte at a time (for a varint read
// unbuffered).
type byteReader struct{ r io.Reader }

func (b byteReader) ReadByte() (byte, error) {
	var c [1]byte
	_, err := io.ReadFull(b.r, c[:])
	return c[0], err
}

// serveStream serves the files of outbound sessions over a stream
// connection, one request after another.
func (p *proxy) serveStream(from string, c net.Conn, r io.Reader) {
	br, ok := r.(io.ByteReader)
	if !ok {
		br = bufio.NewReader(r)
		r = br.(io.Reader)
	}
	for {
		n, err := binary.ReadUvarint(br)
		if err != nil || n > maxStreamRequest {
			return
		}
		b := make([]byte, n)
		if _, err := io.ReadFull(r, b); err != nil {
			return
		}
		var req streamRequest
		if err := json.Unmarshal(b, &req); err != nil {
			return
		}
		if err := p.sendStreamed(c, req); err != nil {
			return
		}
	}
}

// sendStreamed answers a stream connection's request for a file: its
// length and its bytes, which the kernel copies from the file to the
// socket when it can (sendfile). A request that cannot be served gets an
// error and the connection stays usable; an error once bytes are sent
// ends it.
func (p *proxy) sendStreamed(c net.Conn, req streamRequest) error {
	d := p.d
	fail := func(err error) error {
		msg := []byte(err.Error())
		if len(msg) > maxStreamRequest {
			msg = msg[:maxStreamRequest]
		}
		b := append([]byte{streamErr}, binary.AppendUvarint(nil, uint64(len(msg)))...)
		_ = c.SetWriteDeadline(time.Now().Add(10 * time.Second))
		_, werr := c.Write(append(b, msg...))
		return werr
	}
	if req.Op != "file" || req.Session == "" || !isHex(req.Session) || req.Name == "" || req.Name != d.fs.PathBase(req.Name) || req.Offset < 0 {
		return fail(errors.New("db: bad stream request"))
	}
	p.touchStream(req.Session, false)
	path := d.fs.PathJoin(d.streamDir("out", req.Session), req.Name)
	var (
		src  io.Reader
		size int64
		how  = "copy"
	)
	if d.fs == vfs.Default {
		f, err := os.Open(path)
		if err != nil {
			return fail(err)
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil {
			return fail(err)
		}
		size = st.Size()
		if _, err := f.Seek(min(req.Offset, size), io.SeekStart); err != nil {
			return fail(err)
		}
		// net.TCPConn.ReadFrom sends an *os.File, or a LimitedReader of
		// one, with sendfile.
		src = io.LimitReader(f, max(0, size-req.Offset))
		if _, tcp := c.(*net.TCPConn); tcp {
			how = "sendfile"
		}
	} else {
		f, err := d.fs.Open(path)
		if err != nil {
			return fail(err)
		}
		defer f.Close()
		st, err := f.Stat()
		if err != nil {
			return fail(err)
		}
		size = st.Size()
		src = io.NewSectionReader(f, min(req.Offset, size), max(0, size-req.Offset))
	}
	n := max(0, size-req.Offset)
	var head [9]byte
	head[0] = streamOK
	binary.BigEndian.PutUint64(head[1:], uint64(n))
	_ = c.SetWriteDeadline(time.Now().Add(streamTimeout(n)))
	if _, err := c.Write(head[:]); err != nil {
		return err
	}
	sent, err := io.Copy(c, src)
	p.streamed.WithLabelValues("out", how).Add(float64(sent))
	if err == nil && sent != n {
		err = io.ErrUnexpectedEOF
	}
	return err
}

func receiveFile(fs vfs.FS, path string, sf streamFile, chunk func(off int64) ([]byte, error)) error {
	f, err := fs.Create(path, vfs.WriteCategoryUnspecified)
	if err != nil {
		return err
	}
	defer f.Close()
	for off := int64(0); off < sf.Size; {
		b, err := chunk(off)
		if err != nil {
			return err
		}
		if len(b) == 0 {
			return io.ErrUnexpectedEOF
		}
		if _, err := f.Write(b); err != nil {
			return err
		}
		off += int64(len(b))
	}
	return f.Sync()
}

// streamBetween copies a key range of a table from one node to another:
// the receiver pulls it.
func (p *proxy) streamBetween(from, to string, id lsm.TableID, lo, hi []byte) (int64, error) {
	return p.streamRepair(from, to, id, lo, hi, "")
}

// streamRepair is streamBetween of the pending sets of an incremental
// repair session (none if empty).
func (p *proxy) streamRepair(from, to string, id lsm.TableID, lo, hi []byte, session string) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	if to == p.self {
		return p.fetchFiles(ctx, from, id, lo, hi, session)
	}
	b, _ := json.Marshal(streamRequest{Table: uint64(id), Lo: lo, Hi: hi, From: from, Repair: session})
	out, err := p.m.Request(ctx, to, cluster.VerbStreamPush, b)
	if err != nil {
		return 0, err
	}
	n, _ := strconv.ParseInt(string(out), 10, 64)
	return n, nil
}

// ---- progress of resumable operations ----

const streamProgressFile = "stream-progress.json"

// streamProgress records the ranges an operation (bootstrap, decommission,
// removenode of a host) has finished.
type streamProgress struct {
	d  *DB
	mu sync.Mutex
	m  map[string]map[string]bool
}

func (d *DB) progress() *streamProgress {
	d.progressOnce.Do(func() {
		sp := &streamProgress{d: d, m: map[string]map[string]bool{}}
		if b, err := d.readFile(streamProgressFile); err == nil && len(b) > 0 {
			_ = json.Unmarshal(b, &sp.m)
		}
		d.prog = sp
	})
	return d.prog
}

func progressUnit(id lsm.TableID, lo, hi []byte) string {
	return fmt.Sprintf("%d/%x/%x", id, lo, hi)
}

func (sp *streamProgress) done(op, unit string) bool {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	return sp.m[op][unit]
}

func (sp *streamProgress) mark(op, unit string) error {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	if sp.m[op] == nil {
		sp.m[op] = map[string]bool{}
	}
	sp.m[op][unit] = true
	return sp.saveLocked()
}

func (sp *streamProgress) clear(op string) error {
	sp.mu.Lock()
	defer sp.mu.Unlock()
	if _, ok := sp.m[op]; !ok {
		return nil
	}
	delete(sp.m, op)
	return sp.saveLocked()
}

func (sp *streamProgress) saveLocked() error {
	b, _ := json.Marshal(sp.m)
	return sp.d.writeFileAtomic(streamProgressFile, b)
}
