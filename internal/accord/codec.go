package accord

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

// The journal's binary record format (Cassandra's AccordJournal serializes
// commands with versioned binary serializers, not JSON). A record is
//
//	version byte | node table | body
//
// The node table lists every node id the record mentions once (timestamps,
// ballots and dependencies refer to it by index): a command's dependencies
// repeat a few coordinators many times. Integers are varints. Decoding
// accepts the JSON records of older versions (they start with '{').

const codecV1 = 0xA1

var errCorrupt = errors.New("accord: corrupt journal record")

// encodeCommand encodes a command's durable state.
func encodeCommand(c *Command) []byte {
	e := &encoder{nodes: map[NodeID]uint64{}}
	e.command(c)
	out := make([]byte, 0, len(e.buf)+16+8*len(e.table))
	out = append(out, codecV1)
	out = binary.AppendUvarint(out, uint64(len(e.table)))
	for _, n := range e.table {
		out = appendBytes(out, []byte(n))
	}
	return append(out, e.buf...)
}

// decodeCommand decodes a record made by encodeCommand, or a JSON one.
func decodeCommand(b []byte) (*Command, error) {
	if len(b) > 0 && b[0] == '{' {
		var c Command
		if err := json.Unmarshal(b, &c); err != nil {
			return nil, err
		}
		return &c, nil
	}
	if len(b) == 0 || b[0] != codecV1 {
		return nil, errCorrupt
	}
	d := &decoder{b: b[1:]}
	n := d.uvarint()
	if n > uint64(len(d.b)) {
		return nil, errCorrupt
	}
	d.table = make([]NodeID, n)
	for i := range d.table {
		d.table[i] = NodeID(d.bytes())
	}
	c := d.command()
	if d.err != nil {
		return nil, fmt.Errorf("%w: %v", errCorrupt, d.err)
	}
	if len(d.b) != 0 {
		return nil, errCorrupt
	}
	return c, nil
}

func appendBytes(b, v []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(v)))
	return append(b, v...)
}

type encoder struct {
	buf   []byte
	nodes map[NodeID]uint64
	table []NodeID
}

func (e *encoder) uvarint(v uint64) { e.buf = binary.AppendUvarint(e.buf, v) }
func (e *encoder) varint(v int64)   { e.buf = binary.AppendVarint(e.buf, v) }
func (e *encoder) bytes(v []byte)   { e.buf = appendBytes(e.buf, v) }

// nilBytes encodes a byte slice keeping nil apart from empty (results and
// writes may be empty and present).
func (e *encoder) nilBytes(v []byte) {
	if v == nil {
		e.uvarint(0)
		return
	}
	e.uvarint(uint64(len(v)) + 1)
	e.buf = append(e.buf, v...)
}

func (e *encoder) bool(v bool) {
	if v {
		e.buf = append(e.buf, 1)
	} else {
		e.buf = append(e.buf, 0)
	}
}

func (e *encoder) node(n NodeID) {
	i, ok := e.nodes[n]
	if !ok {
		i = uint64(len(e.table))
		e.nodes[n] = i
		e.table = append(e.table, n)
	}
	e.uvarint(i)
}

func (e *encoder) timestamp(t Timestamp) {
	e.varint(t.Epoch)
	e.varint(t.HLC)
	e.node(t.Node)
}

func (e *encoder) txnID(id TxnID) {
	e.timestamp(id.Timestamp)
	k := uint64(id.Kind) << 1
	if id.Privileged {
		k |= 1
	}
	e.uvarint(k)
}

func (e *encoder) key(k Key) {
	e.varint(k.Token)
	e.bytes([]byte(k.ID))
}

func (e *encoder) keys(ks []Key) {
	e.uvarint(uint64(len(ks)))
	for _, k := range ks {
		e.key(k)
	}
}

func (e *encoder) rng(r Range) {
	e.bytes([]byte(r.Prefix))
	e.varint(r.Lo)
	e.varint(r.Hi)
}

// deps encodes dependencies in key order; a key's ids are sorted, so each
// is written as the difference of its HLC from the previous one.
func (e *encoder) deps(d Deps) {
	ks := make([]string, 0, len(d))
	for k := range d {
		ks = append(ks, k)
	}
	slices.Sort(ks)
	e.uvarint(uint64(len(ks)))
	for _, k := range ks {
		e.bytes([]byte(k))
		ids := d[k]
		e.uvarint(uint64(len(ids)))
		var prev int64
		for _, id := range ids {
			e.varint(id.Epoch)
			e.varint(id.HLC - prev)
			prev = id.HLC
			e.node(id.Node)
			kind := uint64(id.Kind) << 1
			if id.Privileged {
				kind |= 1
			}
			e.uvarint(kind)
		}
	}
}

func (e *encoder) txn(t *Txn) {
	if t == nil {
		e.bool(false)
		return
	}
	e.bool(true)
	k := uint64(t.Kind) << 1
	if t.Blind {
		k |= 1
	}
	e.uvarint(k)
	e.keys(t.Keys)
	e.uvarint(uint64(len(t.Ranges)))
	for _, r := range t.Ranges {
		e.rng(r)
	}
	e.nilBytes(t.Read)
	e.nilBytes(t.Update)
}

// Field presence flags: zero fields are left out.
const (
	fTxn = 1 << iota
	fKeys
	fPromised
	fAccepted
	fExecuteAt
	fUniqueHLC
	fHLCBallot
	fDeps
	fLocalDeps
	fFastVote
	fWrites
	fResult
	fDurable
	fRedundant
	fBootstrap
	fBounds
	fSyncedEpoch
	// fScope: Scope is set (nil and empty differ: nil covers every key).
	fScope
	fExecute
	fStore
	fStores
)

func (e *encoder) command(c *Command) {
	var f uint64
	set := func(bit uint64, on bool) {
		if on {
			f |= bit
		}
	}
	set(fTxn, c.Txn != nil)
	set(fKeys, len(c.Keys) > 0)
	set(fPromised, !c.Promised.IsZero())
	set(fAccepted, !c.Accepted.IsZero())
	set(fExecuteAt, !c.ExecuteAt.IsZero())
	set(fUniqueHLC, c.UniqueHLC != 0)
	set(fHLCBallot, !c.HLCBallot.IsZero())
	set(fDeps, c.Deps != nil)
	set(fLocalDeps, c.LocalDeps != nil)
	set(fFastVote, c.FastVote)
	set(fWrites, c.Writes != nil)
	set(fResult, c.Result != nil)
	set(fDurable, c.Durable)
	set(fRedundant, c.Redundant)
	set(fBootstrap, c.Bootstrap)
	set(fBounds, len(c.Bounds) > 0)
	set(fSyncedEpoch, c.SyncedEpoch != 0)
	set(fScope, c.Scope != nil)
	set(fExecute, c.Execute)
	set(fStore, c.Store != 0)
	set(fStores, c.Stores != 0)
	e.txnID(c.ID)
	e.uvarint(uint64(c.Status))
	e.uvarint(f)
	if f&fTxn != 0 {
		e.txn(c.Txn)
	}
	if f&fKeys != 0 {
		e.keys(c.Keys)
	}
	if f&fPromised != 0 {
		e.timestamp(c.Promised)
	}
	if f&fAccepted != 0 {
		e.timestamp(c.Accepted)
	}
	if f&fExecuteAt != 0 {
		e.timestamp(c.ExecuteAt)
	}
	if f&fUniqueHLC != 0 {
		e.varint(c.UniqueHLC)
	}
	if f&fHLCBallot != 0 {
		e.timestamp(c.HLCBallot)
	}
	if f&fDeps != 0 {
		e.deps(c.Deps)
	}
	if f&fLocalDeps != 0 {
		e.deps(c.LocalDeps)
	}
	if f&fWrites != 0 {
		ks := make([]string, 0, len(c.Writes))
		for k := range c.Writes {
			ks = append(ks, k)
		}
		slices.Sort(ks)
		e.uvarint(uint64(len(ks)))
		for _, k := range ks {
			e.bytes([]byte(k))
			e.nilBytes(c.Writes[k])
		}
	}
	if f&fResult != 0 {
		e.nilBytes(c.Result)
	}
	if f&fBounds != 0 {
		e.uvarint(uint64(len(c.Bounds)))
		for _, b := range c.Bounds {
			e.rng(b.R)
			e.timestamp(b.TS)
			e.varint(b.MaxHLC)
		}
	}
	if f&fSyncedEpoch != 0 {
		e.varint(c.SyncedEpoch)
	}
	if f&fScope != 0 {
		e.keys(c.Scope)
	}
	if f&fStore != 0 {
		e.uvarint(uint64(c.Store))
	}
	if f&fStores != 0 {
		e.uvarint(uint64(c.Stores))
	}
}

type decoder struct {
	b     []byte
	table []NodeID
	err   error
}

func (d *decoder) fail(err error) {
	if d.err == nil {
		d.err = err
	}
	d.b = nil
}

func (d *decoder) uvarint() uint64 {
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail(errors.New("bad uvarint"))
		return 0
	}
	d.b = d.b[n:]
	return v
}

func (d *decoder) varint() int64 {
	v, n := binary.Varint(d.b)
	if n <= 0 {
		d.fail(errors.New("bad varint"))
		return 0
	}
	d.b = d.b[n:]
	return v
}

// count decodes a length, at most the bytes left (each element takes at
// least one).
func (d *decoder) count() int {
	n := d.uvarint()
	if n > uint64(len(d.b)) {
		d.fail(errors.New("bad length"))
		return 0
	}
	return int(n)
}

func (d *decoder) bytes() []byte {
	n := d.count()
	v := d.b[:n:n]
	d.b = d.b[n:]
	return v
}

func (d *decoder) nilBytes() []byte {
	n := d.uvarint()
	if n == 0 {
		return nil
	}
	if n-1 > uint64(len(d.b)) {
		d.fail(errors.New("bad length"))
		return nil
	}
	v := slices.Clone(d.b[:n-1])
	if v == nil {
		v = []byte{}
	}
	d.b = d.b[n-1:]
	return v
}

func (d *decoder) bool() bool {
	if len(d.b) == 0 {
		d.fail(errors.New("short"))
		return false
	}
	v := d.b[0]
	d.b = d.b[1:]
	return v != 0
}

func (d *decoder) node() NodeID {
	i := d.uvarint()
	if i >= uint64(len(d.table)) {
		d.fail(errors.New("bad node index"))
		return ""
	}
	return d.table[i]
}

func (d *decoder) timestamp() Timestamp {
	return Timestamp{Epoch: d.varint(), HLC: d.varint(), Node: d.node()}
}

func (d *decoder) txnID() TxnID {
	ts := d.timestamp()
	k := d.uvarint()
	return TxnID{Timestamp: ts, Kind: Kind(k >> 1), Privileged: k&1 != 0}
}

func (d *decoder) key() Key {
	return Key{Token: d.varint(), ID: string(d.bytes())}
}

func (d *decoder) keys() []Key {
	n := d.count()
	if n == 0 {
		return nil
	}
	ks := make([]Key, n)
	for i := range ks {
		ks[i] = d.key()
	}
	return ks
}

func (d *decoder) rng() Range {
	return Range{Prefix: string(d.bytes()), Lo: d.varint(), Hi: d.varint()}
}

func (d *decoder) deps() Deps {
	n := d.count()
	out := make(Deps, n)
	for range n {
		k := string(d.bytes())
		m := d.count()
		ids := make([]TxnID, m)
		var prev int64
		for i := range ids {
			ids[i].Epoch = d.varint()
			prev += d.varint()
			ids[i].HLC = prev
			ids[i].Node = d.node()
			kind := d.uvarint()
			ids[i].Kind, ids[i].Privileged = Kind(kind>>1), kind&1 != 0
		}
		out[k] = ids
	}
	return out
}

func (d *decoder) txn() *Txn {
	if !d.bool() {
		return nil
	}
	k := d.uvarint()
	t := &Txn{Kind: Kind(k >> 1), Blind: k&1 != 0, Keys: d.keys()}
	if n := d.count(); n > 0 {
		// The same lists over and over (an epoch's tables, a vnode range):
		// shared, by their encoding. Looked up before decoding: almost
		// always found, and then nothing is allocated.
		before := d.b
		for range n {
			d.bytes()
			d.varint()
			d.varint()
		}
		if d.err != nil {
			return t // corrupt: the record is discarded
		}
		enc := before[:len(before)-len(d.b)]
		if l := lookupRanges(enc); l != nil {
			t.Ranges = l
		} else {
			d.b = before
			ranges := make([]Range, n)
			for i := range ranges {
				ranges[i] = d.rng()
			}
			t.Ranges = ranges
			if d.err == nil {
				t.Ranges = internRanges(enc, ranges)
			}
		}
	}
	t.Read = d.nilBytes()
	t.Update = d.nilBytes()
	return t
}

func (d *decoder) command() *Command {
	c := &Command{ID: d.txnID(), Status: Status(d.uvarint())}
	f := d.uvarint()
	if f&fTxn != 0 {
		c.Txn = d.txn()
	}
	if f&fKeys != 0 {
		c.Keys = d.keys()
	}
	if f&fPromised != 0 {
		c.Promised = d.timestamp()
	}
	if f&fAccepted != 0 {
		c.Accepted = d.timestamp()
	}
	if f&fExecuteAt != 0 {
		c.ExecuteAt = d.timestamp()
	}
	if f&fUniqueHLC != 0 {
		c.UniqueHLC = d.varint()
	}
	if f&fHLCBallot != 0 {
		c.HLCBallot = d.timestamp()
	}
	if f&fDeps != 0 {
		c.Deps = d.deps()
	}
	if f&fLocalDeps != 0 {
		c.LocalDeps = d.deps()
	}
	c.FastVote = f&fFastVote != 0
	c.Execute = f&fExecute != 0
	if f&fWrites != 0 {
		n := d.count()
		c.Writes = make(Writes, n)
		for range n {
			k := string(d.bytes())
			c.Writes[k] = d.nilBytes()
		}
	}
	if f&fResult != 0 {
		c.Result = d.nilBytes()
	}
	c.Durable = f&fDurable != 0
	c.Redundant = f&fRedundant != 0
	c.Bootstrap = f&fBootstrap != 0
	if f&fBounds != 0 {
		n := d.count()
		c.Bounds = make([]bound, n)
		for i := range c.Bounds {
			c.Bounds[i] = bound{R: d.rng(), TS: d.timestamp(), MaxHLC: d.varint()}
		}
	}
	if f&fSyncedEpoch != 0 {
		c.SyncedEpoch = d.varint()
	}
	if f&fScope != 0 {
		if c.Scope = d.keys(); c.Scope == nil {
			c.Scope = []Key{}
		}
	}
	if f&fStore != 0 {
		c.Store = int(d.uvarint())
	}
	if f&fStores != 0 {
		c.Stores = int(d.uvarint())
	}
	return c
}
