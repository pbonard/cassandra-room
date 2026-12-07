package db

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/pbonard/cassandra-room/internal/cluster"
)

// The metadata log (TCM's LocalLog): in a cluster, the entry of each epoch
// is the change that epoch made, a metadataDelta, and every node applies
// the entries in epoch order. A node keeps its recent entries
// (metadataLogFile, at most maxLog) to serve peers that fall behind and to
// replay them at startup: an entry is made durable before the change is
// installed, so a node that crashes in between applies it again when it
// restarts.

const metadataLogFile = "metadata-log.json"

// errDiverged means an entry did not produce the metadata it was planned
// to: the node's metadata differs from the proposer's, and it must start
// again from a snapshot.
var errDiverged = errors.New("db: metadata diverged from the log")

// metadataDelta is the change of one epoch: the scalars of the metadata,
// the elements of its collections that were added, changed (their new
// encoding) or removed (null), the log entry describing the change, and a
// hash of the resulting metadata (metaHash).
type metadataDelta struct {
	Epoch         int64
	NextStorageID uint64
	CMS           []string
	// CMSTarget is the members an unfinished reconfiguration of the
	// metadata service moves to.
	CMSTarget []string `json:",omitempty"`
	// Changes maps a collection (Keyspaces, Tables, Roles, Nodes) to the
	// changed elements by key.
	Changes map[string]map[string]json.RawMessage `json:",omitempty"`
	Log     LogEntry
	Hash    []byte
}

// rawMetadata is metadataBytes' form with the collections' elements left
// encoded.
type rawMetadata struct {
	Epoch         int64
	NextStorageID uint64
	Keyspaces     []json.RawMessage
	Tables        []json.RawMessage
	Roles         []json.RawMessage `json:",omitempty"`
	Nodes         []json.RawMessage `json:",omitempty"`
	CMS           []string          `json:",omitempty"`
	CMSTarget     []string          `json:",omitempty"`
	Log           []LogEntry        `json:",omitempty"`
}

func (r *rawMetadata) collections() map[string]*[]json.RawMessage {
	return map[string]*[]json.RawMessage{"Keyspaces": &r.Keyspaces, "Tables": &r.Tables, "Roles": &r.Roles, "Nodes": &r.Nodes}
}

// The collections of the metadata, in the order of metaElems.
const (
	collKeyspaces = iota
	collTables
	collRoles
	collNodes
	numColls
)

var collNames = [numColls]string{"Keyspaces", "Tables", "Roles", "Nodes"}

func collIndex(name string) int { return slices.Index(collNames[:], name) }

// metaElems are a metadata snapshot's elements in their encoded form
// (metadataBytes' elements), each with a digest, and per collection the
// XOR of its elements' digests. A snapshot's hash (metaHash) and schema
// version are computed from those sums, so an entry that changes a few
// elements is checked by hashing those alone, never by encoding the whole
// metadata again. A snapshot's elements are immutable: a change copies
// the maps of the collections it changes.
type metaElems struct {
	coll [numColls]map[string]metaElem
	sum  [numColls][sha256.Size]byte
	// log is the XOR of the digests of the log's entries (the last
	// maxLog), so that metadata with another history differs too.
	log [sha256.Size]byte
}

func logDigest(e LogEntry) [sha256.Size]byte {
	b, _ := json.Marshal(e)
	return sha256.Sum256(b)
}

type metaElem struct {
	raw json.RawMessage
	sum [sha256.Size]byte
}

func elemDigest(c int, key string, raw []byte) [sha256.Size]byte {
	h := sha256.New()
	h.Write([]byte(collNames[c]))
	h.Write([]byte{0})
	h.Write([]byte(key))
	h.Write([]byte{0})
	h.Write(raw)
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}

func xorInto(dst *[sha256.Size]byte, src [sha256.Size]byte) {
	for i := range dst {
		dst[i] ^= src[i]
	}
}

// buildElems encodes every element of s (once per snapshot planned or
// loaded whole; entries applied from the log carry theirs).
func buildElems(s *Schema) *metaElems {
	e := &metaElems{}
	for c := range e.coll {
		e.coll[c] = map[string]metaElem{}
	}
	sf := s.file()
	add := func(c int, key string, raw []byte) {
		m := metaElem{raw: raw, sum: elemDigest(c, key, raw)}
		e.coll[c][key] = m
		xorInto(&e.sum[c], m.sum)
	}
	for _, k := range sf.Keyspaces {
		b, _ := json.Marshal(k)
		add(collKeyspaces, k.Name, b)
	}
	for _, b := range sf.Tables {
		k, _ := elementKey("Tables", b)
		add(collTables, k, b)
	}
	for _, r := range sf.Roles {
		b, _ := json.Marshal(r)
		add(collRoles, r.Name, b)
	}
	for _, n := range sf.Nodes {
		b, _ := json.Marshal(n)
		add(collNodes, n.HostID, b)
	}
	for _, l := range s.Log {
		xorInto(&e.log, logDigest(l))
	}
	return e
}

// set changes (or, raw nil, removes) an element, copying the collection's
// map first unless copied already (copied tracks that).
func (e *metaElems) set(c int, key string, raw json.RawMessage, copied *[numColls]bool) {
	if !copied[c] {
		e.coll[c] = maps.Clone(e.coll[c])
		if e.coll[c] == nil {
			e.coll[c] = map[string]metaElem{}
		}
		copied[c] = true
	}
	if old, ok := e.coll[c][key]; ok {
		xorInto(&e.sum[c], old.sum)
		delete(e.coll[c], key)
	}
	if raw != nil {
		m := metaElem{raw: raw, sum: elemDigest(c, key, raw)}
		e.coll[c][key] = m
		xorInto(&e.sum[c], m.sum)
	}
}

// metaHash is the hash of a metadata snapshot an entry is checked
// against: its scalars, its collections' sums and its log's.
func metaHash(s *Schema) []byte {
	h := sha256.New()
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(s.Epoch))
	h.Write(b[:])
	binary.BigEndian.PutUint64(b[:], s.NextStorageID)
	h.Write(b[:])
	for _, list := range [][]string{s.CMS, {"\x00target"}, s.CMSTarget} {
		for _, m := range list {
			h.Write([]byte(m))
			h.Write([]byte{0})
		}
	}
	el := s.elements()
	for c := range el.sum {
		h.Write(el.sum[c][:])
	}
	h.Write(el.log[:])
	return h.Sum(nil)
}

// elementKey identifies an element of a collection.
func elementKey(collection string, b json.RawMessage) (string, error) {
	var k struct{ Name, Keyspace, HostID string }
	if err := json.Unmarshal(b, &k); err != nil {
		return "", err
	}
	switch collection {
	case "Tables":
		return k.Keyspace + "\x00" + k.Name, nil
	case "Nodes":
		return k.HostID, nil
	}
	return k.Name, nil
}

// diffMetadata returns the delta from the metadata prev (metadataBytes)
// to next.
func diffMetadata(prev []byte, next *Schema) ([]byte, error) {
	var a rawMetadata
	if err := json.Unmarshal(prev, &a); err != nil {
		return nil, err
	}
	d := metadataDelta{Epoch: next.Epoch, NextStorageID: next.NextStorageID, CMS: next.CMS, CMSTarget: next.CMSTarget, Hash: metaHash(next)}
	if len(next.Log) > 0 {
		d.Log = next.Log[len(next.Log)-1]
	}
	el := next.elements()
	ac := a.collections()
	for c, name := range collNames {
		seen := map[string]bool{}
		changes := map[string]json.RawMessage{}
		for _, b := range *ac[name] {
			k, err := elementKey(name, b)
			if err != nil {
				return nil, err
			}
			seen[k] = true
			if m, ok := el.coll[c][k]; !ok {
				changes[k] = json.RawMessage("null")
			} else if !bytes.Equal(m.raw, b) {
				changes[k] = m.raw
			}
		}
		for k, m := range el.coll[c] {
			if !seen[k] {
				changes[k] = m.raw
			}
		}
		if len(changes) > 0 {
			if d.Changes == nil {
				d.Changes = map[string]map[string]json.RawMessage{}
			}
			d.Changes[name] = changes
		}
	}
	return json.Marshal(d)
}

// applyDelta applies an entry's delta to the metadata cur. Only the
// elements the entry changes are decoded and hashed (and the tables of a
// keyspace it changes, whose types may have changed): the rest of the
// metadata is shared with cur, its digests included.
func applyDelta(cur *Schema, value []byte) (*Schema, error) {
	var d metadataDelta
	if err := json.Unmarshal(value, &d); err != nil {
		return nil, err
	}
	if d.Epoch != cur.Epoch+1 {
		return nil, fmt.Errorf("db: metadata entry for epoch %d applied at epoch %d", d.Epoch, cur.Epoch)
	}
	next := cur.clone()
	el := *cur.elements()
	var copied [numColls]bool
	for name, changes := range d.Changes {
		c := collIndex(name)
		if c < 0 {
			return nil, fmt.Errorf("db: metadata entry changes unknown collection %s", name)
		}
		for k, v := range changes {
			if bytes.Equal(v, []byte("null")) {
				v = nil
			}
			el.set(c, k, v, &copied)
		}
	}
	// Decode the changed elements: keyspaces first, whose types the
	// tables use.
	changedKS := map[string]bool{}
	for k, v := range d.Changes["Keyspaces"] {
		if bytes.Equal(v, []byte("null")) {
			delete(next.Keyspaces, k)
			continue
		}
		var ks Keyspace
		if err := json.Unmarshal(v, &ks); err != nil {
			return nil, fmt.Errorf("db: metadata entry: keyspace %s: %w", k, err)
		}
		if err := ks.buildTypes(); err != nil {
			return nil, fmt.Errorf("db: metadata entry: keyspace %s: %w", k, err)
		}
		ks.Tables = map[string]*Table{}
		if old := next.Keyspaces[k]; old != nil {
			ks.Tables = old.Tables // copied by clone
		}
		next.Keyspaces[k] = &ks
		changedKS[k] = true
	}
	decodeTable := func(key string, raw []byte) error {
		ksName, name, _ := strings.Cut(key, "\x00")
		k := next.Keyspaces[ksName]
		if k == nil {
			return fmt.Errorf("db: metadata entry: table %s.%s without keyspace", ksName, name)
		}
		if raw == nil {
			delete(k.Tables, name)
			return nil
		}
		t, err := unmarshalTable(raw, k.resolve)
		if err != nil {
			return fmt.Errorf("db: metadata entry: table %s.%s: %w", ksName, name, err)
		}
		k.Tables[name] = t
		return nil
	}
	for k, v := range d.Changes["Tables"] {
		if ksName, _, _ := strings.Cut(k, "\x00"); changedKS[ksName] {
			continue // below
		}
		if bytes.Equal(v, []byte("null")) {
			v = nil
		}
		if err := decodeTable(k, v); err != nil {
			return nil, err
		}
	}
	for ksName := range changedKS {
		k := next.Keyspaces[ksName]
		k.Tables = map[string]*Table{}
		for key, m := range el.coll[collTables] {
			if strings.HasPrefix(key, ksName+"\x00") {
				if err := decodeTable(key, m.raw); err != nil {
					return nil, err
				}
			}
		}
	}
	for k, v := range d.Changes["Roles"] {
		if bytes.Equal(v, []byte("null")) {
			delete(next.Roles, k)
			continue
		}
		var r Role
		if err := json.Unmarshal(v, &r); err != nil {
			return nil, fmt.Errorf("db: metadata entry: role %s: %w", k, err)
		}
		next.Roles[k] = &r
	}
	for k, v := range d.Changes["Nodes"] {
		if bytes.Equal(v, []byte("null")) {
			delete(next.Nodes, k)
			continue
		}
		var n cluster.Node
		if err := json.Unmarshal(v, &n); err != nil {
			return nil, fmt.Errorf("db: metadata entry: node %s: %w", k, err)
		}
		next.Nodes[k] = &n
	}
	next.Epoch, next.NextStorageID, next.CMS, next.CMSTarget = d.Epoch, d.NextStorageID, d.CMS, d.CMSTarget
	next.Log = append(next.Log, d.Log)
	xorInto(&el.log, logDigest(d.Log))
	if n := len(next.Log); n > maxLog {
		for _, l := range next.Log[:n-maxLog] {
			xorInto(&el.log, logDigest(l))
		}
		next.Log = slices.Clone(next.Log[n-maxLog:])
	}
	next.finishWith(&el)
	if !bytes.Equal(metaHash(next), d.Hash) {
		return nil, fmt.Errorf("%w at epoch %d", errDiverged, d.Epoch)
	}
	return next, nil
}

// metaStore is the node's metadata as the metadata service sees it
// (cluster.Store).
type metaStore struct{ p *proxy }

func (m metaStore) Current() (int64, []byte, []string) {
	s := m.p.d.schema.Load()
	return s.Epoch, metadataBytes(s), m.p.cmsMembers()
}

func (m metaStore) Contains(meta []byte, id string) (bool, error) {
	_, ok, err := metadataInfo(meta, id)
	return ok, err
}

func (m metaStore) Append(e cluster.Entry) error {
	d := m.p.d
	d.ddlMu.Lock()
	defer d.ddlMu.Unlock()
	return d.appendLocked(e)
}

func (m metaStore) Since(epoch int64) ([]cluster.Entry, bool) {
	d := m.p.d
	d.ddlMu.Lock()
	defer d.ddlMu.Unlock()
	cur := d.schema.Load().Epoch
	if epoch >= cur {
		return nil, true
	}
	i := slices.IndexFunc(d.metaLog, func(e cluster.Entry) bool { return e.Epoch == epoch+1 })
	if i < 0 || d.metaLog[len(d.metaLog)-1].Epoch != cur {
		return nil, false
	}
	return slices.Clone(d.metaLog[i:]), true
}

func (m metaStore) Snapshot(b []byte) error {
	d := m.p.d
	next, _, err := parseSchemaFile(b)
	if err != nil {
		return err
	}
	d.ddlMu.Lock()
	defer d.ddlMu.Unlock()
	if next.Epoch <= d.schema.Load().Epoch {
		return nil
	}
	// The log restarts after the snapshot.
	d.metaLog = nil
	if err := d.saveMetadataLog(); err != nil {
		return err
	}
	return d.installLocked(next)
}

// appendLocked applies the entry of the next epoch (holding ddlMu): it is
// logged durably, then installed.
func (d *DB) appendLocked(e cluster.Entry) error {
	cur := d.schema.Load()
	switch {
	case e.Epoch <= cur.Epoch:
		return nil
	case e.Epoch > cur.Epoch+1:
		return cluster.ErrGap
	}
	next, err := applyDelta(cur, e.Value)
	if err != nil {
		return err
	}
	// The log in memory changes only once saved: a failed save leaves it
	// as it was, and the entry can be appended again.
	prev := d.metaLog
	d.metaLog = append(slices.Clip(prev), e)
	if len(d.metaLog) > maxLog {
		d.metaLog = slices.Clone(d.metaLog[len(d.metaLog)-maxLog:])
	}
	if err := d.saveMetadataLog(); err != nil {
		d.metaLog = prev
		return err
	}
	return d.installLocked(next)
}

// entryAt returns the logged entry of an epoch.
func (d *DB) entryAt(epoch int64) (cluster.Entry, bool) {
	d.ddlMu.Lock()
	defer d.ddlMu.Unlock()
	for _, e := range d.metaLog {
		if e.Epoch == epoch {
			return e, true
		}
	}
	return cluster.Entry{}, false
}

func (d *DB) saveMetadataLog() error {
	b, err := json.Marshal(d.metaLog)
	if err != nil {
		return err
	}
	return d.writeFileAtomic(metadataLogFile, b)
}

// replayMetadataLog loads the node's log and applies the entries past the
// installed metadata (logged before a crash stopped their installation).
func (d *DB) replayMetadataLog() error {
	b, err := d.readFile(metadataLogFile)
	if err != nil || len(b) == 0 {
		return err
	}
	d.ddlMu.Lock()
	defer d.ddlMu.Unlock()
	var entries []cluster.Entry
	if err := json.Unmarshal(b, &entries); err != nil {
		return fmt.Errorf("db: corrupt metadata log: %w", err)
	}
	cur := d.schema.Load().Epoch
	for _, e := range entries {
		if e.Epoch <= cur {
			d.metaLog = append(d.metaLog, e)
		}
	}
	for _, e := range entries {
		if e.Epoch <= cur {
			continue
		}
		if err := d.appendLocked(e); err != nil {
			return fmt.Errorf("db: replaying the metadata log at epoch %d: %w", e.Epoch, err)
		}
	}
	return nil
}
