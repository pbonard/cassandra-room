package db

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/pbonard/cassandra-room/internal/cluster"
	"github.com/stretchr/testify/require"
)

// TestMetadataDelta checks that an epoch's entry holds only what changed
// and rebuilds the same metadata, and that applying it to other metadata
// is detected.
func TestMetadataDelta(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("CREATE TABLE ks.a (k int PRIMARY KEY, v int)")
	s.ok("CREATE TABLE ks.b (k int PRIMARY KEY, v int)")
	before := s.d.schema.Load()
	prev := metadataBytes(before)

	for _, q := range []string{"ALTER TABLE ks.b ADD w text", "DROP TABLE ks.a", "CREATE ROLE r WITH LOGIN = true"} {
		s.ok(q)
		after := s.d.schema.Load()
		value, err := diffMetadata(prev, after)
		require.NoError(t, err)
		var d metadataDelta
		require.NoError(t, json.Unmarshal(value, &d))
		total := 0
		for _, c := range d.Changes {
			total += len(c)
		}
		require.Equal(t, 1, total, "%s: one element changed: %v", q, d.Changes)
		require.Less(t, len(value), len(metadataBytes(after)))

		base, _, err := parseSchemaFile(prev)
		require.NoError(t, err)
		next, err := applyDelta(base, value)
		require.NoError(t, err)
		require.Equal(t, string(metadataBytes(after)), string(metadataBytes(next)), q)
		prev = metadataBytes(after)
	}
	require.Contains(t, string(mustDiff(t, metadataBytes(before), s.d.schema.Load())), `"Tables":{"ks\u0000a":null`)

	// The same entry on metadata that differs from the proposer's.
	base, _, err := parseSchemaFile(metadataBytes(before))
	require.NoError(t, err)
	base.Epoch = s.d.schema.Load().Epoch - 1
	_, err = applyDelta(base, mustDiff(t, metadataBytes(before), s.d.schema.Load()))
	require.ErrorIs(t, err, errDiverged)
}

func init() { testCheckPlannedElems = true }

// TestMetadataPlannedIncrementally checks the proposer's side: a change is
// planned by encoding what it changed alone, sharing the rest of the
// encoded metadata, and its entry rebuilds the same metadata.
func TestMetadataPlannedIncrementally(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("CREATE TABLE ks.a (k int PRIMARY KEY, v int)")
	s.ok("CREATE TABLE ks.b (k int PRIMARY KEY, v int)")
	prev := s.d.schema.Load()
	next := prev.clone()
	a := *next.Keyspaces["ks"].Tables["a"]
	a.Params.Comment = "changed"
	next.Keyspaces["ks"].Tables["a"] = &a
	delete(next.Keyspaces["ks"].Tables, "b")
	next.Epoch++
	next.Log = append(next.Log, LogEntry{Epoch: next.Epoch, ID: "x", Kind: "TEST"})
	value, err := diffSchemas(prev, next)
	require.NoError(t, err)
	var d metadataDelta
	require.NoError(t, json.Unmarshal(value, &d))
	require.Equal(t, map[string]map[string]json.RawMessage{"Tables": {
		"ks\x00a": d.Changes["Tables"]["ks\x00a"], "ks\x00b": json.RawMessage("null"),
	}}, d.Changes)

	// Unchanged elements share prev's encoding.
	pe, ne := prev.elements(), next.elements()
	for _, k := range []struct {
		c   int
		key string
	}{{collKeyspaces, "ks"}, {collNodes, s.d.local.HostID}} {
		if old, ok := pe.coll[k.c][k.key]; ok {
			require.Same(t, &old.raw[0], &ne.coll[k.c][k.key].raw[0], k.key)
		}
	}
	got, err := applyDelta(prev, value)
	require.NoError(t, err)
	require.Equal(t, string(metadataBytes(next)), string(metadataBytes(got)))
}

func mustDiff(t *testing.T, prev []byte, next *Schema) []byte {
	b, err := diffMetadata(prev, next)
	require.NoError(t, err)
	return b
}

// TestMetadataLogReplay checks that a node replays at startup the entries
// it logged but did not install before stopping.
func TestMetadataLogReplay(t *testing.T) {
	src := openTest(t, nil)
	fs := vfs.NewMem()
	d, err := Open("db", Options{FS: fs})
	require.NoError(t, err)
	require.Equal(t, string(metadataBytes(src.d.schema.Load())), string(metadataBytes(d.schema.Load())))

	var entries []cluster.Entry
	prev := metadataBytes(src.d.schema.Load())
	for _, q := range []string{
		"CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
		"CREATE TABLE ks.t (k int PRIMARY KEY, v int)",
	} {
		src.ok(q)
		s := src.d.schema.Load()
		entries = append(entries, cluster.Entry{Epoch: s.Epoch, Value: mustDiff(t, prev, s)})
		prev = metadataBytes(s)
	}
	// The first entry was installed, the second only logged.
	d.ddlMu.Lock()
	require.NoError(t, d.appendLocked(entries[0]))
	d.metaLog = append(d.metaLog, entries[1])
	require.NoError(t, d.saveMetadataLog())
	d.ddlMu.Unlock()
	require.Equal(t, int64(1), d.schema.Load().Epoch)
	require.NoError(t, d.Close())

	d, err = Open("db", Options{FS: fs})
	require.NoError(t, err)
	defer d.Close()
	require.NoError(t, d.replayMetadataLog())
	s := d.schema.Load()
	require.Equal(t, int64(2), s.Epoch)
	require.NotNil(t, s.Keyspaces["ks"].Tables["t"])
	require.Equal(t, string(metadataBytes(src.d.schema.Load())), string(metadataBytes(s)))
	_, err = d.engine.Table(s.Keyspaces["ks"].Tables["t"].Storage)
	require.NoError(t, err, "storage created by the replayed entry")
	require.Len(t, d.metaLog, 2)
}

func TestCMSStep(t *testing.T) {
	var steps []string
	cur := []string{"a", "b", "c"}
	for {
		step, next, ok := cmsStep(cur, []string{"c", "d", "e"})
		if !ok {
			break
		}
		steps = append(steps, step)
		cur = next
	}
	require.Equal(t, []string{"+d", "+e", "-a", "-b"}, steps)
	require.Equal(t, []string{"c", "d", "e"}, cur)
}

// TestMetadataDeltaIncremental checks that applying entries decodes and
// hashes only what they change: unchanged tables and collections are
// shared with the metadata before, a keyspace's tables are decoded again
// when its types change, and a long chain of entries (past the log's
// trimming) ends with the metadata, hash and version of the proposer's.
func TestMetadataDeltaIncremental(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("CREATE KEYSPACE other WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("CREATE TYPE ks.addr (street text)")
	s.ok("CREATE TABLE ks.users (k int PRIMARY KEY, a frozen<addr>)")
	s.ok("CREATE TABLE other.t (k int PRIMARY KEY, v int)")
	base, _, err := parseSchemaFile(metadataBytes(s.d.schema.Load()))
	require.NoError(t, err)
	prev := metadataBytes(s.d.schema.Load())

	apply := func(q string) *Schema {
		t.Helper()
		s.ok(q)
		after := s.d.schema.Load()
		next, err := applyDelta(base, mustDiff(t, prev, after))
		require.NoError(t, err, q)
		require.Equal(t, string(metadataBytes(after)), string(metadataBytes(next)), q)
		require.Equal(t, after.Version, next.Version, q)
		prev = metadataBytes(after)
		return next
	}

	next := apply("ALTER TABLE other.t ADD w text")
	require.Same(t, base.Keyspaces["ks"].Tables["users"], next.Keyspaces["ks"].Tables["users"], "an unchanged table is shared")
	require.NotSame(t, base.Keyspaces["other"].Tables["t"], next.Keyspaces["other"].Tables["t"])
	require.Equal(t, base.elements().coll[collRoles], next.elements().coll[collRoles])
	base = next

	// A type changes: the keyspace's tables use the new one.
	next = apply("ALTER TYPE ks.addr ADD city text")
	users := next.Keyspaces["ks"].Tables["users"]
	require.Equal(t, []string{"street", "city"}, users.Columns[0].Type.Fields)
	require.Same(t, base.Keyspaces["other"].Tables["t"], next.Keyspaces["other"].Tables["t"])
	base = next

	// Past maxLog entries the log is trimmed alike on both sides.
	for i := 0; i < maxLog+10; i++ {
		base = apply(fmt.Sprintf("CREATE ROLE r%d", i))
	}
	full, _, err := parseSchemaFile(metadataBytes(s.d.schema.Load()))
	require.NoError(t, err)
	require.Equal(t, metaHash(full), metaHash(base))
	require.Len(t, base.Log, maxLog)
}

// TestMetadataDeltaDivergedElement checks that an element that differs
// from the proposer's, though the entry does not change it, is detected.
func TestMetadataDeltaDivergedElement(t *testing.T) {
	s := openTest(t, nil)
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("CREATE TABLE ks.a (k int PRIMARY KEY, v int)")
	prev := metadataBytes(s.d.schema.Load())
	s.ok("CREATE TABLE ks.b (k int PRIMARY KEY, v int)")
	value := mustDiff(t, prev, s.d.schema.Load())

	base, _, err := parseSchemaFile(prev)
	require.NoError(t, err)
	base.Keyspaces["ks"].Tables["a"].Params.Comment = "diverged"
	base.finish()
	_, err = applyDelta(base, value)
	require.ErrorIs(t, err, errDiverged)
}
