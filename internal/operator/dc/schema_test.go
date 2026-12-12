package dc

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pbonard/cassandra-room/internal/operator/catalog"
)

func TestRestoredReplication(t *testing.T) {
	nts := catalog.KeyspaceSchema{Name: "ks", Replication: map[string]string{"class": ntsClass, "dc1": "3", "dc2": "2"}}
	dcs := []string{"dc1", "dc2"}

	got, err := RestoredReplication(nts, nil, dcs)
	require.NoError(t, err)
	require.Equal(t, nts.Replication, got, "the backup's, its data centers being the cluster's")

	_, err = RestoredReplication(nts, nil, []string{"dc1", "east"})
	var se *SchemaError
	require.True(t, errors.As(err, &se), "%v", err)
	require.Contains(t, se.Msg, "data center dc2")

	got, err = RestoredReplication(nts, map[string]int32{"east": 3}, []string{"east"})
	require.NoError(t, err)
	require.Equal(t, map[string]string{"class": ntsClass, "east": "3"}, got, "replaced")

	_, err = RestoredReplication(nts, map[string]int32{"west": 3}, []string{"east"})
	require.True(t, errors.As(err, &se), "%v", err)

	simple := catalog.KeyspaceSchema{Name: "ks", Replication: map[string]string{
		"class": "org.apache.cassandra.locator.SimpleStrategy", "replication_factor": "1"}}
	got, err = RestoredReplication(simple, nil, []string{"anything"})
	require.NoError(t, err)
	require.Equal(t, simple.Replication, got)
}

func TestKeyspaceCQL(t *testing.T) {
	require.Equal(t,
		`CREATE KEYSPACE IF NOT EXISTS "My""ks" WITH replication = {'class': 'NetworkTopologyStrategy', 'dc''1': '3'} AND durable_writes = false`,
		KeyspaceCQL(`My"ks`, map[string]string{"dc'1": "3", "class": "NetworkTopologyStrategy"}, false))
}

func TestIfNotExists(t *testing.T) {
	for in, want := range map[string]string{
		"CREATE TABLE ks.t (\n    k int PRIMARY KEY\n) WITH comment = '';": "CREATE TABLE IF NOT EXISTS ks.t (\n    k int PRIMARY KEY\n) WITH comment = ''",
		"CREATE TYPE ks.addr (\n    zip int\n);":                           "CREATE TYPE IF NOT EXISTS ks.addr (\n    zip int\n)",
		"CREATE TABLE IF NOT EXISTS ks.t (k int PRIMARY KEY)":              "CREATE TABLE IF NOT EXISTS ks.t (k int PRIMARY KEY)",
	} {
		got, ok := IfNotExists(in)
		require.True(t, ok, in)
		require.Equal(t, want, got)
	}
	_, ok := IfNotExists("/*\nWarning: Table ks.v is a virtual table and cannot be recreated with CQL.\n*/")
	require.False(t, ok)
}

func TestMissingElements(t *testing.T) {
	want := []catalog.SchemaElement{{Type: "type", Name: "addr"}, {Type: "table", Name: "a"}, {Type: "table", Name: "b"}}
	have := []catalog.SchemaElement{{Type: "table", Name: "a"}, {Type: "type", Name: "b"}}
	require.Equal(t, []catalog.SchemaElement{{Type: "type", Name: "addr"}, {Type: "table", Name: "b"}}, MissingElements(want, have))
}
