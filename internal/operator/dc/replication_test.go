package dc_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/pbonard/cassandra-room/internal/operator/dc"
)

const nts = "org.apache.cassandra.locator.NetworkTopologyStrategy"

func TestPlanReplication(t *testing.T) {
	keyspaces := map[string]map[string]string{
		"app":    {"class": nts, "west": "3"},
		"events": {"class": nts, "west": "3", "east": "1"},
		"legacy": {"class": "org.apache.cassandra.locator.SimpleStrategy", "replication_factor": "3"},
		"local":  {"class": nts, "east": "2"},
	}
	require.Equal(t, map[string]int32{"events": 1, "local": 2}, dc.Factors("east", keyspaces))

	// "*" covers the keyspaces not listed; SimpleStrategy ones only
	// complain when named.
	changes, problems := dc.PlanReplication("east", 3, map[string]int32{"*": 3, "events": 2}, keyspaces)
	require.Empty(t, problems)
	require.Equal(t, []dc.ReplicationChange{
		{Keyspace: "app", From: 0, To: 3, Replication: map[string]string{"class": nts, "west": "3", "east": "3"}},
		{Keyspace: "events", From: 1, To: 2, Replication: map[string]string{"class": nts, "west": "3", "east": "2"}},
		{Keyspace: "local", From: 2, To: 3, Replication: map[string]string{"class": nts, "east": "3"}},
	}, changes)

	// Removing the data center from keyspaces; not from one that would
	// replicate nowhere; not more replicas than nodes.
	changes, problems = dc.PlanReplication("east", 2, map[string]int32{"events": 0, "local": 0, "app": 3, "legacy": 1, "missing": 1}, keyspaces)
	require.Equal(t, []dc.ReplicationChange{
		{Keyspace: "events", From: 1, To: 0, Replication: map[string]string{"class": nts, "west": "3"}},
	}, changes)
	require.Equal(t, []string{
		"keyspace app cannot have 3 replicas in east, which has 2 nodes",
		"keyspace legacy does not use NetworkTopologyStrategy: alter it to replicate by data center first",
		"keyspace local replicates only to east: it cannot be removed from it",
	}, problems)

	// Nothing to do.
	changes, problems = dc.PlanReplication("east", 3, map[string]int32{"events": 1}, keyspaces)
	require.Empty(t, changes)
	require.Empty(t, problems)
	changes, _ = dc.PlanReplication("east", 3, nil, keyspaces)
	require.Empty(t, changes)
}

func TestAlterKeyspaceCQL(t *testing.T) {
	require.Equal(t, `ALTER KEYSPACE "my""ks" WITH replication = {'class': '`+nts+`', 'east': '2', 'west': '3'}`,
		dc.AlterKeyspaceCQL(`my"ks`, map[string]string{"class": nts, "west": "3", "east": "2"}))
}
