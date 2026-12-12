package catalog

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/pbonard/cassandra-room/internal/operator/objstore"
)

// A backup's schema and index are not manifests: collecting files and
// finding the oldest backup read the manifests alone.
func TestSchemaIsNotAManifest(t *testing.T) {
	ctx := context.Background()
	s := objstore.NewMemory()
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	m := Manifest{Backup: "b1", SnapshotAt: at, Tables: []Table{{Keyspace: "ks", Table: "t", Files: []File{{Name: "f", SHA256: "abc", Size: 1}}}}}
	require.NoError(t, PutJSON(ctx, s, ManifestKey("c", "b1", "dc1", "p0"), &m))
	require.NoError(t, PutJSON(ctx, s, SchemaKey("c", "b1", "dc1"), &Schema{Keyspaces: []KeyspaceSchema{{Name: "ks"}}, RecordedAt: at.Add(time.Hour)}))
	require.NoError(t, PutJSON(ctx, s, IndexKey("c", "b1", "dc1"), &Index{Datacenter: "dc1", Pods: []string{"p0"}}))
	oldest, err := OldestBackup(ctx, s, "c")
	require.NoError(t, err)
	require.Equal(t, at, oldest.UTC())
	backups, err := Backups(ctx, s, "c")
	require.NoError(t, err)
	require.Equal(t, map[string][]string{"b1": {"dc1"}}, backups)
}
