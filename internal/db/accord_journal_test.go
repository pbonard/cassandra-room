package db

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"testing"

	"github.com/pbonard/cassandra-room/internal/accord"
	"github.com/pbonard/cassandra-room/internal/storage/lsm"
	"github.com/pbonard/cassandra-room/internal/storage/row"
	"github.com/stretchr/testify/require"
)

// TestAccordJournalMigration opens the segmented journal over a journal an
// older version kept in an engine table: the live records move, forgotten
// ones do not, and the table is dropped.
func TestAccordJournalMigration(t *testing.T) {
	s := openTest(t, nil)
	d := s.d
	_, err := d.engine.CreateTable(accordStorage)
	require.NoError(t, err)
	key := func(id accord.TxnID) []byte {
		b := binary.BigEndian.AppendUint64(nil, uint64(id.Epoch))
		b = binary.BigEndian.AppendUint64(b, uint64(id.HLC))
		return append(append(b, id.Node...), 0, byte(id.Kind))
	}
	b := lsm.NewBatch()
	var kept []accord.TxnID
	for i := range 5 {
		id := accord.TxnID{Timestamp: accord.Timestamp{Epoch: 1, HLC: int64(100 + i), Node: "n1"}}
		v, err := json.Marshal(&accord.Command{ID: id, Status: accord.Applied, Keys: []accord.Key{{Token: int64(i), ID: "k"}}})
		require.NoError(t, err)
		r := &row.Row{Deletion: row.Deletion{MarkedForDeleteAt: row.NoTimestamp}, Cells: []row.Cell{liveCell(0, 10, 0, 0, v)}}
		if i == 3 {
			// Forgotten: a row deletion newer than its record.
			r.Deletion = row.Deletion{MarkedForDeleteAt: 20}
		} else {
			kept = append(kept, id)
		}
		b.Put(accordStorage, key(id), row.Append(nil, r))
	}
	require.NoError(t, d.engine.Apply(b, lsm.Sync))

	j, err := d.openAccordJournal(0)
	require.NoError(t, err)
	got, err := j.Load()
	require.NoError(t, err)
	var ids []accord.TxnID
	for _, c := range got {
		require.Equal(t, accord.Applied, c.Status)
		ids = append(ids, c.ID)
	}
	require.ElementsMatch(t, kept, ids)
	require.NoError(t, j.Close())
	_, err = d.engine.Table(accordStorage)
	require.True(t, errors.Is(err, lsm.ErrUnknownTable), "the old journal table is dropped")

	// Opening again keeps the records (nothing left to migrate).
	j, err = d.openAccordJournal(0)
	require.NoError(t, err)
	defer j.Close()
	got, err = j.Load()
	require.NoError(t, err)
	require.Len(t, got, len(kept))
}
