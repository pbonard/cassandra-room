package accord

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestCacheShrinksAndReloads: with a cache budget of a byte, the finished
// commands of a node are shrunk (their heavy fields dropped) as soon as
// they may be, and read back from the journal in full when a handler needs
// them; a node recreated from its journal holds them all again, shrunk.
func TestCacheShrinksAndReloads(t *testing.T) {
	prev := defaultCacheBytes
	defaultCacheBytes = 1
	defer func() { defaultCacheBytes = prev }()
	c := newSimCluster(t, 3, 3, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := 0; i < 40; i++ {
		_, err := c.node(i%3).Coordinate(ctx, appendTxn(t, c.keys[i%len(c.keys)], i))
		require.NoError(t, err)
	}
	c.settle()

	// Every finished command of node 0, its record read straight from the
	// journal: the outcome a handler must answer with.
	n := c.node(0)
	type want struct {
		store  int
		writes int
		result []byte
	}
	full := map[TxnID]want{}
	require.Eventually(t, func() bool {
		shrunk := 0
		n.s.lockAll()
		defer n.s.unlockAll()
		for _, s := range n.s.all {
			s.shrinkLocked()
			for id, cmd := range s.cmds {
				if cmd.shrunk {
					shrunk++
					rec, err := s.cache.loader.LoadCommand(s.idx, id)
					require.NoError(t, err)
					require.NotNil(t, rec)
					full[id] = want{s.idx, len(rec.Writes), rec.Result}
				}
			}
		}
		return shrunk > 0
	}, 10*time.Second, 50*time.Millisecond, "finished commands shrunk")
	require.Positive(t, n.Stats().Shrunk)

	// A handler answers with the outcome in full, read back (and shrunk again
	// as it ends: the store is over budget).
	withWrites := 0
	for id, w := range full {
		rep := n.s.all[w.store].checkStatus(id, nil)
		require.Len(t, rep.Writes, w.writes, "%v", id)
		require.Equal(t, w.result, rep.Result, "%v", id)
		if w.writes > 0 {
			withWrites++
		}
	}
	require.Positive(t, withWrites, "shrunk commands with writes to read back")
	require.Positive(t, n.Stats().Reloaded)

	// Within budget once handlers are done: shrunk again.
	s := n.s.all[0]
	s.mu.Lock()
	_ = s.unlock()
	s.mu.Lock()
	for _, cmd := range s.cmds {
		if shrinkable(cmd) && s.durableLocked(cmd) {
			require.True(t, cmd.shrunk || cmd.heavy == 0, "%v left in full over budget", cmd.ID)
		}
	}
	s.mu.Unlock()

	// Recreated from its journal: every command back, the finished ones
	// shrunk as they are replayed, their outcome read back on demand.
	before := map[TxnID]Status{}
	n.s.lockAll()
	for _, s := range n.s.all {
		for id, cmd := range s.cmds {
			before[id] = cmd.Status
		}
	}
	n.s.unlockAll()
	c.crash(0)
	c.start(0)
	n = c.node(0)
	after := map[TxnID]Status{}
	shrunk := 0
	n.s.lockAll()
	for _, s := range n.s.all {
		for id, cmd := range s.cmds {
			after[id] = cmd.Status
			if cmd.shrunk {
				shrunk++
			}
		}
	}
	n.s.unlockAll()
	for id, st := range before {
		require.Equal(t, st, after[id], "%v after a restart", id)
	}
	require.Positive(t, shrunk, "shrunk as they are replayed")
	for id, w := range full {
		if after[id] == Applied || after[id] == Invalidated {
			rep := n.s.all[w.store].checkStatus(id, nil)
			require.Len(t, rep.Writes, w.writes, "%v after a restart", id)
		}
	}
}
