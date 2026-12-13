package accord

import (
	"context"
	"math"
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

// TestCacheShrinksAppliedSyncPoints: an applied sync point is never informed
// durable, and never sent again: its dependencies (every transaction below
// it on its ranges) are dropped past the budget like any finished command's,
// by the progress log once its record is written (no handler needed), and
// read back when asked for.
func TestCacheShrinksAppliedSyncPoints(t *testing.T) {
	prev := defaultCacheBytes
	defaultCacheBytes = 1
	defer func() { defaultCacheBytes = prev }()
	c := newSimCluster(t, 3, 3, 4)
	c.setRanges(false, 0)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := 0; i < 12; i++ {
		_, err := c.node(i%3).Coordinate(ctx, appendTxn(t, c.keys[i%len(c.keys)], i))
		require.NoError(t, err)
	}
	id, err := c.node(1).SyncPoint(ctx, Range{Lo: math.MinInt64, Hi: math.MaxInt64}, false)
	require.NoError(t, err)
	c.settle()
	for i := range c.ids {
		n := c.node(i)
		require.Eventually(t, func() bool {
			n.s.lockAll()
			defer n.s.unlockAll()
			shrunk := false
			for _, s := range n.s.all {
				if sp := s.cmds[id]; sp != nil && sp.Status == Applied && !sp.shrunk && sp.heavy > 0 {
					return false
				} else if sp != nil && sp.shrunk {
					shrunk = true
				}
			}
			return shrunk
		}, 10*time.Second, 20*time.Millisecond, "%s: applied sync point shrunk", c.ids[i])
		deps := 0
		for _, s := range n.s.all {
			rep, err := s.syncPropose(&syncReq{ID: id})
			require.NoError(t, err)
			deps += len(rep.Deps)
		}
		require.Positive(t, deps, "%s: the sync point's dependencies read back", c.ids[i])
	}
}

// compactCountingJournal counts the whole-journal rewrites asked of it.
type compactCountingJournal struct {
	*MemJournal
	compacts int
}

func (j *compactCountingJournal) Compact(cs []*Command) error {
	j.compacts++
	return j.MemJournal.Compact(cs)
}

type selfCompactingJournal struct{ compactCountingJournal }

func (*selfCompactingJournal) KeepsItselfCompact() {}

// TestCompactJournal: a journal that keeps itself compact is never rewritten
// by the stores (the rewrite reads every command back into memory); one
// that is, is rewritten in full, and the commands read back for it are
// shrunk again within the budget.
func TestCompactJournal(t *testing.T) {
	prev := defaultCacheBytes
	defaultCacheBytes = 1
	defer func() { defaultCacheBytes = prev }()
	c := newSimCluster(t, 3, 3, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := 0; i < 20; i++ {
		_, err := c.node(i%3).Coordinate(ctx, appendTxn(t, c.keys[i%len(c.keys)], i))
		require.NoError(t, err)
	}
	c.settle()
	jour := c.jours[c.ids[0]]
	c.crash(0)

	open := func(j Journal) *Node {
		n, err := NewNode(Config{ID: c.ids[0], Transport: &simTransport{net: c.net, from: c.ids[0]}, Data: c.stores[c.ids[0]],
			Agent: listAgent{}, Journal: j, CommandStores: c.cmdStores})
		require.NoError(t, err)
		for _, s := range n.s.all {
			s.mu.Lock()
			s.shrinkLocked()
			s.appends = 1 << 20 // far more records than commands
			s.mu.Unlock()
		}
		return n
	}
	finished := func(n *Node) (shrunk, full int) {
		n.s.lockAll()
		defer n.s.unlockAll()
		n.s.each(func(s *store, cmd *command) {
			if shrinkable(cmd) && cmd.heavy+boolInt(cmd.shrunk) > 0 {
				if cmd.shrunk {
					shrunk++
				} else {
					full++
				}
			}
		})
		return shrunk, full
	}

	self := &selfCompactingJournal{compactCountingJournal{MemJournal: jour}}
	n := open(self)
	shrunk, _ := finished(n)
	require.Positive(t, shrunk)
	n.s.compactJournal()
	require.Zero(t, self.compacts, "a self-compacting journal is not rewritten")
	require.Zero(t, n.Stats().Reloaded, "nothing read back")
	n.Stop()

	plain := &compactCountingJournal{MemJournal: jour}
	n = open(plain)
	n.s.compactJournal()
	require.Equal(t, 1, plain.compacts, "rewritten")
	require.Positive(t, n.Stats().Reloaded, "read back for the rewrite")
	shrunk, full := finished(n)
	require.Positive(t, shrunk)
	require.Zero(t, full, "shrunk again after the rewrite")
	n.Stop()
}

func boolInt(b bool) int64 {
	if b {
		return 1
	}
	return 0
}
