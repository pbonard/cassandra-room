package accord

import (
	"container/list"
	"errors"
	"fmt"
)

// A store keeps every command it knows of in memory (s.cmds), but not
// necessarily all of every command: past a budget, the heavy fields of
// finished commands (dependencies, writes, result, the transaction's
// statements) are dropped, least recently used first, and read back from
// the journal when a handler needs them. As Cassandra's AccordCache, which
// holds commands within a memory budget (accord.cache_size, 10% of the heap
// by default), shrinking an entry before evicting it and loading it back
// from the journal (AccordCommandStore.loadCommand).
//
// What stays is what every scan of the store reads: status, timestamps,
// ballots, keys, the transaction's kind, keys and ranges (shared between
// records: intern.go), its scope (whose absence means every key). A node
// that kept 29,000 finished sync points held 670 MB of them in memory.
//
// Only finished commands are shrunk, once their latest record is durable:
// invalidated ones, and applied ones known applied at every replica (until
// then the progress log may send their writes again). A command shrunk is
// read back by get (every handler's entry), by the handlers that answer
// with its heavy fields, and before it is saved again, so that a record is
// never written without them.

// cacheState is a store's budget for its commands' heavy fields.
type cacheState struct {
	// budget is the most the heavy fields of the store's commands may take
	// (0: no limit); heavy what they take.
	budget, heavy int64
	// lru holds the commands that may be shrunk, least recently used first.
	lru list.List
	// loader reads a command's record back; nil: commands are never shrunk.
	loader CommandLoader
}

// heavySize estimates the memory a command's heavy fields take.
func heavySize(c *Command) int64 {
	var n int64
	for _, d := range []Deps{c.Deps, c.LocalDeps} {
		for k, ids := range d {
			n += int64(len(k)) + 48 + int64(len(ids))*56
		}
	}
	for k, v := range c.Writes {
		n += int64(len(k)+len(v)) + 32
	}
	n += int64(len(c.Result))
	if c.Txn != nil {
		n += int64(len(c.Txn.Read) + len(c.Txn.Update))
	}
	return n
}

// shrinkable reports whether a command's heavy fields may be dropped: it
// is finished here and nothing will send them again. A sync point is never
// sent again once applied (the progress log resends only transactions'
// writes, undurableLocked), and is never informed durable: waiting for that
// would keep every applied sync point's dependencies in memory.
func shrinkable(c *command) bool {
	return c.Status == Invalidated || c.Status == Applied && (c.Durable || c.ID.Kind == SyncPoint)
}

// trackLocked accounts for a command's heavy fields after it changed or
// was read back, and makes it the most recently used.
func (s *store) trackLocked(c *command) {
	h := int64(0)
	if !c.shrunk {
		h = heavySize(&c.Command)
	}
	s.cache.heavy += h - c.heavy
	c.heavy = h
	if c.lru != nil {
		s.cache.lru.Remove(c.lru)
		c.lru = nil
	}
	if !c.shrunk && h > 0 && shrinkable(c) {
		c.lru = s.cache.lru.PushBack(c)
	}
}

// untrackLocked forgets a command's heavy fields (it is forgotten).
func (s *store) untrackLocked(c *command) {
	s.cache.heavy -= c.heavy
	c.heavy = 0
	if c.lru != nil {
		s.cache.lru.Remove(c.lru)
		c.lru = nil
	}
}

// durableLocked reports whether a command's latest record is written.
func (s *store) durableLocked(c *command) bool {
	return s.gc == nil || c.seq == 0 || s.gc.isDurable(c.seq)
}

// shrinkLocked drops the heavy fields of the least recently used finished
// commands until the store is within its budget. Those not yet durable
// (the group commit has not written them) stay until a later call.
func (s *store) shrinkLocked() {
	if s.cache.budget <= 0 || s.cache.loader == nil {
		return
	}
	for e := s.cache.lru.Front(); e != nil && s.cache.heavy > s.cache.budget; {
		c := e.Value.(*command)
		next := e.Next()
		if s.durableLocked(c) && shrinkable(c) {
			s.shrinkOneLocked(c)
		}
		e = next
	}
}

func (s *store) shrinkOneLocked(c *command) {
	c.shrunkLocalDeps = c.LocalDeps != nil
	c.Deps, c.LocalDeps, c.Writes, c.Result = nil, nil, nil, nil
	if c.Txn != nil {
		c.Txn = &Txn{Kind: c.Txn.Kind, Keys: c.Txn.Keys, Ranges: c.Txn.Ranges, Blind: c.Txn.Blind}
	}
	c.shrunk = true
	s.trackLocked(c)
	s.n.metrics.shrunk.Add(1)
}

// reloadLocked reads a shrunk command's heavy fields back from its latest
// record (the fields that stayed are kept: they are at least as recent).
// The journal is the store's own state: a command it cannot read back is
// corruption, as at startup.
func (s *store) reloadLocked(c *command) {
	if !c.shrunk {
		return
	}
	full, err := s.cache.loader.LoadCommand(s.idx, c.ID)
	if err == nil && full == nil {
		err = fmt.Errorf("no record")
	}
	if err != nil {
		panic(fmt.Sprintf("accord: reading command %v back from the journal: %v", c.ID, err))
	}
	c.Deps, c.LocalDeps, c.Writes, c.Result = full.Deps, full.LocalDeps, full.Writes, full.Result
	if c.Txn != nil && full.Txn != nil {
		c.Txn = full.Txn
	}
	c.shrunk = false
	s.trackLocked(c)
	s.n.metrics.reloaded.Add(1)
}

// defaultCacheBytes is the budget of a node whose Config.CacheBytes is 0 (no
// limit); tests set it to shrink every finished command at once.
var defaultCacheBytes int64

// errStopLoad ends a LoadEach early.
var errStopLoad = errors.New("accord: enough records")

// loadJournal creates the command stores and replays the journal into them.
// The number of stores is kept across restarts: records name their store,
// and keys are placed by it; a journal from before the stores were split
// holds one. With a journal that reads records back, the records are
// replayed one at a time, each store kept within its cache budget as they
// are (as Cassandra replays its journal into AccordCache): a long journal is
// never held decoded at once.
func (n *Node) loadJournal() error {
	cfg := n.cfg
	count := cfg.CommandStores
	if count <= 0 {
		count = defaultStores()
	}
	budget := cfg.CacheBytes
	if budget == 0 {
		budget = defaultCacheBytes
	}
	loader, streaming := cfg.Journal.(CommandLoader)
	if !streaming {
		recs, err := cfg.Journal.Load()
		if err != nil {
			return err
		}
		for _, c := range recs {
			if c.ID == storesRecordID && c.Stores > 0 {
				count, n.storesKnown = c.Stores, true
			}
		}
		if !n.storesKnown && len(recs) > 0 {
			count = 1
		}
		n.s = newCommandStores(n, count)
		return n.s.replay(recs)
	}
	rec, err := loader.LoadCommand(0, storesRecordID)
	if err != nil {
		return err
	}
	if rec != nil && rec.Stores > 0 {
		count, n.storesKnown = rec.Stores, true
	} else {
		// Any record at all: a journal from before the stores were split.
		err := loader.LoadEach(func(*Command) error { return errStopLoad })
		switch {
		case errors.Is(err, errStopLoad):
			count = 1
		case err != nil:
			return err
		}
	}
	n.s = newCommandStores(n, count)
	for _, s := range n.s.all {
		s.cache.loader = loader
		if budget > 0 {
			s.cache.budget = max(1, budget/int64(count))
		}
	}
	now := cfg.Now()
	return loader.LoadEach(func(c *Command) error {
		if c.ID == storesRecordID {
			return nil
		}
		i := c.Store
		if i < 0 || i >= len(n.s.all) {
			i = 0
		}
		s := n.s.all[i]
		s.mu.Lock()
		s.replayOneLocked(c, now)
		s.appends++
		s.mu.Unlock()
		return nil
	})
}

// compactMap returns a copy of m sized for what it holds: a map keeps the
// space of everything it ever held (maps.Clone keeps it too), so one that
// shed most of its entries is copied entry by entry into a new one.
func compactMap[K comparable, V any](m map[K]V) map[K]V {
	out := make(map[K]V, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}
