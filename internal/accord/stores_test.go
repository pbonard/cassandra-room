package accord

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// keysInStores returns two of the cluster's keys whose commands fall in
// different stores of a node with n stores.
func keysInStores(t *testing.T, keys []Key, n int) (Key, Key) {
	for _, a := range keys {
		for _, b := range keys {
			if storeIndex(a, n) != storeIndex(b, n) {
				return a, b
			}
		}
	}
	t.Fatal("no two keys in different stores")
	return Key{}, Key{}
}

// TestCommandStores: a transaction over keys of two stores has a command in
// each, holding the dependencies of its own keys only; the node's status
// reply merges them, covering every key.
func TestCommandStores(t *testing.T) {
	c := newSimCluster(t, 3, 3, 8) // every node replicates every key
	a, b := keysInStores(t, c.keys, simCommandStores)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	n0 := c.node(0)
	for v := range 3 {
		_, err := n0.Coordinate(ctx, appendTxn(t, a, 10+v))
		require.NoError(t, err)
		_, err = n0.Coordinate(ctx, appendTxn(t, b, 20+v))
		require.NoError(t, err)
	}
	id := n0.newTxnID(Write)
	_, err := n0.coordinate(ctx, id, transferTxn(t, a, b))
	require.NoError(t, err)
	c.settle()
	for _, k := range []Key{a, b} {
		s := n0.st(k)
		s.mu.Lock()
		cmd := s.cmds[id]
		require.NotNil(t, cmd)
		s.reloadLocked(cmd) // finished: may have been shrunk (cache.go)
		require.Equal(t, []Key{k}, cmd.Scope)
		require.Equal(t, []Key{k}, cmd.owned)
		require.Len(t, cmd.Deps, 1)
		require.Len(t, cmd.Deps[keyString(k)], 3)
		s.mu.Unlock()
	}
	r := n0.s.checkStatus(id, nil)
	require.Equal(t, Applied, r.Status)
	require.Nil(t, r.Scope, "the stores' dependencies together cover every key")
	require.Len(t, r.Deps[keyString(a)], 3)
	require.Len(t, r.Deps[keyString(b)], 3)
	require.Len(t, n0.s.holding(id), 2)
}

// TestCommandStoresKept: a node keeps the number of stores its journal was
// made with, whatever it is configured with; a journal from before the
// stores were split (records, no count) keeps one.
func TestCommandStoresKept(t *testing.T) {
	j := &MemJournal{}
	cfg := Config{ID: "n0", Data: &listStore{data: map[string][]entry{}}, Agent: listAgent{}, Journal: j, CommandStores: 3}
	n, err := NewNode(cfg)
	require.NoError(t, err)
	require.Len(t, n.s.all, 3)
	n.Stop()
	cfg.CommandStores = 5
	n, err = NewNode(cfg)
	require.NoError(t, err)
	require.Len(t, n.s.all, 3)
	n.Stop()

	old := &MemJournal{}
	require.NoError(t, old.Append(&Command{ID: TxnID{Timestamp: Timestamp{Epoch: 1, HLC: 5, Node: "n1"}}, Status: Applied}))
	cfg.Journal = old
	n, err = NewNode(cfg)
	require.NoError(t, err)
	require.Len(t, n.s.all, 1)
	n.Stop()
}

// TestCommandStoresSpread: a node that gains a key of a transaction it
// holds in another store (the key moving to it) gets the transaction's
// state in the key's store, so that commands there do not wait for it
// forever: a single store grew the command's keys.
func TestCommandStoresSpread(t *testing.T) {
	c := newSimCluster(t, 3, 2, 8)
	n := c.node(0)
	// A key n0 does not replicate in epoch 1, and one it does, in other
	// stores.
	var gained, held Key
	for _, k := range c.keys {
		mine := len(n.owned([]Key{k}, 1)) > 0
		switch {
		case !mine && gained.ID == "":
			gained = k
		case mine && held.ID == "" && gained.ID != "" && storeIndex(k, simCommandStores) != storeIndex(gained, simCommandStores):
			held = k
		}
	}
	require.NotEmpty(t, gained.ID)
	require.NotEmpty(t, held.ID)
	s := n.st(held)
	s.mu.Lock()
	id := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: "n1"}, Kind: Write}
	cmd := s.get(id)
	u, _ := json.Marshal(listUpdate{Appends: map[string]int{keyString(held): 1, keyString(gained): 1}})
	cmd.Txn = &Txn{Kind: Write, Keys: []Key{gained, held}, Update: u}
	s.registerLocked(cmd, cmd.Txn.Keys)
	cmd.Status, cmd.ExecuteAt = Applied, id.Timestamp
	s.mu.Unlock()
	// Epoch 2: n0 replicates every key.
	n.SetTopology(&Topology{Epoch: 2, Replicas: func(Key) []NodeID { return c.ids }, Nodes: c.ids})
	st, _, _ := n.cmdStatus(id)
	require.Equal(t, Applied, st)
	g := n.st(gained)
	g.mu.Lock()
	gc := g.cmds[id]
	require.NotNil(t, gc, "copied to the gained key's store")
	require.Equal(t, Applied, gc.Status)
	require.Equal(t, []Key{gained}, gc.owned)
	require.Empty(t, gc.Deps)
	g.mu.Unlock()
	require.Zero(t, n.Stats().LateOwned, "gained after it executed: not late")
}

// TestCommandStoresWaiterWoken: a command waits on a dependency its store
// does not know; the dependency's invalidation, fetched from replicas that
// hold it under the keys of another store (those a recovery started from),
// still reaches the waiting store and wakes it. It went to the other store
// only, and the fetch, having found the outcome, never recovered it.
func TestCommandStoresWaiterWoken(t *testing.T) {
	c := newSimCluster(t, 3, 3, 8)
	a, b := keysInStores(t, c.keys, simCommandStores)
	n := c.node(0)
	dep := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: "n2"}, Kind: Write}
	s := n.st(a)
	s.mu.Lock()
	id := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: "n1"}, Kind: Write}
	cmd := s.get(id)
	cmd.Txn = appendTxn(t, a, 7)
	s.registerLocked(cmd, cmd.Txn.Keys)
	cmd.Status, cmd.ExecuteAt = PreApplied, id.Timestamp
	cmd.Deps = Deps{keyString(a): {dep}}
	cmd.Writes = Writes{keyString(a): []byte("7")}
	s.maybeExecuteLocked(cmd)
	require.Equal(t, dep, *cmd.blockedOn)
	s.mu.Unlock()
	// The other replicas hold it invalidated under b only (a recovery
	// that started from b): n0's progress log fetches that outcome.
	for _, i := range []int{1, 2} {
		_, err := c.node(i).s.commit(context.Background(), &commitReq{ID: dep, Keys: []Key{b}, Invalidate: true})
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		st, _, _ := n.cmdStatus(id)
		return st == Applied
	}, 5*time.Second, 10*time.Millisecond)
}

// TestCommandStoresMergeDecided: a transaction decided in two stores at
// different stages (Stable in one, applied in the other) is reported with
// both stores' dependencies, covering every key; one only Accepted in a
// store contributes none to a decided report.
func TestCommandStoresMergeDecided(t *testing.T) {
	c := newSimCluster(t, 3, 3, 8)
	a, b := keysInStores(t, c.keys, simCommandStores)
	n := c.node(0)
	id := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: "n1"}, Kind: Write}
	dep := func(k Key) TxnID {
		return TxnID{Timestamp: Timestamp{Epoch: 1, HLC: int64(k.Token) + 10, Node: "n2"}, Kind: Write}
	}
	set := func(k Key, st Status) {
		s := n.st(k)
		s.mu.Lock()
		defer s.mu.Unlock()
		cmd := s.get(id)
		cmd.Txn = transferTxn(t, a, b)
		s.registerLocked(cmd, cmd.Txn.Keys)
		cmd.Status, cmd.ExecuteAt = st, id.Timestamp
		cmd.Deps, cmd.Scope = Deps{keyString(k): {dep(k)}}, []Key{k}
	}
	set(a, Applied)
	set(b, Stable)
	r := n.s.checkStatus(id, nil)
	require.Equal(t, Applied, r.Status)
	require.Nil(t, r.Scope, "both stores' dependencies: every key")
	require.Equal(t, []TxnID{dep(a)}, r.Deps[keyString(a)])
	require.Equal(t, []TxnID{dep(b)}, r.Deps[keyString(b)])

	set(b, Accepted)
	r = n.s.checkStatus(id, nil)
	require.Equal(t, []Key{a}, r.Scope, "the accepted store's proposal is not decided")
	require.Empty(t, r.Deps[keyString(b)])
}

// TestSyncPointStatusLeast: a sync point's dependencies are split between
// the stores; it is reported in its least advanced store's state with
// every store's part, never applied while one store's part is missing.
func TestSyncPointStatusLeast(t *testing.T) {
	c := newSimCluster(t, 3, 3, 8)
	a, b := keysInStores(t, c.keys, simCommandStores)
	n := c.node(0)
	id := n.newTxnID(SyncPoint)
	txn := &Txn{Kind: SyncPoint, Ranges: []Range{{Lo: -1 << 62, Hi: 1 << 62}}}
	d := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: 5, Node: "n2"}, Kind: Write}
	for _, s := range n.s.all {
		s.mu.Lock()
		cmd := s.get(id)
		cmd.Txn, cmd.ExecuteAt = txn, id.Timestamp
		cmd.Status = Applied
		switch s {
		case n.st(a):
			cmd.Deps = Deps{keyString(a): {d}}
		case n.st(b):
			cmd.Status, cmd.Deps = Accepted, Deps{keyString(b): {d}}
		}
		s.mu.Unlock()
	}
	r := n.s.checkStatus(id, nil)
	require.Equal(t, Accepted, r.Status, "not applied while a store's part is not")
	require.Len(t, r.Deps, 2, "every store's dependencies")
	s := n.st(b)
	s.mu.Lock()
	delete(s.cmds, id)
	s.mu.Unlock()
	require.Equal(t, NotDefined, n.s.checkStatus(id, nil).Status, "a store without it: nothing to adopt")
}

// TestCommandStoresApplyConcurrently: an Apply over two stores, the first
// of which waits on a dependency it does not know: the second store
// records and applies its part meanwhile, not once the first is done (or
// the request has timed out).
func TestCommandStoresApplyConcurrently(t *testing.T) {
	c := newSimCluster(t, 3, 3, 8)
	a, b := keysInStores(t, c.keys, simCommandStores)
	if storeIndex(a, simCommandStores) > storeIndex(b, simCommandStores) {
		a, b = b, a // the waiting store first, as stores are handled in order
	}
	n := c.node(0)
	unknown := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: "n2"}, Kind: Write}
	id := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: "n1"}, Kind: Write}
	txn := transferTxn(t, a, b)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan *applyReply, 1)
	go func() {
		rep, _ := n.s.apply(ctx, &applyReq{ID: id, ExecuteAt: id.Timestamp, Txn: txn, Deps: Deps{keyString(a): {unknown}},
			Writes: Writes{keyString(a): []byte("1"), keyString(b): []byte("2")}})
		done <- rep
	}()
	sb := n.st(b)
	require.Eventually(t, func() bool {
		sb.mu.Lock()
		defer sb.mu.Unlock()
		return sb.cmds[id] != nil && sb.cmds[id].Status == Applied
	}, time.Second, 5*time.Millisecond, "b applied while a waits")
	select {
	case <-done:
		t.Fatal("the request finished though a still waits")
	default:
	}
	cancel()
	require.Equal(t, notReady, (<-done).Outcome)
}

// TestCommandsCountsDepsOnce: a dependency a transaction holds in two
// stores (it is on keys of both) is counted once.
func TestCommandsCountsDepsOnce(t *testing.T) {
	c := newSimCluster(t, 3, 3, 8)
	a, b := keysInStores(t, c.keys, simCommandStores)
	n := c.node(0)
	id := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: "n1"}, Kind: Write}
	dep := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: 5, Node: "n2"}, Kind: Write}
	for _, k := range []Key{a, b} {
		s := n.st(k)
		s.mu.Lock()
		cmd := s.get(id)
		cmd.Txn = transferTxn(t, a, b)
		cmd.Status, cmd.ExecuteAt, cmd.Deps = Stable, id.Timestamp, Deps{keyString(k): {dep}}
		s.mu.Unlock()
	}
	for _, ci := range n.Commands() {
		if ci.ID == id {
			require.Equal(t, 1, ci.Deps)
			return
		}
	}
	t.Fatal("not listed")
}

// TestEphemeralReadOneStore: a single-key ephemeral read (the read path of
// single-partition SELECTs on 'full' tables) involves only its key's
// store: it completes while every other store is held.
func TestEphemeralReadOneStore(t *testing.T) {
	c := newSimCluster(t, 3, 3, 1)
	k := c.keys[0]
	n := c.node(0)
	for _, s := range n.s.all {
		if s != n.st(k) {
			s.mu.Lock()
			defer s.mu.Unlock()
		}
	}
	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		n.s.ephemeralDeps([]Key{k}, nil)
		_, err := n.s.ephemeralRead(ctx, &ephemeralReq{Keys: []Key{k}, Deps: Deps{}, Txn: appendTxn(t, k, 0)})
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("the read waited for another store's lock")
	}
}
