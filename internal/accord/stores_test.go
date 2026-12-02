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
