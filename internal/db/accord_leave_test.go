package db

import (
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/datastax/go-cassandra-native-protocol/primitive"
	"github.com/stretchr/testify/require"
)

// TestClusterAccordDecommission: transactions keep running while a node
// leaves; balances are conserved, and every replica converges. The nodes
// taking over its ranges learn their bootstrap points (the sync point the
// leaving node applied before streaming), and no transaction applied at
// them misses a key they owned when it executed.
func TestClusterAccordDecommission(t *testing.T) {
	c := newTestCluster(t, 3)
	c.ok(0, quorum, "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	c.ok(0, quorum, "CREATE TABLE ks.acct (id int PRIMARY KEY, balance int) WITH transactional_mode = 'full'")
	const accounts = 8
	for i := 0; i < accounts; i++ {
		require.Eventually(t, func() bool {
			_, failed := c.exec(i%2, quorum, "INSERT INTO ks.acct (id, balance) VALUES (?, 100)", i).(message.Error)
			return !failed
		}, 30*time.Second, 100*time.Millisecond)
	}
	transfer := `BEGIN TRANSACTION
		LET src = (SELECT balance FROM ks.acct WHERE id = ?);
		IF src.balance >= ? THEN
			UPDATE ks.acct SET balance -= ? WHERE id = ?;
			UPDATE ks.acct SET balance += ? WHERE id = ?;
		END IF
	COMMIT TRANSACTION`
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var ok atomic.Int64
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				from, to := (w+i)%accounts, (w+3*i+1)%accounts
				if from == to {
					continue
				}
				if _, isVoid := c.exec(w%2, quorum, transfer, from, 5, 5, from, 5, to).(*message.VoidResult); isVoid {
					ok.Add(1)
				}
			}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	if err := c.nodes[2].Decommission(); err != nil {
		// Diagnostics: how long it ran, and every node's view of the
		// cluster and of Accord, to tell a timeout from a stuck handover.
		t.Logf("decommission failed after %v: %v", time.Since(start), err)
		for n := range c.nodes {
			sch := c.nodes[n].schema.Load()
			for id, node := range sch.Nodes {
				t.Logf("node %d sees %s (%s) %s, epoch %d", n, id, node.Addr, node.Status, sch.Epoch)
			}
			if a := c.nodes[n].proxy.accord; a != nil {
				t.Logf("node %d accord: %+v", n, a.Stats())
			}
		}
		close(stop)
		wg.Wait()
		t.Fatalf("decommission: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
	require.Positive(t, ok.Load())

	total := 0
	for i := 0; i < accounts; i++ {
		v := c.values(i%2, quorum, "SELECT balance FROM ks.acct WHERE id = ?", i)
		b, err := strconv.Atoi(v[0])
		require.NoError(t, err)
		total += b
	}
	if total != accounts*100 {
		// Diagnostics: every node's own value of each account.
		for i := 0; i < accounts; i++ {
			var vals []string
			for n := 0; n < 2; n++ {
				res := c.nodes[n].Execute(mustPrepare(t, c.nodes[n], "SELECT balance, writetime(balance) FROM ks.acct WHERE id = ?"),
					&RequestOptions{Consistency: one, local: true, Values: []*primitive.Value{primitive.NewValue(int32Bytes(i))}})
				if rows, isRows := res.(*message.RowsResult); isRows && len(rows.Data) == 1 {
					vals = append(vals, fmt.Sprintf("n%d=%d@%d", n, int32(binary.BigEndian.Uint32(rows.Data[0][0])), int64(binary.BigEndian.Uint64(rows.Data[0][1]))))
				}
			}
			t.Logf("account %d: %v", i, vals)
		}
		for n := 0; n < 2; n++ {
			t.Logf("node %d: %+v", n, c.nodes[n].proxy.accord.Stats())
		}
	}
	require.Equal(t, accounts*100, total)
	bootstrapped := 0
	for i := 0; i < 2; i++ {
		st := c.nodes[i].proxy.accord.Stats()
		require.Zero(t, st.LateOwned, "node %d", i)
		bootstrapped += st.Bootstrapped
	}
	require.Positive(t, bootstrapped, "the nodes taking over learnt the points")
	ring := c.nodes[0].proxy.ring.Load()
	repl := map[string]string{"class": "SimpleStrategy", "replication_factor": "2"}
	require.Eventually(t, func() bool {
		for i := 0; i < accounts; i++ {
			var seen []string
			for _, r := range ring.Replicas(repl, Token(int32Bytes(i))) {
				node := slices.Index(c.addrs, r.Addr)
				res := c.nodes[node].Execute(mustPrepare(t, c.nodes[node], "SELECT balance FROM ks.acct WHERE id = ?"),
					&RequestOptions{Consistency: one, local: true, Values: []*primitive.Value{primitive.NewValue(int32Bytes(i))}})
				rows, isRows := res.(*message.RowsResult)
				if !isRows || len(rows.Data) != 1 {
					return false
				}
				seen = append(seen, string(rows.Data[0][0]))
			}
			if len(slices.Compact(seen)) != 1 {
				return false
			}
		}
		return true
	}, 20*time.Second, 100*time.Millisecond, "the replicas converge")
}
