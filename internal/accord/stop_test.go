package accord

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestStopWaitsForRequests: Stop cancels the requests a node is answering
// and returns only once they have (none reads its journal after: the server
// closes it next); a request waiting for a journal that keeps failing does
// not hold Stop up either.
func TestStopWaitsForRequests(t *testing.T) {
	stopAndCheck := func(t *testing.T, c *simCluster, n *Node, payload []byte) {
		handled := make(chan error, 1)
		go func() {
			_, err := n.Handle(context.Background(), c.ids[1], payload)
			handled <- err
		}()
		time.Sleep(100 * time.Millisecond)
		select {
		case err := <-handled:
			t.Fatalf("answered too early: %v", err)
		default:
		}
		stopped := make(chan struct{})
		go func() {
			c.crash(0)
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(10 * time.Second):
			t.Fatal("Stop hung")
		}
		select {
		case <-handled:
		default:
			t.Fatal("Stop returned while a request was still being answered")
		}
		_, err := n.Handle(context.Background(), c.ids[1], payload)
		require.ErrorIs(t, err, errStopped)
	}
	envelopeOf := func(t *testing.T, m msgType, req any) []byte {
		b, err := json.Marshal(req)
		require.NoError(t, err)
		payload, err := json.Marshal(envelope{T: m, B: b})
		require.NoError(t, err)
		return payload
	}

	t.Run("waiting for a dependency", func(t *testing.T) {
		c := newSimCluster(t, 3, 3, 2)
		n := c.node(0)
		k := c.keys[0]
		unknown := TxnID{Timestamp: Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: c.ids[2]}, Kind: Write}
		at := Timestamp{Epoch: 1, HLC: n.clock.Next(0), Node: c.ids[1]}
		stopAndCheck(t, c, n, envelopeOf(t, mCommit, &commitReq{ID: TxnID{Timestamp: at, Kind: Write}, ExecuteAt: at,
			Deps: Deps{keyString(k): {unknown}}, Txn: appendTxn(t, k, 1), Keys: []Key{k}, Stable: true, Read: true}))
	})

	t.Run("journal failing", func(t *testing.T) {
		c := newSimCluster(t, 3, 3, 2)
		n := c.node(0)
		c.jours[c.ids[0]].SetFail(errors.New("disk failing"))
		defer c.jours[c.ids[0]].SetFail(nil)
		stopAndCheck(t, c, n, envelopeOf(t, mPreAccept, &preAcceptReq{ID: n.newTxnID(Write), Txn: appendTxn(t, c.keys[0], 1)}))
	})
}
