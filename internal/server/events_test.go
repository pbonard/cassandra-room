package server

import (
	"net"
	"testing"
	"time"

	"github.com/datastax/go-cassandra-native-protocol/frame"
	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/datastax/go-cassandra-native-protocol/primitive"
	"github.com/stretchr/testify/require"
)

// TestSchemaChangeEvents: a client registered for SCHEMA_CHANGE events is
// pushed one, on stream -1, for each keyspace, table and type created,
// changed or dropped (drivers that cache the schema, as gocql v2 and the
// Java driver do, refresh it on them); a client not registered is not.
func TestSchemaChangeEvents(t *testing.T) {
	srv := newTestServer(t)
	codec := frame.NewCodec()
	conn, _ := startPipeConn(srv)
	defer conn.Close()
	other, _ := startPipeConn(srv)
	defer other.Close()
	startup := &message.Startup{Options: map[string]string{"CQL_VERSION": "3.0.0"}}
	require.IsType(t, &message.Ready{}, roundTrip(t, codec, conn, 1, startup).Body.Message)
	require.IsType(t, &message.Ready{}, roundTrip(t, codec, other, 1, startup).Body.Message)
	require.IsType(t, &message.Ready{}, roundTrip(t, codec, conn, 2,
		&message.Register{EventTypes: []primitive.EventType{primitive.EventTypeSchemaChange}}).Body.Message)

	next := func() *message.SchemaChangeEvent {
		t.Helper()
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(5*time.Second)))
		f, err := codec.DecodeFrame(conn)
		require.NoError(t, err)
		require.Equal(t, int16(-1), f.Header.StreamId)
		ev, ok := f.Body.Message.(*message.SchemaChangeEvent)
		require.True(t, ok, "%T", f.Body.Message)
		return ev
	}
	want := func(ct primitive.SchemaChangeType, target primitive.SchemaChangeTarget, ks, obj string) {
		t.Helper()
		require.Equal(t, &message.SchemaChangeEvent{ChangeType: ct, Target: target, Keyspace: ks, Object: obj}, next())
	}
	mustExec(t, srv, "", "CREATE KEYSPACE ev WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	want(primitive.SchemaChangeTypeCreated, primitive.SchemaChangeTargetKeyspace, "ev", "")
	mustExec(t, srv, "", "CREATE TABLE ev.t (k int PRIMARY KEY, v int)")
	want(primitive.SchemaChangeTypeCreated, primitive.SchemaChangeTargetTable, "ev", "t")
	mustExec(t, srv, "", "ALTER TABLE ev.t ADD w text")
	want(primitive.SchemaChangeTypeUpdated, primitive.SchemaChangeTargetTable, "ev", "t")
	mustExec(t, srv, "", "CREATE TYPE ev.addr (street text)")
	want(primitive.SchemaChangeTypeCreated, primitive.SchemaChangeTargetType, "ev", "addr")
	mustExec(t, srv, "", "ALTER KEYSPACE ev WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
	want(primitive.SchemaChangeTypeUpdated, primitive.SchemaChangeTargetKeyspace, "ev", "")
	mustExec(t, srv, "", "DROP TABLE ev.t")
	want(primitive.SchemaChangeTypeDropped, primitive.SchemaChangeTargetTable, "ev", "t")
	mustExec(t, srv, "", "DROP KEYSPACE ev")
	want(primitive.SchemaChangeTypeDropped, primitive.SchemaChangeTargetKeyspace, "ev", "")

	// The unregistered client got nothing: its next frame answers its
	// next request.
	require.IsType(t, &message.Supported{}, roundTrip(t, codec, other, 3, &message.Options{}).Body.Message)
}

// TestNodeEvents: topology and status changes reach the clients
// registered for their type, on stream -1, and no others.
func TestNodeEvents(t *testing.T) {
	srv := newTestServer(t)
	codec := frame.NewCodec()
	startup := &message.Startup{Options: map[string]string{"CQL_VERSION": "3.0.0"}}
	open := func(types ...primitive.EventType) net.Conn {
		conn, _ := startPipeConn(srv)
		t.Cleanup(func() { conn.Close() })
		require.IsType(t, &message.Ready{}, roundTrip(t, codec, conn, 1, startup).Body.Message)
		if len(types) > 0 {
			require.IsType(t, &message.Ready{}, roundTrip(t, codec, conn, 2, &message.Register{EventTypes: types}).Body.Message)
		}
		return conn
	}
	// read reads n events from conn, in a goroutine (pipes block each
	// write until it is read, and sessions are written in no set order).
	read := func(conn net.Conn, n int) <-chan []message.Message {
		out := make(chan []message.Message, 1)
		go func() {
			var evs []message.Message
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			for range n {
				f, err := codec.DecodeFrame(conn)
				if err != nil || f.Header.StreamId != -1 {
					break
				}
				evs = append(evs, f.Body.Message)
			}
			_ = conn.SetReadDeadline(time.Time{})
			out <- evs
		}()
		return out
	}
	both := open(primitive.EventTypeTopologyChange, primitive.EventTypeStatusChange)
	topo := open(primitive.EventTypeTopologyChange)
	stat := open(primitive.EventTypeStatusChange)
	schema := open(primitive.EventTypeSchemaChange)

	addr := &primitive.Inet{Addr: net.IPv4(10, 0, 0, 2).To4(), Port: 9042}
	newNode := &message.TopologyChangeEvent{ChangeType: primitive.TopologyChangeTypeNewNode, Address: addr}
	up := &message.StatusChangeEvent{ChangeType: primitive.StatusChangeTypeUp, Address: addr}
	bothEvs, topoEvs, statEvs := read(both, 2), read(topo, 1), read(stat, 1)
	srv.pushNodeEvent(newNode)
	srv.pushNodeEvent(up)
	// The decoder reads addresses in their 16-byte form.
	same := func(want, got message.Message) {
		t.Helper()
		switch w := want.(type) {
		case *message.TopologyChangeEvent:
			g, ok := got.(*message.TopologyChangeEvent)
			require.True(t, ok, "%T", got)
			require.Equal(t, w.ChangeType, g.ChangeType)
			require.True(t, w.Address.Addr.Equal(g.Address.Addr) && w.Address.Port == g.Address.Port, "%v", g.Address)
		case *message.StatusChangeEvent:
			g, ok := got.(*message.StatusChangeEvent)
			require.True(t, ok, "%T", got)
			require.Equal(t, w.ChangeType, g.ChangeType)
			require.True(t, w.Address.Addr.Equal(g.Address.Addr) && w.Address.Port == g.Address.Port, "%v", g.Address)
		}
	}
	got := <-bothEvs
	require.Len(t, got, 2)
	same(newNode, got[0])
	same(up, got[1])
	got = <-topoEvs
	require.Len(t, got, 1)
	same(newNode, got[0])
	got = <-statEvs
	require.Len(t, got, 1)
	same(up, got[0])
	// The others got nothing: their next frame answers their next request.
	require.IsType(t, &message.Supported{}, roundTrip(t, codec, topo, 3, &message.Options{}).Body.Message)
	require.IsType(t, &message.Supported{}, roundTrip(t, codec, stat, 3, &message.Options{}).Body.Message)
	require.IsType(t, &message.Supported{}, roundTrip(t, codec, schema, 3, &message.Options{}).Body.Message)
}
