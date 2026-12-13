package accord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Transport sends a request to a node and returns its reply.
type Transport interface {
	Request(ctx context.Context, to NodeID, payload []byte) ([]byte, error)
}

// DataStore reads and writes a node's data for transactions
// (accord.api.DataStore, Read and Write).
type DataStore interface {
	// Read reads a key for a transaction, at its execution timestamp.
	Read(key Key, executeAt Timestamp, txn *Txn) ([]byte, error)
	// Apply applies a transaction's write to a key, timestamped with its
	// execution timestamp; applying the same write again must be harmless.
	Apply(key Key, executeAt Timestamp, txn *Txn, write []byte) error
}

// RangeReader is implemented by DataStores that can read ranges.
type RangeReader interface {
	// ReadRange reads the keys of a range this node replicates.
	ReadRange(r Range, txn *Txn) ([]byte, error)
}

// Agent computes a transaction's writes and result from what it read
// (accord.api.Update and Query); it must be deterministic.
type Agent interface {
	Execute(txn *Txn, executeAt Timestamp, reads map[string][]byte) (Writes, []byte, error)
}

// ReplicaExecutor is implemented by Agents that can execute blind writes
// on replicas (ReplicaExecution): ok is false when this node cannot compute
// the outcome every other node computes (for example, it lacks the schema
// the transaction was made with). Such a replica fetches the outcome from
// the others instead.
type ReplicaExecutor interface {
	ExecuteAtReplica(txn *Txn, executeAt Timestamp) (writes Writes, result []byte, ok bool, err error)
}

// Config configures a node.
type Config struct {
	ID        NodeID
	Now       func() time.Time
	Transport Transport
	Data      DataStore
	Agent     Agent
	// Journal makes command state durable; nil keeps it in memory.
	Journal Journal
	// ProgressInterval is how often the progress log looks for stalled
	// transactions; RecoverAfter is how long a transaction may stall
	// before this node fetches its outcome or recovers it. Defaults: 100ms
	// and 2s.
	ProgressInterval, RecoverAfter time.Duration
	// RetainApplied is how long a transaction applied at every replica
	// keeps its full state before it is truncated. Default: one minute.
	RetainApplied time.Duration
	// RequestTimeout bounds each request. Default: 2s.
	RequestTimeout time.Duration
	// TombstoneRetention is how long the outcome of a truncated or
	// invalidated transaction is kept before it is forgotten. Default: ten
	// times RetainApplied.
	TombstoneRetention time.Duration
	// NoEphemeralReads runs read-only transactions through the whole
	// protocol instead of as ephemeral reads.
	NoEphemeralReads bool
	// NoPrivilegedCoordinator disables the privileged coordinator fast
	// path (a coordinator replica counting its own vote).
	NoPrivilegedCoordinator bool
	// NoReplicaExecution disables replica-side execution of single-key
	// blind writes (when the Agent is a ReplicaExecutor).
	NoReplicaExecution bool
	// CommandStores is the number of command stores a new node splits its
	// keys over (each with its own lock); default the number of CPUs, at
	// most 8. A node keeps the number its journal was made with.
	CommandStores int
	// DurabilityRanges, if set, returns the ranges this node runs
	// durability rounds over, every DurabilityInterval (default 30s): a
	// sync point applied at every replica, which then makes everything
	// below it redundant (RedundantBefore). Without it, records are
	// forgotten after TombstoneRetention.
	DurabilityRanges   func() []Range
	DurabilityInterval time.Duration
	// IsLeader, if set, reports whether this node synchronises epochs (one
	// node should); EpochRanges are the ranges compared between epochs to
	// find those that changed (every table's whole range).
	IsLeader    func() bool
	EpochRanges func() []Range
	// Proximity, if set, ranks another node by distance (lower is nearer):
	// reads go to the nearest replicas first.
	Proximity func(NodeID) int
	// FetchEpoch, if set, is called when this node needs a topology epoch
	// it does not know yet (a message planned with it, or a transaction
	// executing at it), with the node that knows it ("" if none in
	// particular): it should bring the node's metadata up to that epoch.
	// The node waits for it either way.
	FetchEpoch func(from NodeID, epoch int64)
	// Alive, if set, reports whether a node is believed up (a failure
	// detector's view): a bootstrap's sync point does not wait for those
	// that are not to apply it.
	Alive func(NodeID) bool
	// Canonical, if set, returns the id a node has in the topologies for
	// another id of it that a transaction's id may carry (one made before
	// node ids changed form: by a node of an older version, or kept in the
	// journal from before), as of the transaction's epoch. Ids already in
	// their form are returned as they are.
	Canonical func(id NodeID, epoch int64) NodeID
	// CacheBytes bounds the memory the heavy fields of the commands kept
	// in full take, over every command store (Cassandra's accord.cache_size):
	// past it, those of finished commands are dropped and read back from
	// the journal when needed (cache.go). 0: no limit. Only with a journal
	// that reads records back (CommandLoader).
	CacheBytes int64
	// Privileged, if set, reports whether this node may coordinate with
	// the privileged coordinator fast path now (every node judges such a
	// transaction's quorums alike); not set, it always may (unless
	// NoPrivilegedCoordinator).
	Privileged func() bool
}

// Errors returned by Coordinate.
var (
	// ErrInvalidated: the transaction was not executed (a recovery
	// invalidated it); it may be retried.
	ErrInvalidated = errors.New("accord: transaction invalidated")
	// ErrTimeout: the outcome is unknown.
	ErrTimeout = errors.New("accord: transaction outcome unknown")
	// ErrUnavailable: a sync point could not reach a quorum of some shard
	// (its replicas are down); nothing was decided.
	ErrUnavailable = errors.New("accord: a shard has no live quorum")

	errStopped = errors.New("accord: node stopped")
)

// Node is an Accord node: a replica of the keys it owns (its command
// store) and a coordinator of transactions.
type Node struct {
	cfg   Config
	clock *Clock
	s     *commandStores

	topoMu sync.RWMutex
	topos  map[int64]*Topology
	latest int64
	// synced is the oldest epoch any node still has transactions of in
	// progress: phases include every epoch from it on, so transactions
	// started before a topology change are witnessed by the replicas of
	// the new one until none is left (epoch synchronisation).
	synced  atomic.Int64
	syncing atomic.Bool
	// syncRetryAt (unix nanoseconds) is when a failed synchronisation of
	// epochs may be tried again; syncBackoff the wait after the next
	// failure. Each attempt is a new sync point, whose record stays until a
	// recovery finishes it: retried at every tick of the progress log while
	// a quorum is unreachable, they piled up by the thousand.
	// topoGen counts the topologies set: what was computed from them is
	// stale once it moved (store.covers).
	topoGen atomic.Int64
	// storesKnown: the journal recorded the number of command stores.
	storesKnown bool
	syncRetryAt atomic.Int64
	syncBackoff time.Duration
	metrics     metrics
	lastDurable time.Time
	// lastSyncedSent is when the leader last re-sent the synced epoch.
	lastSyncedSent time.Time
	// persisting bounds the transactions whose outcome is being retried
	// to replicas that missed it.
	persisting chan struct{}

	stop    chan struct{}
	stopped atomic.Bool
	wg      sync.WaitGroup
	// ctx is cancelled when the node stops: the context of its background
	// work (see background).
	ctx    context.Context
	cancel context.CancelFunc
	// bgMu orders starting background work against Stop.
	bgMu sync.Mutex
	// recovering marks transactions this node is recovering or fetching.
	recovering sync.Map
}

// maxPersisting bounds the background apply retries of a node.
const maxPersisting = 1024

// NewNode creates a node and replays its journal.
func NewNode(cfg Config) (*Node, error) {
	if cfg.ProgressInterval <= 0 {
		cfg.ProgressInterval = 100 * time.Millisecond
	}
	if cfg.RecoverAfter <= 0 {
		cfg.RecoverAfter = 2 * time.Second
	}
	if cfg.RetainApplied <= 0 {
		cfg.RetainApplied = time.Minute
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 2 * time.Second
	}
	if cfg.DurabilityInterval <= 0 {
		cfg.DurabilityInterval = 30 * time.Second
	}
	if cfg.TombstoneRetention <= 0 {
		cfg.TombstoneRetention = 10 * cfg.RetainApplied
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Journal == nil {
		cfg.Journal = &MemJournal{}
	}
	n := &Node{cfg: cfg, clock: NewClock(cfg.Now), topos: map[int64]*Topology{}, stop: make(chan struct{}),
		persisting: make(chan struct{}, maxPersisting)}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	if err := n.loadJournal(); err != nil {
		return nil, err
	}
	if !n.storesKnown {
		if err := cfg.Journal.Append(&Command{ID: storesRecordID, Stores: len(n.s.all)}); err != nil {
			return nil, err
		}
	}
	bj, ok := cfg.Journal.(BatchJournal)
	if !ok {
		bj = batchAdapter{cfg.Journal}
	}
	gc := newGroupCommit(bj, func() { n.metrics.journalErrors.Add(1) })
	for _, s := range n.s.all {
		s.gc = gc
	}
	return n, nil
}

// alive reports whether a node is believed up.
func (n *Node) alive(id NodeID) bool {
	return id == n.cfg.ID || n.cfg.Alive == nil || n.cfg.Alive(id)
}

// coordinator returns the id, as the topologies have it, of the node that
// made a transaction's id.
func (n *Node) coordinator(id TxnID) NodeID {
	if n.cfg.Canonical == nil {
		return id.Node
	}
	return n.cfg.Canonical(id.Node, id.Epoch)
}

// ID returns the node's id.
func (n *Node) ID() NodeID { return n.cfg.ID }

// SetTopology adds the topology of an epoch (TopologyManager). Recent
// epochs are kept, so transactions started before a change still find
// their replicas.
func (n *Node) SetTopology(t *Topology) {
	n.topoMu.Lock()
	n.topos[t.Epoch] = t
	n.latest = max(n.latest, t.Epoch)
	n.topoGen.Add(1)
	// Recent epochs are kept, and every epoch from the synchronised one
	// on: phases still need their quorums.
	for e := range n.topos {
		if e < n.latest-64 && e < n.synced.Load() {
			delete(n.topos, e)
		}
	}
	n.topoMu.Unlock()
	n.s.rescan()
}

// epoch returns the newest topology epoch known.
func (n *Node) epoch() int64 {
	n.topoMu.RLock()
	defer n.topoMu.RUnlock()
	return n.latest
}

// topologies returns the shards of keys over epochs [from, to]. Epochs
// this node never knew (it skipped them with a metadata snapshot) or
// forgot are left out, but from's own placements are those of the newest
// epoch at or before it. Callers wait until the node knows epoch to (see
// awaitEpoch): a newer epoch is never stood in for by an older one, or a
// replica would decide it does not own keys it does.
func (n *Node) topologies(keys []Key, from, to int64) *Topologies {
	n.topoMu.RLock()
	defer n.topoMu.RUnlock()
	ts := &Topologies{}
	if n.topos[from] == nil {
		if t := n.topologyAtLocked(from); t != nil {
			ts.Shards = append(ts.Shards, t.shards(keys)...)
		}
	}
	for e := from; e <= min(to, n.latest); e++ {
		if t := n.topos[e]; t != nil {
			ts.Shards = append(ts.Shards, t.shards(keys)...)
		}
	}
	return ts
}

// topologyAtLocked returns the placements in force at epoch e: those of
// the newest epoch known at or before it (or the oldest known, if none).
func (n *Node) topologyAtLocked(e int64) *Topology {
	var at, oldest *Topology
	for k, t := range n.topos {
		if k <= e && (at == nil || k > at.Epoch) {
			at = t
		}
		if oldest == nil || k < oldest.Epoch {
			oldest = t
		}
	}
	if at == nil {
		return oldest
	}
	return at
}

// phaseTopologies returns the topologies a transaction's phases use: from
// its epoch (or the oldest epoch not yet synchronised) to epoch to.
func (n *Node) phaseTopologies(keys []Key, from, to int64) *Topologies {
	if s := n.synced.Load(); s < from {
		from = s
	}
	return n.topologies(keys, from, to)
}

// owned returns the keys this node replicates at some epoch from from on.
func (n *Node) owned(keys []Key, from int64) []Key {
	return n.ownedIn(keys, from, n.epoch())
}

// ownedIn returns the keys this node replicates at some epoch of [from, to].
func (n *Node) ownedIn(keys []Key, from, to int64) []Key {
	ts := n.topologies(keys, from, to)
	var out []Key
	for _, s := range ts.Shards {
		if slices.Contains(s.Nodes, n.cfg.ID) || slices.Contains(s.Pending, n.cfg.ID) {
			for _, k := range s.Keys {
				if !slices.ContainsFunc(out, func(o Key) bool { return o == k }) {
					out = append(out, k)
				}
			}
		}
	}
	slices.SortFunc(out, Key.Compare)
	return out
}

// votesOn reports whether this node is a (not pending) replica of a key: a
// joining node is no member of the fast path's electorate, so it does not
// coordinate as a privileged replica.
func (n *Node) votesOn(k Key, from int64) bool {
	for _, s := range n.topologies([]Key{k}, from, n.epoch()).Shards {
		if slices.Contains(s.Nodes, n.cfg.ID) && slices.ContainsFunc(s.Keys, func(o Key) bool { return o == k }) {
			return true
		}
	}
	return false
}

// readOwned returns the keys this node is a (read, not pending) replica
// of at epoch e: the keys it answers a transaction's reads for. Keys it is
// only pending on may not have reached it yet (their data streams to it).
func (n *Node) readOwned(keys []Key, e int64) []Key {
	n.topoMu.RLock()
	t := n.topologyAtLocked(e)
	n.topoMu.RUnlock()
	var out []Key
	if t == nil {
		return out
	}
	for _, s := range t.shards(keys) {
		if slices.Contains(s.Nodes, n.cfg.ID) {
			out = append(out, s.Keys...)
		}
	}
	slices.SortFunc(out, Key.Compare)
	return out
}

// newTxnID returns a new transaction id; it is privileged when it has a
// single key this node replicates (cassandra-accord fc4a769 disabled the
// coordinator optimisation for multi-key transactions).
func (n *Node) newTxnID(kind Kind, keys ...Key) TxnID {
	id := TxnID{Timestamp: Timestamp{Epoch: n.epoch(), HLC: n.clock.Next(0), Node: n.cfg.ID}, Kind: kind}
	if !n.cfg.NoPrivilegedCoordinator && (n.cfg.Privileged == nil || n.cfg.Privileged()) && len(keys) == 1 && n.votesOn(keys[0], id.Epoch) {
		id.Privileged = true
	}
	return id
}

// Start starts the progress log.
func (n *Node) Start() {
	n.wg.Add(1)
	go n.progressLog()
}

// Stop stops the node: it no longer sends or answers requests.
func (n *Node) Stop() {
	n.bgMu.Lock()
	n.stopped.Store(true)
	n.bgMu.Unlock()
	n.cancel()
	close(n.stop)
	n.s.release()
	n.wg.Wait()
	n.s.close()
}

// ---- messages ----

type msgType string

const (
	mPreAccept     msgType = "PreAccept"
	mAccept        msgType = "Accept"
	mCommit        msgType = "Commit"
	mApply         msgType = "Apply"
	mRecover       msgType = "BeginRecovery"
	mCheckStatus   msgType = "CheckStatus"
	mInformDurable msgType = "InformDurable"
	mEphemeralDeps msgType = "GetEphemeralReadDeps"
	mEphemeralRead msgType = "ReadEphemeralTxnData"
	mEpochSynced   msgType = "EpochSynced"
	mSyncPropose   msgType = "ProposeSyncPoint"
	mRedundant     msgType = "SetShardDurable"
	mMajority      msgType = "SetMajorityDurable"
	mBootstrapped  msgType = "SetBootstrapped"
	mGetSynced     msgType = "GetSyncedEpoch"
	mDecideHLC     msgType = "DecideUniqueHlc"
)

type envelope struct {
	T msgType
	B json.RawMessage
}

// outcome of a request on a replica (accord.local.Commands.AcceptOutcome).
type outcome uint8

const (
	ok outcome = iota
	rejectedBallot
	// redundant: the transaction is already decided (or truncated).
	redundant
	// notReady: the replica could not finish in time (a read or an apply
	// waiting on dependencies).
	notReady
	// stale: the transaction's epoch is older than the replica's
	// synchronised epoch; the coordinator must use a newer one.
	stale
	// insufficient: the replica lacks what a minimal Apply leaves out.
	insufficient
)

type preAcceptReq struct {
	ID     TxnID
	Txn    *Txn
	Ballot Ballot
}

type preAcceptReply struct {
	Outcome   outcome
	ExecuteAt Timestamp
	Deps      Deps
	FastVote  bool
	// Ready: a fast vote for a blind write with every one of Deps applied
	// here (READY_TO_EXECUTE): their write HLCs are final, and below the
	// TxnID's.
	Ready bool `json:",omitempty"`
}

type acceptReq struct {
	ID         TxnID
	Ballot     Ballot
	ExecuteAt  Timestamp
	Deps       Deps
	Txn        *Txn
	Keys       []Key
	Invalidate bool
	// NoDeps: the medium path, whose dependencies are those proposed; the
	// replicas need not compute any.
	NoDeps bool `json:",omitempty"`
	// Scope: the keys Deps cover (nil: all).
	Scope []Key `json:",omitempty"`
	// Recompute: the execution timestamp is already decided, and the
	// coordinator lacks the decided dependencies of some keys (a recovery
	// that found them committed at some shards only): a replica that has
	// the decision answers the dependencies it computes before it, and one
	// that does not accepts it (LatestDeps.withCommitted's proposeOnly).
	Recompute bool `json:",omitempty"`
}

type acceptReply struct {
	Outcome  outcome
	Deps     Deps
	Promised Ballot
}

type commitReq struct {
	ID        TxnID
	Ballot    Ballot
	ExecuteAt Timestamp
	Deps      Deps
	Txn       *Txn
	Keys      []Key
	Stable    bool
	// Scope: the keys Deps cover (nil: all).
	Scope []Key `json:",omitempty"`
	// Read asks for the replica's reads once it can execute
	// (StableThenRead).
	Read       bool
	Invalidate bool
	// UniqueHLC, if set, is the HLC the writes carry, accepted at Ballot
	// with the commit (a replica-executed transaction's).
	UniqueHLC int64 `json:",omitempty"`
	// Execute: the replica computes the writes itself once it can execute,
	// applies them, and answers once applied (replica-side execution).
	Execute bool `json:",omitempty"`
}

type commitReply struct {
	Outcome outcome
	Reads   map[string][]byte
	// MinHLC is the lowest write HLC above every earlier transaction
	// applied on the keys this replica read.
	MinHLC int64 `json:",omitempty"`
	// Applied, UniqueHLC, Writes, Result: the transaction was already
	// applied here.
	Applied   bool
	UniqueHLC int64 `json:",omitempty"`
	Writes    Writes
	Result    []byte
}

type applyReq struct {
	ID        TxnID
	ExecuteAt Timestamp
	UniqueHLC int64 `json:",omitempty"`
	Deps      Deps
	Txn       *Txn
	Writes    Writes
	Result    []byte
	// Scope: the keys Deps cover (nil: all).
	Scope []Key `json:",omitempty"`
	// Minimal: only the id (Apply.Kind.Minimal): a replica that has the
	// outcome answers once it applied it; one that does not answers
	// insufficient, and is sent the full Apply.
	Minimal bool `json:",omitempty"`
}

type applyReply struct {
	Outcome outcome
	MaxHLC  int64 `json:",omitempty"`
}

// decideHLCReq proposes, at a ballot, the HLC a transaction's writes
// carry; decideHLCReply answers the HLC this replica holds for it (the one
// applied, if it was).
type decideHLCReq struct {
	ID        TxnID
	Ballot    Ballot
	ExecuteAt Timestamp
	UniqueHLC int64
	Keys      []Key
}

type decideHLCReply struct {
	Outcome   outcome
	UniqueHLC int64
	Applied   bool `json:",omitempty"`
}

type recoverReq struct {
	ID     TxnID
	Ballot Ballot
	Txn    *Txn
	Keys   []Key
}

type recoverReply struct {
	Outcome   outcome
	Status    Status
	Accepted  Ballot
	ExecuteAt Timestamp
	UniqueHLC int64 `json:",omitempty"`
	// HLCBallot is the ballot UniqueHLC was accepted with.
	HLCBallot Ballot `json:",omitempty"`
	Deps      Deps
	// Scope: the keys Deps cover (nil: all).
	Scope     []Key `json:",omitempty"`
	LocalDeps Deps
	FastVote  bool
	// Rejects: a transaction that executes later did not witness this one,
	// so it cannot have taken the fast path (supersedingRejects).
	Rejects bool
	// Redundant: below this replica's redundancy bound on some of its keys
	// (a command store answered Truncated).
	Redundant bool `json:",omitempty"`
	// Wait: transactions that may execute later and have not decided their
	// dependencies yet; recovery must wait for them (simpleWait).
	Wait   []TxnID
	Txn    *Txn
	Writes Writes
	Result []byte
}

type checkStatusReq struct {
	ID TxnID
	// Keys, if given, let a replica tell an unknown transaction below its
	// redundancy bound (reported Truncated).
	Keys []Key `json:",omitempty"`
}

type ephemeralReq struct {
	Keys   []Key
	Ranges []Range `json:",omitempty"`
	Deps   Deps
	Txn    *Txn
}

type ephemeralReply struct {
	Outcome outcome
	Deps    Deps
	Reads   map[string][]byte
	// Epoch is the replica's newest epoch: a coordinator behind it retries
	// once it caught up (GetEphemeralReadDeps).
	Epoch int64 `json:",omitempty"`
}

type checkStatusReply struct {
	Status    Status
	Promised  Ballot
	Accepted  Ballot
	ExecuteAt Timestamp
	UniqueHLC int64 `json:",omitempty"`
	Deps      Deps
	// Scope: the keys Deps cover (nil: all).
	Scope  []Key `json:",omitempty"`
	Txn    *Txn
	Keys   []Key
	Writes Writes
	Result []byte
	// Redundant are the replica's redundancy bounds over the keys, with
	// Status Truncated: the transaction is below one.
	Redundant []bound `json:",omitempty"`
}

// Handle answers a request from another node.
//
// A request is tracked as background work: Stop cancels its waits and
// waits for it to return, so none reads a store's journal once the node
// is stopped (and its journal may be closed).
func (n *Node) Handle(ctx context.Context, from NodeID, payload []byte) ([]byte, error) {
	n.bgMu.Lock()
	if n.stopped.Load() {
		n.bgMu.Unlock()
		return nil, errStopped
	}
	n.wg.Add(1)
	n.bgMu.Unlock()
	defer n.wg.Done()
	ctx, cancel := n.bound(ctx)
	defer cancel()
	return n.handle(ctx, from, payload)
}

func (n *Node) handle(ctx context.Context, from NodeID, payload []byte) ([]byte, error) {
	var env envelope
	if err := json.Unmarshal(payload, &env); err != nil {
		return nil, err
	}
	// A request planned at an epoch this node does not know yet waits for
	// it (and has the node fetch it): its placements decide which of the
	// transaction's keys this node owns.
	var reply any
	var err error
	switch env.T {
	case mPreAccept:
		var r preAcceptReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			if err = n.awaitEpochFrom(ctx, from, r.ID.Epoch); err != nil {
				break
			}
			reply, err = n.s.preAccept(&r)
		}
	case mAccept:
		var r acceptReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			if err = n.awaitEpochFrom(ctx, from, max(r.ID.Epoch, r.ExecuteAt.Epoch)); err != nil {
				break
			}
			reply, err = n.s.accept(&r)
		}
	case mCommit:
		var r commitReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			if err = n.awaitEpochFrom(ctx, from, max(r.ID.Epoch, r.ExecuteAt.Epoch)); err != nil {
				break
			}
			reply, err = n.s.commit(ctx, &r)
		}
	case mApply:
		var r applyReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			if err = n.awaitEpochFrom(ctx, from, max(r.ID.Epoch, r.ExecuteAt.Epoch)); err != nil {
				break
			}
			reply, err = n.s.apply(ctx, &r)
		}
	case mRecover:
		var r recoverReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			if err = n.awaitEpochFrom(ctx, from, r.ID.Epoch); err != nil {
				break
			}
			reply, err = n.s.beginRecovery(&r)
		}
	case mCheckStatus:
		var r checkStatusReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			reply = n.s.checkStatus(r.ID, r.Keys)
		}
	case mInformDurable:
		var r checkStatusReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			err = n.s.informDurable(r.ID)
		}
	case mEphemeralDeps:
		var r ephemeralReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			reply = n.s.ephemeralDeps(r.Keys, r.Ranges)
		}
	case mEphemeralRead:
		var r ephemeralReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			reply, err = n.s.ephemeralRead(ctx, &r)
		}
	case mEpochSynced:
		var r epochSynced
		if err = json.Unmarshal(env.B, &r); err == nil {
			n.advanceSynced(r.Epoch)
		}
	case mGetSynced:
		reply = &epochSynced{Epoch: n.synced.Load()}
	case mSyncPropose:
		var r syncReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			if err = n.awaitEpochFrom(ctx, from, r.ID.Epoch); err != nil {
				break
			}
			reply, err = n.s.syncPropose(&r)
		}
	case mRedundant:
		var r syncReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			err = n.s.markRedundant(r.ID, r.Txn.Ranges)
		}
	case mDecideHLC:
		var r decideHLCReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			// As Commit: a replica of the execution epoch only may not
			// know it yet.
			if err = n.awaitEpochFrom(ctx, from, max(r.ID.Epoch, r.ExecuteAt.Epoch)); err != nil {
				break
			}
			reply, err = n.s.decideHLC(&r)
		}
	case mBootstrapped:
		var r bootstrappedReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			err = n.s.setBootstrapped(r.Points)
		}
	case mMajority:
		var r syncReq
		if err = json.Unmarshal(env.B, &r); err == nil {
			n.s.markMajority(r.ID, r.Txn.Ranges)
		}
	default:
		err = fmt.Errorf("accord: unknown message %q", env.T)
	}
	if err != nil {
		return nil, err
	}
	return json.Marshal(reply)
}

// send sends a request to a node (this node's requests are handled
// directly) and decodes the reply.
func (n *Node) send(ctx context.Context, to NodeID, t msgType, req, reply any) error {
	b, err := json.Marshal(req)
	if err != nil {
		return err
	}
	if n.stopped.Load() {
		return errStopped
	}
	payload, _ := json.Marshal(envelope{T: t, B: b})
	ctx, cancel := context.WithTimeout(ctx, n.cfg.RequestTimeout)
	defer cancel()
	var out []byte
	if to == n.cfg.ID {
		out, err = n.Handle(ctx, to, payload)
	} else {
		out, err = n.cfg.Transport.Request(ctx, to, payload)
	}
	if err != nil {
		return err
	}
	if reply == nil {
		return nil
	}
	return json.Unmarshal(out, reply)
}

// response is one node's reply to a broadcast.
type response[R any] struct {
	from  NodeID
	reply R
	err   error
}

// broadcast sends a request to nodes; replies arrive on the channel.
func broadcast[R any](ctx context.Context, n *Node, nodes []NodeID, t msgType, req func(NodeID) any) <-chan response[R] {
	ch := make(chan response[R], len(nodes))
	for _, to := range nodes {
		started := n.background(func(context.Context) {
			ctx, cancel := n.bound(ctx)
			defer cancel()
			var r R
			err := n.send(ctx, to, t, req(to), &r)
			ch <- response[R]{from: to, reply: r, err: err}
		})
		if !started {
			ch <- response[R]{from: to, err: errStopped}
		}
	}
	return ch
}

// background runs f in a goroutine that Stop cancels (through ctx) and
// waits for, so a stopped node leaves nothing running. It reports false,
// running nothing, once the node is stopping.
func (n *Node) background(f func(ctx context.Context)) bool {
	n.bgMu.Lock()
	if n.stopped.Load() {
		n.bgMu.Unlock()
		return false
	}
	n.wg.Add(1)
	n.bgMu.Unlock()
	go func() {
		defer n.wg.Done()
		f(n.ctx)
	}()
	return true
}

// bound returns ctx, also cancelled when the node stops.
func (n *Node) bound(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(n.ctx, cancel)
	return ctx, func() { stop(); cancel() }
}

// jitter returns d plus up to half of it, at random.
func jitter(d time.Duration) time.Duration {
	return d + time.Duration(rand.Int64N(int64(d)/2+1))
}

// Pending returns the commands not yet applied or invalidated here (for
// diagnostics).
func (n *Node) Pending() []string {
	n.s.lockAll()
	defer n.s.unlockAll()
	var out []string
	n.s.each(func(s *store, c *command) {
		switch c.Status {
		case Applied, Invalidated, Truncated:
			return
		}
		var blocked string
		if c.blockedOn != nil {
			blocked = c.blockedOn.String()
			if d := s.cmds[*c.blockedOn]; d != nil {
				blocked += "/" + d.Status.String()
			}
		}
		out = append(out, fmt.Sprintf("%s %s store=%d blocked=%s", c.ID, c.Status, s.idx, blocked))
	})
	return out
}

// metrics count what the node did (exported through Stats).
type metrics struct {
	fastPath, mediumPath, slowPath, recoveries, invalidations atomic.Int64
	ephemeralReads, rangeReads, syncPoints, durableRounds     atomic.Int64
	majorityRounds, persistShed                               atomic.Int64
	preempted, stale, timeouts, epochSyncs, journalErrors     atomic.Int64
	// replicaExecuted counts the transactions this node coordinated whose
	// replicas executed them; executedHere those this replica executed.
	replicaExecuted, executedHere atomic.Int64
	// lateOwned counts transactions applied here without a key this node
	// owned at the epoch they executed at (an invariant: always 0).
	lateOwned atomic.Int64
	// shrunk and reloaded count commands whose heavy fields were dropped to
	// keep within the cache budget, and read back from the journal.
	shrunk, reloaded atomic.Int64
}

// Stats are a node's Accord metrics and state (for virtual tables).
type Stats struct {
	FastPath, MediumPath, SlowPath, Recoveries, Invalidations int64
	EphemeralReads, RangeReads, SyncPoints, DurabilityRounds  int64
	MajorityRounds, PersistShed                               int64
	Preempted, Stale, Timeouts, EpochSyncs, JournalErrors     int64
	// ReplicaExecuted counts the transactions this node coordinated that
	// its replicas executed (blind writes); ExecutedHere those this node
	// executed as a replica.
	ReplicaExecuted, ExecutedHere       int64
	Commands, Keys, Barriers, Redundant int
	// Bootstrapped is the number of ranges with a bootstrap point.
	Bootstrapped int
	// Shrunk and Reloaded count commands whose heavy fields were dropped to
	// keep within the cache budget (Config.CacheBytes), and read back from
	// the journal; CacheBytes is what the heavy fields of the commands kept
	// in full take.
	Shrunk, Reloaded int64
	CacheBytes       int64
	// SyncPointRecords counts the finished sync points kept that carry no
	// redundancy bound: those durability rounds have yet to cover, after
	// which they are forgotten (0 or near it once rounds have run).
	SyncPointRecords int
	// LateOwned counts transactions applied without a key this node owned
	// at the epoch they executed at: their writes there are lost (always 0
	// unless a bug).
	LateOwned          int64
	Epoch, SyncedEpoch int64
}

// Stats returns the node's metrics.
func (n *Node) Stats() Stats {
	m := &n.metrics
	st := Stats{FastPath: m.fastPath.Load(), MediumPath: m.mediumPath.Load(), SlowPath: m.slowPath.Load(),
		Recoveries: m.recoveries.Load(), Invalidations: m.invalidations.Load(), EphemeralReads: m.ephemeralReads.Load(),
		RangeReads: m.rangeReads.Load(), SyncPoints: m.syncPoints.Load(), DurabilityRounds: m.durableRounds.Load(), MajorityRounds: m.majorityRounds.Load(), PersistShed: m.persistShed.Load(),
		Preempted: m.preempted.Load(), Stale: m.stale.Load(), Timeouts: m.timeouts.Load(), EpochSyncs: m.epochSyncs.Load(), JournalErrors: m.journalErrors.Load(), LateOwned: m.lateOwned.Load(),
		ReplicaExecuted: m.replicaExecuted.Load(), ExecutedHere: m.executedHere.Load(), Shrunk: m.shrunk.Load(), Reloaded: m.reloaded.Load(),
		Epoch: n.epoch(), SyncedEpoch: n.synced.Load()}
	// Commands are counted once; bounds are kept by every store (the
	// largest count).
	n.s.lockAll()
	ids := map[TxnID]bool{}
	spRecords := map[TxnID]bool{}
	for _, s := range n.s.all {
		for id := range s.cmds {
			ids[id] = true
			if c := s.cmds[id]; c.Txn != nil && c.Txn.Kind == SyncPoint && !c.Redundant && (c.Status == Applied || c.Status == Invalidated || c.Status == Truncated) {
				spRecords[id] = true
			}
		}
		st.Keys += len(s.keys)
		st.Barriers, st.Redundant = max(st.Barriers, len(s.barriers)), max(st.Redundant, len(s.redundant))
		st.Bootstrapped = max(st.Bootstrapped, len(s.bootstrapped))
		st.CacheBytes += s.cache.heavy
	}
	n.s.unlockAll()
	st.Commands = len(ids)
	st.SyncPointRecords = len(spRecords)
	return st
}

// CommandInfo describes a command a node holds (for virtual tables).
type CommandInfo struct {
	ID        TxnID
	Status    Status
	ExecuteAt Timestamp
	Keys      int
	Deps      int
	BlockedOn *TxnID
	Kind      Kind
}

// Commands lists the commands a node holds that are not applied,
// invalidated or truncated (DebugBlockedTxns).
func (n *Node) Commands() []CommandInfo {
	n.s.lockAll()
	defer n.s.unlockAll()
	// One entry per transaction: its least advanced store's state, with
	// the dependencies of every store (each counted once).
	byID := map[TxnID]*CommandInfo{}
	deps := map[TxnID]Deps{}
	n.s.each(func(_ *store, c *command) {
		switch c.Status {
		case Applied, Invalidated, Truncated:
			return
		}
		ci := byID[c.ID]
		if ci == nil {
			ci = &CommandInfo{ID: c.ID, Status: c.Status, ExecuteAt: c.ExecuteAt, Keys: len(c.Keys), BlockedOn: c.blockedOn, Kind: c.ID.Kind}
			byID[c.ID] = ci
		} else if c.Status < ci.Status {
			ci.Status, ci.ExecuteAt = c.Status, c.ExecuteAt
		}
		if ci.BlockedOn == nil {
			ci.BlockedOn = c.blockedOn
		}
		deps[c.ID] = deps[c.ID].with(c.Deps)
	})
	var out []CommandInfo
	for id, ci := range byID {
		ci.Deps = len(deps[id].all())
		out = append(out, *ci)
	}
	slices.SortFunc(out, func(a, b CommandInfo) int { return a.ID.Compare(b.ID) })
	return out
}
