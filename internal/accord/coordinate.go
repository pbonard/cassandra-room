package accord

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// errPreempted: another coordinator (a recovery) took over the
// transaction; its outcome must be awaited. errStale: a replica refused the
// transaction's epoch.
var (
	errPreempted = errors.New("accord: preempted")
	errStale     = errors.New("accord: stale epoch")
	errRefused   = errors.New("accord: refused by a quorum")
)

// Coordinate runs a transaction and returns its result
// (CoordinateTransaction). Read-only transactions are ephemeral reads
// unless disabled.
func (n *Node) Coordinate(ctx context.Context, txn *Txn) ([]byte, error) {
	if len(txn.Keys) == 0 {
		return nil, errors.New("accord: a transaction needs keys")
	}
	if txn.Kind == Read && len(txn.Keys) == 1 && !n.cfg.NoEphemeralReads {
		return n.ephemeralRead(ctx, txn)
	}
	for {
		id := n.newTxnID(txn.Kind, txn.Keys...)
		res, err := n.coordinate(ctx, id, txn)
		switch {
		case errors.Is(err, errRefused):
			// A quorum of a shard refused it for good: it never commits.
			n.metrics.stale.Add(1)
			select {
			case <-ctx.Done():
				return nil, ErrTimeout
			case <-time.After(10 * time.Millisecond):
			}
			continue
		case errors.Is(err, errStale):
			n.metrics.stale.Add(1)
			// Make sure the stale attempt never executes, then retry in
			// the newer epoch.
			_ = n.recover(ctx, id, txn, txn.Keys)
			res, err = n.awaitOutcome(ctx, id, txn.Keys)
			if errors.Is(err, ErrInvalidated) {
				select {
				case <-ctx.Done():
					return nil, ErrTimeout
				case <-time.After(10 * time.Millisecond):
				}
				continue
			}
		case errors.Is(err, errPreempted):
			n.metrics.preempted.Add(1)
			return n.awaitOutcome(ctx, id, txn.Keys)
		case errors.Is(err, ErrTimeout):
			n.metrics.timeouts.Add(1)
		}
		return res, err
	}
}

// coordinate runs PreAccept, then the fast path or Propose.
func (n *Node) coordinate(ctx context.Context, id TxnID, txn *Txn) ([]byte, error) {
	ts := n.phaseTopologies(txn.Keys, id.Epoch, id.Epoch)
	if len(ts.Shards) == 0 {
		return nil, errors.New("accord: no topology")
	}
	fq := n.fastQuorumOf(id)
	req := &preAcceptReq{ID: id, Txn: txn}
	slow := newTracker(ts, (*Shard).slowQuorum)
	fast := newTracker(ts, fq)
	medium := newTracker(ts, (*Shard).slowQuorum)
	noFast := newTracker(ts, func(s *Shard) int { return len(s.Nodes) - fq(s) + 1 })
	oks := map[NodeID]*preAcceptReply{}
	refused := newTracker(ts, (*Shard).slowQuorum)
	sawStale := false
	targets := ts.nodes()
	if id.Privileged {
		// The privileged coordinator votes first, locally.
		r, err := n.s.preAccept(req)
		if err != nil {
			return nil, err
		}
		if r.Outcome != ok {
			return nil, errPreempted
		}
		oks[n.cfg.ID] = r
		slow.success(n.cfg.ID)
		if r.FastVote {
			fast.success(n.cfg.ID)
			medium.success(n.cfg.ID)
		} else {
			noFast.success(n.cfg.ID)
		}
		targets = slices.DeleteFunc(slices.Clone(targets), func(x NodeID) bool { return x == n.cfg.ID })
	}
	ch := broadcast[preAcceptReply](ctx, n, targets, mPreAccept, func(NodeID) any { return req })
	var grace <-chan time.Time
	for pending := len(targets); pending > 0 && !fast.done(); {
		var r response[preAcceptReply]
		select {
		case r = <-ch:
		case <-grace:
			pending = 0
			continue
		case <-ctx.Done():
			return nil, ErrTimeout
		}
		pending--
		switch {
		case r.err != nil:
			slow.failure(r.from)
			fast.failure(r.from)
			noFast.success(r.from)
		case r.reply.Outcome == stale:
			// Refused (a sync point's barrier, or a synchronised epoch). A
			// quorum of a shard refusing makes it certain the transaction
			// never commits: it can be retried at once.
			refused.success(r.from)
			if refused.anyDone() {
				return nil, errRefused
			}
			sawStale = true
		case r.reply.Outcome != ok:
			return nil, errPreempted
		default:
			oks[r.from] = &r.reply
			slow.success(r.from)
			if r.reply.FastVote {
				fast.success(r.from)
				medium.success(r.from)
			} else {
				noFast.success(r.from)
			}
		}
		if slow.impossible() {
			return nil, ErrTimeout
		}
		if fast.done() {
			break
		}
		// With a slow quorum, wait a little for a fast one unless it can
		// no longer form.
		if slow.done() && noFast.done() {
			break
		}
		if slow.done() && grace == nil {
			grace = time.After(20 * time.Millisecond)
		}
	}
	if sawStale {
		return nil, errStale
	}
	if !slow.done() {
		return nil, ErrTimeout
	}
	fastDeps := func() Deps {
		deps := Deps{}
		for _, r := range oks {
			if r.FastVote {
				deps = deps.with(r.Deps)
			}
		}
		return deps
	}
	if fast.done() {
		// The fast path: execute at the TxnID with the dependencies of the
		// fast votes. A privileged coordinator decides it locally, unless a
		// recovery got there first.
		deps := fastDeps()
		if id.Privileged && !n.s.fastCommit(id, txn, deps) {
			return nil, errPreempted
		}
		n.metrics.fastPath.Add(1)
		if n.replicaExecutable(txn, oks) {
			return n.executeAtReplicas(ctx, id, txn, deps)
		}
		return n.execute(ctx, Ballot{}, id, txn, id.Timestamp, deps)
	}
	if medium.done() && !id.Privileged {
		// The medium path: a slow quorum of every shard voted for the
		// TxnID; one Accept round of that proposal, without new
		// dependencies, commits it. Not with the privileged coordinator's
		// quorums (cassandra-accord fc4a769: not correctly implemented with
		// coordinator optimisation quorums).
		n.metrics.mediumPath.Add(1)
		return n.propose(ctx, Ballot{}, id, txn, id.Timestamp, fastDeps(), true)
	}
	executeAt := id.Timestamp
	deps := Deps{}
	for _, r := range oks {
		executeAt = mergeMax(executeAt, r.ExecuteAt)
		deps = deps.with(r.Deps)
	}
	n.metrics.slowPath.Add(1)
	return n.propose(ctx, Ballot{}, id, txn, executeAt, deps, false)
}

// replicaExecutable reports whether a transaction decided on the fast path
// executes on its replicas (ReplicaExecution.BLIND_WRITE): a single-key
// blind write, every fast vote of which was Ready. Every dependency then
// applied at some voter, below the TxnID's HLC, so no write before it has a
// higher HLC, and the TxnID's is its write HLC wherever it executes: no
// replica reads, and no round decides the HLC.
func (n *Node) replicaExecutable(txn *Txn, oks map[NodeID]*preAcceptReply) bool {
	if n.cfg.NoReplicaExecution || !txn.Blind || txn.Kind != Write || len(txn.Keys) != 1 {
		return false
	}
	if _, isRE := n.cfg.Agent.(ReplicaExecutor); !isRE {
		return false
	}
	for _, r := range oks {
		if r.FastVote && !r.Ready {
			return false
		}
	}
	return true
}

// executeAtReplicas executes a transaction on its replicas (Commands'
// replicaExecute, with ExecuteFlags READY_TO_EXECUTE and HAS_UNIQUE_HLC):
// the decision and its write HLC, the TxnID's, are committed to a quorum of
// every shard (a recovery adopts that HLC, as one DecideUniqueHlc decided),
// then every replica is sent Stable with Execute: it computes the writes
// itself once its dependencies applied, applies them, and answers. The
// coordinator answers the client once a quorum of every shard applied them.
// That saves the read, DecideUniqueHlc and Apply rounds.
func (n *Node) executeAtReplicas(ctx context.Context, id TxnID, txn *Txn, deps Deps) ([]byte, error) {
	executeAt := id.Timestamp
	_, result, done, err := n.cfg.Agent.(ReplicaExecutor).ExecuteAtReplica(txn, executeAt)
	if err != nil || !done {
		// This node cannot compute it as the replicas would: the usual way.
		return n.execute(ctx, Ballot{}, id, txn, executeAt, deps)
	}
	ts := n.phaseTopologies(txn.Keys, id.Epoch, executeAt.Epoch)
	partial := n.partialFor(txn.Keys, id, executeAt, deps)
	commit := func(to NodeID, execute bool) *commitReq {
		d, scope := partial(to)
		return &commitReq{ID: id, ExecuteAt: executeAt, Deps: d, Scope: scope, Txn: txn, Keys: txn.Keys,
			Stable: execute, UniqueHLC: executeAt.HLC, Execute: execute}
	}
	nodes := ts.nodes()
	ch := broadcast[commitReply](ctx, n, nodes, mCommit, func(to NodeID) any { return commit(to, false) })
	tr := newTracker(ts, (*Shard).slowQuorum)
	for i := 0; i < len(nodes) && !tr.done(); i++ {
		var r response[commitReply]
		select {
		case r = <-ch:
		case <-ctx.Done():
			return nil, ErrTimeout
		}
		switch {
		case r.err != nil:
			tr.failure(r.from)
		case r.reply.Outcome == rejectedBallot:
			// A recovery promised a higher ballot there before the HLC was
			// accepted: the recovery decides the HLC.
			return nil, errPreempted
		case r.reply.Outcome != ok:
			tr.failure(r.from)
		default:
			tr.success(r.from)
		}
		if tr.impossible() {
			return nil, ErrTimeout
		}
	}
	if !tr.done() {
		return nil, ErrTimeout
	}
	ats, err := n.applyTopologies(ctx, txn.Keys, id, executeAt)
	if err != nil {
		return nil, err
	}
	n.metrics.replicaExecuted.Add(1)
	return result, n.persistWith(ctx, ats, id, mCommit, func(to NodeID) any { return commit(to, true) })
}

// fastQuorumOf returns the fast quorum size of each shard for a
// transaction: privileged where its coordinator is a replica.
func (n *Node) fastQuorumOf(id TxnID) func(*Shard) int {
	return func(s *Shard) int {
		if id.Privileged && slices.Contains(s.Nodes, n.coordinator(id)) {
			return s.privilegedFastQuorum()
		}
		return s.fastQuorum()
	}
}

// propose runs the Accept round (Propose), then executes.
func (n *Node) propose(ctx context.Context, ballot Ballot, id TxnID, txn *Txn, executeAt Timestamp, deps Deps, medium bool) ([]byte, error) {
	n.clock.Observe(executeAt.HLC)
	// A replica may have proposed an epoch this node does not know yet:
	// its replicas would be missed.
	if err := n.awaitEpoch(ctx, executeAt.Epoch); err != nil {
		return nil, err
	}
	ts := n.phaseTopologies(txn.Keys, id.Epoch, executeAt.Epoch)
	partial := n.partialFor(txn.Keys, id, executeAt, deps)
	ch := broadcast[acceptReply](ctx, n, ts.nodes(), mAccept, func(to NodeID) any {
		d, scope := partial(to)
		return &acceptReq{ID: id, Ballot: ballot, ExecuteAt: executeAt, Deps: d, Scope: scope, Txn: txn, Keys: txn.Keys, NoDeps: medium}
	})
	tr := newTracker(ts, (*Shard).slowQuorum)
	merged := deps.with(nil)
	for pending := len(ts.nodes()); pending > 0 && !tr.done(); pending-- {
		var r response[acceptReply]
		select {
		case r = <-ch:
		case <-ctx.Done():
			return nil, ErrTimeout
		}
		switch {
		case r.err != nil:
			tr.failure(r.from)
		case r.reply.Outcome == stale && ballot.IsZero():
			return nil, errStale
		case r.reply.Outcome != ok:
			return nil, errPreempted
		default:
			tr.success(r.from)
			merged = merged.with(r.reply.Deps)
		}
		if tr.impossible() {
			return nil, ErrTimeout
		}
	}
	if !tr.done() {
		return nil, ErrTimeout
	}
	if medium {
		merged = deps
	}
	return n.execute(ctx, ballot, id, txn, executeAt, merged)
}

// execute commits a decision to a quorum, marks it stable and reads
// (Stabilise, then ExecuteTxn), computes the writes and result and applies
// them (Persist).
func (n *Node) execute(ctx context.Context, ballot Ballot, id TxnID, txn *Txn, executeAt Timestamp, deps Deps) ([]byte, error) {
	return n.executeWith(ctx, ballot, id, txn, executeAt, deps, 0)
}

func latest(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// ensureDurable makes an applied transaction durable, for one whose
// coordinator stopped before Persist finished (or whose InformDurable this
// replica missed): a replica that never heard of it would otherwise never
// apply it. Like accord's progress log (CheckStatus, then Propagate to the
// replicas behind), it first asks every replica with a minimal Apply (the
// id alone), which those that have the outcome answer once they applied
// it, and sends the full outcome only to those without it. Once every
// replica applied it, it tells them it is durable; not while one is known
// to be down (those up still get the outcome).
func (n *Node) ensureDurable(ctx context.Context, req *applyReq) {
	ats, err := n.applyTopologies(ctx, req.Txn.Keys, req.ID, req.ExecuteAt)
	if err != nil {
		return
	}
	nodes := ats.applyNodes()
	all := true
	var ask []NodeID
	for _, to := range nodes {
		switch {
		case n.alive(to):
			// This node too: the command applied in the store that found
			// it undurable, but another of its stores may not have the
			// outcome yet (and holds the dependencies of its own keys).
			ask = append(ask, to)
		default:
			all = false
		}
	}
	minimal := &applyReq{ID: req.ID, ExecuteAt: req.ExecuteAt, Minimal: true}
	var behind []NodeID
	ch := broadcast[applyReply](ctx, n, ask, mApply, func(NodeID) any { return minimal })
	for range ask {
		switch r := <-ch; {
		case r.err != nil:
			all = false
		case r.reply.Outcome == insufficient:
			behind = append(behind, r.from)
		case r.reply.Outcome != ok:
			all = false
		}
	}
	if len(behind) > 0 && req.Scope != nil {
		// This replica holds the dependencies of its own keys only: those
		// behind need theirs (PartialDeps).
		parts := []depsPart{{req.ExecuteAt, req.Deps, req.Scope}}
		for _, to := range ask {
			var rep checkStatusReply
			if err := n.send(ctx, to, mCheckStatus, &checkStatusReq{ID: req.ID, Keys: req.Txn.Keys}, &rep); err == nil && rep.Status.decided() && rep.Status != Truncated {
				parts = append(parts, depsPart{rep.ExecuteAt, rep.Deps, rep.Scope})
			}
		}
		deps, err := n.decidedDeps(ctx, Ballot{}, req.ID, req.Txn, req.ExecuteAt, parts)
		if err != nil {
			return
		}
		full := *req
		full.Deps, full.Scope = deps, nil
		req = &full
	}
	partial := n.partialFor(req.Txn.Keys, req.ID, req.ExecuteAt, req.Deps)
	ch = broadcast[applyReply](ctx, n, behind, mApply, func(to NodeID) any {
		r := *req
		r.Deps, r.Scope = partial(to)
		return &r
	})
	for range behind {
		if r := <-ch; r.err != nil || r.reply.Outcome != ok {
			all = false
		}
	}
	if !all {
		return
	}
	for _, to := range nodes {
		_ = n.send(ctx, to, mInformDurable, &checkStatusReq{ID: req.ID}, nil)
	}
	if !slices.Contains(nodes, n.cfg.ID) {
		// A record kept here without being a replica (a coordinator that
		// fetched its transaction's outcome): durable too, so it can be
		// truncated.
		_ = n.s.informDurable(req.ID)
	}
}

// readRetryPause is how long a coordinator waits before asking a shard's
// read replicas again, when none could read (not ready or unreachable).
const readRetryPause = 50 * time.Millisecond

// pause waits d, reporting false if ctx ends or the node stops first.
func (n *Node) pause(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	case <-n.stop:
		return false
	}
}

// executeWith executes with prior, if not 0, the write HLC an earlier
// executor had accepted at the highest ballot a recovery found.
func (n *Node) executeWith(ctx context.Context, ballot Ballot, id TxnID, txn *Txn, executeAt Timestamp, deps Deps, prior int64) ([]byte, error) {
	if txn == nil {
		return nil, errors.New("accord: executing a transaction without its definition")
	}
	if err := n.awaitEpoch(ctx, executeAt.Epoch); err != nil {
		return nil, err
	}
	ts := n.phaseTopologies(txn.Keys, id.Epoch, executeAt.Epoch)
	partial := n.partialFor(txn.Keys, id, executeAt, deps)
	// Each replica is sent the dependencies of its keys only.
	commit := func(to NodeID, stable bool) *commitReq {
		d, scope := partial(to)
		return &commitReq{ID: id, Ballot: ballot, ExecuteAt: executeAt, Deps: d, Scope: scope, Txn: txn, Keys: txn.Keys, Stable: stable}
	}
	// Committed at a quorum of every shard, so any recovery finds the
	// decision (and its dependencies) before a replica executes it. The
	// reads go out meanwhile: a read replica only reads (the transaction
	// executes, writing, once the HLC below is decided at a quorum, which
	// is after this), and the decision is already final.
	committed := make(chan error, 1)
	go func() { committed <- n.quorum(ctx, ts, mCommit, func(to NodeID) any { return commit(to, false) }) }()
	// Stable everywhere; read from one replica per shard.
	reads := map[string][]byte{}
	readers := map[NodeID]bool{}
	uniqueHLC := executeAt.HLC
	var applied *commitReply
	// A reply's reads count only for keys its replica reads for (a
	// replica of several shards answers them all at once).
	readsFor := map[string][]NodeID{}
	for _, s := range ts.latest() {
		for _, k := range s.Keys {
			readsFor[keyString(k)] = s.Nodes
		}
	}
	for _, s := range ts.latest() {
		covered := true
		for _, k := range s.Keys {
			if _, ok := reads[keyString(k)]; !ok {
				covered = false
			}
		}
		if covered {
			continue
		}
		order := n.readOrder(s.Nodes)
		done := false
		// Until the deadline: the decision is final, and a replica that
		// was not ready (a dependency still recovering) or unreachable may
		// be on the next round.
		for round := 0; !done; round++ {
			if round > 0 && !n.pause(ctx, readRetryPause) {
				return nil, ErrTimeout
			}
			for _, to := range order {
				req := commit(to, true)
				req.Read = true
				var rep commitReply
				if err := n.send(ctx, to, mCommit, req, &rep); err != nil || rep.Outcome != ok {
					if ctx.Err() != nil {
						return nil, ErrTimeout
					}
					continue
				}
				readers[to] = true
				uniqueHLC = max(uniqueHLC, rep.MinHLC)
				if rep.Applied {
					applied = &rep
				}
				for k, v := range rep.Reads {
					if slices.Contains(readsFor[k], to) {
						reads[k] = v
					}
				}
				done = true
				break
			}
		}
	}
	if err := <-committed; err != nil {
		return nil, err
	}
	for _, to := range ts.nodes() {
		if !readers[to] {
			n.background(func(ctx context.Context) { _ = n.send(ctx, to, mCommit, commit(to, true), nil) })
		}
	}
	var writes Writes
	var result []byte
	if applied != nil {
		// A replica already applied it (a recovery completed it first).
		writes, result = applied.Writes, applied.Result
		uniqueHLC = max(executeAt.HLC, applied.UniqueHLC)
	} else {
		// One HLC for the writes at every replica, decided at a quorum
		// under this execution's ballot: an earlier executor's accepted
		// one (found by this recovery) wins over this one's own.
		if prior > 0 {
			uniqueHLC = prior
		}
		var err error
		if uniqueHLC, err = n.decideHLC(ctx, ts, ballot, id, executeAt, txn.Keys, uniqueHLC); err != nil {
			return nil, err
		}
		writeAt := Timestamp{Epoch: executeAt.Epoch, HLC: uniqueHLC, Node: executeAt.Node}
		n.clock.Observe(uniqueHLC)
		writes, result, err = n.cfg.Agent.Execute(txn, writeAt, reads)
		if err != nil {
			return nil, err
		}
	}
	ats, err := n.applyTopologies(ctx, txn.Keys, id, executeAt)
	if err != nil {
		return nil, err
	}
	return result, n.persist(ctx, ats, id, txn, executeAt, uniqueHLC, deps, writes, result)
}

// decideHLC has a quorum of every shard accept the HLC a transaction's
// writes carry, at a ballot, and returns the decided one: a replica that
// already applied the transaction answers the HLC it applied it at, which
// is final.
func (n *Node) decideHLC(ctx context.Context, ts *Topologies, ballot Ballot, id TxnID, executeAt Timestamp, keys []Key, hlc int64) (int64, error) {
	hlc = max(hlc, executeAt.HLC)
	req := &decideHLCReq{ID: id, Ballot: ballot, ExecuteAt: executeAt, UniqueHLC: hlc, Keys: keys}
	nodes := ts.nodes()
	ch := broadcast[decideHLCReply](ctx, n, nodes, mDecideHLC, func(NodeID) any { return req })
	tr := newTracker(ts, (*Shard).slowQuorum)
	for i := 0; i < len(nodes) && !tr.done(); i++ {
		var r response[decideHLCReply]
		select {
		case r = <-ch:
		case <-ctx.Done():
			return 0, ErrTimeout
		}
		switch {
		case r.err != nil:
			tr.failure(r.from)
		case r.reply.Outcome == rejectedBallot:
			return 0, errPreempted
		case r.reply.Outcome != ok:
			tr.failure(r.from)
		case r.reply.Applied:
			// Writes are never below the execution timestamp.
			return max(r.reply.UniqueHLC, executeAt.HLC), nil
		default:
			tr.success(r.from)
		}
		if tr.impossible() {
			return 0, ErrTimeout
		}
	}
	if !tr.done() {
		return 0, ErrTimeout
	}
	return hlc, nil
}

// applyTopologies are the replicas a transaction's writes go to: those of
// every epoch up to the current one, and pending replicas, so that nodes
// joining since it was decided receive them too.
func (n *Node) applyTopologies(ctx context.Context, keys []Key, id TxnID, executeAt Timestamp) (*Topologies, error) {
	if err := n.awaitEpoch(ctx, executeAt.Epoch); err != nil {
		return nil, err
	}
	return n.phaseTopologies(keys, id.Epoch, max(executeAt.Epoch, n.epoch())), nil
}

// persist applies the outcome at every replica, returning once a quorum
// of every shard has applied it; the rest continues in the background, and
// once every replica has applied it they are told it is durable.
func (n *Node) persist(ctx context.Context, ts *Topologies, id TxnID, txn *Txn, executeAt Timestamp, uniqueHLC int64, deps Deps, writes Writes, result []byte) error {
	partial := n.partialFor(txn.Keys, id, executeAt, deps)
	reqFor := func(to NodeID) any {
		d, scope := partial(to)
		return &applyReq{ID: id, ExecuteAt: executeAt, UniqueHLC: uniqueHLC, Deps: d, Scope: scope, Txn: txn, Writes: writes, Result: result}
	}
	return n.persistWith(ctx, ts, id, mApply, reqFor)
}

// persistWith sends every replica a request that it answers once it
// applied the transaction (an Apply, or a replica-executed Stable),
// returning once a quorum of every shard has; the rest continues in the
// background, and once every replica has applied it they are told it is
// durable.
func (n *Node) persistWith(ctx context.Context, ts *Topologies, id TxnID, t msgType, reqFor func(NodeID) any) error {
	nodes := ts.applyNodes()
	// Not ctx: the replies are awaited after this returns (below). Replies
	// of either kind decode as applyReply (only Outcome is read).
	ch := broadcast[applyReply](n.ctx, n, nodes, t, reqFor)
	tr := newTracker(ts, (*Shard).slowQuorum)
	got := 0
	for ; got < len(nodes) && !tr.done(); got++ {
		var r response[applyReply]
		select {
		case r = <-ch:
		case <-ctx.Done():
			return ErrTimeout
		}
		if r.err == nil && r.reply.Outcome == ok {
			tr.success(r.from)
		} else {
			tr.failure(r.from)
		}
	}
	if !tr.done() {
		return ErrTimeout
	}
	select {
	case n.persisting <- struct{}{}:
	default:
		// Too many transactions are retrying (a replica is down): leave
		// the rest to the replicas' own progress (fetching what they miss)
		// and to durability rounds.
		n.metrics.persistShed.Add(1)
		return nil
	}
	started := n.background(func(ctx context.Context) {
		defer func() { <-n.persisting }()
		// Every replica must apply it: retry those that failed (a replica
		// that was down learns the outcome when it is back), then tell
		// them all it is durable.
		applied := map[NodeID]bool{}
		for i := range tr.shards {
			for node := range tr.ok[i] {
				applied[node] = true
			}
		}
		for ; got < len(nodes); got++ {
			if r := <-ch; r.err == nil && r.reply.Outcome == ok {
				applied[r.from] = true
			}
		}
		backoff := 100 * time.Millisecond
		for attempt := 0; len(applied) < len(nodes) && attempt < 40; attempt++ {
			select {
			case <-n.stop:
				return
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, 2*time.Second)
			for _, to := range nodes {
				if !applied[to] {
					var rep applyReply
					if err := n.send(ctx, to, t, reqFor(to), &rep); err == nil && rep.Outcome == ok {
						applied[to] = true
					}
				}
			}
		}
		if len(applied) == len(nodes) {
			for _, to := range nodes {
				_ = n.send(ctx, to, mInformDurable, &checkStatusReq{ID: id}, nil)
			}
		}
	})
	if !started {
		<-n.persisting
	}
	return nil
}

// partialFor returns, for a node, the dependencies of the keys it
// replicates or is a pending replica of in some epoch the transaction
// spans, up to the newest this node knows (PartialDeps), and those keys.
func (n *Node) partialFor(keys []Key, id TxnID, executeAt Timestamp, deps Deps) func(NodeID) (Deps, []Key) {
	ts := n.phaseTopologies(keys, id.Epoch, max(executeAt.Epoch, n.epoch()))
	return func(to NodeID) (Deps, []Key) {
		scope := ts.scopeOf(to, keys)
		return deps.slice(scope), scope
	}
}

// quorum sends a request to every replica and waits for a quorum of every
// shard to accept it.
func (n *Node) quorum(ctx context.Context, ts *Topologies, t msgType, req func(NodeID) any) error {
	nodes := ts.nodes()
	ch := broadcast[commitReply](ctx, n, nodes, t, req)
	tr := newTracker(ts, (*Shard).slowQuorum)
	for i := 0; i < len(nodes) && !tr.done(); i++ {
		var r response[commitReply]
		select {
		case r = <-ch:
		case <-ctx.Done():
			return ErrTimeout
		}
		if r.err == nil && r.reply.Outcome == ok {
			tr.success(r.from)
		} else {
			tr.failure(r.from)
		}
		if tr.impossible() {
			return ErrTimeout
		}
	}
	if !tr.done() {
		return ErrTimeout
	}
	return nil
}

// awaitOutcome waits for a transaction another coordinator completes,
// asking its replicas.
func (n *Node) awaitOutcome(ctx context.Context, id TxnID, keys []Key) ([]byte, error) {
	for {
		ts := n.topologies(keys, id.Epoch, n.epoch())
		truncated, answered := 0, 0
		var found *checkStatusReply
		var parts []depsPart
		for _, to := range ts.nodes() {
			var rep checkStatusReply
			if err := n.send(ctx, to, mCheckStatus, &checkStatusReq{ID: id, Keys: keys}, &rep); err != nil {
				continue
			}
			answered++
			if rep.Status.decided() && rep.Status != Truncated {
				parts = append(parts, depsPart{rep.ExecuteAt, rep.Deps, rep.Scope})
			}
			switch rep.Status {
			case Applied, PreApplied:
				if rep.Txn == nil {
					continue
				}
				if found == nil {
					found = &rep
				}
			case Invalidated:
				return nil, ErrInvalidated
			case Truncated:
				// Erased here: applied everywhere, or below the redundancy
				// bound. Another replica may still hold the result.
				truncated++
			}
			if found != nil {
				// Asking on only until the replies hold the dependencies of
				// every key.
				if _, missing := knownDeps(found.Txn.Keys, parts, found.ExecuteAt); len(missing) == 0 {
					break
				}
			}
		}
		if found != nil {
			// The outcome is decided, but this replica may be the only one
			// to have it: apply it at a slow quorum of each shard first, as
			// persist does for the coordinator's own transactions, so that a
			// QUORUM read outside Accord right after the answer sees it (on
			// tables whose conditional statements or writes run on Accord
			// and reads do not).
			deps, err := n.decidedDeps(ctx, Ballot{}, id, found.Txn, found.ExecuteAt, parts)
			if err != nil {
				return nil, err
			}
			ats, err := n.applyTopologies(ctx, keys, id, found.ExecuteAt)
			if err == nil {
				err = n.persist(ctx, ats, id, found.Txn, found.ExecuteAt, found.UniqueHLC, deps, found.Writes, found.Result)
			}
			if err != nil {
				return nil, err
			}
			return found.Result, nil
		}
		if answered > 0 && truncated == answered {
			return nil, ErrTimeout // gone from every replica that answers
		}
		select {
		case <-ctx.Done():
			return nil, ErrTimeout
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// ---- recovery ----

// recover completes or invalidates a transaction whose coordinator may
// have failed (Recover). txn may be nil when only its keys are known.
func (n *Node) recover(ctx context.Context, id TxnID, txn *Txn, keys []Key) error {
	if txn != nil {
		keys = txn.Keys
	}
	n.metrics.recoveries.Add(1)
	ballot := Ballot{Epoch: n.epoch(), HLC: n.clock.Next(0), Node: n.cfg.ID}
	ts := n.phaseTopologies(keys, id.Epoch, n.epoch())
	if len(ts.Shards) == 0 {
		return errors.New("accord: no topology")
	}
	req := &recoverReq{ID: id, Ballot: ballot, Txn: txn, Keys: keys}
	ch := broadcast[recoverReply](ctx, n, ts.nodes(), mRecover, func(NodeID) any { return req })
	tr := newTracker(ts, (*Shard).slowQuorum)
	oks := map[NodeID]*recoverReply{}
	for i := 0; i < len(ts.nodes()) && !tr.done(); i++ {
		var r response[recoverReply]
		select {
		case r = <-ch:
		case <-ctx.Done():
			return ErrTimeout
		}
		switch {
		case r.err != nil:
			tr.failure(r.from)
		case r.reply.Outcome != ok:
			return errPreempted
		default:
			tr.success(r.from)
			oks[r.from] = &r.reply
			if txn == nil && r.reply.Txn != nil {
				txn = r.reply.Txn
			}
		}
		if tr.impossible() {
			return ErrTimeout
		}
	}
	if !tr.done() {
		return ErrTimeout
	}
	if req.Txn == nil && txn != nil && !sameKeys(keys, txn.Keys) {
		// Started without the definition, on keys that are not exactly the
		// transaction's: decide only from its own shards' votes. A shard it
		// does not touch has no votes for it, which would read as "no fast
		// path" and could invalidate a transaction decided on the fast path.
		return n.recover(ctx, id, txn, txn.Keys)
	}
	// The most advanced state found (by phase, then ballot).
	var best *recoverReply
	truncated := false
	for _, r := range oks {
		if r.Status == Truncated {
			// Below that replica's redundancy bound: applied at every
			// replica, or never to commit.
			truncated = true
			continue
		}
		// Below the bound in some of its command stores only.
		truncated = truncated || r.Redundant
		if best == nil || phase(r) > phase(best) || phase(r) == phase(best) && best.Accepted.Less(r.Accepted) {
			best = r
		}
	}
	if best == nil {
		return nil // below the bound everywhere it was asked
	}
	if truncated && !best.Status.decided() && best.Status != Invalidated {
		// Undecided, and below a replica's redundancy bound: a universal
		// sync point applied there without it, so it was never witnessed
		// there before the sync point's barrier, which refuses it. It can
		// never commit (forgetOneLocked's reasoning): invalidated, not left
		// pre-accepted elsewhere, where later transactions wait on it.
		return n.invalidate(ctx, ballot, ts, id, keys)
	}
	switch {
	case best.Status == Invalidated:
		return n.commitInvalidate(ts, id, keys)
	case best.Status == Applied || best.Status == PreApplied:
		deps, err := n.decidedDeps(ctx, ballot, id, txn, best.ExecuteAt, recoverParts(oks))
		if err != nil {
			return err
		}
		ats, err := n.applyTopologies(ctx, keys, id, best.ExecuteAt)
		if err != nil {
			return err
		}
		return n.persist(ctx, ats, id, txn, best.ExecuteAt, best.UniqueHLC, deps, best.Writes, best.Result)
	case best.Status == Stable || best.Status == Committed:
		// The write HLC accepted at the highest ballot, if any: one an
		// earlier executor may have had decided (Paxos: a quorum that
		// accepted it intersects this recovery's).
		var prior int64
		var at Ballot
		for _, r := range oks {
			if r.UniqueHLC > 0 && (prior == 0 || at.Less(r.HLCBallot)) {
				prior, at = r.UniqueHLC, r.HLCBallot
			}
		}
		// The decided dependencies; those of keys where no replica of
		// the quorum has them are computed again (LatestDeps.withCommitted).
		deps, err := n.decidedDeps(ctx, ballot, id, txn, best.ExecuteAt, recoverParts(oks))
		if err != nil {
			return err
		}
		_, err = n.executeWith(ctx, ballot, id, txn, best.ExecuteAt, deps, prior)
		return err
	case best.Status == Accepted:
		// The proposals' dependencies (each replica holds those of its
		// keys), with what the replicas witnessed (LatestDeps); the Accept
		// round adds what replicas know before the timestamp.
		deps := Deps{}
		for _, r := range oks {
			if r.Status == Accepted {
				deps = deps.with(r.Deps)
			}
			deps = deps.with(r.LocalDeps)
		}
		_, err := n.propose(ctx, ballot, id, txn, best.ExecuteAt, deps, false)
		return err
	case best.Status == AcceptedInvalidate || txn == nil:
		return n.invalidate(ctx, ballot, ts, id, keys)
	}
	// Nothing accepted: was the fast path possible?
	rejects := false
	var wait []TxnID
	for _, r := range oks {
		rejects = rejects || r.Rejects
		for _, w := range r.Wait {
			if !slices.Contains(wait, w) {
				wait = append(wait, w)
			}
		}
	}
	if r := oks[n.coordinator(id)]; id.Privileged && r != nil {
		// The privileged coordinator answered without having decided: it
		// promised our ballot, so it can no longer take the fast path.
		rejects = true
	}
	fq := n.fastQuorumOf(id)
	for _, s := range ts.Shards {
		if s.Epoch > id.Epoch {
			// Only the epochs it was pre-accepted in decide whether a fast
			// quorum could have formed: replicas of later epochs never
			// voted.
			continue
		}
		votesAgainst := 0
		for _, node := range s.Nodes {
			if r := oks[node]; r != nil && !r.FastVote {
				votesAgainst++
			}
		}
		// A privileged coordinator outside the recovery quorum is assumed
		// to have voted for the fast path.
		if votesAgainst > len(s.Nodes)-fq(s) {
			rejects = true // no fast quorum can have formed in this shard
		}
	}
	if rejects {
		return n.invalidate(ctx, ballot, ts, id, keys)
	}
	if len(wait) > 0 {
		// Earlier transactions that may execute after this one have not
		// decided their dependencies: wait for them, then start again.
		for _, w := range wait {
			if err := n.awaitDecided(ctx, w, keys); err != nil {
				return err
			}
		}
		return n.recover(ctx, id, txn, keys)
	}
	deps := Deps{}
	for _, r := range oks {
		deps = deps.with(r.LocalDeps)
	}
	_, err := n.propose(ctx, ballot, id, txn, id.Timestamp, deps, false)
	return err
}

// depsPart is the decided dependencies one replica holds, and the keys
// they cover (PartialDeps).
type depsPart struct {
	executeAt Timestamp
	deps      Deps
	scope     []Key
}

// recoverParts are the decided dependencies recovery replies hold.
func recoverParts(oks map[NodeID]*recoverReply) []depsPart {
	var out []depsPart
	for _, r := range oks {
		if r.Status.decided() && r.Status != Truncated {
			out = append(out, depsPart{r.ExecuteAt, r.Deps, r.Scope})
		}
	}
	return out
}

// knownDeps merges the decided dependencies replicas hold
// (LatestDeps.mergeCommit) and returns those of keys with the keys no
// replica's covers.
func knownDeps(keys []Key, parts []depsPart, executeAt Timestamp) (Deps, []Key) {
	merged := Deps{}
	var missing []Key
	for _, p := range parts {
		if p.executeAt == executeAt {
			merged = merged.with(p.deps)
		}
	}
	for _, k := range keys {
		if !slices.ContainsFunc(parts, func(p depsPart) bool { return p.executeAt == executeAt && covers(p.scope, k) }) {
			missing = append(missing, k)
		}
	}
	return merged, missing
}

// decidedDeps returns a decided transaction's dependencies on every key:
// those replicas hold, and, for keys none of them covers, those a quorum of
// their shards computes before the execution timestamp in an Accept round
// of it at ballot (a fresh one if zero), which replicas without the
// decision accept (LatestDeps.withCommitted's proposeOnly). A replica is
// sent the dependencies of its own keys only, so one reply rarely holds
// them all.
func (n *Node) decidedDeps(ctx context.Context, ballot Ballot, id TxnID, txn *Txn, executeAt Timestamp, parts []depsPart) (Deps, error) {
	if txn == nil {
		return nil, errors.New("accord: executing a transaction without its definition")
	}
	deps, missing := knownDeps(txn.Keys, parts, executeAt)
	if len(missing) == 0 {
		return deps, nil
	}
	if ballot.IsZero() {
		ballot = Ballot{Epoch: n.epoch(), HLC: n.clock.Next(0), Node: n.cfg.ID}
	}
	if err := n.awaitEpoch(ctx, executeAt.Epoch); err != nil {
		return nil, err
	}
	ts := n.phaseTopologies(missing, id.Epoch, executeAt.Epoch)
	partial := n.partialFor(txn.Keys, id, executeAt, deps)
	nodes := ts.nodes()
	ch := broadcast[acceptReply](ctx, n, nodes, mAccept, func(to NodeID) any {
		d, scope := partial(to)
		return &acceptReq{ID: id, Ballot: ballot, ExecuteAt: executeAt, Deps: d, Scope: scope, Txn: txn, Keys: txn.Keys, Recompute: true}
	})
	tr := newTracker(ts, (*Shard).slowQuorum)
	for i := 0; i < len(nodes) && !tr.done(); i++ {
		var r response[acceptReply]
		select {
		case r = <-ch:
		case <-ctx.Done():
			return nil, ErrTimeout
		}
		switch {
		case r.err != nil:
			tr.failure(r.from)
		case r.reply.Outcome == rejectedBallot:
			return nil, errPreempted
		case r.reply.Outcome != ok:
			tr.failure(r.from)
		default:
			tr.success(r.from)
			deps = deps.with(r.reply.Deps.slice(missing))
		}
		if tr.impossible() {
			return nil, ErrTimeout
		}
	}
	if !tr.done() {
		return nil, ErrTimeout
	}
	return deps, nil
}

// phase orders recovery replies: decided states first, then accepted.
func phase(r *recoverReply) int {
	switch r.Status {
	case Invalidated:
		return 6
	case Applied, PreApplied:
		return 5
	case Stable:
		return 4
	case Committed:
		return 3
	case Accepted, AcceptedInvalidate:
		return 2
	}
	return 1
}

// invalidate makes sure a transaction never executes (Invalidate).
func (n *Node) invalidate(ctx context.Context, ballot Ballot, ts *Topologies, id TxnID, keys []Key) error {
	n.metrics.invalidations.Add(1)
	req := &acceptReq{ID: id, Ballot: ballot, Keys: keys, Invalidate: true}
	ch := broadcast[acceptReply](ctx, n, ts.nodes(), mAccept, func(NodeID) any { return req })
	tr := newTracker(ts, (*Shard).slowQuorum)
	for i := 0; i < len(ts.nodes()) && !tr.done(); i++ {
		var r response[acceptReply]
		select {
		case r = <-ch:
		case <-ctx.Done():
			return ErrTimeout
		}
		switch {
		case r.err != nil:
			tr.failure(r.from)
		case r.reply.Outcome != ok:
			return errPreempted
		default:
			tr.success(r.from)
		}
		if tr.impossible() {
			return ErrTimeout
		}
	}
	if !tr.done() {
		return ErrTimeout
	}
	return n.commitInvalidate(ts, id, keys)
}

func (n *Node) commitInvalidate(ts *Topologies, id TxnID, keys []Key) error {
	req := &commitReq{ID: id, Keys: keys, Invalidate: true}
	for _, to := range ts.nodes() {
		n.background(func(ctx context.Context) { _ = n.send(ctx, to, mCommit, req, nil) })
	}
	return nil
}

// awaitDecided waits until a transaction's execution timestamp is decided
// (or it is invalidated), recovering it if it stalls.
func (n *Node) awaitDecided(ctx context.Context, id TxnID, keys []Key) error {
	start := n.cfg.Now()
	for {
		ts := n.topologies(keys, id.Epoch, n.epoch())
		var txn *Txn
		var known []Key
		for _, to := range ts.nodes() {
			var rep checkStatusReply
			if err := n.send(ctx, to, mCheckStatus, &checkStatusReq{ID: id}, &rep); err != nil {
				continue
			}
			if rep.Status.decided() || rep.Status == Invalidated {
				return nil
			}
			if rep.Txn != nil {
				txn = rep.Txn
			}
			if len(rep.Keys) > 0 {
				known = rep.Keys
			}
		}
		if n.cfg.Now().Sub(start) > n.stallAfter(id, n.cfg.RecoverAfter) {
			if known == nil {
				known = keys
			}
			if err := n.recover(ctx, id, txn, known); err != nil && !errors.Is(err, errPreempted) {
				return err
			}
			start = n.cfg.Now()
		}
		select {
		case <-ctx.Done():
			return ErrTimeout
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// ---- progress log ----

// progressLog looks for stalled transactions (DefaultProgressLog): commands
// not decided long after they were last changed (their coordinator may have
// failed), stable commands waiting long on a dependency or for their
// writes, and applied ones not yet applied everywhere. It fetches what
// other replicas know, recovers what nobody completes, and makes applied
// transactions durable. Each tick looks only at the commands due
// (progressLocked).
func (n *Node) progressLog() {
	defer n.wg.Done()
	t := time.NewTicker(n.cfg.ProgressInterval)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
		}
		now := n.cfg.Now()
		todo, undurable := n.s.progress(now)
		for _, req := range undurable {
			if _, busy := n.recovering.LoadOrStore(req.ID, true); busy {
				continue
			}
			started := n.background(func(ctx context.Context) {
				defer n.recovering.Delete(req.ID)
				ctx, cancel := context.WithTimeout(ctx, n.recoveryTimeout())
				defer cancel()
				n.ensureDurable(ctx, req)
			})
			if !started {
				n.recovering.Delete(req.ID)
			}
		}
		if n.cfg.DurabilityRanges != nil && now.Sub(n.lastDurable) > jitter(n.cfg.DurabilityInterval) {
			n.lastDurable = now
			n.wg.Add(1)
			go func() {
				defer n.wg.Done()
				n.durability()
			}()
		}
		if n.synced.Load() < n.epoch() && now.UnixNano() >= n.syncRetryAt.Load() && n.cfg.IsLeader != nil && n.cfg.IsLeader() && n.syncing.CompareAndSwap(false, true) {
			n.wg.Add(1)
			go func() {
				defer n.wg.Done()
				defer n.syncing.Store(false)
				n.syncEpochs()
			}()
		} else if e := n.synced.Load(); e > 0 && e == n.epoch() && n.cfg.IsLeader != nil && n.cfg.IsLeader() && now.Sub(n.lastSyncedSent) > jitter(n.cfg.DurabilityInterval) {
			// Re-sent now and then: a node that restarted without it (or
			// joined since) learns which epochs it may refuse.
			n.lastSyncedSent = now
			n.wg.Add(1)
			go func() {
				defer n.wg.Done()
				n.broadcastSynced(e)
			}()
		}
		for _, s := range todo {
			if _, busy := n.recovering.LoadOrStore(s.id, true); busy {
				continue
			}
			started := n.background(func(ctx context.Context) {
				defer n.recovering.Delete(s.id)
				ctx, cancel := context.WithTimeout(ctx, n.recoveryTimeout())
				defer cancel()
				if n.fetch(ctx, s.id, s.keys) {
					return
				}
				_ = n.recover(ctx, s.id, s.txn, s.keys)
			})
			if !started {
				n.recovering.Delete(s.id)
			}
		}
	}
}

// fetch learns a transaction's decision from other replicas and records it
// here (FetchData / Propagate); it reports whether one was found.
func (n *Node) fetch(ctx context.Context, id TxnID, keys []Key) bool {
	ts := n.topologies(keys, id.Epoch, n.epoch())
	var truncated []bound
	// The decision, and the dependencies of this replica's keys, which
	// other replicas hold for their own keys only (PartialDeps): it is
	// adopted once replies cover every key of this replica.
	var applied, stable *checkStatusReply
	var parts []depsPart
	adoptable := func(r *checkStatusReply) (Deps, []Key, bool) {
		if r.Txn.Kind == SyncPoint {
			return r.Deps, nil, true // over ranges, sent whole
		}
		mine := n.owned(r.Txn.Keys, id.Epoch)
		deps, missing := knownDeps(mine, parts, r.ExecuteAt)
		if mine == nil {
			mine = []Key{}
		}
		return deps.slice(mine), mine, len(missing) == 0
	}
	for _, to := range ts.nodes() {
		if to == n.cfg.ID {
			continue
		}
		var rep checkStatusReply
		if err := n.send(ctx, to, mCheckStatus, &checkStatusReq{ID: id, Keys: keys}, &rep); err != nil {
			continue
		}
		if rep.Status.decided() && rep.Status != Truncated {
			parts = append(parts, depsPart{rep.ExecuteAt, rep.Deps, rep.Scope})
		}
		switch {
		case rep.Status == Truncated && len(rep.Redundant) > 0:
			// Forgotten there below a universal sync point; another replica
			// may still have the outcome, so it is only adopted after.
			truncated = append(truncated, rep.Redundant...)
		case rep.Status == Invalidated:
			_, err := n.s.commit(ctx, &commitReq{ID: id, Keys: rep.Keys, Invalidate: true})
			return err == nil
		case (rep.Status == Applied || rep.Status == PreApplied) && rep.Txn != nil:
			if applied == nil {
				applied = &rep
			}
		case rep.Status == Stable && rep.Txn != nil:
			if stable == nil {
				stable = &rep
			}
		}
		if applied != nil {
			if _, _, ok := adoptable(applied); ok {
				break
			}
		}
	}
	if applied != nil {
		if deps, scope, ok := adoptable(applied); ok {
			rep := applied
			n.background(func(ctx context.Context) {
				actx, cancel := context.WithTimeout(ctx, n.recoveryTimeout())
				defer cancel()
				_, _ = n.s.apply(actx, &applyReq{ID: id, ExecuteAt: rep.ExecuteAt, UniqueHLC: rep.UniqueHLC, Deps: deps, Scope: scope, Txn: rep.Txn, Writes: rep.Writes, Result: rep.Result})
			})
			return true
		}
	}
	if stable != nil {
		if deps, scope, ok := adoptable(stable); ok {
			// Decided and stable elsewhere: stable here too; the writes
			// still need a coordinator (the recovery that follows, unless
			// one is under way).
			_, _ = n.s.commit(ctx, &commitReq{ID: id, Ballot: stable.Accepted, ExecuteAt: stable.ExecuteAt, Deps: deps, Scope: scope, Txn: stable.Txn, Keys: stable.Keys, Stable: true})
		}
	}
	// Nobody has it any more, and it is below a universal sync point,
	// which applied here too: this replica missed the redundancy bound. A
	// transaction it knows (beyond a placeholder) still needs recovering.
	if len(truncated) > 0 && n.s.adoptRedundant(id, truncated) {
		return true
	}
	return false
}

func (n *Node) String() string { return fmt.Sprintf("accord node %s", n.cfg.ID) }

// ---- ephemeral reads ----

// ephemeralRead runs a read-only transaction without committing it
// (CoordinateEphemeralRead): a quorum of every shard reports the writes
// not yet applied everywhere; one replica per shard reads once those have
// applied there. Every write acknowledged before the read started is
// applied at a quorum, which the dependency quorum intersects, so the read
// sees it; nothing is journaled.
func (n *Node) ephemeralRead(ctx context.Context, txn *Txn) ([]byte, error) {
	n.metrics.ephemeralReads.Add(1)
	for {
		res, newer, err := n.ephemeralReadAt(ctx, txn, n.epoch())
		if newer == 0 {
			return res, err
		}
		// A replica knows a newer epoch: read again once this node does.
		if err := n.awaitEpoch(ctx, newer); err != nil {
			return nil, err
		}
	}
}

// awaitEpoch waits until this node knows an epoch, asking for it (from
// the node that knows it, if any) when it does not.
func (n *Node) awaitEpoch(ctx context.Context, e int64) error {
	return n.awaitEpochFrom(ctx, "", e)
}

func (n *Node) awaitEpochFrom(ctx context.Context, from NodeID, e int64) error {
	if n.epoch() >= e {
		return nil
	}
	if f := n.cfg.FetchEpoch; f != nil {
		f(from, e)
	}
	for n.epoch() < e {
		select {
		case <-ctx.Done():
			return ErrTimeout
		case <-time.After(10 * time.Millisecond):
		}
	}
	return nil
}

// ephemeralReadAt runs an ephemeral read in an epoch; it returns a newer
// epoch a replica knows, if any (and then nothing else).
func (n *Node) ephemeralReadAt(ctx context.Context, txn *Txn, epoch int64) ([]byte, int64, error) {
	ts := n.phaseTopologies(txn.Keys, epoch, epoch)
	if len(ts.Shards) == 0 {
		return nil, 0, errors.New("accord: no topology")
	}
	req := &ephemeralReq{Keys: txn.Keys}
	ch := broadcast[ephemeralReply](ctx, n, ts.nodes(), mEphemeralDeps, func(NodeID) any { return req })
	tr := newTracker(ts, (*Shard).slowQuorum)
	deps := Deps{}
	newer := int64(0)
	for i := 0; i < len(ts.nodes()) && !tr.done(); i++ {
		var r response[ephemeralReply]
		select {
		case r = <-ch:
		case <-ctx.Done():
			return nil, 0, ErrTimeout
		}
		if r.err != nil || r.reply.Outcome != ok {
			tr.failure(r.from)
		} else {
			tr.success(r.from)
			deps = deps.with(r.reply.Deps)
			if r.reply.Epoch > epoch {
				newer = max(newer, r.reply.Epoch)
			}
		}
		if tr.impossible() {
			return nil, 0, ErrTimeout
		}
	}
	if !tr.done() {
		return nil, 0, ErrTimeout
	}
	if newer > 0 {
		return nil, newer, nil
	}
	reads := map[string][]byte{}
	for _, s := range ts.latest() {
		order := n.readOrder(s.Nodes)
		done := false
		for round := 0; !done; round++ {
			if round > 0 && !n.pause(ctx, readRetryPause) {
				return nil, 0, ErrTimeout
			}
			for _, to := range order {
				var rep ephemeralReply
				if err := n.send(ctx, to, mEphemeralRead, &ephemeralReq{Keys: s.Keys, Deps: deps, Txn: txn}, &rep); err != nil || rep.Outcome != ok {
					if ctx.Err() != nil {
						return nil, 0, ErrTimeout
					}
					continue
				}
				for k, v := range rep.Reads {
					reads[k] = v
				}
				done = true
				break
			}
		}
	}
	_, result, err := n.cfg.Agent.Execute(txn, Timestamp{Epoch: epoch, HLC: n.clock.Next(0), Node: n.cfg.ID}, reads)
	return result, 0, err
}

// ---- epoch synchronisation ----

// syncEpochs synchronises the epochs after the synchronised one, in order
// (the leader does): for each, a sync point over every range whose
// replicas changed from the epoch before, with quorums in both. Its
// barrier refuses any transaction of an earlier epoch it does not follow,
// so once it is applied no earlier-epoch transaction is in progress on
// those ranges, and every node is told the epoch is synchronised: phases
// stop including the earlier epochs.
func (n *Node) syncEpochs() {
	ctx := n.ctx
	for {
		n.topoMu.RLock()
		synced, latest := n.synced.Load(), n.latest
		var prev, cur *Topology
		e := synced + 1
		for ; e <= latest && n.topos[e] == nil; e++ {
		}
		if e <= latest {
			cur, prev = n.topos[e], n.topos[e-1]
		}
		n.topoMu.RUnlock()
		if cur == nil {
			return
		}
		// One sync point over every range that changed (not one each, in
		// turn: a node joining waits for this before it streams).
		if ranges := n.changedRanges(prev, cur); len(ranges) > 0 {
			// Not tried while a quorum of some shard is known to be down:
			// the attempt could not finish, and would leave a sync point
			// behind for nothing.
			if !n.quorumsAlive(ranges) {
				n.syncFailed()
				return
			}
			sctx, scancel := context.WithTimeout(ctx, 2*n.recoveryTimeout())
			_, _, _, err := n.syncPoint(sctx, ranges, syncOpts{})
			scancel()
			if err != nil {
				n.syncFailed()
				return // retried once the backoff has passed
			}
		}
		n.syncBackoff = 0
		n.metrics.epochSyncs.Add(1)
		for _, to := range cur.Nodes {
			_ = n.send(ctx, to, mEpochSynced, &epochSynced{Epoch: e}, nil)
		}
		n.advanceSynced(e)
	}
}

// syncFailed delays the next synchronisation of epochs: from the progress
// interval, doubling up to the durability interval. Only syncEpochs (one at
// a time) calls it.
func (n *Node) syncFailed() {
	n.syncBackoff = min(max(2*n.syncBackoff, n.cfg.ProgressInterval), n.cfg.DurabilityInterval)
	n.syncRetryAt.Store(n.cfg.Now().Add(n.syncBackoff).UnixNano())
}

// quorumsAlive reports whether every shard of the ranges, in every epoch a
// sync point over them must reach, has a slow quorum of replicas believed
// up (Config.Alive).
func (n *Node) quorumsAlive(ranges []Range) bool {
	for _, r := range ranges {
		for _, s := range n.rangeTopologies(r).Shards {
			alive := 0
			for _, id := range s.Nodes {
				if n.alive(id) {
					alive++
				}
			}
			if alive < s.slowQuorum() {
				return false
			}
		}
	}
	return true
}

// allAlive reports whether every replica of a range, pending ones too, in
// every epoch a sync point over it must reach, is believed up: a universal
// sync point must apply at each.
func (n *Node) allAlive(r Range) bool {
	for _, s := range n.rangeTopologies(r).Shards {
		for _, id := range append(slices.Clone(s.Nodes), s.Pending...) {
			if !n.alive(id) {
				return false
			}
		}
	}
	return true
}

// changedRanges returns the parts of the epoch ranges whose replicas or
// pending replicas differ between two topologies (all of them without the
// earlier one): a range starting to move to a node must be synchronised
// too, or transactions of the epoch before, which do not reach the new
// node, could still be executing when its data is streamed.
func (n *Node) changedRanges(prev, cur *Topology) []Range {
	if n.cfg.EpochRanges == nil || cur.RangeReplicas == nil {
		return nil
	}
	var out []Range
	for _, r := range n.cfg.EpochRanges() {
		if prev == nil || prev.RangeReplicas == nil {
			out = append(out, r)
			continue
		}
		a, b := prev.RangeReplicas(r), cur.RangeReplicas(r)
		owner := func(shards []RangeShard, tok int64) string {
			for _, s := range shards {
				if tok >= s.Lo && tok <= s.Hi {
					nodes, pending := slices.Clone(s.Nodes), slices.Clone(s.Pending)
					slices.Sort(nodes)
					slices.Sort(pending)
					return strings.Join(nodes, ",") + "|" + strings.Join(pending, ",")
				}
			}
			return ""
		}
		// The boundaries of either split, walked in order.
		var starts []int64
		for _, s := range append(slices.Clone(a), b...) {
			starts = append(starts, s.Lo)
			if s.Hi < r.Hi {
				starts = append(starts, s.Hi+1)
			}
		}
		starts = append(starts, r.Lo)
		slices.Sort(starts)
		starts = slices.Compact(starts)
		for i, lo := range starts {
			if lo < r.Lo || lo > r.Hi {
				continue
			}
			hi := r.Hi
			if i+1 < len(starts) {
				hi = starts[i+1] - 1
			}
			if owner(a, lo) == owner(b, lo) {
				continue
			}
			if k := len(out); k > 0 && out[k-1].Prefix == r.Prefix && out[k-1].Hi+1 == lo {
				out[k-1].Hi = hi // merge adjacent
				continue
			}
			out = append(out, Range{Prefix: r.Prefix, Lo: lo, Hi: hi})
		}
	}
	return out
}

// epochSynced tells a node an epoch is synchronised.
type epochSynced struct{ Epoch int64 }

func (n *Node) advanceSynced(e int64) {
	for {
		cur := n.synced.Load()
		if e <= cur {
			return
		}
		if n.synced.CompareAndSwap(cur, e) {
			break
		}
	}
	if n.s != nil {
		_ = n.s.saveSynced()
	}
}

// broadcastSynced tells every node of the latest epoch that epoch e is
// synchronised.
func (n *Node) broadcastSynced(e int64) {
	n.topoMu.RLock()
	var nodes []NodeID
	if t := n.topos[n.latest]; t != nil {
		nodes = t.Nodes
	}
	n.topoMu.RUnlock()
	ctx, cancel := context.WithTimeout(context.Background(), n.cfg.RequestTimeout)
	defer cancel()
	for _, to := range nodes {
		if to != n.cfg.ID {
			_ = n.send(ctx, to, mEpochSynced, &epochSynced{Epoch: e}, nil)
		}
	}
}

var syncedRecordID = TxnID{Timestamp: Timestamp{Node: "~synced"}, Kind: SyncPoint}

// saveSynced journals the node's synced epoch (one record, replaced), so a
// restarted node keeps refusing transactions of older epochs.
func (s *store) saveSynced() error {
	s.mu.Lock()
	e := s.n.synced.Load()
	if s.syncedRec != nil && s.syncedRec.SyncedEpoch >= e {
		s.mu.Unlock()
		return nil
	}
	rec := &Command{ID: syncedRecordID, SyncedEpoch: e}
	s.syncedRec = rec
	if s.gc == nil {
		err := s.n.cfg.Journal.Append(rec)
		s.mu.Unlock()
		return err
	}
	s.lastSeq = s.gc.enqueue(Record{ID: rec.ID, Data: encodeCommand(rec)})
	return s.unlock()
}

// fetchOnce fetches a transaction's outcome, or recovers it, unless that
// is already under way.
func (n *Node) fetchOnce(ctx context.Context, id TxnID, keys []Key) {
	if _, busy := n.recovering.LoadOrStore(id, true); busy {
		return
	}
	defer n.recovering.Delete(id)
	ctx, cancel := context.WithTimeout(ctx, n.recoveryTimeout())
	defer cancel()
	if !n.fetch(ctx, id, keys) {
		_ = n.recover(ctx, id, nil, keys)
	}
}

// recoveryTimeout bounds a recovery: it may take several rounds of
// requests, and a stable transaction's execution.
func (n *Node) recoveryTimeout() time.Duration {
	return max(4*n.cfg.RecoverAfter, 8*n.cfg.RequestTimeout)
}

// ---- range reads ----

// RangeShards splits a range by the replica sets of the newest epoch.
func (n *Node) RangeShards(r Range) []RangeShard {
	n.topoMu.RLock()
	t := n.topos[n.latest]
	n.topoMu.RUnlock()
	if t == nil || t.RangeReplicas == nil {
		return nil
	}
	return t.RangeReplicas(r)
}

// ReadRange runs an ephemeral read of a range (TxnRangeRead, read
// ephemerally): a quorum of every replica set owning part of it, in every
// epoch not yet synchronised, reports the writes in the range not yet
// applied everywhere; then, per sub-range, one replica reads once those
// have applied there. The result maps each sub-range (Range.String) to
// what the DataStore read, in token order.
func (n *Node) ReadRange(ctx context.Context, r Range, txn *Txn) ([]RangeShard, map[string][]byte, error) {
	n.metrics.rangeReads.Add(1)
	for {
		shards, reads, newer, err := n.readRangeOnce(ctx, r, txn)
		if newer == 0 {
			return shards, reads, err
		}
		if err := n.awaitEpoch(ctx, newer); err != nil {
			return nil, nil, err
		}
	}
}

func (n *Node) readRangeOnce(ctx context.Context, r Range, txn *Txn) ([]RangeShard, map[string][]byte, int64, error) {
	latest := n.epoch()
	newer := int64(0)
	ts := &Topologies{}
	var readShards []RangeShard
	n.topoMu.RLock()
	for e := min(n.synced.Load(), latest); e <= latest; e++ {
		t := n.topos[e]
		if t == nil || t.RangeReplicas == nil {
			continue
		}
		for _, rs := range t.RangeReplicas(r) {
			nodes := slices.Clone(rs.Nodes)
			slices.Sort(nodes)
			ts.Shards = append(ts.Shards, &Shard{Epoch: e, Nodes: slices.Compact(nodes)})
			if e == latest {
				readShards = append(readShards, rs)
			}
		}
	}
	n.topoMu.RUnlock()
	if len(readShards) == 0 {
		return nil, nil, 0, errors.New("accord: no topology for the range")
	}
	req := &ephemeralReq{Ranges: []Range{r}}
	nodes := ts.nodes()
	ch := broadcast[ephemeralReply](ctx, n, nodes, mEphemeralDeps, func(NodeID) any { return req })
	tr := newTracker(ts, (*Shard).slowQuorum)
	deps := Deps{}
	for i := 0; i < len(nodes) && !tr.done(); i++ {
		var rep response[ephemeralReply]
		select {
		case rep = <-ch:
		case <-ctx.Done():
			return nil, nil, 0, ErrTimeout
		}
		if rep.err != nil || rep.reply.Outcome != ok {
			tr.failure(rep.from)
		} else {
			tr.success(rep.from)
			deps = deps.with(rep.reply.Deps)
			newer = max(newer, rep.reply.Epoch)
		}
		if tr.impossible() {
			return nil, nil, 0, ErrTimeout
		}
	}
	if !tr.done() {
		return nil, nil, 0, ErrTimeout
	}
	if newer > latest {
		return nil, nil, newer, nil
	}
	reads := map[string][]byte{}
	for _, rs := range readShards {
		order := n.readOrder(rs.Nodes)
		sub := Deps{}
		for ks, ids := range deps {
			if k, ok := parseKeyString(ks); ok && rs.Range.contains(k) {
				sub[ks] = ids
			}
		}
		done := false
		for _, to := range order {
			var rep ephemeralReply
			if err := n.send(ctx, to, mEphemeralRead, &ephemeralReq{Ranges: []Range{rs.Range}, Deps: sub, Txn: txn}, &rep); err != nil || rep.Outcome != ok {
				if ctx.Err() != nil {
					return nil, nil, 0, ErrTimeout
				}
				continue
			}
			reads[rs.Range.String()] = rep.Reads[rs.Range.String()]
			done = true
			break
		}
		if !done {
			return nil, nil, 0, ErrTimeout
		}
	}
	return readShards, reads, 0, nil
}

// readOrder orders replicas to read from: this node first, then the
// nearest (Config.Proximity), as cassandra-accord picks read candidates.
func (n *Node) readOrder(nodes []NodeID) []NodeID {
	order := slices.Clone(nodes)
	slices.Sort(order)
	rank := func(x NodeID) int {
		switch {
		case x == n.cfg.ID:
			return -1
		case n.cfg.Proximity != nil:
			return n.cfg.Proximity(x)
		}
		return 0
	}
	slices.SortStableFunc(order, func(a, b NodeID) int { return rank(a) - rank(b) })
	return order
}

// homeDelay is how long a stalled transaction waits before this replica
// recovers it: the replicas of its home key (the first) recover first
// (accord's home shard progress log); the others only if those fail.
// stallAfter is how long a transaction may stall before this node steps
// in: after, or a tenth of it (at least a progress interval) once its
// coordinator is known to be down (Config.Alive), as then nobody else is
// completing it. Recoveries still back off and wait for the home shard.
func (n *Node) stallAfter(id TxnID, after time.Duration) time.Duration {
	if n.alive(n.coordinator(id)) {
		return after
	}
	return max(after/10, n.cfg.ProgressInterval)
}

func (n *Node) homeDelay(keys []Key, after time.Duration) time.Duration {
	if len(keys) == 0 || len(n.owned(keys[:1], 0)) > 0 {
		return after
	}
	return 3 * after
}
