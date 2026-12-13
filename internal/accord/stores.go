package accord

import (
	"cmp"
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"time"
)

// commandStores are a node's command stores (accord.local.CommandStores):
// each holds the commands, conflict index, bounds and progress queue of the
// keys it owns, under its own lock, so that handlers of transactions on
// different keys run in parallel. A key belongs to one store, by its token.
//
// A transaction has a command in every store holding some of the keys it
// touches here, with the dependencies of those keys only (each store keeps
// the part of the node's PartialDeps on its keys). A dependency on a key is
// a command of the key's store, so a command only waits on commands of its
// own store. A request is handled by each store concerned, one store lock
// at a time, and their replies merged: a recovery or a status reply reports
// dependencies only for stores at the reported status (Scope), and the
// coordinator completes the others' (decidedDeps) as for replicas.
type commandStores struct {
	n   *Node
	all []*store
}

// maxDefaultStores bounds the default number of command stores.
const maxDefaultStores = 8

func defaultStores() int { return max(1, min(runtime.GOMAXPROCS(0), maxDefaultStores)) }

// storesRecordID is the journal record of the number of command stores.
var storesRecordID = TxnID{Timestamp: Timestamp{Node: "~stores"}, Kind: SyncPoint}

// storeIndex returns the store of a key among n: tokens are mixed first,
// so that keys of nearby tokens spread over the stores.
func storeIndex(k Key, n int) int {
	h := uint64(k.Token) * 0x9E3779B97F4A7C15
	return int((h >> 32) * uint64(n) >> 32)
}

func newCommandStores(n *Node, count int) *commandStores {
	cs := &commandStores{n: n}
	for i := range count {
		s := newStore(n)
		s.idx, s.count = i, count
		cs.all = append(cs.all, s)
	}
	return cs
}

// forKeys returns the stores that hold commands of a transaction on keys
// planned at epoch from: those of the keys this node replicates, and those
// that already hold a command of it or wait on it; if none, the store of
// its first key (a node keeping a record of a transaction it does not
// replicate).
func (cs *commandStores) forKeys(id TxnID, keys []Key, from int64) []*store {
	var out []*store
	add := func(s *store) {
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	for _, k := range cs.n.owned(keys, from) {
		add(cs.all[storeIndex(k, len(cs.all))])
	}
	for _, s := range cs.all {
		if !slices.Contains(out, s) && s.has(id) {
			add(s)
		}
	}
	if len(out) == 0 {
		if len(keys) > 0 {
			add(cs.all[storeIndex(keys[0], len(cs.all))])
		} else {
			add(cs.all[0])
		}
	}
	slices.SortFunc(out, func(a, b *store) int { return cmp.Compare(a.idx, b.idx) })
	return out
}

// holding returns the stores that hold a command of id (or wait on it).
func (cs *commandStores) holding(id TxnID) []*store {
	var out []*store
	for _, s := range cs.all {
		if s.has(id) {
			out = append(out, s)
		}
	}
	return out
}

// has reports whether the store holds a command of id, or has commands
// waiting on it: a message about it reaches the store either way (an
// invalidation sent with keys of another store, say, still wakes them).
func (s *store) has(id TxnID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cmds[id] != nil || len(s.waiters[id]) > 0
}

// mine returns the keys of this store.
func (s *store) mine(keys []Key) []Key {
	if s.count <= 1 {
		return keys
	}
	var out []Key
	for _, k := range keys {
		if storeIndex(k, s.count) == s.idx {
			out = append(out, k)
		}
	}
	return out
}

// partialDeps returns the part of dependencies on a transaction's keys
// that this store keeps, and the keys it covers (nil: every key of the
// transaction). A sync point's, over ranges, are cut by their keys' store.
func (s *store) partialDeps(deps Deps, scope []Key, txn *Txn, keys []Key) (Deps, []Key) {
	if txn != nil && txn.Kind == SyncPoint {
		if s.count <= 1 || deps == nil {
			return deps, nil
		}
		out := Deps{}
		for ks, ids := range deps {
			if k, ok := parseKeyString(ks); ok && storeIndex(k, s.count) == s.idx {
				out[ks] = ids
			}
		}
		return out, nil
	}
	if txn != nil {
		keys = txn.Keys
	}
	cover := s.mine(keys)
	if scope != nil {
		cover = slices.DeleteFunc(slices.Clone(cover), func(k Key) bool { return !covers(scope, k) })
	}
	if len(cover) == len(keys) {
		return deps.slice(cover), nil
	}
	if cover == nil {
		cover = []Key{}
	}
	return deps.slice(cover), cover
}

// unionScope merges the keys dependencies cover (nil covers every key).
func unionScope(a, b []Key, all bool) []Key {
	if a == nil || b == nil || all {
		return nil
	}
	out := slices.Clone(a)
	for _, k := range b {
		if !slices.Contains(out, k) {
			out = append(out, k)
		}
	}
	slices.SortFunc(out, Key.Compare)
	return out
}

// worst orders outcomes: a refusal of one store is the node's.
func worst(a, b outcome) outcome {
	rank := func(o outcome) int {
		switch o {
		case rejectedBallot:
			return 5
		case stale:
			return 4
		case notReady:
			return 3
		case insufficient:
			return 2
		case redundant:
			return 1
		}
		return 0
	}
	if rank(b) > rank(a) {
		return b
	}
	return a
}

// each runs f in every store at once, and returns their replies in store
// order: for handlers that wait (a read for its dependencies, an apply
// for its writes), so that a store waiting on a stalled dependency does
// not hold up the others (one would not even record the outcome until the
// one before it was done).
func each[R any](stores []*store, f func(*store) (R, error)) ([]R, error) {
	reps := make([]R, len(stores))
	if len(stores) == 1 {
		rep, err := f(stores[0])
		reps[0] = rep
		return reps, err
	}
	errs := make([]error, len(stores))
	var wg sync.WaitGroup
	for i, s := range stores {
		wg.Go(func() { reps[i], errs[i] = f(s) })
	}
	wg.Wait()
	return reps, errors.Join(errs...)
}

// ---- handlers: each store concerned, then the replies merged ----

func (cs *commandStores) preAccept(r *preAcceptReq) (*preAcceptReply, error) {
	var out *preAcceptReply
	for _, s := range cs.forKeys(r.ID, r.Txn.Keys, r.ID.Epoch) {
		rep, err := s.preAccept(r)
		if err != nil {
			return nil, err
		}
		if out == nil {
			out = rep
			continue
		}
		switch o := worst(out.Outcome, rep.Outcome); {
		case o != ok && o != out.Outcome:
			out = rep
		case o != ok:
		default:
			out.ExecuteAt = mergeMax(out.ExecuteAt, rep.ExecuteAt)
			out.Deps = out.Deps.with(rep.Deps)
			out.FastVote = out.FastVote && rep.FastVote
			out.Ready = out.Ready && rep.Ready
		}
	}
	return out, nil
}

func (cs *commandStores) accept(r *acceptReq) (*acceptReply, error) {
	var out *acceptReply
	for _, s := range cs.forKeys(r.ID, r.Keys, r.ID.Epoch) {
		rep, err := s.accept(r)
		if err != nil {
			return nil, err
		}
		if out == nil {
			out = rep
			continue
		}
		switch o := worst(out.Outcome, rep.Outcome); {
		case o != ok && o != out.Outcome:
			out = rep
		case o != ok:
			out.Promised = maxTimestamp(out.Promised, rep.Promised)
		default:
			out.Deps = out.Deps.with(rep.Deps)
		}
	}
	return out, nil
}

func (cs *commandStores) commit(ctx context.Context, r *commitReq) (*commitReply, error) {
	reps, err := each(cs.forKeys(r.ID, r.Keys, r.ID.Epoch), func(s *store) (*commitReply, error) { return s.commit(ctx, r) })
	if err != nil {
		return nil, err
	}
	var out *commitReply
	redundantAll := true
	for _, rep := range reps {
		if rep.Outcome != redundant {
			redundantAll = false
		}
		if out == nil {
			out = rep
			continue
		}
		switch {
		case rep.Outcome == redundant:
			// That store's keys are below its redundancy bound (or it
			// holds the transaction invalidated): the others answer.
		case out.Outcome == redundant:
			out = rep
		case worst(out.Outcome, rep.Outcome) != out.Outcome:
			out = rep
		case out.Outcome != ok:
		case rep.Applied:
			out = rep
		case out.Applied:
		default:
			if rep.Reads != nil && out.Reads == nil {
				out.Reads = map[string][]byte{}
			}
			for k, v := range rep.Reads {
				out.Reads[k] = v
			}
			out.MinHLC = max(out.MinHLC, rep.MinHLC)
		}
	}
	if redundantAll && out != nil {
		out.Outcome = redundant
	}
	return out, nil
}

func (cs *commandStores) apply(ctx context.Context, r *applyReq) (*applyReply, error) {
	var stores []*store
	if r.Txn != nil && r.Txn.Kind == SyncPoint {
		// Over ranges: its dependencies are in every store.
		stores = cs.all
	} else if r.Minimal || r.Txn == nil {
		if stores = cs.holding(r.ID); len(stores) == 0 {
			return &applyReply{Outcome: insufficient}, nil
		}
	} else {
		stores = cs.forKeys(r.ID, r.Txn.Keys, r.ID.Epoch)
	}
	reps, err := each(stores, func(s *store) (*applyReply, error) { return s.apply(ctx, r) })
	if err != nil {
		return nil, err
	}
	out := &applyReply{Outcome: ok}
	for _, rep := range reps {
		out.Outcome = worst(out.Outcome, rep.Outcome)
		out.MaxHLC = max(out.MaxHLC, rep.MaxHLC)
	}
	return out, nil
}

func (cs *commandStores) decideHLC(r *decideHLCReq) (*decideHLCReply, error) {
	var out *decideHLCReply
	redundantAll := true
	for _, s := range cs.forKeys(r.ID, r.Keys, r.ID.Epoch) {
		rep, err := s.decideHLC(r)
		if err != nil {
			return nil, err
		}
		if rep.Outcome != redundant {
			redundantAll = false
		}
		switch {
		case out == nil, rep.Outcome == rejectedBallot, rep.Applied && out.Outcome != rejectedBallot:
			out = rep
		case out.Outcome == redundant && rep.Outcome == ok:
			out = rep
		}
	}
	if redundantAll {
		out.Outcome = redundant
	}
	return out, nil
}

// beginRecovery merges the stores' replies: the most advanced state, the
// dependencies of the stores at it (and the keys they cover), the fast
// vote of every store, and the superseding transactions any reports. A
// store below its redundancy bound on its keys reports it (Redundant).
func (cs *commandStores) beginRecovery(r *recoverReq) (*recoverReply, error) {
	var reps []*recoverReply
	for _, s := range cs.forKeys(r.ID, r.Keys, r.ID.Epoch) {
		rep, err := s.beginRecovery(r)
		if err != nil {
			return nil, err
		}
		if rep.Outcome != ok {
			return rep, nil
		}
		reps = append(reps, rep)
	}
	var base *recoverReply
	truncated := false
	for _, rep := range reps {
		if rep.Status == Truncated {
			truncated = true
			continue
		}
		if base == nil || phase(rep) > phase(base) || phase(rep) == phase(base) && base.Accepted.Less(rep.Accepted) {
			base = rep
		}
	}
	if base == nil {
		return reps[0], nil
	}
	out := *base
	out.Redundant = truncated
	out.Deps, out.Scope, out.LocalDeps, out.Wait = Deps{}, []Key{}, Deps{}, nil
	keys := r.Keys
	if out.Txn != nil {
		keys = out.Txn.Keys
	}
	for _, rep := range reps {
		if rep.Status == Truncated {
			continue
		}
		out.FastVote = out.FastVote && rep.FastVote
		out.Rejects = out.Rejects || rep.Rejects
		out.LocalDeps = out.LocalDeps.with(rep.LocalDeps)
		for _, w := range rep.Wait {
			if !slices.Contains(out.Wait, w) {
				out.Wait = append(out.Wait, w)
			}
		}
		if out.Txn == nil {
			out.Txn = rep.Txn
		}
		if rep.UniqueHLC > 0 && (out.UniqueHLC == 0 || out.HLCBallot.Less(rep.HLCBallot)) {
			out.UniqueHLC, out.HLCBallot = rep.UniqueHLC, rep.HLCBallot
		}
		if sameDecision(base.Status, base.ExecuteAt, rep.Status, rep.ExecuteAt) {
			out.Deps = out.Deps.with(rep.Deps)
			out.Scope = unionScope(out.Scope, rep.Scope, false)
		}
	}
	if out.Scope != nil && len(out.Scope) == len(keys) {
		out.Scope = nil
	}
	return &out, nil
}

// sameDecision reports whether a store's dependencies belong with the
// reported state's: once decided, those of every store that holds the
// decision (whether Committed, Stable or applied: each holds the decided
// dependencies of its keys); before, those of the stores at the same
// state. A truncated record holds none (and claims no keys).
func sameDecision(base Status, baseAt Timestamp, st Status, at Timestamp) bool {
	if at != baseAt || st == Truncated {
		return false
	}
	if base.decided() && base != Truncated {
		return st.decided()
	}
	return st == base
}

// checkStatus merges the stores' states as beginRecovery does; a
// transaction below the redundancy bound of every store asked is reported
// Truncated, with their bounds.
func (cs *commandStores) checkStatus(id TxnID, keys []Key) *checkStatusReply {
	if id.Kind == SyncPoint {
		rep := cs.syncPointStatus(id)
		if rep.Status != NotDefined || len(keys) == 0 || len(cs.holding(id)) > 0 {
			return rep
		}
		// Unknown in every store: forgotten below the redundancy bounds of
		// the keys asked about (a dependency's), reported as any forgotten
		// transaction is, with the bounds. A replica that missed them (its
		// SetShardDurable lost) adopts them (fetch) and stops waiting for a
		// sync point nobody remembers; nothing else would tell it.
	}
	stores := cs.holding(id)
	if len(stores) == 0 && len(keys) > 0 {
		stores = cs.forKeys(id, keys, id.Epoch)
	}
	var reps []*checkStatusReply
	for _, s := range stores {
		reps = append(reps, s.checkStatus(id, keys))
	}
	var base *checkStatusReply
	var truncated *checkStatusReply
	for _, rep := range reps {
		switch {
		case rep.Status == Truncated && rep.Txn == nil && rep.ExecuteAt.IsZero():
			// Unknown below a bound.
			if truncated == nil {
				truncated = &checkStatusReply{Status: Truncated}
			}
			truncated.Redundant = append(truncated.Redundant, rep.Redundant...)
		case base == nil || statusPhase(rep.Status) > statusPhase(base.Status) || statusPhase(rep.Status) == statusPhase(base.Status) && base.Accepted.Less(rep.Accepted):
			base = rep
		}
	}
	if base == nil || base.Status == NotDefined && truncated != nil {
		if truncated != nil {
			return truncated
		}
		return &checkStatusReply{}
	}
	out := *base
	out.Deps, out.Scope = Deps{}, []Key{}
	txnKeys := keys
	if out.Txn != nil {
		txnKeys = out.Txn.Keys
	}
	for _, rep := range reps {
		if sameDecision(base.Status, base.ExecuteAt, rep.Status, rep.ExecuteAt) {
			out.Deps = out.Deps.with(rep.Deps)
			out.Scope = unionScope(out.Scope, rep.Scope, false)
		}
		if out.Txn == nil {
			out.Txn = rep.Txn
		}
		out.Promised = maxTimestamp(out.Promised, rep.Promised)
	}
	if out.Scope != nil && len(out.Scope) == len(txnKeys) {
		out.Scope = nil
	}
	return &out
}

// syncPointStatus reports a sync point's state in its least advanced
// store: a sync point is over ranges, its dependencies are split between
// every store by key, and each store's part claims every key (Scope nil),
// so it is reported applied (and adopted whole by another replica) only
// once every store holds its part. The dependencies are every store's.
func (cs *commandStores) syncPointStatus(id TxnID) *checkStatusReply {
	var out *checkStatusReply
	deps := Deps{}
	for _, s := range cs.all {
		rep := s.checkStatus(id, nil)
		if rep.Status == NotDefined || rep.Status == Truncated && rep.ExecuteAt.IsZero() {
			// A store without it: nothing to adopt yet.
			return &checkStatusReply{}
		}
		deps = deps.with(rep.Deps)
		if out == nil || statusPhase(rep.Status) < statusPhase(out.Status) {
			out = rep
		}
	}
	merged := *out
	merged.Deps, merged.Scope = deps, nil
	return &merged
}

// statusPhase orders statuses as phase orders recovery replies.
func statusPhase(s Status) int { return phase(&recoverReply{Status: s}) }

func (cs *commandStores) informDurable(id TxnID) error {
	for _, s := range cs.holding(id) {
		if err := s.informDurable(id); err != nil {
			return err
		}
	}
	return nil
}

func (cs *commandStores) fastCommit(id TxnID, txn *Txn, deps Deps) bool {
	okAll := true
	for _, s := range cs.forKeys(id, txn.Keys, id.Epoch) {
		okAll = s.fastCommit(id, txn, deps) && okAll
	}
	return okAll
}

// ofKeys returns the stores of keys, or every store with ranges (a range
// spans the stores, whose keys are spread by hash).
func (cs *commandStores) ofKeys(keys []Key, ranges []Range) []*store {
	if len(ranges) > 0 {
		return cs.all
	}
	var out []*store
	for _, k := range keys {
		if s := cs.all[storeIndex(k, len(cs.all))]; !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	slices.SortFunc(out, func(a, b *store) int { return cmp.Compare(a.idx, b.idx) })
	return out
}

func (cs *commandStores) ephemeralDeps(keys []Key, ranges []Range) *ephemeralReply {
	out := &ephemeralReply{Outcome: ok, Deps: Deps{}, Epoch: cs.n.epoch()}
	for _, s := range cs.ofKeys(keys, ranges) {
		out.Deps = out.Deps.with(s.ephemeralDeps(keys, ranges).Deps)
	}
	return out
}

// ephemeralRead waits, in each store, until the dependencies on its keys
// have applied, then reads.
func (cs *commandStores) ephemeralRead(ctx context.Context, r *ephemeralReq) (*ephemeralReply, error) {
	// In every store at once: each fetches what it waits for once it has
	// waited long enough.
	reps, _ := each(cs.ofKeys(r.Keys, r.Ranges), func(s *store) (*ephemeralReply, error) { return s.ephemeralWait(ctx, r), nil })
	for _, rep := range reps {
		if rep != nil {
			return rep, nil
		}
	}
	return cs.n.ephemeralReads(r)
}

func (cs *commandStores) syncPropose(r *syncReq) (*syncReply, error) {
	out := &syncReply{Outcome: ok, Deps: Deps{}}
	for _, s := range cs.all {
		rep, err := s.syncPropose(r)
		if err != nil {
			return nil, err
		}
		out.Outcome = worst(out.Outcome, rep.Outcome)
		out.Deps = out.Deps.with(rep.Deps)
	}
	return out, nil
}

func (cs *commandStores) markRedundant(id TxnID, ranges []Range) error {
	for _, s := range cs.all {
		if err := s.markRedundant(id, ranges); err != nil {
			return err
		}
	}
	return nil
}

func (cs *commandStores) markMajority(id TxnID, ranges []Range) {
	for _, s := range cs.all {
		s.markMajority(id, ranges)
	}
}

func (cs *commandStores) setBootstrapped(pts BootstrapPoints) error {
	for _, s := range cs.all {
		if err := s.setBootstrapped(pts); err != nil {
			return err
		}
	}
	return nil
}

func (cs *commandStores) dirty(r Range) bool {
	for _, s := range cs.all {
		if s.dirty(r) {
			return true
		}
	}
	return false
}

// adoptRedundant adopts bounds in every store; it reports whether none
// holds the transaction decided.
func (cs *commandStores) adoptRedundant(id TxnID, bs []bound) bool {
	adopted := true
	for _, s := range cs.all {
		adopted = s.adoptRedundant(id, bs) && adopted
	}
	return adopted
}

// saveSynced journals the synced epoch (a node-wide record, in store 0).
func (cs *commandStores) saveSynced() error { return cs.all[0].saveSynced() }

// replay places the journal's records in their stores.
func (cs *commandStores) replay(recs []*Command) error {
	per := make([][]*Command, len(cs.all))
	for _, c := range recs {
		if c.ID == storesRecordID {
			continue
		}
		i := c.Store
		if i < 0 || i >= len(cs.all) {
			i = 0
		}
		per[i] = append(per[i], c)
	}
	for i, s := range cs.all {
		s.replay(per[i])
	}
	return nil
}

// rescan indexes the commands under a new topology. A transaction this
// node now replicates keys of in a store that does not hold it (keys it
// gained) is copied there: as a single store's command grows with the
// keys, so that commands there on those keys do not wait for it forever
// (its writes there come with the data the node receives for them).
func (cs *commandStores) rescan() {
	type spread struct {
		to  *store
		cmd Command
	}
	var moves []spread
	for _, s := range cs.all {
		s.mu.Lock()
		s.rescanLocked()
		if len(cs.all) > 1 {
			for _, c := range s.cmds {
				if c.Status == NotDefined || len(c.Keys) == 0 || c.ID.Kind == SyncPoint {
					continue
				}
				for _, k := range cs.n.owned(c.Keys, c.ID.Epoch) {
					to := cs.all[storeIndex(k, len(cs.all))]
					if to != s && !slices.ContainsFunc(moves, func(m spread) bool { return m.to == to && m.cmd.ID == c.ID }) {
						s.reloadLocked(c) // copied in full
						moves = append(moves, spread{to, c.Command})
					}
				}
			}
		}
		s.mu.Unlock()
	}
	for _, m := range moves {
		m.to.adopt(m.cmd)
	}
}

// adopt installs another store's command of a transaction that this store
// lacks (rescan), with none of its dependencies (they are on the other
// store's keys).
func (s *store) adopt(o Command) {
	s.mu.Lock()
	if s.cmds[o.ID] != nil || s.forgottenLocked(o.ID, o.Keys) {
		s.mu.Unlock()
		return
	}
	c := s.get(o.ID)
	status := o.Status
	c.Command = o
	c.Store = s.idx
	c.Deps, c.Scope = s.partialDeps(o.Deps, o.Scope, o.Txn, o.Keys)
	c.LocalDeps = nil
	// Indexed as witnessed, not as applied here: the keys were gained
	// after (no late ownership).
	c.Status = PreAccepted
	s.registerLocked(c, o.Keys)
	c.Status = status
	s.witnessLocked(c, c.ID.Timestamp)
	s.witnessLocked(c, c.writeAt())
	if c.Status == Applied && c.ID.Kind != SyncPoint {
		c.appliedAt = s.n.cfg.Now()
		for _, k := range c.owned {
			if f := s.keys[keyString(k)]; f != nil {
				f.maxAppliedHLC = max(f.maxAppliedHLC, c.writeHLC())
			}
		}
	}
	if err := s.saveLocked(c); err != nil {
		s.mu.Unlock()
		return
	}
	s.maybeExecuteLocked(c)
	_ = s.unlock()
}

// progress looks at the commands due in every store and cleans them up.
func (cs *commandStores) progress(now time.Time) (todo []stalled, undurable []*applyReq) {
	for _, s := range cs.all {
		s.mu.Lock()
		t, u := s.progressLocked(now)
		s.truncateLocked()
		// What became shrinkable once its record was written, after the
		// handler that changed it unlocked (or by applyWrites): an idle
		// store is not left over its budget.
		s.shrinkLocked()
		s.mu.Unlock()
		todo, undurable = append(todo, t...), append(undurable, u...)
	}
	cs.compactJournal()
	return todo, undurable
}

// compactJournal rewrites the journal (one shared by every store) once it
// holds many more records than commands: under every store's lock, in
// order, once every record queued is written. A journal that keeps itself
// compact is left alone: the rewrite reads every command back into memory.
func (cs *commandStores) compactJournal() {
	if _, ok := cs.n.cfg.Journal.(SelfCompacting); ok {
		return
	}
	appends, cmds := 0, 0
	for _, s := range cs.all {
		s.mu.Lock()
		appends, cmds = appends+s.appends, cmds+len(s.cmds)
		s.mu.Unlock()
	}
	if appends <= 4*cmds+1024 {
		return
	}
	for _, s := range cs.all {
		s.mu.Lock()
	}
	defer func() {
		for _, s := range cs.all {
			s.shrinkLocked() // what was read back for the rewrite
			s.mu.Unlock()
		}
	}()
	gc := cs.all[0].gc
	var last uint64
	for _, s := range cs.all {
		last = max(last, s.lastSeq)
	}
	if gc != nil && !gc.isDurable(last) {
		return // at a later tick, once the queue is written
	}
	all := []*Command{{ID: storesRecordID, Stores: len(cs.all)}}
	for _, s := range cs.all {
		for _, c := range s.cmds {
			s.reloadLocked(c) // the journal is rewritten from these
			all = append(all, &c.Command)
		}
		for _, rec := range []*Command{s.bootstrapRec, s.syncedRec} {
			if rec != nil {
				all = append(all, rec)
			}
		}
	}
	if cs.n.cfg.Journal.Compact(all) == nil {
		for _, s := range cs.all {
			s.appends = len(s.cmds)
		}
	}
}

// lockAll and unlockAll hold every store (diagnostics and tests).
func (cs *commandStores) lockAll() {
	for _, s := range cs.all {
		s.mu.Lock()
	}
}

func (cs *commandStores) unlockAll() {
	for _, s := range cs.all {
		s.mu.Unlock()
	}
}

// each calls f with every command of every store, under the stores'
// locks (lockAll).
func (cs *commandStores) each(f func(s *store, c *command)) {
	for _, s := range cs.all {
		for _, c := range s.cmds {
			f(s, c)
		}
	}
}

// release stops requests waiting for their records to be written (Stop).
func (cs *commandStores) release() {
	if gc := cs.all[0].gc; gc != nil {
		gc.release()
	}
}

func (cs *commandStores) close() {
	if gc := cs.all[0].gc; gc != nil {
		gc.close()
	}
}
