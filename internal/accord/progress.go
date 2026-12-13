package accord

import (
	"container/heap"
	"slices"
	"time"
)

// The progress log keeps a timer queue (accord's DefaultProgressLog): each
// command that may need attention is queued at the time it next does, and
// a tick looks only at the commands due. Nothing scans the whole store:
// a node keeps every command applied in the last RetainApplied, most of
// which need nothing.
//
// A command is (re)queued when it changes (saveLocked), when it starts
// waiting on a dependency, when it is created as a placeholder, and after
// each look at it, at the time its next stall, truncation or tombstone
// expiry is due. Entries are never removed: an entry whose time is not the
// command's dueAt is stale and skipped.

type progressEntry struct {
	at time.Time
	id TxnID
}

type progressQueue []progressEntry

func (q progressQueue) Len() int           { return len(q) }
func (q progressQueue) Less(i, j int) bool { return q[i].at.Before(q[j].at) }
func (q progressQueue) Swap(i, j int)      { q[i], q[j] = q[j], q[i] }
func (q *progressQueue) Push(x any)        { *q = append(*q, x.(progressEntry)) }
func (q *progressQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

// scheduleLocked queues c to be looked at by at, unless it already is.
func (s *store) scheduleLocked(c *command, at time.Time) {
	if !c.dueAt.IsZero() && !at.Before(c.dueAt) {
		return
	}
	c.dueAt = at
	heap.Push(&s.progress, progressEntry{at: at, id: c.ID})
}

// recheck is the soonest a stalled command can be acted on, and how often
// one is looked at again while its coordinator is alive (it acts sooner
// once that coordinator is down: stallAfter).
func (n *Node) recheck() time.Duration {
	return max(n.cfg.RecoverAfter/10, n.cfg.ProgressInterval)
}

// stalled is a transaction the progress log fetches or recovers.
type stalled struct {
	id   TxnID
	txn  *Txn
	keys []Key
}

// progressLocked looks at the commands due: it returns the stalled ones to
// fetch or recover and the applied ones to make durable, cleans up the
// others, and requeues each for its next deadline.
func (s *store) progressLocked(now time.Time) (todo []stalled, undurable []*applyReq) {
	n := s.n
	// The queue keeps the room of its longest (every command replayed at
	// startup is queued): returned once it holds a quarter of it or less.
	defer func() {
		if c := cap(s.progress); c > 4096 && len(s.progress) < c/4 {
			s.progress = slices.Clone(s.progress)
		}
	}()
	for len(s.progress) > 0 && !s.progress[0].at.After(now) {
		e := heap.Pop(&s.progress).(progressEntry)
		c := s.cmds[e.id]
		if c == nil || !c.dueAt.Equal(e.at) {
			continue // stale
		}
		c.dueAt = time.Time{}
		after := jitter(n.cfg.RecoverAfter)
		switch {
		case s.undurableLocked(c) &&
			now.Sub(latest(c.appliedAt, c.lastChange)) > 4*n.homeDelay(c.Keys, n.stallAfter(c.ID, after))<<min(c.recoveries, 2):
			// Applied here but not known applied at every replica: its
			// coordinator stopped before telling them all (Persist), or
			// this replica missed that it did. The home shard finishes
			// the job, the other replicas later if it does not.
			s.reloadLocked(c)
			undurable = append(undurable, &applyReq{ID: c.ID, ExecuteAt: c.ExecuteAt, UniqueHLC: c.UniqueHLC,
				Deps: c.Deps, Scope: c.Scope, Txn: c.Txn, Writes: c.Writes, Result: c.Result})
			c.lastChange = now
			c.recoveries++
		case c.Status == Applied || c.Status == Invalidated || c.Status == Truncated:
		case c.ID.Kind == SyncPoint && c.Status < PreApplied:
			// Never recovered: one its coordinator abandoned is
			// invalidated here after a while (its barrier stays).
			if now.Sub(c.lastChange) > 10*n.cfg.RecoverAfter {
				c.Status = Invalidated
				_ = s.saveLocked(c)
			}
		case c.blockedOn != nil && now.Sub(c.blockedSince) > n.stallAfter(*c.blockedOn, after):
			dep := s.cmds[*c.blockedOn]
			var txn *Txn
			// The keys the dependency is on (never others: a recovery
			// asking shards the transaction does not touch finds no
			// votes there and may wrongly invalidate it).
			keys := depKeys(c.Deps, *c.blockedOn)
			if dep != nil {
				txn = dep.Txn
				if len(keys) == 0 && len(dep.Keys) > 0 {
					keys = dep.Keys
				}
			}
			if len(keys) == 0 {
				keys = c.owned
			}
			todo = append(todo, stalled{*c.blockedOn, txn, keys})
			c.blockedSince = now
		case s.recoverableLocked(c) && now.Sub(c.lastChange) > n.homeDelay(c.Keys, n.stallAfter(c.ID, after))<<min(c.recoveries, 4):
			todo = append(todo, stalled{c.ID, c.Txn, c.Keys})
			c.lastChange = now
			c.recoveries++
		}
		if s.cleanupLocked(c, now) {
			continue // forgotten
		}
		if at, ok := s.nextLocked(c, now, after); ok {
			s.scheduleLocked(c, at)
		}
	}
	return todo, undurable
}

// undurableLocked: applied here, and the progress log makes sure every
// replica applies it too.
func (s *store) undurableLocked(c *command) bool {
	return c.Status == Applied && !c.Durable && c.ID.Kind != SyncPoint && c.Txn != nil && len(c.Keys) > 0
}

// recoverableLocked: undecided or unapplied, and known beyond a placeholder.
func (s *store) recoverableLocked(c *command) bool {
	return (c.Status != NotDefined || !c.Promised.IsZero()) && len(c.Keys) > 0
}

// nextLocked returns when c next needs looking at, if ever (until it
// changes). A stall that waits for a live coordinator is looked at again
// within recheck, as it is due much sooner once that coordinator is down.
func (s *store) nextLocked(c *command, now time.Time, after time.Duration) (time.Time, bool) {
	n := s.n
	var at time.Time
	set := func(t time.Time) {
		if at.IsZero() || t.Before(at) {
			at = t
		}
	}
	stall := func(id TxnID) time.Duration {
		d := n.stallAfter(id, after)
		if n.alive(n.coordinator(id)) {
			set(now.Add(n.recheck()))
		}
		return d
	}
	switch {
	case c.Status == Applied:
		if s.undurableLocked(c) {
			set(latest(c.appliedAt, c.lastChange).Add(4 * n.homeDelay(c.Keys, stall(c.ID)) << min(c.recoveries, 2)))
		}
		if c.Durable {
			set(c.appliedAt.Add(n.cfg.RetainApplied)) // truncation
		}
	case c.Status == Invalidated || c.Status == Truncated:
		if n.cfg.DurabilityRanges == nil {
			set(c.lastChange.Add(n.cfg.TombstoneRetention))
		}
	case c.ID.Kind == SyncPoint && c.Status < PreApplied:
		set(c.lastChange.Add(10 * n.cfg.RecoverAfter))
	default:
		if c.blockedOn != nil {
			set(c.blockedSince.Add(stall(*c.blockedOn)))
		}
		if s.recoverableLocked(c) {
			set(c.lastChange.Add(n.homeDelay(c.Keys, stall(c.ID)) << min(c.recoveries, 4)))
		}
	}
	if at.IsZero() {
		return at, false
	}
	// Never again in this tick (a deadline the jittered stall has not
	// reached yet is looked at again on a later one).
	return latest(at, now.Add(n.cfg.ProgressInterval)), true
}

// cleanupLocked truncates c once it has been applied at every replica for
// RetainApplied (Cleanup), drops its local dependencies below a majority
// bound, and forgets it when nothing can need it again; it reports whether
// c was forgotten.
func (s *store) cleanupLocked(c *command, now time.Time) bool {
	if c.Status == Applied && c.Durable && now.Sub(c.appliedAt) >= s.n.cfg.RetainApplied {
		s.truncateOneLocked(c)
	}
	s.compactMajorityOneLocked(c)
	return s.forgetOneLocked(c, now)
}
