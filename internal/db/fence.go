package db

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pbonard/cassandra-room/internal/cluster"
	"github.com/pbonard/cassandra-room/internal/storage/lsm"
)

// Epoch fencing (TCM's coordinator/replica epoch checks): a coordinator
// tags each request to a replica with the epoch of the placements it
// planned it with; a replica refuses it if the placements of a range it
// touches (in its keyspace) changed after that epoch, and the coordinator
// catches up with the metadata log and plans the request again. Requests
// for ranges whose placements did not change are served, however old
// their epoch: as TCM, which fences by the ranges a transformation
// affects, a movement does not refuse the requests of the rest of the
// ring. A progress barrier's acknowledgement waits for
// the requests the replica admitted before its placements changed. So
// once a quorum of a range's replicas acknowledged a step, no request
// planned before the step can reach a quorum of them: requests from a
// coordinator that was paused or cut off are refused, however late they
// arrive, instead of waiting out request timeouts.

// placement is the placements of one epoch, read together by coordinators.
type placement struct {
	epoch  int64
	ring   *cluster.Ring
	moving *movingRings // nil when no range moves
	// repl is each keyspace's replication.
	repl map[string]map[string]string
}

// placementOf builds the placements of a metadata version.
func placementOf(s *Schema) *placement {
	nodes := nodeList(s)
	pl := &placement{epoch: s.Epoch, ring: cluster.NewRing(nodes), repl: map[string]map[string]string{}}
	if slices.ContainsFunc(nodes, func(n cluster.Node) bool { return cluster.Moving(n.Status) }) {
		pl.moving = &movingRings{old: cluster.NewOldRing(nodes), future: cluster.NewFutureRing(nodes)}
	}
	for name, k := range s.Keyspaces {
		if !k.virtual && len(k.Replication) > 0 {
			pl.repl[name] = k.Replication
		}
	}
	return pl
}

// rings returns the placements' rings.
func (pl *placement) rings() []*cluster.Ring {
	out := []*cluster.Ring{pl.ring}
	if pl.moving != nil {
		out = append(out, pl.moving.old, pl.moving.future)
	}
	return out
}

// owners returns the host ids reads and writes of a token go to, under a
// keyspace's replication: the read replicas, then the write ones (read
// replicas and pending ones).
func (pl *placement) owners(repl map[string]string, token int64) (read, write []string) {
	for _, n := range pl.ring.Replicas(repl, token) {
		read = append(read, n.HostID)
	}
	write = slices.Clone(read)
	if pl.moving != nil {
		for _, r := range []*cluster.Ring{pl.moving.old, pl.moving.future} {
			for _, n := range r.Replicas(repl, token) {
				if !slices.Contains(write, n.HostID) {
					write = append(write, n.HostID)
				}
			}
		}
	}
	slices.Sort(read)
	slices.Sort(write)
	return read, write
}

// changedRanges returns, per keyspace, the ranges (start, end] whose read
// or write placements differ between old and next (keyspaces in only one
// of them have nothing to compare: requests to a new keyspace were not
// planned before it).
func changedRanges(old, next *placement) map[string][][2]int64 {
	var ends []int64
	for _, pl := range []*placement{old, next} {
		for _, r := range pl.rings() {
			for _, rg := range r.Ranges() {
				ends = append(ends, rg[1])
			}
		}
	}
	slices.Sort(ends)
	ends = slices.Compact(ends)
	out := map[string][][2]int64{}
	if len(ends) == 0 {
		return out
	}
	for name, nr := range next.repl {
		or, ok := old.repl[name]
		if !ok {
			continue
		}
		var marks [][2]int64
		for i, end := range ends {
			start := ends[(i+len(ends)-1)%len(ends)] // the first range wraps
			r1, w1 := old.owners(or, end)
			r2, w2 := next.owners(nr, end)
			if slices.Equal(r1, r2) && slices.Equal(w1, w2) {
				continue
			}
			if n := len(marks); n > 0 && marks[n-1][1] == start {
				marks[n-1][1] = end
				continue
			}
			marks = append(marks, [2]int64{start, end})
		}
		if len(marks) > 0 {
			out[name] = marks
		}
	}
	return out
}

// rangeEpochs maps the token ring to the epoch at which each range's
// placements last changed (immutable): range i is (ends[i-1], ends[i]],
// range 0 wrapping around the end of the token space. Empty: every token
// at epoch 0.
type rangeEpochs struct {
	ends   []int64
	epochs []int64
}

// at returns the epoch of the range holding token t.
func (r *rangeEpochs) at(t int64) int64 {
	if r == nil || len(r.ends) == 0 {
		return 0
	}
	i, _ := slices.BinarySearch(r.ends, t)
	if i == len(r.ends) {
		i = 0
	}
	return r.epochs[i]
}

// maxIn returns the highest epoch of the ranges holding tokens lo to hi
// (both included, lo <= hi).
func (r *rangeEpochs) maxIn(lo, hi int64) int64 {
	if r == nil || len(r.ends) == 0 {
		return 0
	}
	i, _ := slices.BinarySearch(r.ends, lo)
	if i == len(r.ends) {
		return r.epochs[0] // the wrapping range holds every token from lo
	}
	m := int64(0)
	for {
		m = max(m, r.epochs[i])
		if r.ends[i] >= hi {
			return m
		}
		i++
		if i == len(r.ends) {
			return max(m, r.epochs[0])
		}
	}
}

// containsToken reports whether the ring range (start, end] holds t
// (start == end: the whole ring).
func containsToken(start, end, t int64) bool {
	switch {
	case start < end:
		return start < t && t <= end
	case start > end:
		return t > start || t <= end
	}
	return true
}

// with returns r with the ranges marks set to epoch e (where older).
func (r *rangeEpochs) with(marks [][2]int64, e int64) *rangeEpochs {
	if len(marks) == 0 {
		return r
	}
	var points []int64
	if r != nil {
		points = slices.Clone(r.ends)
	}
	for _, m := range marks {
		points = append(points, m[0], m[1])
	}
	slices.Sort(points)
	points = slices.Compact(points)
	out := &rangeEpochs{ends: points, epochs: make([]int64, len(points))}
	for i, pt := range points {
		// Every boundary is a point: the range ending at pt is within a
		// mark if pt is.
		ep := r.at(pt)
		for _, m := range marks {
			if containsToken(m[0], m[1], pt) {
				ep = max(ep, e)
				break
			}
		}
		out.epochs[i] = ep
	}
	// Merge neighbours of the same epoch.
	for i := 0; len(out.ends) > 1 && i < len(out.ends); {
		next := (i + 1) % len(out.ends)
		if out.epochs[i] == out.epochs[next] {
			out.ends = slices.Delete(out.ends, i, i+1)
			out.epochs = slices.Delete(out.epochs, i, i+1)
			continue
		}
		i++
	}
	return out
}

// placementChanges is what a replica fences requests by: a floor (the
// epoch it started at: what changed before is not known, so every older
// request is refused) and, per keyspace, the epoch each range's
// placements last changed at since.
type placementChanges struct {
	floor int64
	byKS  map[string]*rangeEpochs
}

// span is the tokens lo to hi (both included) of a keyspace a request
// touches.
type span struct {
	ks     string
	lo, hi int64
}

// required returns the oldest epoch a request touching spans may have
// been planned at; with no spans, any change counts.
func (c *placementChanges) required(spans []span, last int64) int64 {
	if c == nil {
		return last
	}
	if len(spans) == 0 {
		return last
	}
	req := c.floor
	for _, sp := range spans {
		if sp.ks == "" {
			return last // a table this node does not know
		}
		req = max(req, c.byKS[sp.ks].maxIn(sp.lo, sp.hi))
	}
	return req
}

// coordinatorBehind is in the error a replica answers a request planned
// before its placements changed with (it crosses the wire as text).
const coordinatorBehind = "coordinator behind the replica's placements"

// isBehind reports whether a replica refused a request as planned with
// outdated placements.
func isBehind(err error) bool {
	return err != nil && strings.Contains(err.Error(), coordinatorBehind)
}

// fencedRetries bounds how often a coordinator catches up and plans a
// request again.
const fencedRetries = 3

// fence admits a replica's requests by the epoch of their placements,
// without a lock on their way: each admitted request counts in the
// generation of the fence it was admitted under.
type fence struct {
	mu  sync.Mutex // serializes advances and drains' walks of gen.prev
	gen atomic.Pointer[fenceGen]
}

// fenceGen is the fence between two changes of placements.
type fenceGen struct {
	// epoch is the epoch this node's placements last changed at.
	epoch int64
	// changes says which ranges changed when: a request planned before the
	// last change of a range it touches is refused.
	changes *placementChanges
	// n counts the requests admitted under this generation in progress.
	n atomic.Int64
	// prev is the generation before, until drained (guarded by mu).
	prev *fenceGen
}

func (f *fence) current() *fenceGen {
	if g := f.gen.Load(); g != nil {
		return g
	}
	f.gen.CompareAndSwap(nil, &fenceGen{})
	return f.gen.Load()
}

// enter admits a request planned at epoch e (0: not planned with
// placements, as hints and streaming are, never refused) touching spans
// (none: refused after any change of placements) until done.
func (f *fence) enter(e int64, spans ...span) (done func(), err error) {
	if e == 0 {
		return func() {}, nil
	}
	for {
		g := f.current()
		if req := g.changes.required(spans, g.epoch); e < req {
			return nil, fmt.Errorf("db: %s (request epoch %d, placements of its ranges changed at epoch %d)", coordinatorBehind, e, req)
		}
		if h := fenceEnterHook; h != nil {
			h()
		}
		g.n.Add(1)
		if f.gen.Load() == g {
			return func() { g.n.Add(-1) }, nil
		}
		// The fence advanced meanwhile, and a drain may have missed this
		// request: check it against the new one.
		g.n.Add(-1)
	}
}

// fenceEnterHook, in tests, runs in enter between checking a request
// against the fence and counting it.
var fenceEnterHook func()

// start refuses every request planned before epoch e: this node does not
// know which ranges changed before (it started).
func (f *fence) start(e int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g := f.current()
	if e <= g.epoch {
		return
	}
	f.gen.Store(&fenceGen{epoch: e, changes: &placementChanges{floor: e, byKS: map[string]*rangeEpochs{}}, prev: g})
}

// advance refuses from now on the requests planned before epoch e that
// touch the ranges changed (per keyspace).
func (f *fence) advance(e int64, changed map[string][][2]int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g := f.current()
	if e <= g.epoch {
		return
	}
	c := &placementChanges{byKS: map[string]*rangeEpochs{}}
	if g.changes != nil {
		c.floor = g.changes.floor
		maps.Copy(c.byKS, g.changes.byKS)
	} else {
		c.floor = g.epoch
	}
	for ks, marks := range changed {
		c.byKS[ks] = c.byKS[ks].with(marks, e)
	}
	f.gen.Store(&fenceGen{epoch: e, changes: c, prev: g})
}

// drain waits until no request admitted before the fence's last advance
// is in progress (those admitted later were planned at its epoch or
// after).
func (f *fence) drain(ctx context.Context) error {
	f.mu.Lock()
	g := f.current()
	var older []*fenceGen
	for p := g.prev; p != nil; p = p.prev {
		older = append(older, p)
	}
	f.mu.Unlock()
	for _, p := range older {
		for p.n.Load() > 0 {
			select {
			case <-ctx.Done():
				return fmt.Errorf("db: requests planned before epoch %d still in progress: %w", g.epoch, ctx.Err())
			case <-time.After(2 * time.Millisecond):
			}
		}
	}
	// Drained: forget them.
	f.mu.Lock()
	if len(older) > 0 && older[0] == g.prev {
		g.prev = nil
	}
	f.mu.Unlock()
	return nil
}

// fenced prefixes a request's payload with the epoch it was planned at.
func fenced(epoch int64, payload []byte) []byte {
	b := binary.AppendUvarint(make([]byte, 0, len(payload)+binary.MaxVarintLen64), uint64(epoch))
	return append(b, payload...)
}

// fencedEpoch reads a fenced request's epoch; the rest is the request,
// which the handler admits (fence.enter) once it knows the ranges it
// touches. A request planned with newer metadata than this node's makes
// it catch up, in the background (see knownTables for when it must wait).
func (p *proxy) fencedEpoch(from string, payload []byte) (rest []byte, epoch int64, err error) {
	e, k := binary.Uvarint(payload)
	if k <= 0 {
		return nil, 0, errors.New("db: request without an epoch")
	}
	epoch = int64(e)
	p.noteEpoch(from, epoch)
	return payload[k:], epoch, nil
}

// keyspaceName returns the keyspace of a table ("" if unknown).
func (p *proxy) keyspaceName(id lsm.TableID) string {
	if t := p.d.schema.Load().byStorage[id]; t != nil {
		return t.Keyspace
	}
	return ""
}

// keySpan is the span of a partition key of a table.
func (p *proxy) keySpan(id lsm.TableID, key []byte) span {
	if len(key) < 8 {
		return span{ks: p.keyspaceName(id), lo: math.MinInt64, hi: math.MaxInt64}
	}
	t := tokenOf(key)
	return span{ks: p.keyspaceName(id), lo: t, hi: t}
}

// rangeSpan is the span of the keys [lo, hi) of a table (nil: open).
func (p *proxy) rangeSpan(id lsm.TableID, lo, hi []byte) span {
	sp := span{ks: p.keyspaceName(id), lo: math.MinInt64, hi: math.MaxInt64}
	if len(lo) >= 8 {
		sp.lo = tokenOf(lo)
	}
	if len(hi) >= 8 {
		sp.hi = tokenOf(hi) // the key's token may itself be excluded: wider is safe
	}
	if sp.hi < sp.lo {
		sp.lo, sp.hi = math.MinInt64, math.MaxInt64
	}
	return sp
}

// writeSpans are the spans of writes.
func (p *proxy) writeSpans(ws []write) []span {
	out := make([]span, 0, len(ws))
	for _, w := range ws {
		out = append(out, span{ks: p.keyspaceName(w.table), lo: w.token, hi: w.token})
	}
	return out
}

// noteEpoch starts catching up, from the node that sent it, with metadata
// a request was planned with (TCM's replicas catch up with a coordinator
// ahead of them); requests keep being served meanwhile. One catch-up runs
// per epoch seen, however many requests carry it.
func (p *proxy) noteEpoch(from string, epoch int64) {
	if from == p.self {
		return
	}
	p.fetchEpoch(from, epoch)
}

// fetchEpoch catches up, in the background, to an epoch at least, from a
// node (this node: from the metadata service's members); one catch-up runs
// per epoch.
func (p *proxy) fetchEpoch(from string, epoch int64) {
	if epoch <= p.d.schema.Load().Epoch {
		return
	}
	for {
		cur := p.catchingTo.Load()
		if cur >= epoch {
			return
		}
		if p.catchingTo.CompareAndSwap(cur, epoch) {
			break
		}
	}
	go p.catchUpTo(from, epoch)
}

// catchUpTo brings this node's metadata to epoch at least, from a node
// that has it, or else from the metadata service (a forwarded request's
// sender may be a node that forwarded it, no further ahead than this one).
func (p *proxy) catchUpTo(from string, epoch int64) {
	if from != p.self {
		_ = p.cms.CatchUpTo(from, epoch)
	}
	if p.d.schema.Load().Epoch < epoch {
		p.cms.CatchUpFromMembers()
	}
}

// knownTables makes sure this node knows the tables a request planned at
// epoch names, catching up first if it does not and the request is newer
// than its metadata (a table created there, not yet pushed here): the
// request is served instead of failing.
func (p *proxy) knownTables(from string, epoch int64, ids ...lsm.TableID) {
	if epoch <= p.d.schema.Load().Epoch {
		return
	}
	for _, id := range ids {
		if _, err := p.d.engine.Table(id); errors.Is(err, lsm.ErrUnknownTable) {
			p.catchUpTo(from, epoch)
			return
		}
	}
}

// synced answers a progress barrier once this node caught up: its epoch,
// once no request admitted before its placements changed is in progress.
func (p *proxy) synced(ctx context.Context) (int64, error) {
	// An install in progress (it holds ddlMu) has set the schema but
	// perhaps not yet the fence.
	p.d.ddlMu.Lock()
	epoch := p.d.schema.Load().Epoch
	p.d.ddlMu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, max(p.opts.ReadTimeout, p.opts.WriteTimeout)*3)
	defer cancel()
	if err := p.fence.drain(ctx); err != nil {
		return 0, err
	}
	return epoch, nil
}

// placementKey identifies what decides placements: the nodes' addresses,
// tokens and states, and the keyspaces' replication.
func placementKey(s *Schema) string {
	var parts []string
	for _, n := range s.Nodes {
		parts = append(parts, fmt.Sprintf("n %s %s %s %s %s %s %v", n.HostID, n.Addr, n.DataCenter, n.Status, n.Replaces, n.Rack, n.Tokens))
	}
	for _, k := range s.Keyspaces {
		var r []string
		for o, v := range k.Replication {
			r = append(r, o+"="+v)
		}
		slices.Sort(r)
		parts = append(parts, "k "+k.Name+" "+strings.Join(r, ","))
	}
	slices.Sort(parts)
	return strings.Join(parts, "\n")
}

// catchUpFrom brings this node's metadata up to a replica's after it
// refused a request.
func (p *proxy) catchUpFrom(addr string) {
	if addr == p.self {
		return
	}
	_ = p.cms.CatchUp(addr)
}

// writeTables lists the tables writes are to.
func writeTables(ws []write) []lsm.TableID {
	var ids []lsm.TableID
	for _, w := range ws {
		if !slices.Contains(ids, w.table) {
			ids = append(ids, w.table)
		}
	}
	return ids
}
