package cluster

import (
	"maps"
	"math"
	"math/rand"
	"slices"
	"sort"
	"strconv"
	"strings"
)

// Node states in the cluster metadata (NodeState).
const (
	StatusRegistered = "REGISTERED"
	StatusJoining    = "JOINING"
	StatusNormal     = "NORMAL"
	StatusLeaving    = "LEAVING"
	StatusLeft       = "LEFT"
	// StatusMidJoin and StatusMidLeave are the middle steps of a range
	// movement (TCM's MidJoin and MidLeave): reads have moved to the new
	// owners, while writes still reach the old ones too, so that a
	// coordinator still on the previous step reads what one on this step
	// writes, and the other way around.
	StatusMidJoin  = "MID_JOIN"
	StatusMidLeave = "MID_LEAVE"
)

// Moving reports whether a node's status is a step of a range movement.
func Moving(status string) bool {
	switch status {
	case StatusJoining, StatusMidJoin, StatusLeaving, StatusMidLeave:
		return true
	}
	return false
}

// Placements of a range movement (TCM's data placements), each a ring:
//
//	          JOINING      MID_JOIN     LEAVING      MID_LEAVE
//	read      old          new          old          new
//	write     old + new    old + new    old + new    old + new
//
// then NORMAL (or LEFT): new only. Old owners are NORMAL, LEAVING and
// MID_LEAVE nodes, new owners NORMAL, JOINING and MID_JOIN ones (less the
// nodes they replace). Before the next step is committed, a quorum of
// each moving range's replicas know the step, and refuse requests planned
// with older placements (a progress barrier, and epoch fencing): the
// requests that succeed are at most one step apart, so reads at any step
// meet the writes at any neighbouring step.

// Node is a node as the cluster metadata describes it (Directory): its
// addresses, location, tokens and state.
type Node struct {
	Addr           string // internode address
	HostID         string
	NativeAddr     string
	NativePort     int
	DataCenter     string
	Rack           string
	Tokens         []int64
	Status         string
	ReleaseVersion string
	// Replaces is the host id of the dead node a joining node replaces.
	Replaces string `json:",omitempty"`
	// InternalAddr is the internode address the node listens on, when it
	// differs from Addr (the one it is known by): nodes of its data center
	// connect to it there (prefer_local).
	InternalAddr string `json:",omitempty"`
	// Ordinal is a small number unique among the cluster's nodes (from 1),
	// assigned when the node registers: it tags the node's transaction
	// timestamps (Accord's hybrid logical clock).
	Ordinal int `json:",omitempty"`
}

// MaxOrdinal bounds node ordinals (Accord's clock tag bits).
const MaxOrdinal = 1<<10 - 1

// NextOrdinal returns the smallest ordinal no node in the metadata holds
// (left nodes keep theirs, so their timestamps stay unambiguous, unless
// every ordinal is taken), or 0 if there is none.
func NextOrdinal(nodes map[string]*Node) int {
	used, live := map[int]bool{}, map[int]bool{}
	for _, n := range nodes {
		used[n.Ordinal] = true
		if n.Status != StatusLeft {
			live[n.Ordinal] = true
		}
	}
	for _, taken := range []map[int]bool{used, live} {
		for o := 1; o <= MaxOrdinal; o++ {
			if !taken[o] {
				return o
			}
		}
	}
	return 0
}

// Ring is the token ring (TokenMetadata): each token owns the range
// (previous token, token], and a key's replicas are found by walking the
// ring clockwise from its token.
type Ring struct {
	tokens []int64
	owner  map[int64]*Node
	nodes  map[string]*Node
}

// NewRing builds the read placement: the ring of NORMAL, LEAVING and
// MID_JOIN nodes (a node being replaced, until its replacement reaches
// MID_JOIN).
func NewRing(states []Node) *Ring {
	replaced := map[string]bool{}
	for _, s := range states {
		if s.Status == StatusMidJoin && s.Replaces != "" {
			replaced[s.Replaces] = true
		}
	}
	return ringOf(states, func(s *Node) bool {
		switch s.Status {
		case StatusNormal, StatusLeaving, StatusMidJoin:
			return !replaced[s.HostID]
		}
		return false
	})
}

// NewOldRing builds the placement before the movements in progress: the
// ring of NORMAL, LEAVING and MID_LEAVE nodes.
func NewOldRing(states []Node) *Ring {
	return ringOf(states, func(s *Node) bool {
		switch s.Status {
		case StatusNormal, StatusLeaving, StatusMidLeave:
			return true
		}
		return false
	})
}

// ringOf builds the ring of the nodes owns selects.
func ringOf(states []Node, owns func(*Node) bool) *Ring {
	r := &Ring{owner: map[int64]*Node{}, nodes: map[string]*Node{}}
	for i := range states {
		s := &states[i]
		if !owns(s) {
			continue
		}
		r.nodes[nodeID(s)] = s // a replacement may reuse an address
		for _, t := range s.Tokens {
			if _, dup := r.owner[t]; !dup {
				r.tokens = append(r.tokens, t)
			}
			r.owner[t] = s
		}
	}
	sort.Slice(r.tokens, func(i, j int) bool { return r.tokens[i] < r.tokens[j] })
	return r
}

// NewFutureRing builds the ring as it will be once joining nodes have
// joined and leaving nodes have left (pending ranges).
func NewFutureRing(states []Node) *Ring {
	replaced := map[string]bool{}
	for _, s := range states {
		if (s.Status == StatusJoining || s.Status == StatusMidJoin) && s.Replaces != "" {
			replaced[s.Replaces] = true
		}
	}
	return ringOf(states, func(s *Node) bool {
		switch s.Status {
		case StatusNormal, StatusJoining, StatusMidJoin:
			return !replaced[s.HostID]
		}
		return false
	})
}

// Ranges returns the ring's ranges as (start, end] pairs, the first one
// wrapping around the end of the token space.
func (r *Ring) Ranges() [][2]int64 {
	out := make([][2]int64, len(r.tokens))
	for i, t := range r.tokens {
		prev := r.tokens[(i+len(r.tokens)-1)%len(r.tokens)]
		out[i] = [2]int64{prev, t}
	}
	return out
}

// Empty reports whether no node owns tokens yet.
func (r *Ring) Empty() bool { return len(r.tokens) == 0 }

// Nodes returns the ring's nodes.
func (r *Ring) Nodes() []*Node {
	out := make([]*Node, 0, len(r.nodes))
	for _, n := range r.nodes {
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Addr != out[j].Addr {
			return out[i].Addr < out[j].Addr
		}
		return nodeID(out[i]) < nodeID(out[j])
	})
	return out
}

// firstIndex returns the index of the token owning t.
func (r *Ring) firstIndex(t int64) int {
	i := sort.Search(len(r.tokens), func(i int) bool { return r.tokens[i] >= t })
	if i == len(r.tokens) {
		return 0
	}
	return i
}

// RangeEnd returns the last token of the ring range containing t, and
// whether that range wraps around the end of the token space.
func (r *Ring) RangeEnd(t int64) (end int64, wraps bool) {
	i := sort.Search(len(r.tokens), func(i int) bool { return r.tokens[i] >= t })
	if i == len(r.tokens) {
		return math.MaxInt64, true
	}
	return r.tokens[i], false
}

// Replicas returns the replicas of token t under a keyspace's replication
// options (AbstractReplicationStrategy.calculateNaturalReplicas).
func (r *Ring) Replicas(replication map[string]string, t int64) []*Node {
	if len(r.tokens) == 0 {
		return nil
	}
	var racks map[string]map[string]bool
	if strings.HasSuffix(replication["class"], "NetworkTopologyStrategy") {
		// Racks of the nodes that own tokens: a rack whose nodes own none
		// is never reached, and waiting for it would keep the skipped
		// nodes out.
		racks = map[string]map[string]bool{}
		for _, n := range r.owner {
			if racks[n.DataCenter] == nil {
				racks[n.DataCenter] = map[string]bool{}
			}
			racks[n.DataCenter][n.Rack] = true
		}
	}
	start := r.firstIndex(t)
	return SelectReplicas(replication, racks, func(yield func(*Node) bool) {
		for i := range r.tokens {
			if !yield(r.owner[r.tokens[(start+i)%len(r.tokens)]]) {
				return
			}
		}
	})
}

// SelectReplicas picks the replicas of a range from the owners of the
// tokens its replica walk visits, in ring order from the range's own
// (owners may repeat a node), with a ReplicaSelector.
func SelectReplicas(replication map[string]string, racks map[string]map[string]bool, owners func(yield func(*Node) bool)) []*Node {
	sel := NewReplicaSelector(replication, racks)
	for n := range owners {
		if sel.Add(n) {
			break
		}
	}
	return sel.Result()
}

// ReplicaSelector picks a range's replicas from the owners of the tokens
// of its replica walk, fed one at a time in ring order: the first
// replication_factor nodes, or with NetworkTopologyStrategy, per data
// center, nodes on racks not used yet, then the skipped nodes, racks being
// those of the nodes owning tokens
// (AbstractReplicationStrategy.calculateNaturalReplicas). Its state is the
// replicas taken and the nodes skipped, in order (a handful of nodes): the
// nodes seen, the racks used and the counts follow from them. It can be
// cloned partway, and two selectors under the same replication and racks
// with the same Key pick the same replicas from the same owners.
type ReplicaSelector struct {
	nts     bool
	rf      int
	want    map[string]int
	racks   map[string]map[string]bool
	pending int // data centers (or 1, without NTS) still wanting replicas
	out     []*Node
	skipped []*Node
	dcs     []string // sorted data centers of want, once compared
}

// NewReplicaSelector returns a selector under a keyspace's replication
// options; racks (by data center) are used with NetworkTopologyStrategy.
func NewReplicaSelector(replication map[string]string, racks map[string]map[string]bool) *ReplicaSelector {
	s := &ReplicaSelector{racks: racks}
	class := replication["class"]
	switch {
	case strings.HasSuffix(class, "NetworkTopologyStrategy"):
		s.nts = true
		s.want = map[string]int{}
		for dc, v := range replication {
			if dc == "class" {
				continue
			}
			if n, _ := strconv.Atoi(v); n > 0 {
				s.want[dc] = n
				s.pending++
			}
		}
	case strings.HasSuffix(class, "LocalStrategy"):
	default:
		s.rf, _ = strconv.Atoi(replication["replication_factor"])
		if s.rf > 0 {
			s.pending = 1
		}
	}
	return s
}

// Done reports whether the replicas are complete: later owners change
// nothing.
func (s *ReplicaSelector) Done() bool { return s.pending == 0 }

// nodeID identifies a node in a replica walk: its host id, as a
// replacement may reuse the dead node's address (its address without one,
// in tests).
func nodeID(n *Node) string {
	if n.HostID != "" {
		return n.HostID
	}
	return n.Addr
}

func hasNode(ns []*Node, id string) bool {
	for _, n := range ns {
		if nodeID(n) == id {
			return true
		}
	}
	return false
}

// inDC returns the number of replicas taken in a data center, and of
// their racks, whether rack is one of them.
func (s *ReplicaSelector) inDC(dc, rack string) (have, racks int, used bool) {
	for i, n := range s.out {
		if n.DataCenter != dc {
			continue
		}
		have++
		used = used || n.Rack == rack
		first := true
		for _, o := range s.out[:i] {
			if o.DataCenter == dc && o.Rack == n.Rack {
				first = false
				break
			}
		}
		if first {
			racks++
		}
	}
	return have, racks, used
}

// Add feeds the owner of the walk's next token, and reports Done.
func (s *ReplicaSelector) Add(n *Node) bool {
	if s.pending == 0 || hasNode(s.out, nodeID(n)) || hasNode(s.skipped, nodeID(n)) {
		return s.pending == 0
	}
	if !s.nts {
		s.out = append(s.out, n)
		if len(s.out) == s.rf {
			s.pending = 0
		}
		return s.pending == 0
	}
	dc := n.DataCenter
	have, used, rackUsed := s.inDC(dc, n.Rack)
	if have >= s.want[dc] {
		return false
	}
	if rackUsed && used < len(s.racks[dc]) {
		s.skipped = append(s.skipped, n)
		return false
	}
	s.out = append(s.out, n)
	have++
	if !rackUsed {
		used++
	}
	if used == len(s.racks[dc]) {
		// Every rack is used: the skipped nodes fill the data center.
		k := s.skipped[:0:0]
		for _, o := range s.skipped {
			if o.DataCenter == dc && have < s.want[dc] {
				s.out = append(s.out, o)
				have++
			} else {
				k = append(k, o)
			}
		}
		s.skipped = k
	}
	if have >= s.want[dc] {
		s.pending--
	}
	return s.pending == 0
}

// Result returns the replicas once the walk is over: with fewer racks
// than replicas, the skipped nodes fill the data centers in ring order.
func (s *ReplicaSelector) Result() []*Node {
	out := slices.Clone(s.out)
	for _, o := range s.skipped {
		if have, _, _ := (&ReplicaSelector{out: out}).inDC(o.DataCenter, ""); have < s.want[o.DataCenter] {
			out = append(out, o)
		}
	}
	return out
}

// Clone returns an independent copy.
func (s *ReplicaSelector) Clone() *ReplicaSelector {
	c := *s
	c.out = slices.Clone(s.out)
	c.skipped = slices.Clone(s.skipped)
	return &c
}

// dcsOf returns the data centers a selector compares by: those wanted,
// sorted, or one unnamed without NTS.
func (s *ReplicaSelector) dcsOf() []string {
	if !s.nts {
		return []string{""}
	}
	if s.dcs == nil {
		s.dcs = slices.Sorted(maps.Keys(s.want))
	}
	return s.dcs
}

// pick appends to buf the addresses of nodes of ns in dc (all without
// NTS), and returns it.
func (s *ReplicaSelector) pick(buf []string, ns []*Node, dc string) []string {
	for _, n := range ns {
		if !s.nts || n.DataCenter == dc {
			buf = append(buf, nodeID(n))
		}
	}
	return buf
}

func (s *ReplicaSelector) completeIn(dc string, have int) bool {
	if s.nts {
		return have >= s.want[dc]
	}
	return s.pending == 0
}

// PairState compares two selectors under the same replication, fed the
// same owners in lockstep (their racks may differ), for a search over the
// owners still to come. differ reports that their replicas already differ
// for good: in some data center (or overall, without NTS) both are
// complete with different replicas. same reports that they are in the
// same state: the same owners then give them the same replicas.
func PairState(a, b *ReplicaSelector) (differ, same bool) {
	same = true
	var bufs [4][16]string
	for _, dc := range a.dcsOf() {
		ao := a.pick(bufs[0][:0], a.out, dc)
		bo := b.pick(bufs[1][:0], b.out, dc)
		slices.Sort(ao)
		slices.Sort(bo)
		eq := slices.Equal(ao, bo)
		ac, bc := a.completeIn(dc, len(ao)), b.completeIn(dc, len(bo))
		if ac && bc {
			if !eq {
				return true, false
			}
			continue
		}
		if same && (ac != bc || !eq || !slices.Equal(a.pick(bufs[2][:0], a.skipped, dc), b.pick(bufs[3][:0], b.skipped, dc))) {
			same = false
		}
	}
	return false, same
}

// PairKey names the state of two selectors walked in lockstep (see
// PairState), leaving out what cannot change the outcome: the order of the
// replicas taken (only the set counts, for the replicas and for the walk
// ahead), and the data centers complete on both sides, which agree.
func PairKey(a, b *ReplicaSelector) string {
	var k strings.Builder
	var bufs [4][16]string
	for _, dc := range a.dcsOf() {
		ao := a.pick(bufs[0][:0], a.out, dc)
		bo := b.pick(bufs[1][:0], b.out, dc)
		if a.completeIn(dc, len(ao)) && b.completeIn(dc, len(bo)) {
			continue
		}
		slices.Sort(ao)
		slices.Sort(bo)
		k.WriteString(dc)
		for _, l := range [][]string{ao, a.pick(bufs[2][:0], a.skipped, dc), bo, b.pick(bufs[3][:0], b.skipped, dc)} {
			k.WriteByte(1)
			for _, x := range l {
				k.WriteString(x)
				k.WriteByte(0)
			}
		}
		k.WriteByte(2)
	}
	return k.String()
}

// Key returns the selector's state, apart from its replication and racks:
// the replicas taken and the nodes skipped.
func (s *ReplicaSelector) Key() string {
	var b strings.Builder
	for _, n := range s.out {
		b.WriteString(nodeID(n))
		b.WriteByte(0)
	}
	b.WriteByte(1)
	for _, n := range s.skipped {
		b.WriteString(nodeID(n))
		b.WriteByte(0)
	}
	return b.String()
}

// ReplicationFactor returns the total and per-DC replication factors.
func ReplicationFactor(replication map[string]string) (total int, perDC map[string]int) {
	perDC = map[string]int{}
	if strings.HasSuffix(replication["class"], "NetworkTopologyStrategy") {
		for dc, v := range replication {
			if dc != "class" {
				n, _ := strconv.Atoi(v)
				perDC[dc] = n
				total += n
			}
		}
		return total, perDC
	}
	total, _ = strconv.Atoi(replication["replication_factor"])
	return total, perDC
}

// RandomTokens picks n distinct random tokens (num_tokens without token
// allocation), uniformly over the ring: Murmur3Partitioner's tokens are
// above math.MinInt64, its minimum token, which no node takes.
func RandomTokens(n int) []int64 {
	out := make([]int64, 0, n)
	seen := make(map[int64]bool, n)
	for len(out) < n {
		t := int64(rand.Uint64())
		if t == math.MinInt64 || seen[t] {
			continue
		}
		seen[t] = true
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// ReplicaWalkEnd returns the last token the replica walk of token t visits
// before the replicas are complete, under a keyspace's replication options,
// with NetworkTopologyStrategy's racks those of racks (by data center)
// rather than those of the ring's nodes: ok is false if the walk goes
// round the whole ring. The walk covers the tokens from t's owner
// clockwise to end: the nodes of no other token decide t's replicas.
//
// Adding nodes to a ring never moves the end later, and adding racks to
// racks never moves it earlier: with the ring of the nodes certain to own
// their tokens and the racks of every node that may, it bounds the walk of
// any ring between.
func (r *Ring) ReplicaWalkEnd(replication map[string]string, t int64, racks map[string]map[string]bool) (end int64, ok bool) {
	if len(r.tokens) == 0 {
		return 0, false
	}
	start := r.firstIndex(t)
	at := func(i int) int64 { return r.tokens[(start+i)%len(r.tokens)] }
	class := replication["class"]
	switch {
	case strings.HasSuffix(class, "LocalStrategy"):
		return at(0), true
	case !strings.HasSuffix(class, "NetworkTopologyStrategy"):
		rf, _ := strconv.Atoi(replication["replication_factor"])
		if rf <= 0 {
			return at(0), true
		}
		seen := map[string]bool{}
		for i := 0; i < len(r.tokens); i++ {
			n := r.owner[at(i)]
			if !seen[nodeID(n)] {
				seen[nodeID(n)] = true
				if len(seen) == rf {
					return at(i), true
				}
			}
		}
		return 0, false
	}
	want := map[string]int{}
	for dc, v := range replication {
		if n, _ := strconv.Atoi(v); dc != "class" && n > 0 {
			want[dc] = n
		}
	}
	if len(want) == 0 {
		return at(0), true
	}
	have := map[string]int{}
	usedRacks := map[string]map[string]bool{}
	skipped := map[string]int{}
	seen := map[string]bool{}
	done := 0
	for i := 0; i < len(r.tokens); i++ {
		n := r.owner[at(i)]
		dc := n.DataCenter
		if seen[nodeID(n)] || have[dc] >= want[dc] {
			continue
		}
		seen[nodeID(n)] = true
		if usedRacks[dc] == nil {
			usedRacks[dc] = map[string]bool{}
		}
		if usedRacks[dc][n.Rack] && len(usedRacks[dc]) < len(racks[dc]) {
			skipped[dc]++
			continue
		}
		usedRacks[dc][n.Rack] = true
		have[dc]++
		if len(usedRacks[dc]) >= len(racks[dc]) {
			k := min(skipped[dc], want[dc]-have[dc])
			have[dc] += k
			skipped[dc] -= k
		}
		if have[dc] >= want[dc] {
			if done++; done == len(want) {
				return at(i), true
			}
		}
	}
	return 0, false
}
