package lsm

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"math/big"
	"math/bits"
)

// TokenRange is a range of tokens, both ends inclusive, so the whole ring
// is {0, math.MaxUint64}.
type TokenRange struct{ First, Last uint64 }

// FullRing is every token.
var FullRing = TokenRange{0, math.MaxUint64}

// size returns the number of tokens in the range, or 0 for the full ring
// (2^64).
func (r TokenRange) size() uint64 { return r.Last - r.First + 1 }

// Bounds returns the key bounds [lower, upper) of the range's rows, nil
// for open ends.
func (r TokenRange) Bounds() (lower, upper []byte) {
	if r.First > 0 {
		lower = tokenKey(r.First)
	}
	if r.Last < math.MaxUint64 {
		upper = tokenKey(r.Last + 1)
	}
	return lower, upper
}

// Hash is a 256-bit digest.
type Hash [32]byte

func (h *Hash) xor(o *Hash) {
	for i := range h {
		h[i] ^= o[i]
	}
}

// MerkleTree is a hash tree of a table's rows over a token range, split into
// 2^Depth equal leaves: the perfect tree of Cassandra's MerkleTree, which
// Cassandra's trees of the same depth can always be compared against. As in
// Cassandra, every row (Cassandra: partition) is hashed with a 256-bit
// digest (Cassandra concatenates two murmur3_128; the engine uses
// SHA-256), a leaf is the XOR of its rows' digests, and an inner node the
// XOR of its children. Two replicas compare trees and stream only the
// ranges whose leaves differ.
type MerkleTree struct {
	Range TokenRange
	Depth int
	// Leaves hold one hash per leaf, of the rows whose token falls in it.
	Leaves []Hash
}

// maxMerkleDepth bounds a tree to a million leaves.
const maxMerkleDepth = 20

// MerkleTree computes the tree of the table's rows in r, as of the call.
// Rows are hashed as reads see them after purging what gc_grace_seconds
// allows, so a replica that has already purged a deletion agrees with one
// that has not (Cassandra's validation compaction also purges).
func (t *Table) MerkleTree(r TokenRange, depth int) (*MerkleTree, error) {
	if err := checkTreeArgs(r, depth); err != nil {
		return nil, err
	}
	sn, err := t.NewSnapshot()
	if err != nil {
		return nil, err
	}
	defer sn.Close()
	lower, upper := r.Bounds()
	it, err := sn.NewIter(lower, upper)
	if err != nil {
		return nil, err
	}
	defer it.Close()
	return t.merkleTree(it, r, depth, true, nil)
}

// merkleTree hashes the iterator's rows in r. Without purge, no deletion is
// purged (only_purge_repaired_tombstones, for data not repaired).
//
// With part set, the iterator reads only those sstables (a pending set):
// a deletion is then purged only if no other sstable or memtable of the
// table holds data it may shadow, as a compaction of them would decide.
// Otherwise the iterator reads everything, whose merge already dropped what
// deletions shadow.
func (t *Table) merkleTree(it *Iterator, r TokenRange, depth int, purge bool, part map[uint64]bool) (*MerkleTree, error) {
	n := uint64(1) << depth
	m := &MerkleTree{Range: r, Depth: depth, Leaves: make([]Hash, n)}
	purger, _ := t.e.merger.(Purger)
	nowSec := t.e.opts.Now().Unix()
	gcBefore := t.o().gcBefore(nowSec)
	if !purge {
		gcBefore = math.MinInt64
	}
	maxPurgeable := func([]byte, int64, int64) (int64, error) { return math.MaxInt64, nil }
	maxPurgeableRange := func([]byte, []byte, int64, int64) (int64, error) { return math.MaxInt64, nil }
	if part != nil {
		lookup := &purgeLookup{e: t.e, t: t, inputs: part}
		defer lookup.close()
		maxPurgeable, maxPurgeableRange = lookup.maxPurgeable, lookup.maxPurgeableRange
	}
	// The table's row filter too (rows shadowed by partition and range
	// deletions, and those deletions once purgeable), as a validation
	// compaction runs the compaction iterator: replicas that compacted
	// and replicas that did not then hash the same.
	var filter RowFilter
	var env *FilterEnv
	if t.o().RowFilter != nil {
		filter = t.o().RowFilter()
		env = &FilterEnv{NowSec: nowSec, GCBefore: gcBefore,
			MaxPurgeable: maxPurgeableRange}
	}
	var buf, msg []byte
	for ok := it.First(); ok; ok = it.Next() {
		v := it.Value()
		if purger != nil {
			key := it.Key()
			out, _, _, empty, _, err := purger.PurgeAndSummarize(buf[:0], v, nowSec, gcBefore, func(minTS, maxTS int64) (int64, error) {
				return maxPurgeable(key, minTS, maxTS)
			}, nil)
			if err != nil {
				return nil, err
			}
			if empty {
				continue
			}
			buf, v = out, out
		}
		if filter != nil {
			out, drop, err := filter.Filter(it.Key(), v, env)
			if err != nil {
				return nil, err
			}
			if drop {
				continue
			}
			if out != nil {
				v = out
			}
		}
		// The row's digest covers its key and its (purged) value, each
		// length-prefixed.
		msg = binary.AppendUvarint(msg[:0], uint64(len(it.Key())))
		msg = append(msg, it.Key()...)
		msg = binary.AppendUvarint(msg, uint64(len(v)))
		msg = append(msg, v...)
		d := Hash(sha256.Sum256(msg))
		m.Leaves[m.leafOf(keyToken(it.Key()))].xor(&d)
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	return m, nil
}

// leafOf returns the leaf holding token tok: floor((tok-First)·n/size).
func (m *MerkleTree) leafOf(tok uint64) uint64 {
	hi, lo := bits.Mul64(tok-m.Range.First, uint64(len(m.Leaves)))
	if size := m.Range.size(); size != 0 {
		q, _ := bits.Div64(hi, lo, size)
		return q
	}
	return hi // size 2^64
}

// leafRange returns the tokens of leaf i: those whose leafOf is i.
func (m *MerkleTree) leafRange(i int) TokenRange {
	start := func(i int) *big.Int {
		// First + ceil(i·size/n)
		size := new(big.Int).SetUint64(m.Range.size())
		if m.Range.size() == 0 {
			size.Lsh(big.NewInt(1), 64)
		}
		x := new(big.Int).Mul(size, big.NewInt(int64(i)))
		n := big.NewInt(int64(len(m.Leaves)))
		x.Add(x, new(big.Int).Sub(n, big.NewInt(1)))
		x.Quo(x, n)
		return x.Add(x, new(big.Int).SetUint64(m.Range.First))
	}
	first, next := start(i), start(i+1)
	return TokenRange{First: first.Uint64(), Last: next.Sub(next, big.NewInt(1)).Uint64()}
}

// Root returns the tree's root hash. Inner nodes are the XOR of their
// children, as in Cassandra, so the root is the XOR of all leaves.
func (m *MerkleTree) Root() Hash {
	var root Hash
	for i := range m.Leaves {
		root.xor(&m.Leaves[i])
	}
	return root
}

// Diff returns the token ranges where the trees differ, adjacent leaves
// merged: the ranges repair streams in both directions. The trees must
// cover the same range at the same depth.
func (m *MerkleTree) Diff(o *MerkleTree) ([]TokenRange, error) {
	if m.Range != o.Range || m.Depth != o.Depth || len(m.Leaves) != len(o.Leaves) {
		return nil, errors.New("lsm: merkle trees of different shapes")
	}
	var out []TokenRange
	for i := range m.Leaves {
		if m.Leaves[i] == o.Leaves[i] {
			continue
		}
		r := m.leafRange(i)
		if n := len(out); n > 0 && out[n-1].Last+1 == r.First {
			out[n-1].Last = r.Last
			continue
		}
		out = append(out, r)
	}
	return out, nil
}
