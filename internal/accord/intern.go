package accord

import "sync"

// The transactions of a node name the same lists of ranges again and
// again: an epoch's synchronisation every table's, a durability round one
// vnode range of one table. Decoded, each record held its own copy (a node
// kept 233,000 copies of one list of 41 ranges, 380 MB): records share one
// list per encoding instead. The lists are never modified in place.
//
// The table is bounded: past maxInterned lists, new ones are not shared (a
// list per epoch's tables and per vnode range: far fewer in practice).
const maxInterned = 1 << 16

var interned struct {
	sync.Mutex
	lists map[string][]Range
}

// lookupRanges returns the shared list for an encoding of ranges, nil if
// there is none yet.
func lookupRanges(enc []byte) []Range {
	interned.Lock()
	defer interned.Unlock()
	return interned.lists[string(enc)]
}

// internRanges returns the shared list for an encoding of ranges, ranges
// itself if it is the first of it (or the table is full).
func internRanges(enc []byte, ranges []Range) []Range {
	interned.Lock()
	defer interned.Unlock()
	if l, ok := interned.lists[string(enc)]; ok {
		return l
	}
	if interned.lists == nil {
		interned.lists = map[string][]Range{}
	}
	if len(interned.lists) < maxInterned {
		interned.lists[string(enc)] = ranges
	}
	return ranges
}
