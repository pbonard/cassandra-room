package accord

// st returns the command store of a key (tests reach into one store).
func (n *Node) st(k Key) *store { return n.s.all[storeIndex(k, len(n.s.all))] }

// cmdStatus returns a transaction's least advanced state over the stores
// holding it (NotDefined if none does).
func (n *Node) cmdStatus(id TxnID) (Status, Timestamp, bool) {
	found := false
	var st Status
	var at Timestamp
	for _, s := range n.s.all {
		s.mu.Lock()
		if c := s.cmds[id]; c != nil {
			if !found || c.Status < st {
				st, at = c.Status, c.ExecuteAt
			}
			found = true
		}
		s.mu.Unlock()
	}
	return st, at, found
}

// durableEverywhere reports whether every store holding a transaction has
// it durable.
func (n *Node) durableEverywhere(id TxnID) bool {
	held := false
	for _, s := range n.s.all {
		s.mu.Lock()
		c := s.cmds[id]
		d := c == nil || c.Durable
		held = held || c != nil
		s.mu.Unlock()
		if !d {
			return false
		}
	}
	return held
}

// cmdCount returns the number of transactions the node holds.
func (n *Node) cmdCount() int {
	ids := map[TxnID]bool{}
	for _, s := range n.s.all {
		s.mu.Lock()
		for id := range s.cmds {
			ids[id] = true
		}
		s.mu.Unlock()
	}
	return len(ids)
}
