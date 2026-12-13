package accord

import (
	"sync"
)

// Journal makes a node's command state durable (Cassandra's AccordJournal):
// every change is appended before the node answers the request that caused
// it, and replayed when the node restarts.
type Journal interface {
	// Append records a command's state (in its command store, c.Store),
	// replacing earlier records of it.
	Append(c *Command) error
	// Load returns the latest record of every command.
	Load() ([]*Command, error)
	// Compact rewrites the journal with the given commands only.
	Compact(cs []*Command) error
	// Delete forgets a command of a command store.
	Delete(store int, id TxnID) error
}

// SelfCompacting is a journal that keeps itself compact (dropping the
// records replaced or deleted on its own): the stores never rewrite it
// through Compact, which would read every command back into memory.
type SelfCompacting interface {
	KeepsItselfCompact()
}

// MemJournal is an in-memory journal (for tests: it survives a node being
// recreated from it).
type MemJournal struct {
	mu   sync.Mutex
	cmds map[recKey][]byte
	n    int
	// fail, if set, fails every write (for tests).
	fail error
}

// SetFail makes every later write fail with err (nil: succeed again).
func (j *MemJournal) SetFail(err error) {
	j.mu.Lock()
	j.fail = err
	j.mu.Unlock()
}

func (j *MemJournal) Append(c *Command) error {
	return j.AppendBatch([]Record{{ID: c.ID, Store: c.Store, Data: encodeCommand(c)}})
}

// AppendBatch records several commands' states (nil Data forgets one).
func (j *MemJournal) AppendBatch(recs []Record) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.fail != nil {
		return j.fail
	}
	if j.cmds == nil {
		j.cmds = map[recKey][]byte{}
	}
	for _, r := range recs {
		k := recKey{r.Store, r.ID}
		if r.Data == nil {
			delete(j.cmds, k)
		} else {
			j.cmds[k] = r.Data
		}
		j.n++
	}
	return nil
}

func (j *MemJournal) Delete(store int, id TxnID) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.cmds, recKey{store, id})
	return nil
}

func (j *MemJournal) Load() ([]*Command, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	var out []*Command
	for _, b := range j.cmds {
		c, err := decodeCommand(b)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, nil
}

func (j *MemJournal) Compact(cs []*Command) error {
	j.mu.Lock()
	j.cmds = nil
	j.mu.Unlock()
	for _, c := range cs {
		if err := j.Append(c); err != nil {
			return err
		}
	}
	return nil
}

// CommandLoader is a journal that reads a command's record back on its own
// and streams every record: a node can then keep only part of its commands'
// state in memory (Config.CacheBytes), loading the rest when needed, and
// replay a long journal without holding all of it decoded at once
// (AccordJournal.loadCommand, the replay of AccordCommandStore).
type CommandLoader interface {
	// LoadCommand returns a command's latest record in a command store, nil
	// if it has none.
	LoadCommand(store int, id TxnID) (*Command, error)
	// LoadEach calls f with the latest record of every command, one at a
	// time, each decoded anew: f may keep it.
	LoadEach(f func(*Command) error) error
}

func (j *MemJournal) LoadCommand(store int, id TxnID) (*Command, error) {
	j.mu.Lock()
	b, ok := j.cmds[recKey{store, id}]
	j.mu.Unlock()
	if !ok {
		return nil, nil
	}
	c, err := decodeCommand(b)
	if err != nil {
		return nil, err
	}
	c.Store = store
	return c, nil
}

func (j *MemJournal) LoadEach(f func(*Command) error) error {
	j.mu.Lock()
	recs := make(map[recKey][]byte, len(j.cmds))
	for k, b := range j.cmds {
		recs[k] = b
	}
	j.mu.Unlock()
	for k, b := range recs {
		c, err := decodeCommand(b)
		if err != nil {
			return err
		}
		c.Store = k.store
		if err := f(c); err != nil {
			return err
		}
	}
	return nil
}
