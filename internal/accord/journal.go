package accord

import (
	"sync"
)

// Journal makes a node's command state durable (Cassandra's AccordJournal):
// every change is appended before the node answers the request that caused
// it, and replayed when the node restarts.
type Journal interface {
	// Append records a command's state, replacing earlier records of it.
	Append(c *Command) error
	// Load returns the latest record of every command.
	Load() ([]*Command, error)
	// Compact rewrites the journal with the given commands only.
	Compact(cs []*Command) error
	// Delete forgets a command.
	Delete(id TxnID) error
}

// MemJournal is an in-memory journal (for tests: it survives a node being
// recreated from it).
type MemJournal struct {
	mu   sync.Mutex
	cmds map[TxnID][]byte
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
	return j.AppendBatch([]Record{{ID: c.ID, Data: encodeCommand(c)}})
}

// AppendBatch records several commands' states (nil Data forgets one).
func (j *MemJournal) AppendBatch(recs []Record) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.fail != nil {
		return j.fail
	}
	if j.cmds == nil {
		j.cmds = map[TxnID][]byte{}
	}
	for _, r := range recs {
		if r.Data == nil {
			delete(j.cmds, r.ID)
		} else {
			j.cmds[r.ID] = r.Data
		}
		j.n++
	}
	return nil
}

func (j *MemJournal) Delete(id TxnID) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.cmds, id)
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
