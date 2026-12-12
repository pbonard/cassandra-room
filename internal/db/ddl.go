package db

import (
	"errors"
	"maps"
	"slices"
	"sort"

	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/datastax/go-cassandra-native-protocol/primitive"
	"github.com/pbonard/cassandra-room/internal/cql"
	"github.com/pbonard/cassandra-room/internal/storage/lsm"
	"github.com/pbonard/cassandra-room/internal/types"
)

// ddlStmt is a schema statement (AlterSchemaStatement). It is checked
// against the schema when executed, not when prepared, as Cassandra does.
type ddlStmt struct {
	raw     cql.Statement
	session string
}

func (d *DB) prepareDDL(session string, st cql.Statement) (*ddlStmt, error) {
	switch s := st.(type) {
	case *cql.CreateTable:
		if _, err := keyspaceOf(s.Keyspace, session); err != nil {
			return nil, err
		}
		for _, c := range s.Columns {
			if c.Mask != nil && !d.opts.DynamicDataMasking {
				return nil, invalidf("%s", maskingDisabled)
			}
		}
	case *cql.AlterTable:
		if _, err := keyspaceOf(s.Keyspace, session); err != nil {
			return nil, err
		}
		// Masks can be dropped, not created, while masking is disabled.
		masks := s.Alter != nil && s.Alter.Mask != nil
		for _, c := range s.Add {
			masks = masks || c.Mask != nil
		}
		if masks && !d.opts.DynamicDataMasking {
			return nil, invalidf("%s", maskingDisabled)
		}
	case *cql.DropTable:
		if _, err := keyspaceOf(s.Keyspace, session); err != nil {
			return nil, err
		}
	case *cql.Truncate:
		if _, err := keyspaceOf(s.Keyspace, session); err != nil {
			return nil, err
		}
	case *cql.CreateType:
		if _, err := keyspaceOf(s.Keyspace, session); err != nil {
			return nil, err
		}
	case *cql.AlterType:
		if _, err := keyspaceOf(s.Keyspace, session); err != nil {
			return nil, err
		}
	case *cql.DropType:
		if _, err := keyspaceOf(s.Keyspace, session); err != nil {
			return nil, err
		}
	case *cql.CreateKeyspace, *cql.AlterKeyspace, *cql.DropKeyspace:
	default:
		return nil, invalidf("unsupported statement %T", st)
	}
	return &ddlStmt{raw: st, session: session}, nil
}

const keyspaceNameLength = 48

func schemaChange(change primitive.SchemaChangeType, ks, table string) *message.SchemaChangeResult {
	r := &message.SchemaChangeResult{ChangeType: change, Target: primitive.SchemaChangeTargetKeyspace, Keyspace: ks}
	if table != "" {
		r.Target, r.Object = primitive.SchemaChangeTargetTable, table
	}
	return r
}

func (s *ddlStmt) execute(e *execCtx) (message.Message, error) {
	return e.d.change("SCHEMA_CHANGE", func(next *Schema) (message.Message, bool, error) { return s.plan(e, next) })
}

// plan applies the statement to next, a copy of the cluster metadata
// (a transformation): it has no side effects, which installing the new
// metadata performs (creating and dropping storage, building indexes).
// changed is false for a no-op (IF [NOT] EXISTS).
func (s *ddlStmt) plan(e *execCtx, next *Schema) (res message.Message, changed bool, err error) {
	cur := next
	switch st := s.raw.(type) {
	case *cql.CreateKeyspace:
		if !validName(st.Keyspace) || len(st.Keyspace) > keyspaceNameLength {
			return nil, false, invalidf("Keyspace name must not be empty, more than %d characters long, or contain non-alphanumeric-underscore characters (got \"%s\")", keyspaceNameLength, st.Keyspace)
		}
		if _, ok := cur.Keyspaces[st.Keyspace]; ok {
			if st.IfNotExists {
				return &message.VoidResult{}, false, nil
			}
			return nil, false, alreadyExists(st.Keyspace, "")
		}
		repl, durable, err := replication(st.Properties)
		if err != nil {
			return nil, false, err
		}
		expandReplicationFactor(repl, e.d.dataCenters(cur))
		next.Keyspaces[st.Keyspace] = &Keyspace{Name: st.Keyspace, Replication: repl, DurableWrites: durable, Tables: map[string]*Table{}}
		if err := createKeyspaceConflict(next, st.Keyspace); err != nil {
			return nil, false, err
		}
		res = schemaChange(primitive.SchemaChangeTypeCreated, st.Keyspace, "")
	case *cql.AlterKeyspace:
		k, ok := cur.Keyspaces[st.Keyspace]
		if !ok {
			if st.IfExists {
				return &message.VoidResult{}, false, nil
			}
			return nil, false, invalidf("Keyspace '%s' doesn't exist", st.Keyspace)
		}
		if k.virtual {
			return nil, false, unauthorizedf("%s keyspace is not user-modifiable", st.Keyspace)
		}
		nk := *k
		for _, p := range st.Properties {
			switch p.Name {
			case "replication":
				repl, _, err := replication([]cql.Property{p})
				if err != nil {
					return nil, false, err
				}
				expandReplicationFactor(repl, e.d.dataCenters(cur))
				nk.Replication = repl
			case "durable_writes":
				v, err := stringProperty(p)
				if err != nil {
					return nil, false, err
				}
				nk.DurableWrites = v != "false"
			default:
				return nil, false, syntaxf("Unknown property '%s'", p.Name)
			}
		}
		// next is the metadata being changed (cur names the same): the
		// old replication is checked before the keyspace is replaced.
		moved := !maps.Equal(k.Replication, nk.Replication)
		if moved {
			if err := replicationChangeConflict(next, st.Keyspace); err != nil {
				return nil, false, err
			}
		}
		next.Keyspaces[st.Keyspace] = &nk
		if moved {
			if err := replicationChangeConflict(next, st.Keyspace); err != nil {
				return nil, false, err
			}
		}
		res = schemaChange(primitive.SchemaChangeTypeUpdated, st.Keyspace, "")
	case *cql.DropKeyspace:
		k, ok := cur.Keyspaces[st.Keyspace]
		if !ok {
			if st.IfExists {
				return &message.VoidResult{}, false, nil
			}
			return nil, false, invalidf("Keyspace '%s' doesn't exist", st.Keyspace)
		}
		if k.virtual {
			return nil, false, unauthorizedf("%s keyspace is not user-modifiable", st.Keyspace)
		}
		delete(next.Keyspaces, st.Keyspace)
		res = schemaChange(primitive.SchemaChangeTypeDropped, st.Keyspace, "")
	case *cql.CreateTable:
		ksName, _ := keyspaceOf(st.Keyspace, s.session)
		k, ok := cur.Keyspaces[ksName]
		if !ok {
			return nil, false, invalidf("Keyspace '%s' doesn't exist", ksName)
		}
		if k.virtual {
			return nil, false, unauthorizedf("%s keyspace is not user-modifiable", ksName)
		}
		if _, ok := k.Tables[st.Table]; ok {
			if st.IfNotExists {
				return &message.VoidResult{}, false, nil
			}
			return nil, false, alreadyExists(ksName, st.Table)
		}
		t, err := newTable(k, st)
		if err != nil {
			return nil, false, err
		}
		copy(t.ID[:], newTimeUUID(e.now))
		t.Storage = next.newStorageID()
		next.Keyspaces[ksName].Tables[st.Table] = t
		res = schemaChange(primitive.SchemaChangeTypeCreated, ksName, st.Table)
	case *cql.AlterTable:
		ksName, _ := keyspaceOf(st.Keyspace, s.session)
		t, err := cur.table(ksName, st.Table)
		if err != nil {
			if st.IfExists {
				return &message.VoidResult{}, false, nil
			}
			return nil, false, err
		}
		if t.virtual != nil {
			return nil, false, unauthorizedf("%s keyspace is not user-modifiable", ksName)
		}
		nt, err := alterTable(cur.Keyspaces[ksName], t, st)
		if err != nil {
			return nil, false, err
		}
		if nt == nil {
			return &message.VoidResult{}, false, nil
		}
		next.Keyspaces[ksName].Tables[st.Table] = nt
		res = schemaChange(primitive.SchemaChangeTypeUpdated, ksName, st.Table)
	case *cql.DropTable:
		ksName, _ := keyspaceOf(st.Keyspace, s.session)
		t, err := cur.table(ksName, st.Table)
		if err != nil {
			if st.IfExists {
				return &message.VoidResult{}, false, nil
			}
			return nil, false, err
		}
		if t.virtual != nil {
			return nil, false, unauthorizedf("%s keyspace is not user-modifiable", ksName)
		}
		delete(next.Keyspaces[ksName].Tables, st.Table)
		res = schemaChange(primitive.SchemaChangeTypeDropped, ksName, st.Table)
	case *cql.Truncate:
		ksName, _ := keyspaceOf(st.Keyspace, s.session)
		t, err := cur.table(ksName, st.Table)
		if err != nil {
			return nil, false, err
		}
		if t.virtual != nil {
			return nil, false, invalidf("Cannot truncate virtual table %s.%s", ksName, st.Table)
		}
		// Truncation switches the table to new, empty storage.
		nt := *t
		nt.Storage = next.newStorageID()
		nt.index()
		next.Keyspaces[ksName].Tables[st.Table] = &nt
		res = &message.VoidResult{}
	case *cql.CreateType, *cql.AlterType, *cql.DropType:
		if res, err = s.typeChange(next); err != nil {
			return nil, false, err
		}
		if res == nil {
			return &message.VoidResult{}, false, nil
		}
	}
	return res, true, nil
}

func unauthorizedf(format string, args ...any) error {
	e := invalidf(format, args...).(*requestError)
	e.kind = errUnauthorized
	return e
}

// dropStorage drops tables' storage once no statement uses it.
func (d *DB) dropStorage(ids ...lsm.TableID) error {
	d.tableMu.Lock()
	defer d.tableMu.Unlock()
	for _, id := range ids {
		if err := d.engine.DropTable(id); err != nil && !errors.Is(err, lsm.ErrUnknownTable) {
			return err
		}
	}
	return nil
}

// alterTable applies ALTER TABLE to a copy of t (AlterTableStatement). It
// returns nil when the statement changes nothing.
func alterTable(k *Keyspace, t *Table, st *cql.AlterTable) (*Table, error) {
	nt := *t
	nt.PartitionKey = cloneColumns(t.PartitionKey)
	nt.Clustering = cloneColumns(t.Clustering)
	nt.Columns = cloneColumns(t.Columns)
	nt.Params.Compaction = maps.Clone(t.Params.Compaction)
	nt.Params.Compression = maps.Clone(t.Params.Compression)
	nt.Params.Caching = maps.Clone(t.Params.Caching)
	nt.index()
	// changed is false when IF [NOT] EXISTS skipped every column: the
	// statement changes nothing
	changed := st.Alter != nil || len(st.Properties) > 0
	for _, def := range st.Add {
		if nt.byName[def.Name] != nil {
			if st.AddIfNotExists {
				continue
			}
			return nil, invalidf("Column with name '%s' already exists", def.Name)
		}
		changed = true
		typ, err := types.ParseWith(def.Type, k.resolve)
		if err != nil {
			return nil, invalidf("%v", err)
		}
		if err := supportedColumnType(typ, def.Name); err != nil {
			return nil, err
		}
		kind := Regular
		if def.Static {
			if len(nt.Clustering) == 0 {
				return nil, invalidf("Static columns are only useful (and thus allowed) if the table has at least one clustering column")
			}
			kind = Static
		}
		mask, err := prepareMask(def.Name, typ, def.Mask, k.resolve)
		if err != nil {
			return nil, err
		}
		nt.Columns = append(nt.Columns, &Column{Name: def.Name, Type: typ, Kind: kind, Position: -1, ID: nt.NextColumnID, Mask: mask})
		nt.NextColumnID++
		nt.index()
	}
	for _, name := range st.Drop {
		c := nt.byName[name]
		if c == nil {
			if st.DropIfExists {
				continue
			}
			return nil, invalidf("Column %s was not found in table %s", name, t.Name)
		}
		if c.Kind == PartitionKey || c.Kind == Clustering {
			return nil, invalidf("Cannot drop PRIMARY KEY column %s", name)
		}
		// Dropped columns' cells are ignored from now on: a re-added column
		// gets a new id.
		nt.Columns = slices.DeleteFunc(nt.Columns, func(x *Column) bool { return x.Name == name })
		nt.index()
		changed = true
	}
	for _, rn := range st.Rename {
		c := nt.byName[rn[0]]
		if c == nil {
			if st.RenameIfExists {
				continue
			}
			return nil, invalidf("Column %s was not found in table %s", rn[0], t.Name)
		}
		if c.Kind != PartitionKey && c.Kind != Clustering {
			return nil, invalidf("Cannot rename non PRIMARY KEY column %s", rn[0])
		}
		if nt.byName[rn[1]] != nil {
			return nil, invalidf("Cannot rename column %s to %s in table '%s'; another column with that name already exists", rn[0], rn[1], t.Name)
		}
		c.Name = rn[1]
		nt.index()
		changed = true
	}
	if !changed {
		return nil, nil
	}
	if a := st.Alter; a != nil {
		c := nt.byName[a.Name]
		if c == nil {
			if !a.IfExists {
				return nil, invalidf("Column with name '%s' doesn't exist on table '%s'", a.Name, t.Name)
			}
			return nil, nil
		}
		mask, err := prepareMask(c.Name, c.Type, a.Mask, k.resolve)
		if err != nil {
			return nil, err
		}
		if mask.equal(c.Mask) {
			return nil, nil // the same mask: no change
		}
		c.Mask = mask
	}
	if len(st.Properties) > 0 {
		if err := applyTableProperties(&nt.Params, st.Properties); err != nil {
			return nil, err
		}
	}
	sort.SliceStable(nt.Columns, func(i, j int) bool { return nt.Columns[i].Name < nt.Columns[j].Name })
	if err := checkCounters(&nt); err != nil {
		return nil, err
	}
	nt.index()
	return &nt, nil
}

func cloneColumns(cs []*Column) []*Column {
	out := make([]*Column, len(cs))
	for i, c := range cs {
		cc := *c
		out[i] = &cc
	}
	return out
}

// typeChange applies CREATE, ALTER or DROP TYPE to next
// (CreateTypeStatement, AlterTypeStatement, DropTypeStatement). It returns
// nil when IF [NOT] EXISTS makes it a no-op.
func (s *ddlStmt) typeChange(next *Schema) (message.Message, error) {
	var ksName, name string
	switch st := s.raw.(type) {
	case *cql.CreateType:
		ksName, name = st.Keyspace, st.Name
	case *cql.AlterType:
		ksName, name = st.Keyspace, st.Name
	case *cql.DropType:
		ksName, name = st.Keyspace, st.Name
	}
	ksName, _ = keyspaceOf(ksName, s.session)
	k0, ok := next.Keyspaces[ksName]
	if !ok {
		return nil, invalidf("Keyspace '%s' doesn't exist", ksName)
	}
	if k0.virtual {
		return nil, unauthorizedf("%s keyspace is not user-modifiable", ksName)
	}
	k := *k0
	k.UserTypes = slices.Clone(k0.UserTypes)
	idx := slices.IndexFunc(k.UserTypes, func(u UserType) bool { return u.Name == name })
	var change primitive.SchemaChangeType
	switch st := s.raw.(type) {
	case *cql.CreateType:
		if idx >= 0 {
			if st.IfNotExists {
				return nil, nil
			}
			return nil, invalidf("A user type with name '%s' already exists", name)
		}
		if !validName(name) {
			return nil, invalidf("Type name must not be empty, more than 222 characters long, or contain non-alphanumeric-underscore characters (got \"%s\")", name)
		}
		if _, err := types.Parse(name); err == nil {
			return nil, invalidf("Type name '%s' is reserved", name)
		}
		u := UserType{Name: name}
		for _, f := range st.Fields {
			if slices.Contains(u.Fields, f.Name) {
				return nil, invalidf("Duplicate field name '%s' in type '%s'", f.Name, name)
			}
			u.Fields = append(u.Fields, f.Name)
			u.FieldTypes = append(u.FieldTypes, f.Type)
		}
		k.UserTypes = append(k.UserTypes, u)
		change = primitive.SchemaChangeTypeCreated
	case *cql.AlterType:
		if idx < 0 {
			if st.IfExists {
				return nil, nil
			}
			return nil, invalidf("No user type named '%s' exists.", name)
		}
		u := k.UserTypes[idx]
		u.Fields, u.FieldTypes = slices.Clone(u.Fields), slices.Clone(u.FieldTypes)
		for _, f := range st.Add {
			if slices.Contains(u.Fields, f.Name) {
				return nil, invalidf("Cannot add new field %s to type %s.%s: a field with name %s already exists", f.Name, ksName, name, f.Name)
			}
			u.Fields = append(u.Fields, f.Name)
			u.FieldTypes = append(u.FieldTypes, f.Type)
		}
		for _, rn := range st.Rename {
			i := slices.Index(u.Fields, rn[0])
			if i < 0 {
				return nil, invalidf("Unknown field %s in user type %s", rn[0], name)
			}
			u.Fields[i] = rn[1]
		}
		k.UserTypes[idx] = u
		change = primitive.SchemaChangeTypeUpdated
	case *cql.DropType:
		if idx < 0 {
			if st.IfExists {
				return nil, nil
			}
			return nil, invalidf("Type '%s.%s' doesn't exist", ksName, name)
		}
		for _, t := range k0.Tables {
			for _, c := range t.AllColumns() {
				if referencesType(c.Type, name) {
					return nil, invalidf("Cannot drop user type %s.%s as it is still used by table %s", ksName, name, t.Name)
				}
			}
		}
		for _, u := range k0.types {
			if u.Name != name && referencesType(u, name) {
				return nil, invalidf("Cannot drop user type %s.%s as it is still used by user type %s", ksName, name, u.Name)
			}
		}
		k.UserTypes = slices.Delete(k.UserTypes, idx, idx+1)
		change = primitive.SchemaChangeTypeDropped
	}
	if err := k.buildTypes(); err != nil {
		return nil, err
	}
	for _, u := range k.types {
		for _, f := range u.Elems {
			if f.Kind == types.Counter {
				return nil, invalidf("A user type cannot contain counters")
			}
		}
	}
	// Tables hold copies of the types they use: rebuild them.
	k.Tables = map[string]*Table{}
	for tn, t := range k0.Tables {
		b, err := marshalTable(t)
		if err != nil {
			return nil, err
		}
		nt, err := unmarshalTable(b, k.resolve)
		if err != nil {
			return nil, err
		}
		k.Tables[tn] = nt
	}
	next.Keyspaces[ksName] = &k
	return &message.SchemaChangeResult{ChangeType: change, Target: primitive.SchemaChangeTargetType, Keyspace: ksName, Object: name}, nil
}

func referencesType(t *types.Type, name string) bool {
	if t.Kind == types.UDT && t.Name == name {
		return true
	}
	return slices.ContainsFunc(t.Elems, func(e *types.Type) bool { return referencesType(e, name) })
}

func (s *Schema) newStorageID() lsm.TableID {
	id := lsm.TableID(s.NextStorageID)
	s.NextStorageID++
	return id
}

// storageIDs are the storage tables of a table.
func (t *Table) storageIDs() []lsm.TableID { return []lsm.TableID{t.Storage} }
