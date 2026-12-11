package db

import (
	"fmt"
	"slices"
	"strings"

	"github.com/pbonard/cassandra-room/internal/cql"
	"github.com/pbonard/cassandra-room/internal/types"
)

// Dynamic data masking (CEP-20): a column may carry a mask, a masking
// function partially applied to constant arguments, that replaces its
// values in the results of users without the UNMASK permission.

const maskingDisabled = "Cannot mask columns because dynamic data masking is not enabled. " +
	"You can enable it with the dynamic_data_masking_enabled property on cassandra.yaml"

// ColumnMask is a column's mask (ColumnMask): Function, of the system
// keyspace, called with the column's value and then Args.
type ColumnMask struct {
	Function string
	ArgTypes []string `json:",omitempty"`
	Args     [][]byte `json:",omitempty"` // nil for a null argument
	fn       *scalarFn
}

// resolve returns a copy of m with its function resolved for a column of
// type t; resolve resolves the keyspace's user types in its arguments'
// types.
func (m *ColumnMask) resolve(t *types.Type, resolve func(string) (*types.Type, error)) (*ColumnMask, error) {
	args := []fnArg{{typ: t}}
	for _, at := range m.ArgTypes {
		typ, err := types.ParseWith(at, resolve)
		if err != nil {
			return nil, err
		}
		args = append(args, fnArg{typ: typ})
	}
	fn, err := resolveScalar(m.Function, args, nil)
	if err != nil {
		return nil, err
	}
	if fn == nil || !fn.mask {
		return nil, fmt.Errorf("db: unknown masking function %s", m.Function)
	}
	r := *m
	r.fn = fn
	return &r, nil
}

// apply masks a value.
func (m *ColumnMask) apply(v []byte) ([]byte, error) {
	args := make([][]byte, 1+len(m.Args))
	args[0] = v
	copy(args[1:], m.Args)
	return m.fn.apply(args)
}

// String is the mask as DESCRIBE shows it: system.mask_inner(1, 2).
func (m *ColumnMask) String() string {
	parts := make([]string, len(m.Args))
	for i, a := range m.Args {
		parts[i] = formatCQL(m.fn.args[i+1], a)
	}
	return fmt.Sprintf("%s(%s)", m.fn.name, strings.Join(parts, ", "))
}

func (m *ColumnMask) equal(o *ColumnMask) bool {
	if m == nil || o == nil {
		return m == o
	}
	if m.fn.name != o.fn.name || len(m.Args) != len(o.Args) {
		return false
	}
	for i := range m.Args {
		if (m.Args[i] == nil) != (o.Args[i] == nil) || string(m.Args[i]) != string(o.Args[i]) {
			return false
		}
	}
	return true
}

// rawMaskText is a mask as written (ColumnMask.Raw.toString).
func rawMaskText(raw *cql.ColumnMask) string {
	parts := make([]string, len(raw.Args))
	for i, a := range raw.Args {
		parts[i] = termText(a)
	}
	return fmt.Sprintf("%s(%s)", raw.Function, strings.Join(parts, ", "))
}

func termText(t cql.Term) string {
	switch t := t.(type) {
	case *cql.Literal:
		if t.Kind == types.LitString {
			return "'" + strings.ReplaceAll(t.Text, "'", "''") + "'"
		}
		return t.Text
	case *cql.Null:
		return "null"
	case *cql.Marker:
		return "?"
	case *cql.Cast:
		return "(" + t.Type + ")" + termText(t.Term)
	}
	return fmt.Sprint(t)
}

// prepareMask prepares a column's MASKED WITH clause
// (ColumnMask.Raw.prepare); a nil raw mask is no mask. resolve resolves
// the keyspace's user types. The arguments must be constants (Cassandra
// reads them back from their text, Term.asBytes).
func prepareMask(column string, typ *types.Type, raw *cql.ColumnMask, resolve func(string) (*types.Type, error)) (*ColumnMask, error) {
	if raw == nil {
		return nil, nil
	}
	text := rawMaskText(raw)
	name := strings.ToLower(raw.Function)
	if ks, fn, ok := strings.Cut(name, "."); ok {
		if ks != "system" {
			return nil, invalidf("Unable to find masking function for %s, no declared function matches the signature %s", column, text)
		}
		name = fn
	}
	args := []fnArg{{typ: typ}}
	for _, a := range raw.Args {
		switch a := a.(type) {
		case *cql.Literal:
			args = append(args, fnArg{typ: literalType(a), lit: true})
		case *cql.Cast:
			if !isConstantTerm(a) {
				return nil, invalidf("Invalid argument %s of masking function %s: only constants are supported", termText(a), text)
			}
			t, err := types.ParseWith(a.Type, resolve)
			if err != nil {
				return nil, invalidf("%v", err)
			}
			args = append(args, fnArg{typ: t})
		default:
			if !isConstantTerm(a) {
				return nil, invalidf("Invalid argument %s of masking function %s: only constants are supported", termText(a), text)
			}
			args = append(args, fnArg{}) // null, or a collection, tuple or UDT constant
		}
	}
	if !scalarFunctions[name] {
		return nil, invalidf("Unable to find masking function for %s, no declared function matches the signature %s", column, text)
	}
	fn, err := resolveScalar(name, args, nil)
	if err != nil {
		return nil, err
	}
	if !fn.mask {
		return nil, invalidf("Not-masking function %s cannot be used for masking table columns", text)
	}
	if !fn.ret.Equal(typ) {
		return nil, invalidf("Masking function %s return type is %s. This is different to the type of the masked column %s of type %s. "+
			"Masking functions can only be attached to table columns if they return the same data type as the masked column.", text, fn.ret, column, typ)
	}
	m := &ColumnMask{Function: name, fn: fn}
	vs := newVars(nil)
	for i, a := range raw.Args {
		at := fn.args[i+1]
		m.ArgTypes = append(m.ArgTypes, at.String())
		tt, err := vs.prepareTerm(a, fmt.Sprintf("arg%d", i+1), at)
		if err != nil {
			return nil, err
		}
		v, st, err := tt.bind(&execCtx{})
		if err != nil {
			return nil, err
		}
		if st != vSet {
			v = nil
		}
		m.Args = append(m.Args, v)
	}
	// Arguments the function refuses (a padding of two characters, an
	// unknown hash algorithm) are refused now rather than on each read.
	if sample, err := maskedValue(typ); err == nil && sample != nil {
		if _, err := m.apply(sample); err != nil {
			return nil, invalidf("%v", err)
		}
	}
	return m, nil
}

// isConstantTerm reports whether a term is a constant: a literal, null, or
// a cast, collection, tuple or UDT of constants.
func isConstantTerm(t cql.Term) bool {
	all := func(ts []cql.Term) bool {
		for _, x := range ts {
			if !isConstantTerm(x) {
				return false
			}
		}
		return true
	}
	switch t := t.(type) {
	case *cql.Literal, *cql.Null:
		return true
	case *cql.Cast:
		return isConstantTerm(t.Term)
	case *cql.ListLiteral:
		return all(t.Elems)
	case *cql.SetLiteral:
		return all(t.Elems)
	case *cql.TupleLiteral:
		return all(t.Elems)
	case *cql.MapLiteral:
		return all(t.Keys) && all(t.Values)
	case *cql.UDTLiteral:
		return all(t.Values)
	}
	return false
}

func (t *Table) hasMasks() bool {
	return slices.ContainsFunc(t.AllColumns(), func(c *Column) bool { return c.Mask != nil })
}

// masked reports whether user reads t's masked columns masked: unless
// masking is disabled or the user has UNMASK (a superuser, or anyone
// without an authorizer, has every permission).
func (d *DB) masked(t *Table, user string) bool {
	if !d.opts.DynamicDataMasking || t.virtual != nil || !t.hasMasks() {
		return false
	}
	return d.authorize(user, "UNMASK", "data/"+t.Keyspace+"/"+t.Name) != nil
}

// value is a column's value in a result row, masked if q masks.
func (q *query) value(c *Column, r *rowData) ([]byte, error) {
	v := r.value(c)
	if q.masked && c.Mask != nil {
		return c.Mask.apply(v)
	}
	return v, nil
}

// checkMaskedRestrictions refuses a SELECT restricting masked columns to a
// user with neither UNMASK nor SELECT_MASKED, who could otherwise guess
// their values (SelectStatement.authorize).
func (d *DB) checkMaskedRestrictions(s *selectStmt, user string) error {
	t := s.t
	if d.mayQueryMasked(t, user) {
		return nil
	}
	var names []string
	for _, c := range t.AllColumns() {
		if c.Mask != nil && s.restricts(c) {
			names = append(names, c.Name)
		}
	}
	if len(names) == 0 {
		return nil
	}
	return maskedQueryError(t, user, names)
}

// mayQueryMasked reports whether user may restrict t's masked columns:
// with UNMASK or SELECT_MASKED, or with masking disabled (the values are
// then not masked either).
func (d *DB) mayQueryMasked(t *Table, user string) bool {
	if !d.opts.DynamicDataMasking || t.virtual != nil || !t.hasMasks() || user == "" {
		return true
	}
	resource := "data/" + t.Keyspace + "/" + t.Name
	return d.authorize(user, "UNMASK", resource) == nil || d.authorize(user, "SELECT_MASKED", resource) == nil
}

func maskedQueryError(t *Table, user string, columns []string) error {
	return unauthorizedf("User %s has no UNMASK nor SELECT_MASKED permission on table %s.%s, cannot query masked columns [%s]",
		user, t.Keyspace, t.Name, strings.Join(columns, ", "))
}

// restricts reports whether the WHERE clause restricts c.
func (s *selectStmt) restricts(c *Column) bool {
	w := s.where
	switch c.Kind {
	case PartitionKey:
		if w.token != nil || w.pk[c.Position] != nil {
			return true
		}
	case Clustering:
		if c.Position < len(w.ck) && w.ck[c.Position] != nil {
			return true
		}
	}
	if w.slice != nil && slices.Contains(w.slice.cols, c) {
		return true
	}
	for _, fs := range [][]filter{w.filters, s.partitionFilters} {
		for _, f := range fs {
			if f.col == c || f.tuple != nil && slices.Contains(f.tuple.cols, c) {
				return true
			}
		}
	}
	return false
}
