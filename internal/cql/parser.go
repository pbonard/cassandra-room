package cql

import (
	"fmt"
	"strings"

	"github.com/pbonard/cassandra-room/internal/types"
)

// Parse parses one statement, with optional trailing semicolons.
func Parse(query string) (*Parsed, error) {
	toks, err := lex(query)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks, src: query}
	st, err := p.statement()
	if err != nil {
		return nil, err
	}
	for p.punct(";") {
	}
	if p.peek().kind != tEOF {
		return nil, p.errorf("extraneous input '%s'", p.peekText())
	}
	return &Parsed{Statement: st, Markers: p.markers}, nil
}

type parser struct {
	toks    []token
	i       int
	src     string
	markers []string
	// txnVars are the LET names of the transaction being parsed.
	txnVars map[string]bool
}

func (p *parser) peek() token { return p.toks[p.i] }
func (p *parser) peekAt(n int) token {
	if p.i+n < len(p.toks) {
		return p.toks[p.i+n]
	}
	return p.toks[len(p.toks)-1]
}
func (p *parser) next() token {
	t := p.toks[p.i]
	if t.kind != tEOF {
		p.i++
	}
	return t
}

func (p *parser) peekText() string {
	t := p.peek()
	if t.kind == tEOF {
		return "<EOF>"
	}
	return p.src[t.pos:min(len(p.src), t.pos+max(len(t.text), 1))]
}

func (p *parser) errorf(format string, args ...any) error {
	return &SyntaxError{Pos: p.peek().pos, Msg: fmt.Sprintf(format, args...)}
}

// isWord reports whether the next token is the (unquoted) keyword w.
func (p *parser) isWord(w string) bool {
	t := p.peek()
	return t.kind == tIdent && t.text == w
}

func (p *parser) isWordAt(n int, w string) bool {
	t := p.peekAt(n)
	return t.kind == tIdent && t.text == w
}

// word consumes the keyword w if it is next.
func (p *parser) word(w string) bool {
	if p.isWord(w) {
		p.i++
		return true
	}
	return false
}

func (p *parser) expectWord(ws ...string) error {
	for _, w := range ws {
		if !p.word(w) {
			return p.errorf("mismatched input '%s' expecting %s", p.peekText(), strings.ToUpper(w))
		}
	}
	return nil
}

func (p *parser) isPunct(s string) bool {
	t := p.peek()
	return t.kind == tPunct && t.text == s
}

func (p *parser) punct(s string) bool {
	if p.isPunct(s) {
		p.i++
		return true
	}
	return false
}

func (p *parser) expectPunct(s string) error {
	if !p.punct(s) {
		return p.errorf("mismatched input '%s' expecting '%s'", p.peekText(), s)
	}
	return nil
}

// reserved are Cassandra's reserved keywords, which cannot be unquoted
// identifiers.
var reserved = map[string]bool{
	"add": true, "allow": true, "alter": true, "and": true, "apply": true, "asc": true,
	"authorize": true, "batch": true, "begin": true, "by": true, "columnfamily": true,
	"create": true, "default": true, "delete": true, "desc": true, "describe": true, "drop": true,
	"entries": true, "execute": true, "from": true, "full": true, "grant": true, "if": true,
	"in": true, "index": true, "infinity": true, "insert": true, "into": true, "is": true,
	"keyspace": true, "limit": true, "materialized": true, "mbean": true, "mbeans": true,
	"modify": true, "nan": true, "norecursive": true, "not": true, "null": true, "of": true,
	"on": true, "or": true, "order": true, "primary": true, "rename": true, "replace": true,
	"revoke": true, "schema": true, "select": true, "set": true, "table": true, "to": true,
	"token": true, "truncate": true, "unlogged": true, "unset": true, "update": true, "use": true,
	"using": true, "view": true, "where": true, "with": true,
}

// ident reads an identifier: quoted (case-sensitive) or unquoted
// (lowercased, not reserved).
func (p *parser) ident() (string, error) {
	t := p.peek()
	switch {
	case t.kind == tQuoted:
		p.i++
		return t.text, nil
	case t.kind == tIdent && !reserved[t.text]:
		p.i++
		return t.text, nil
	}
	return "", p.errorf("no viable alternative at input '%s'", p.peekText())
}

// tableName reads [keyspace.]table.
func (p *parser) tableName() (string, string, error) {
	a, err := p.ident()
	if err != nil {
		return "", "", err
	}
	if p.punct(".") {
		b, err := p.ident()
		return a, b, err
	}
	return "", a, nil
}

func (p *parser) statement() (Statement, error) {
	t := p.peek()
	if t.kind != tIdent {
		return nil, p.errorf("no viable alternative at input '%s'", p.peekText())
	}
	switch t.text {
	case "select":
		return p.selectStatement()
	case "insert":
		return p.insertStatement()
	case "update":
		return p.updateStatement()
	case "delete":
		return p.deleteStatement()
	case "begin":
		if p.isWordAt(1, "transaction") {
			return p.transaction()
		}
		return p.batchStatement()
	case "use":
		p.next()
		ks, err := p.ident()
		return &Use{Keyspace: ks}, err
	case "truncate":
		p.next()
		p.word("table")
		ks, tbl, err := p.tableName()
		return &Truncate{Keyspace: ks, Table: tbl}, err
	case "create":
		switch {
		case p.isWordAt(1, "type"):
			return p.createType()
		case p.isWordAt(1, "keyspace"), p.isWordAt(1, "schema"):
			return p.createKeyspace()
		case p.isWordAt(1, "table"), p.isWordAt(1, "columnfamily"):
			return p.createTable()
		}
	case "alter":
		switch {
		case p.isWordAt(1, "type"):
			return p.alterType()
		case p.isWordAt(1, "keyspace"), p.isWordAt(1, "schema"):
			return p.alterKeyspace()
		case p.isWordAt(1, "table"), p.isWordAt(1, "columnfamily"):
			return p.alterTable()
		}
	case "drop":
		switch {
		case p.isWordAt(1, "type"):
			p.i += 2
			ifExists, err := p.ifExists()
			if err != nil {
				return nil, err
			}
			ks, name, err := p.tableName()
			return &DropType{Keyspace: ks, Name: name, IfExists: ifExists}, err
		case p.isWordAt(1, "keyspace"), p.isWordAt(1, "schema"):
			p.i += 2
			ifExists, err := p.ifExists()
			if err != nil {
				return nil, err
			}
			ks, err := p.ident()
			return &DropKeyspace{Keyspace: ks, IfExists: ifExists}, err
		case p.isWordAt(1, "table"), p.isWordAt(1, "columnfamily"):
			p.i += 2
			ifExists, err := p.ifExists()
			if err != nil {
				return nil, err
			}
			ks, tbl, err := p.tableName()
			return &DropTable{Keyspace: ks, Table: tbl, IfExists: ifExists}, err
		}
	}
	switch t.text {
	case "describe", "desc":
		return p.describe()
	case "grant", "revoke":
		return p.grant()
	case "list":
		return p.list()
	}
	if (t.text == "create" || t.text == "alter" || t.text == "drop") && (p.isWordAt(1, "role") || p.isWordAt(1, "user")) {
		return p.role()
	}
	if t.text == "create" || t.text == "alter" || t.text == "drop" {
		if stmt, feature := p.unsupportedFeature(); feature != "" {
			return nil, &UnsupportedError{Statement: strings.ToUpper(t.text) + " " + stmt, Feature: feature}
		}
	}
	switch t.text {
	case "create", "alter", "drop", "grant", "revoke", "list", "comment", "security":
		return nil, &UnsupportedError{Statement: strings.ToUpper(t.text)}
	}
	return nil, p.errorf("no viable alternative at input '%s'", p.peekText())
}

// UnsupportedError is a valid statement kind this server does not
// implement. Feature, if set, names a Cassandra feature cassandra-room
// does not support by design (see unsupportedFeature).
type UnsupportedError struct{ Statement, Feature string }

func (e *UnsupportedError) Error() string {
	if e.Feature != "" {
		return fmt.Sprintf("%s: %s are not supported", e.Statement, e.Feature)
	}
	return fmt.Sprintf("%s statements of this kind are not supported", e.Statement)
}

// unsupportedFeature recognizes, after CREATE, ALTER or DROP, the schema
// objects of features cassandra-room does not support by design: secondary
// indexes (and SAI), user-defined functions and aggregates, materialized
// views and triggers. It returns the statement's object and the feature.
func (p *parser) unsupportedFeature() (stmt, feature string) {
	i := 1
	if p.isWordAt(1, "or") && p.isWordAt(2, "replace") {
		i = 3
	}
	switch {
	case p.isWordAt(i, "index"), p.isWordAt(i, "custom") && p.isWordAt(i+1, "index"):
		return "INDEX", "secondary indexes (including SAI)"
	case p.isWordAt(i, "function"):
		return "FUNCTION", "user-defined functions"
	case p.isWordAt(i, "aggregate"):
		return "AGGREGATE", "user-defined aggregates"
	case p.isWordAt(i, "materialized") && p.isWordAt(i+1, "view"):
		return "MATERIALIZED VIEW", "materialized views"
	case p.isWordAt(i, "trigger"):
		return "TRIGGER", "triggers"
	}
	return "", ""
}

func (p *parser) ifExists() (bool, error) {
	if p.word("if") {
		return true, p.expectWord("exists")
	}
	return false, nil
}

func (p *parser) ifNotExists() (bool, error) {
	if p.word("if") {
		return true, p.expectWord("not", "exists")
	}
	return false, nil
}

// ---- SELECT ----

func (p *parser) selectStatement() (*Select, error) {
	p.next()
	s := &Select{}
	if p.isWord("json") && !p.isFromNext(1) {
		p.next()
		s.JSON = true
	}
	if p.isWord("distinct") && !p.isFromNext(1) && !p.isPunctAt(1, ",") {
		p.next()
		s.Distinct = true
	}
	if !p.punct("*") {
		for {
			sel, err := p.selector()
			if err != nil {
				return nil, err
			}
			s.Selectors = append(s.Selectors, sel)
			if !p.punct(",") {
				break
			}
		}
	}
	if err := p.expectWord("from"); err != nil {
		return nil, err
	}
	var err error
	if s.Keyspace, s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	if p.word("where") {
		if s.Where, err = p.whereClause(); err != nil {
			return nil, err
		}
	}
	if p.isWord("group") {
		p.next()
		if err := p.expectWord("by"); err != nil {
			return nil, err
		}
		for {
			c, err := p.ident()
			if err != nil {
				return nil, err
			}
			s.GroupBy = append(s.GroupBy, c)
			if !p.punct(",") {
				break
			}
		}
	}
	if p.word("order") {
		if err := p.expectWord("by"); err != nil {
			return nil, err
		}
		for {
			o, err := p.ordering()
			if err != nil {
				return nil, err
			}
			s.OrderBy = append(s.OrderBy, o)
			if !p.punct(",") {
				break
			}
		}
	}
	if p.isWord("per") {
		p.next()
		if err := p.expectWord("partition", "limit"); err != nil {
			return nil, err
		}
		if s.PerPartitionLimit, err = p.intValue(); err != nil {
			return nil, err
		}
	}
	if p.word("limit") {
		if s.Limit, err = p.intValue(); err != nil {
			return nil, err
		}
	}
	if p.word("allow") {
		if err := p.expectWord("filtering"); err != nil {
			return nil, err
		}
		s.AllowFiltering = true
	}
	return s, nil
}

func (p *parser) isFromNext(n int) bool { return p.isWordAt(n, "from") }
func (p *parser) isPunctAt(n int, s string) bool {
	t := p.peekAt(n)
	return t.kind == tPunct && t.text == s
}

func (p *parser) ordering() (Ordering, error) {
	c, err := p.ident()
	if err != nil {
		return Ordering{}, err
	}
	o := Ordering{Column: c}
	if p.isWord("ann") && p.isWordAt(1, "of") {
		return Ordering{}, &UnsupportedError{Statement: "ORDER BY ... ANN OF", Feature: "vector searches"}
	}
	if p.word("desc") {
		o.Desc = true
	} else {
		p.word("asc")
	}
	return o, nil
}

func (p *parser) intValue() (Term, error) {
	t := p.peek()
	switch t.kind {
	case tInteger:
		p.next()
		return &Literal{Kind: types.LitInteger, Text: t.text}, nil
	case tQMark:
		return p.marker(""), nil
	}
	if t.kind == tPunct && t.text == ":" {
		p.next()
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		return p.marker(name), nil
	}
	return nil, p.errorf("mismatched input '%s' expecting INTEGER", p.peekText())
}

func (p *parser) marker(name string) *Marker {
	if name == "" {
		p.next()
	}
	p.markers = append(p.markers, name)
	return &Marker{Index: len(p.markers) - 1}
}

func (p *parser) selector() (Selector, error) {
	e, err := p.additive()
	if err != nil {
		return Selector{}, err
	}
	s := Selector{Expr: e}
	if p.word("as") {
		if s.Alias, err = p.ident(); err != nil {
			return Selector{}, err
		}
	}
	return s, nil
}

// additive parses selector arithmetic (selectionAddition in Parser.g).
func (p *parser) additive() (Selectable, error) {
	l, err := p.multiplicative()
	if err != nil {
		return nil, err
	}
	for p.isPunct("+") || p.isPunct("-") {
		op := p.next().text[0]
		r, err := p.multiplicative()
		if err != nil {
			return nil, err
		}
		l = &OpSel{Op: op, Left: l, Right: r}
	}
	return l, nil
}

func (p *parser) multiplicative() (Selectable, error) {
	l, err := p.unary()
	if err != nil {
		return nil, err
	}
	for p.isPunct("*") || p.isPunct("/") || p.isPunct("%") {
		op := p.next().text[0]
		r, err := p.unary()
		if err != nil {
			return nil, err
		}
		l = &OpSel{Op: op, Left: l, Right: r}
	}
	return l, nil
}

func (p *parser) unary() (Selectable, error) {
	if p.punct("-") {
		e, err := p.unary()
		if err != nil {
			return nil, err
		}
		return &OpSel{Op: 'n', Left: e}, nil
	}
	if p.isPunct("(") && !p.isTypeHint() {
		p.next()
		e, err := p.additive()
		if err != nil {
			return nil, err
		}
		return e, p.expectPunct(")")
	}
	return p.selectable()
}

func (p *parser) isTypeHint() bool {
	_, _, ok := p.typeHint()
	return ok
}

// typeHint reads the "(type)" of a cast at the parser's position, without
// moving: the type's text and the number of tokens the hint spans. A
// parametric type ("set<int>", "frozen<u>") is read as such; a bare name
// must be a native type, as "(k)" may be a parenthesised expression.
func (p *parser) typeHint() (string, int, bool) {
	if !p.isPunct("(") {
		return "", 0, false
	}
	t := p.peekAt(1)
	if t.kind != tIdent {
		return "", 0, false
	}
	n, end := 2, t.pos+len(t.text)
	if p.isPunctAt(2, "<") {
		for depth := 0; ; n++ {
			u := p.peekAt(n)
			if u.kind == tEOF {
				return "", 0, false
			}
			if u.kind == tPunct && u.text == "<" {
				depth++
			}
			if u.kind == tPunct && u.text == ">" {
				if depth--; depth == 0 {
					end = u.pos + 1
					n++
					break
				}
			}
		}
	} else if _, err := types.Parse(t.text); err != nil {
		return "", 0, false
	}
	if !p.isPunctAt(n, ")") {
		return "", 0, false
	}
	return p.src[t.pos:end], n + 1, true
}

func (p *parser) selectable() (Selectable, error) {
	t := p.peek()
	// A function: name( or keyspace.name(
	qualified := (t.kind == tIdent || t.kind == tQuoted) && p.isPunctAt(1, ".") &&
		(p.peekAt(2).kind == tIdent || p.peekAt(2).kind == tQuoted) && p.isPunctAt(3, "(")
	if (t.kind == tIdent || t.kind == tQuoted) && p.isPunctAt(1, "(") || qualified {
		name := t.text
		fn := t
		if qualified {
			fn = p.peekAt(2)
			name += "." + fn.text
			p.i += 2
		}
		p.i += 2
		f := &FuncSel{Name: name}
		if fn.kind == tIdent && (!qualified || strings.EqualFold(t.text, "system")) {
			switch strings.ToLower(fn.text) {
			case "count":
				if p.punct("*") {
					f.Star = true
					return f, p.expectPunct(")")
				}
			case "cast":
				a, err := p.selectable()
				if err != nil {
					return nil, err
				}
				if err := p.expectWord("as"); err != nil {
					return nil, err
				}
				typ, err := p.ident()
				if err != nil {
					return nil, err
				}
				f.Args, f.Type = []Selectable{a}, typ
				return f, p.expectPunct(")")
			}
		}
		if !p.punct(")") {
			for {
				a, err := p.additive()
				if err != nil {
					return nil, err
				}
				f.Args = append(f.Args, a)
				if !p.punct(",") {
					break
				}
			}
			if err := p.expectPunct(")"); err != nil {
				return nil, err
			}
		}
		return f, nil
	}
	if t.kind == tIdent && !reserved[t.text] || t.kind == tQuoted {
		p.next()
		return &ColumnSel{Name: t.text}, nil
	}
	term, err := p.term()
	if err != nil {
		return nil, err
	}
	return &TermSel{Term: term}, nil
}

func (p *parser) whereClause() ([]Relation, error) {
	var out []Relation
	for {
		r, err := p.relation()
		if err != nil {
			return nil, err
		}
		out = append(out, r)
		if !p.word("and") {
			return out, nil
		}
	}
}

func (p *parser) relation() (Relation, error) {
	var r Relation
	switch {
	case p.isWord("token") && p.isPunctAt(1, "("):
		p.i += 2
		cols, err := p.identList()
		if err != nil {
			return r, err
		}
		r.Columns, r.Token = cols, true
	case p.isPunct("("):
		p.next()
		cols, err := p.identList()
		if err != nil {
			return r, err
		}
		r.Columns, r.Multi = cols, true
	default:
		c, err := p.ident()
		if err != nil {
			return r, err
		}
		r.Columns = []string{c}
		if p.punct("[") {
			if r.MapKey, err = p.term(); err != nil {
				return r, err
			}
			if err := p.expectPunct("]"); err != nil {
				return r, err
			}
		}
	}
	t := p.peek()
	switch {
	case t.kind == tPunct && isComparison(t.text):
		p.next()
		r.Op = t.text
	case p.word("in"):
		r.Op = "IN"
		if p.isPunct("(") {
			var err error
			r.Value, err = p.inValues()
			return r, err
		}
	case p.word("contains"):
		r.Op = "CONTAINS"
		if p.word("key") {
			r.Op = "CONTAINS KEY"
		}
	case p.word("like"):
		r.Op = "LIKE"
	case p.word("is"):
		r.Op = "IS NOT NULL"
		return r, p.expectWord("not", "null")
	default:
		return r, p.errorf("no viable alternative at input '%s'", p.peekText())
	}
	var err error
	r.Value, err = p.term()
	return r, err
}

// inValues parses the parenthesized values of IN (singleColumnInValues),
// "(v1, v2, ...)", as a list literal: each element is a term of the
// column's type. The caller has checked that the next token is "(".
func (p *parser) inValues() (*ListLiteral, error) {
	p.next()
	l := &ListLiteral{}
	if p.punct(")") {
		return l, nil
	}
	for {
		v, err := p.term()
		if err != nil {
			return nil, err
		}
		l.Elems = append(l.Elems, v)
		if !p.punct(",") {
			break
		}
	}
	return l, p.expectPunct(")")
}

func isComparison(s string) bool {
	switch s {
	case "=", "<", "<=", ">", ">=", "!=":
		return true
	}
	return false
}

// identList reads "a, b, c)".
func (p *parser) identList() ([]string, error) {
	var out []string
	for {
		c, err := p.ident()
		if err != nil {
			return nil, err
		}
		out = append(out, c)
		if !p.punct(",") {
			break
		}
	}
	return out, p.expectPunct(")")
}

// ---- terms ----

func (p *parser) term() (Term, error) {
	if p.txnVars != nil {
		return p.additiveTerm()
	}
	return p.primaryTerm()
}

// additiveTerm parses an arithmetic expression of terms (Parser.g's
// termAddition and termMultiplication), within transactions: + and -
// below * / and %. A + followed by a plain column name is left alone (it is
// the prepend form c = v + c).
func (p *parser) additiveTerm() (Term, error) {
	l, err := p.multiplicativeTerm()
	if err != nil {
		return nil, err
	}
	for {
		var op byte
		var r Term
		switch t := p.peek(); {
		case (p.isPunct("+") || p.isPunct("-")) && !p.columnAt(1):
			op = p.next().text[0]
			if r, err = p.multiplicativeTerm(); err != nil {
				return nil, err
			}
		case (t.kind == tInteger || t.kind == tFloat) && strings.HasPrefix(t.text, "-"):
			// x - 1 lexes the minus into the number.
			op = '+'
			if r, err = p.multiplicativeTerm(); err != nil {
				return nil, err
			}
		default:
			return l, nil
		}
		l = &BinaryTerm{Op: op, Left: l, Right: r}
	}
}

func (p *parser) multiplicativeTerm() (Term, error) {
	l, err := p.primaryTerm()
	if err != nil {
		return nil, err
	}
	for p.isPunct("*") || p.isPunct("/") || p.isPunct("%") {
		op := p.next().text[0]
		r, err := p.primaryTerm()
		if err != nil {
			return nil, err
		}
		l = &BinaryTerm{Op: op, Left: l, Right: r}
	}
	return l, nil
}

// columnAt reports whether the token n ahead is a plain column name (not a
// LET name, a function or a literal).
func (p *parser) columnAt(n int) bool {
	t := p.peekAt(n)
	if t.kind != tIdent && t.kind != tQuoted {
		return false
	}
	if t.kind == tIdent && (p.txnVars[t.text] || t.text == "null") {
		return false
	}
	return !p.isPunctAt(n+1, "(") && !p.isPunctAt(n+1, ".")
}

func (p *parser) primaryTerm() (Term, error) {
	t := p.peek()
	switch t.kind {
	case tString:
		p.next()
		return &Literal{Kind: types.LitString, Text: t.text}, nil
	case tInteger:
		p.next()
		return &Literal{Kind: types.LitInteger, Text: t.text}, nil
	case tFloat:
		p.next()
		return &Literal{Kind: types.LitFloat, Text: t.text}, nil
	case tBoolean:
		p.next()
		return &Literal{Kind: types.LitBoolean, Text: t.text}, nil
	case tUUID:
		p.next()
		return &Literal{Kind: types.LitUUID, Text: t.text}, nil
	case tHex:
		p.next()
		return &Literal{Kind: types.LitHex, Text: t.text}, nil
	case tDuration:
		p.next()
		return &Literal{Kind: types.LitDuration, Text: t.text}, nil
	case tQMark:
		return p.marker(""), nil
	case tIdent, tQuoted:
		if t.kind == tIdent && t.text == "null" {
			p.next()
			return &Null{}, nil
		}
		if t.kind == tIdent && p.txnVars[t.text] {
			return p.reference()
		}
		if p.isPunctAt(1, "(") || p.isPunctAt(1, ".") {
			return p.functionCall()
		}
	case tPunct:
		switch t.text {
		case ":":
			p.next()
			name, err := p.ident()
			if err != nil {
				return nil, err
			}
			return p.marker(name), nil
		case "[":
			p.next()
			l := &ListLiteral{}
			if p.punct("]") {
				return l, nil
			}
			for {
				v, err := p.term()
				if err != nil {
					return nil, err
				}
				l.Elems = append(l.Elems, v)
				if !p.punct(",") {
					break
				}
			}
			return l, p.expectPunct("]")
		case "{":
			return p.mapOrSet()
		case "(":
			// (type) term, or a tuple
			if typ, ok := p.castType(); ok {
				v, err := p.term()
				return &Cast{Type: typ, Term: v}, err
			}
			p.next()
			tl := &TupleLiteral{}
			for {
				v, err := p.term()
				if err != nil {
					return nil, err
				}
				tl.Elems = append(tl.Elems, v)
				if !p.punct(",") {
					break
				}
			}
			return tl, p.expectPunct(")")
		case "-":
			// -NaN and -Infinity lex as floats; nothing else is negated.
		}
	}
	return nil, p.errorf("no viable alternative at input '%s'", p.peekText())
}

// castType recognizes "(nativetype)" at a term position.
func (p *parser) castType() (string, bool) {
	typ, n, ok := p.typeHint()
	if ok {
		p.i += n
	}
	return typ, ok
}

func (p *parser) functionCall() (Term, error) {
	name, err := p.ident()
	if err != nil {
		if p.isWord("token") {
			p.next()
			name = "token"
		} else {
			return nil, err
		}
	}
	if p.punct(".") {
		fn, err := p.ident()
		if err != nil {
			return nil, err
		}
		name += "." + fn
	}
	if err := p.expectPunct("("); err != nil {
		return nil, err
	}
	f := &FunctionCall{Name: name}
	if p.punct(")") {
		return f, nil
	}
	for {
		v, err := p.term()
		if err != nil {
			return nil, err
		}
		f.Args = append(f.Args, v)
		if !p.punct(",") {
			break
		}
	}
	return f, p.expectPunct(")")
}

func (p *parser) mapOrSet() (Term, error) {
	p.next() // {
	if p.punct("}") {
		return &MapLiteral{}, nil
	}
	if t := p.peek(); (t.kind == tIdent && t.text != "null" || t.kind == tQuoted) && p.isPunctAt(1, ":") {
		u := &UDTLiteral{}
		for {
			f, err := p.ident()
			if err != nil {
				return nil, err
			}
			if err := p.expectPunct(":"); err != nil {
				return nil, err
			}
			v, err := p.term()
			if err != nil {
				return nil, err
			}
			u.Fields, u.Values = append(u.Fields, f), append(u.Values, v)
			if !p.punct(",") {
				break
			}
		}
		return u, p.expectPunct("}")
	}
	first, err := p.term()
	if err != nil {
		return nil, err
	}
	if p.punct(":") {
		m := &MapLiteral{}
		k := first
		for {
			v, err := p.term()
			if err != nil {
				return nil, err
			}
			m.Keys, m.Values = append(m.Keys, k), append(m.Values, v)
			if !p.punct(",") {
				break
			}
			if k, err = p.term(); err != nil {
				return nil, err
			}
			if err := p.expectPunct(":"); err != nil {
				return nil, err
			}
		}
		return m, p.expectPunct("}")
	}
	s := &SetLiteral{Elems: []Term{first}}
	for p.punct(",") {
		v, err := p.term()
		if err != nil {
			return nil, err
		}
		s.Elems = append(s.Elems, v)
	}
	return s, p.expectPunct("}")
}

// ---- INSERT / UPDATE / DELETE / BATCH ----

func (p *parser) using(u *Using, onlyTimestamp bool) error {
	if !p.word("using") {
		return nil
	}
	for {
		switch {
		case p.word("timestamp"):
			v, err := p.intValue()
			if err != nil {
				return err
			}
			u.Timestamp = v
		case !onlyTimestamp && p.word("ttl"):
			v, err := p.intValue()
			if err != nil {
				return err
			}
			u.TTL = v
		default:
			return p.errorf("mismatched input '%s' expecting TIMESTAMP or TTL", p.peekText())
		}
		if !p.word("and") {
			return nil
		}
	}
}

func (p *parser) insertStatement() (*Insert, error) {
	p.next()
	if err := p.expectWord("into"); err != nil {
		return nil, err
	}
	s := &Insert{}
	var err error
	if s.Keyspace, s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	if p.word("json") {
		if s.JSON, err = p.term(); err != nil {
			return nil, err
		}
		if p.word("default") {
			switch {
			case p.word("unset"):
				s.DefaultUnset = true
			case p.word("null"):
			default:
				return nil, p.errorf("mismatched input '%s' expecting NULL or UNSET", p.peekText())
			}
		}
	} else {
		if err := p.expectPunct("("); err != nil {
			return nil, err
		}
		if s.Columns, err = p.identList(); err != nil {
			return nil, err
		}
		if err := p.expectWord("values"); err != nil {
			return nil, err
		}
		if err := p.expectPunct("("); err != nil {
			return nil, err
		}
		for {
			v, err := p.term()
			if err != nil {
				return nil, err
			}
			s.Values = append(s.Values, v)
			if !p.punct(",") {
				break
			}
		}
		if err := p.expectPunct(")"); err != nil {
			return nil, err
		}
	}
	if s.IfNotExists, err = p.ifNotExists(); err != nil {
		return nil, err
	}
	return s, p.using(&s.Using, false)
}

func (p *parser) updateStatement() (*Update, error) {
	p.next()
	s := &Update{}
	var err error
	if s.Keyspace, s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	if err := p.using(&s.Using, false); err != nil {
		return nil, err
	}
	if err := p.expectWord("set"); err != nil {
		return nil, err
	}
	for {
		op, err := p.operation()
		if err != nil {
			return nil, err
		}
		s.Operations = append(s.Operations, op)
		if !p.punct(",") {
			break
		}
	}
	if err := p.expectWord("where"); err != nil {
		return nil, err
	}
	if s.Where, err = p.whereClause(); err != nil {
		return nil, err
	}
	s.IfExists, s.Conditions, err = p.conditions()
	return s, err
}

func (p *parser) operation() (Operation, error) {
	c, err := p.ident()
	if err != nil {
		return Operation{}, err
	}
	op := Operation{Column: c}
	switch {
	case p.punct("["):
		if op.Key, err = p.term(); err != nil {
			return op, err
		}
		if err := p.expectPunct("]"); err != nil {
			return op, err
		}
	case p.punct("."):
		if op.Field, err = p.ident(); err != nil {
			return op, err
		}
	}
	// c += v and c -= v lex as '+' '=' and '-' '='.
	if p.isPunct("+") || p.isPunct("-") {
		op.Op = p.next().text + "="
		if err := p.expectPunct("="); err != nil {
			return op, err
		}
		op.Value, err = p.term()
		return op, err
	}
	if err := p.expectPunct("="); err != nil {
		return op, err
	}
	op.Op = "="
	// c = c + v, c = c - v, c = v + c
	if t := p.peek(); (t.kind == tIdent || t.kind == tQuoted) && t.text == c && op.Key == nil &&
		(p.isPunctAt(1, "+") || p.isPunctAt(1, "-") || p.peekAt(1).kind == tInteger && strings.HasPrefix(p.peekAt(1).text, "-")) {
		p.next()
		if p.punct("+") {
			op.Op = "+"
		} else if p.punct("-") {
			op.Op = "-"
		} else {
			// c = c -1 lexes the minus into the integer.
			op.Op = "+"
		}
		op.Value, err = p.term()
		return op, err
	}
	if op.Value, err = p.term(); err != nil {
		return op, err
	}
	if p.punct("+") {
		other, err := p.ident()
		if err != nil {
			return op, err
		}
		if other != c {
			return op, p.errorf("only expressions of the form X = <value> + X are supported")
		}
		op.Op = "prepend"
	}
	return op, nil
}

// conditions reads IF EXISTS or IF <conditions>.
func (p *parser) conditions() (bool, []Condition, error) {
	if !p.word("if") {
		return false, nil, nil
	}
	if p.word("exists") {
		return true, nil, nil
	}
	var out []Condition
	for {
		c, err := p.ident()
		if err != nil {
			return false, nil, err
		}
		t := p.next()
		cond := Condition{Column: c, Op: t.text}
		switch {
		case t.kind == tPunct && isComparison(t.text):
		case t.kind == tIdent && t.text == "in":
			cond.Op = "IN"
		default:
			return false, nil, p.errorf("no viable alternative at input '%s'", t.text)
		}
		if cond.Op == "IN" && p.isPunct("(") {
			// IN (v1, v2, ...): the values, not one tuple literal.
			l, err := p.inValues()
			if err != nil {
				return false, nil, err
			}
			cond.Value = l
		} else if cond.Value, err = p.term(); err != nil {
			return false, nil, err
		}
		out = append(out, cond)
		if !p.word("and") {
			return false, out, nil
		}
	}
}

func (p *parser) deleteStatement() (*Delete, error) {
	p.next()
	s := &Delete{}
	if !p.isWord("from") {
		for {
			c, err := p.ident()
			if err != nil {
				return nil, err
			}
			d := Deletion{Column: c}
			switch {
			case p.punct("["):
				if d.Key, err = p.term(); err != nil {
					return nil, err
				}
				if err := p.expectPunct("]"); err != nil {
					return nil, err
				}
			case p.punct("."):
				if d.Field, err = p.ident(); err != nil {
					return nil, err
				}
			}
			s.Columns = append(s.Columns, d)
			if !p.punct(",") {
				break
			}
		}
	}
	if err := p.expectWord("from"); err != nil {
		return nil, err
	}
	var err error
	if s.Keyspace, s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	if err := p.using(&s.Using, true); err != nil {
		return nil, err
	}
	if err := p.expectWord("where"); err != nil {
		return nil, err
	}
	if s.Where, err = p.whereClause(); err != nil {
		return nil, err
	}
	s.IfExists, s.Conditions, err = p.conditions()
	return s, err
}

func (p *parser) batchStatement() (*Batch, error) {
	p.next()
	b := &Batch{Type: "LOGGED"}
	switch {
	case p.word("unlogged"):
		b.Type = "UNLOGGED"
	case p.word("counter"):
		b.Type = "COUNTER"
	}
	if err := p.expectWord("batch"); err != nil {
		return nil, err
	}
	if err := p.using(&b.Using, false); err != nil {
		return nil, err
	}
	for !p.isWord("apply") {
		var st Statement
		var err error
		switch {
		case p.isWord("insert"):
			st, err = p.insertStatement()
		case p.isWord("update"):
			st, err = p.updateStatement()
		case p.isWord("delete"):
			st, err = p.deleteStatement()
		default:
			return nil, p.errorf("no viable alternative at input '%s'", p.peekText())
		}
		if err != nil {
			return nil, err
		}
		b.Statements = append(b.Statements, st)
		for p.punct(";") {
		}
	}
	p.next()
	return b, p.expectWord("batch")
}

// ---- DDL ----

func (p *parser) properties() ([]Property, error) {
	var out []Property
	for {
		prop, err := p.property()
		if err != nil {
			return nil, err
		}
		out = append(out, prop)
		if !p.word("and") {
			return out, nil
		}
	}
}

func (p *parser) property() (Property, error) {
	name, err := p.ident()
	if err != nil {
		return Property{}, err
	}
	if err := p.expectPunct("="); err != nil {
		return Property{}, err
	}
	if t := p.peek(); t.kind == tIdent || t.kind == tQuoted {
		// Unquoted identifiers are accepted as string values.
		p.next()
		return Property{Name: name, Value: &Literal{Kind: types.LitString, Text: t.text}}, nil
	}
	v, err := p.term()
	return Property{Name: name, Value: v}, err
}

func (p *parser) createKeyspace() (*CreateKeyspace, error) {
	p.i += 2
	s := &CreateKeyspace{}
	var err error
	if s.IfNotExists, err = p.ifNotExists(); err != nil {
		return nil, err
	}
	if s.Keyspace, err = p.ident(); err != nil {
		return nil, err
	}
	if err := p.expectWord("with"); err != nil {
		return nil, err
	}
	s.Properties, err = p.properties()
	return s, err
}

func (p *parser) alterKeyspace() (*AlterKeyspace, error) {
	p.i += 2
	s := &AlterKeyspace{}
	var err error
	if s.IfExists, err = p.ifExists(); err != nil {
		return nil, err
	}
	if s.Keyspace, err = p.ident(); err != nil {
		return nil, err
	}
	if err := p.expectWord("with"); err != nil {
		return nil, err
	}
	s.Properties, err = p.properties()
	return s, err
}

// typeText reads a type ("int", "frozen<map<text, int>>") and returns its
// text.
func (p *parser) typeText() (string, error) {
	t := p.peek()
	if t.kind != tIdent {
		return "", p.errorf("no viable alternative at input '%s'", p.peekText())
	}
	start := t.pos
	p.next()
	end := start + len(t.text)
	if p.isPunct("<") {
		depth := 0
		for {
			t := p.next()
			if t.kind == tEOF {
				return "", p.errorf("unterminated type")
			}
			if t.kind == tPunct && t.text == "<" {
				depth++
			}
			if t.kind == tPunct && t.text == ">" {
				depth--
				if depth == 0 {
					end = t.pos + 1
					break
				}
			}
		}
	}
	return p.src[start:end], nil
}

func (p *parser) createTable() (*CreateTable, error) {
	p.i += 2
	s := &CreateTable{}
	var err error
	if s.IfNotExists, err = p.ifNotExists(); err != nil {
		return nil, err
	}
	if s.Keyspace, s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	if err := p.expectPunct("("); err != nil {
		return nil, err
	}
	for {
		if p.isWord("primary") {
			p.next()
			if err := p.expectWord("key"); err != nil {
				return nil, err
			}
			if err := p.expectPunct("("); err != nil {
				return nil, err
			}
			if p.punct("(") {
				if s.PartitionKey, err = p.identList(); err != nil {
					return nil, err
				}
			} else {
				c, err := p.ident()
				if err != nil {
					return nil, err
				}
				s.PartitionKey = []string{c}
			}
			for p.punct(",") {
				c, err := p.ident()
				if err != nil {
					return nil, err
				}
				s.Clustering = append(s.Clustering, c)
			}
			if err := p.expectPunct(")"); err != nil {
				return nil, err
			}
		} else {
			name, err := p.ident()
			if err != nil {
				return nil, err
			}
			typ, err := p.typeText()
			if err != nil {
				return nil, err
			}
			col := ColumnDef{Name: name, Type: typ}
			if p.word("static") {
				col.Static = true
			}
			if col.Mask, err = p.columnMask(); err != nil {
				return nil, err
			}
			if p.word("primary") {
				if err := p.expectWord("key"); err != nil {
					return nil, err
				}
				if s.PartitionKey != nil {
					return nil, p.errorf("multiple PRIMARY KEYs specified (exactly one required)")
				}
				s.PartitionKey = []string{name}
			}
			s.Columns = append(s.Columns, col)
		}
		if !p.punct(",") {
			break
		}
		// Like Cassandra's grammar, '(' tableColumns (',' tableColumns?)* ')',
		// accept empty definitions: cassandra-stress creates counter1 with
		// "(key blob PRIMARY KEY,\n, "C0" counter, ...".
		for p.punct(",") {
		}
		if p.isPunct(")") {
			break
		}
	}
	if err := p.expectPunct(")"); err != nil {
		return nil, err
	}
	if p.word("with") {
		for {
			switch {
			case p.isWord("clustering") && p.isWordAt(1, "order"):
				p.i += 2
				if err := p.expectWord("by"); err != nil {
					return nil, err
				}
				if err := p.expectPunct("("); err != nil {
					return nil, err
				}
				for {
					o, err := p.ordering()
					if err != nil {
						return nil, err
					}
					s.ClusteringOrder = append(s.ClusteringOrder, o)
					if !p.punct(",") {
						break
					}
				}
				if err := p.expectPunct(")"); err != nil {
					return nil, err
				}
			case p.isWord("compact") && p.isWordAt(1, "storage"):
				p.i += 2
				s.CompactStorage = true
			default:
				prop, err := p.property()
				if err != nil {
					return nil, err
				}
				s.Properties = append(s.Properties, prop)
			}
			if !p.word("and") {
				break
			}
		}
	}
	return s, nil
}

func (p *parser) alterTable() (*AlterTable, error) {
	p.i += 2
	s := &AlterTable{}
	var err error
	if s.IfExists, err = p.ifExists(); err != nil {
		return nil, err
	}
	if s.Keyspace, s.Table, err = p.tableName(); err != nil {
		return nil, err
	}
	switch {
	case p.word("add"):
		if s.AddIfNotExists, err = p.ifNotExists(); err != nil {
			return nil, err
		}
		paren := p.punct("(")
		for {
			name, err := p.ident()
			if err != nil {
				return nil, err
			}
			typ, err := p.typeText()
			if err != nil {
				return nil, err
			}
			col := ColumnDef{Name: name, Type: typ, Static: p.word("static")}
			if col.Mask, err = p.columnMask(); err != nil {
				return nil, err
			}
			s.Add = append(s.Add, col)
			if !paren || !p.punct(",") {
				break
			}
		}
		if paren {
			return s, p.expectPunct(")")
		}
	case p.word("drop"):
		if s.DropIfExists, err = p.ifExists(); err != nil {
			return nil, err
		}
		if p.punct("(") {
			s.Drop, err = p.identList()
			return s, err
		}
		c, err := p.ident()
		if err != nil {
			return nil, err
		}
		s.Drop = []string{c}
	case p.word("rename"):
		if s.RenameIfExists, err = p.ifExists(); err != nil {
			return nil, err
		}
		for {
			from, err := p.ident()
			if err != nil {
				return nil, err
			}
			if err := p.expectWord("to"); err != nil {
				return nil, err
			}
			to, err := p.ident()
			if err != nil {
				return nil, err
			}
			s.Rename = append(s.Rename, [2]string{from, to})
			if !p.word("and") {
				break
			}
		}
	case p.word("with"):
		s.Properties, err = p.properties()
		return s, err
	case p.word("alter"):
		a := &AlterColumn{}
		if a.IfExists, err = p.ifExists(); err != nil {
			return nil, err
		}
		if a.Name, err = p.ident(); err != nil {
			return nil, err
		}
		if p.word("drop") {
			if err := p.expectWord("masked"); err != nil {
				return nil, err
			}
		} else {
			if !p.isWord("masked") {
				return nil, &UnsupportedError{Statement: "ALTER TABLE"}
			}
			if a.Mask, err = p.columnMask(); err != nil {
				return nil, err
			}
		}
		s.Alter = a
	default:
		return nil, &UnsupportedError{Statement: "ALTER TABLE"}
	}
	return s, nil
}

// columnMask parses an optional MASKED WITH clause.
func (p *parser) columnMask() (*ColumnMask, error) {
	if !p.word("masked") {
		return nil, nil
	}
	if err := p.expectWord("with"); err != nil {
		return nil, err
	}
	if p.word("default") {
		return &ColumnMask{Function: "mask_default"}, nil
	}
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	if p.punct(".") {
		fn, err := p.ident()
		if err != nil {
			return nil, err
		}
		name += "." + fn
	}
	if err := p.expectPunct("("); err != nil {
		return nil, err
	}
	m := &ColumnMask{Function: name}
	if p.punct(")") {
		return m, nil
	}
	for {
		t, err := p.term()
		if err != nil {
			return nil, err
		}
		m.Args = append(m.Args, t)
		if !p.punct(",") {
			break
		}
	}
	return m, p.expectPunct(")")
}

func (p *parser) describe() (*Describe, error) {
	p.next()
	d := &Describe{}
	switch {
	case p.word("full"):
		d.Full = true
		if err := p.expectWord("schema"); err != nil {
			return nil, err
		}
		d.Kind = "SCHEMA"
	case p.word("schema"):
		d.Kind = "SCHEMA"
	case p.word("cluster"):
		d.Kind = "CLUSTER"
	case p.isWord("keyspaces"), p.isWord("tables"), p.isWord("types"), p.isWord("functions"), p.isWord("aggregates"):
		d.Kind = strings.ToUpper(p.next().text)
	case p.isWord("only") || p.isWord("keyspace"):
		d.Only = p.word("only")
		if err := p.expectWord("keyspace"); err != nil {
			return nil, err
		}
		d.Kind = "KEYSPACE"
		if t := p.peek(); t.kind == tIdent && t.text != "with" || t.kind == tQuoted {
			ks, err := p.ident()
			if err != nil {
				return nil, err
			}
			d.Keyspace = ks
		}
	case p.word("table"), p.word("columnfamily"):
		d.Kind = "TABLE"
		var err error
		if d.Keyspace, d.Name, err = p.tableName(); err != nil {
			return nil, err
		}
	default:
		var err error
		if d.Keyspace, d.Name, err = p.tableName(); err != nil {
			return nil, err
		}
	}
	if p.word("with") {
		if err := p.expectWord("internals"); err != nil {
			return nil, err
		}
		d.Internals = true
	}
	return d, nil
}

func (p *parser) createType() (*CreateType, error) {
	p.i += 2
	s := &CreateType{}
	var err error
	if s.IfNotExists, err = p.ifNotExists(); err != nil {
		return nil, err
	}
	if s.Keyspace, s.Name, err = p.tableName(); err != nil {
		return nil, err
	}
	if err := p.expectPunct("("); err != nil {
		return nil, err
	}
	for {
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		typ, err := p.typeText()
		if err != nil {
			return nil, err
		}
		s.Fields = append(s.Fields, ColumnDef{Name: name, Type: typ})
		if !p.punct(",") {
			break
		}
	}
	return s, p.expectPunct(")")
}

func (p *parser) alterType() (*AlterType, error) {
	p.i += 2
	s := &AlterType{}
	var err error
	if s.IfExists, err = p.ifExists(); err != nil {
		return nil, err
	}
	if s.Keyspace, s.Name, err = p.tableName(); err != nil {
		return nil, err
	}
	switch {
	case p.word("add"):
		p.ifNotExists()
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		typ, err := p.typeText()
		if err != nil {
			return nil, err
		}
		s.Add = []ColumnDef{{Name: name, Type: typ}}
	case p.word("rename"):
		p.ifExists()
		for {
			from, err := p.ident()
			if err != nil {
				return nil, err
			}
			if err := p.expectWord("to"); err != nil {
				return nil, err
			}
			to, err := p.ident()
			if err != nil {
				return nil, err
			}
			s.Rename = append(s.Rename, [2]string{from, to})
			if !p.word("and") {
				break
			}
		}
	default:
		return nil, &UnsupportedError{Statement: "ALTER TYPE"}
	}
	return s, nil
}

func (p *parser) roleName() (string, error) {
	if t := p.peek(); t.kind == tString {
		p.next()
		return t.text, nil
	}
	return p.ident()
}

func (p *parser) boolValue() (bool, error) {
	t := p.next()
	if t.kind != tBoolean {
		return false, p.errorf("mismatched input '%s' expecting BOOLEAN", t.text)
	}
	return t.text == "true", nil
}

func (p *parser) role() (*RoleStmt, error) {
	s := &RoleStmt{Op: strings.ToUpper(p.next().text), User: p.next().text == "user"}
	var err error
	switch s.Op {
	case "CREATE":
		s.IfNotExists, err = p.ifNotExists()
	case "DROP":
		s.IfExists, err = p.ifExists()
	}
	if err != nil {
		return nil, err
	}
	if s.Name, err = p.roleName(); err != nil {
		return nil, err
	}
	if s.Op == "DROP" {
		return s, nil
	}
	if p.word("with") {
		if s.User {
			if err := p.expectWord("password"); err != nil {
				return nil, err
			}
			pw := p.next()
			if pw.kind != tString {
				return nil, p.errorf("mismatched input '%s' expecting STRING_LITERAL", pw.text)
			}
			s.Password = &pw.text
		} else {
			for {
				opt, err := p.ident()
				if err != nil {
					return nil, err
				}
				if err := p.expectPunct("="); err != nil {
					return nil, err
				}
				switch opt {
				case "password":
					pw := p.next()
					if pw.kind != tString {
						return nil, p.errorf("mismatched input '%s' expecting STRING_LITERAL", pw.text)
					}
					s.Password = &pw.text
				case "login", "superuser":
					b, err := p.boolValue()
					if err != nil {
						return nil, err
					}
					if opt == "login" {
						s.Login = &b
					} else {
						s.Superuser = &b
					}
				case "options":
					if _, err := p.mapOrSet(); err != nil {
						return nil, err
					}
				default:
					return nil, p.errorf("Invalid role option %s", opt)
				}
				if !p.word("and") {
					break
				}
			}
		}
	}
	if s.User {
		t, f := true, false
		switch {
		case p.word("superuser"):
			s.Superuser = &t
		case p.word("nosuperuser"):
			s.Superuser = &f
		}
		s.Login = &t
	}
	return s, nil
}

// permissions reads "ALL [PERMISSIONS]" or "PERM [PERMISSION]".
func (p *parser) permissions() ([]string, error) {
	if p.word("all") {
		p.word("permissions")
		return []string{"ALL"}, nil
	}
	t := p.next()
	perm := strings.ToUpper(t.text)
	switch perm {
	case "CREATE", "ALTER", "DROP", "SELECT", "MODIFY", "AUTHORIZE", "DESCRIBE", "EXECUTE", "UNMASK", "SELECT_MASKED":
	default:
		return nil, &SyntaxError{Pos: t.pos, Msg: fmt.Sprintf("no viable alternative at input '%s'", t.text)}
	}
	p.word("permission")
	return []string{perm}, nil
}

// resource reads a resource (Resources.fromName forms: data, data/ks,
// data/ks/t, roles, roles/r).
func (p *parser) resource() (string, error) {
	switch {
	case p.word("all"):
		switch {
		case p.word("keyspaces"):
			return "data", nil
		case p.word("roles"):
			return "roles", nil
		case p.word("functions"):
			return "functions", nil
		}
		return "", p.errorf("no viable alternative at input '%s'", p.peekText())
	case p.word("keyspace"):
		ks, err := p.ident()
		return "data/" + ks, err
	case p.word("role"):
		r, err := p.roleName()
		return "roles/" + r, err
	}
	p.word("table")
	ks, t, err := p.tableName()
	if err != nil {
		return "", err
	}
	if ks == "" {
		return "data//" + t, nil // keyspace from the session
	}
	return "data/" + ks + "/" + t, nil
}

func (p *parser) grant() (*GrantStmt, error) {
	s := &GrantStmt{Revoke: p.next().text == "revoke"}
	to := "to"
	if s.Revoke {
		to = "from"
	}
	t := p.peek()
	isPerm := t.kind == tIdent && (t.text == "all" || p.isWordAt(1, "on") || p.isWordAt(1, "permission") || p.isWordAt(1, "permissions"))
	if !isPerm {
		r, err := p.roleName()
		if err != nil {
			return nil, err
		}
		s.Role = r
	} else {
		var err error
		if s.Permissions, err = p.permissions(); err != nil {
			return nil, err
		}
		if err := p.expectWord("on"); err != nil {
			return nil, err
		}
		if s.Resource, err = p.resource(); err != nil {
			return nil, err
		}
	}
	if err := p.expectWord(to); err != nil {
		return nil, err
	}
	var err error
	s.Grantee, err = p.roleName()
	return s, err
}

func (p *parser) list() (*ListStmt, error) {
	p.next()
	s := &ListStmt{}
	var err error
	switch {
	case p.word("roles"):
		s.What = "ROLES"
	case p.word("users"):
		return &ListStmt{What: "USERS"}, nil
	default:
		s.What = "PERMISSIONS"
		if s.Permissions, err = p.permissions(); err != nil {
			return nil, err
		}
		if p.word("on") {
			if s.Resource, err = p.resource(); err != nil {
				return nil, err
			}
		}
	}
	if p.word("of") {
		if s.Of, err = p.roleName(); err != nil {
			return nil, err
		}
	}
	s.NoRecursive = p.word("norecursive")
	return s, nil
}

// ---- transactions ----

// transaction parses BEGIN TRANSACTION ... COMMIT TRANSACTION
// (Parser.g's batchTxnStatement).
func (p *parser) transaction() (*Transaction, error) {
	p.i += 2
	tx := &Transaction{}
	p.txnVars = map[string]bool{}
	defer func() { p.txnVars = nil }()
	for p.isWord("let") {
		p.next()
		name, err := p.ident()
		if err != nil {
			return nil, err
		}
		if err := p.expectPunct("="); err != nil {
			return nil, err
		}
		if err := p.expectPunct("("); err != nil {
			return nil, err
		}
		sel, err := p.selectStatement()
		if err != nil {
			return nil, err
		}
		if err := p.expectPunct(")"); err != nil {
			return nil, err
		}
		if err := p.expectPunct(";"); err != nil {
			return nil, err
		}
		if p.txnVars[name] {
			return nil, p.errorf("The name '%s' has already been used by a LET assignment.", name)
		}
		p.txnVars[name] = true
		tx.Lets = append(tx.Lets, Let{Name: name, Select: sel})
	}
	if p.isWord("select") {
		if t := p.peekAt(1); t.kind == tIdent && p.txnVars[t.text] {
			p.next()
			for {
				r, err := p.reference()
				if err != nil {
					return nil, err
				}
				if r.Column == "" {
					return nil, p.errorf("SELECT references must specify a column.")
				}
				tx.Returning = append(tx.Returning, r)
				if !p.punct(",") {
					break
				}
			}
		} else {
			sel, err := p.selectStatement()
			if err != nil {
				return nil, err
			}
			tx.Select = sel
		}
		if err := p.expectPunct(";"); err != nil {
			return nil, err
		}
	}
	if p.isWord("if") {
		p.next()
		for {
			conds, err := p.txnConditions()
			if err != nil {
				return nil, err
			}
			if err := p.expectWord("then"); err != nil {
				return nil, err
			}
			ups, err := p.txnUpdates()
			if err != nil {
				return nil, err
			}
			if len(ups) == 0 {
				return nil, p.errorf("IF/ELSE branch body must contain at least one modification statement")
			}
			tx.Branches = append(tx.Branches, TxnBranch{Conditions: conds, Updates: ups})
			if !p.word("else") {
				break
			}
			if p.word("if") {
				continue
			}
			ups, err = p.txnUpdates()
			if err != nil {
				return nil, err
			}
			if len(ups) == 0 {
				return nil, p.errorf("IF/ELSE branch body must contain at least one modification statement")
			}
			tx.Branches = append(tx.Branches, TxnBranch{Else: true, Updates: ups})
			break
		}
		if err := p.expectWord("end", "if"); err != nil {
			return nil, err
		}
	}
	ups, err := p.txnUpdates()
	if err != nil {
		return nil, err
	}
	tx.Updates = ups
	return tx, p.expectWord("commit", "transaction")
}

// txnUpdates parses modification statements, each ended by ';'.
func (p *parser) txnUpdates() ([]Statement, error) {
	var out []Statement
	for {
		var st Statement
		var err error
		switch {
		case p.isWord("insert"):
			st, err = p.insertStatement()
		case p.isWord("update"):
			st, err = p.updateStatement()
		case p.isWord("delete"):
			st, err = p.deleteStatement()
		default:
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		if err := p.expectPunct(";"); err != nil {
			return nil, err
		}
		out = append(out, st)
	}
}

// reference parses a LET name, optionally followed by .column
// (rowDataReference).
func (p *parser) reference() (*Reference, error) {
	name, err := p.ident()
	if err != nil {
		return nil, err
	}
	r := &Reference{Tuple: name}
	if p.punct(".") {
		if r.Column, err = p.ident(); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// txnConditions parses conditions joined by AND (txnConditions).
func (p *parser) txnConditions() ([]TxnCondition, error) {
	var out []TxnCondition
	for {
		left, err := p.term()
		if err != nil {
			return nil, err
		}
		c := TxnCondition{Left: left}
		if p.word("is") {
			c.Op = "IS NULL"
			if p.word("not") {
				c.Op = "IS NOT NULL"
			}
			if err := p.expectWord("null"); err != nil {
				return nil, err
			}
			if _, ok := left.(*Reference); !ok {
				return nil, p.errorf("IS NULL needs a LET reference")
			}
		} else {
			t := p.next()
			if t.kind != tPunct || !isComparison(t.text) || t.text == "IN" {
				return nil, p.errorf("no viable alternative at input '%s'", t.text)
			}
			c.Op = t.text
			if c.Right, err = p.term(); err != nil {
				return nil, err
			}
			if !hasReference(c.Left) && !hasReference(c.Right) {
				return nil, p.errorf("a transaction condition needs a LET reference")
			}
		}
		out = append(out, c)
		if !p.word("and") {
			return out, nil
		}
	}
}

// hasReference reports whether a term contains a LET reference.
func hasReference(t Term) bool {
	switch t := t.(type) {
	case *Reference:
		return true
	case *BinaryTerm:
		return hasReference(t.Left) || hasReference(t.Right)
	}
	return false
}
