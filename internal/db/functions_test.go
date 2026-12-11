package db

import (
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/datastax/go-cassandra-native-protocol/message"
	"github.com/pbonard/cassandra-room/internal/types"
	"github.com/stretchr/testify/require"
)

func newFnTable(t *testing.T) *session {
	s := newKS(t)
	s.ok("CREATE TABLE n (k int PRIMARY KEY, i int, ti tinyint, si smallint, b bigint, f float, d double, vi varint, de decimal, " +
		"s set<int>, l list<double>, m map<text, int>, t text, a ascii)")
	s.ok("INSERT INTO n (k, i, ti, si, b, f, d, vi, de, s, l, m, t, a) VALUES (1, -7, -128, 300, -9000000000, 2.5, -2.5, " +
		"-123456789012345678901234567890, -3.14159, {3, 1, 2}, [1.5, 2.5], {'x': 1, 'y': 2}, 'Hello world', 'abcdef')")
	return s
}

func colNames(t *testing.T, s *session, q string) []string {
	res := s.ok(q).(*message.RowsResult)
	var out []string
	for _, c := range res.Metadata.Columns {
		out = append(out, c.Name+" "+c.Type.AsCql())
	}
	return out
}

// TestMathFunctions checks abs, exp, log, log10 and round (MathFcts),
// which keep their argument's type with Java's conversions.
func TestMathFunctions(t *testing.T) {
	s := newFnTable(t)
	q := "SELECT abs(i), abs(ti), abs(si), abs(b), abs(f), abs(d), abs(vi), abs(de) FROM n"
	require.Equal(t, []string{"system.abs(i) int", "system.abs(ti) tinyint", "system.abs(si) smallint", "system.abs(b) bigint",
		"system.abs(f) float", "system.abs(d) double", "system.abs(vi) varint", "system.abs(de) decimal"}, colNames(t, s, q))
	// abs of the smallest tinyint overflows back to itself, as (byte) Math.abs does.
	require.Equal(t, []string{"7 -128 300 9000000000 2.5 2.5 123456789012345678901234567890 3.14159"}, s.cqlRows(q))
	require.Equal(t, []string{"0 12.182494 0.0820849986238988 0.043214032935936826737102548769120"},
		s.cqlRows("SELECT exp(i), exp(f), exp(d), exp(de) FROM n"))
	require.Equal(t, []string{"0.91629076 0.39794 NaN"}, s.cqlRows("SELECT log(f), log10(f), log(d) FROM n"))
	// Integers convert NaN to 0.
	require.Equal(t, []string{"0 0 2"}, s.cqlRows("SELECT log10(i), log(b), log10(si) FROM n"))
	require.Equal(t, []string{"3.0 -2.0 -3 -123456789012345678901234567890"}, s.cqlRows("SELECT round(f), round(d), round(de), round(vi) FROM n"))
	// Untyped constants have their preferred type: 1 an int, 10.5 a double,
	// a float that a double would round a decimal.
	require.Equal(t, []string{"2.3513752571634776 2 7.3890560989306502272304348496311"},
		s.cqlRows("SELECT log(10.5), exp(1), exp(2.000000000000000000000001) FROM n"))
	require.Equal(t, []string{"system.exp(2.000000000000000000000001) decimal"}, colNames(t, s, "SELECT exp(2.000000000000000000000001) FROM n"))
	s.fails("SELECT exp(vi) FROM n", "java.lang.ArithmeticException: Overflow")
	s.fails("SELECT log(de) FROM n", "java.lang.ArithmeticException: Natural log of number zero or less")
	s.fails("SELECT log10(vi) FROM n", "java.lang.ArithmeticException: Log10 of number zero or less")
	s.fails("SELECT abs(t) FROM n", "Invalid call to function abs, none of its type signatures match")
	s.fails("SELECT abs(i, i) FROM n", "Invalid number of arguments in call to function system.abs: 1 required but 2 provided")
	s.fails("SELECT abs(?) FROM n", "Ambiguous call to function system.abs")
	require.Equal(t, []string{"3"}, s.cqlRows("SELECT abs((int)?) FROM n", -3))
	// In terms, the receiver types the arguments.
	s.ok("CREATE TABLE w (k int PRIMARY KEY, v int, d decimal)")
	s.ok("INSERT INTO w (k, v, d) VALUES (abs(-3), round(?), exp(0))", 4)
	require.Equal(t, []string{"3 1 4"}, s.cqlRows("SELECT k, d, v FROM w WHERE k = abs(-3)"))
	s.fails("INSERT INTO w (k, v) VALUES (1, abs(1.5))", "Type error: cannot assign result of function system.abs (type double) to v (type int)")
}

// TestCollectionFunctions checks CollectionFcts.
func TestCollectionFunctions(t *testing.T) {
	s := newFnTable(t)
	q := "SELECT map_keys(m), map_values(m), collection_count(s), collection_count(m), collection_min(s), collection_max(l), " +
		"collection_sum(s), collection_avg(l), collection_avg(s) FROM n"
	require.Equal(t, []string{"system.map_keys(m) set<varchar>", "system.map_values(m) list<int>", "system.collection_count(s) int",
		"system.collection_count(m) int", "system.collection_min(s) int", "system.collection_max(l) double", "system.collection_sum(s) int",
		"system.collection_avg(l) double", "system.collection_avg(s) int"}, colNames(t, s, q))
	require.Equal(t, []string{"{'x', 'y'} [1, 2] 3 2 1 2.5 6 2.0 2"}, s.cqlRows(q))
	s.ok("INSERT INTO n (k, s, l) VALUES (2, {}, [])")
	require.Equal(t, []string{"null null null null null null"},
		s.cqlRows("SELECT map_keys(m), collection_count(s), collection_min(s), collection_max(l), collection_sum(l), collection_avg(s) FROM n WHERE k = 2"))
	s.fails("SELECT map_keys(s) FROM n", "none of its type signatures match")
	s.fails("SELECT collection_sum(m) FROM n", "none of its type signatures match")
}

// TestFormatFunctions checks format_bytes and format_time (FormatFcts).
func TestFormatFunctions(t *testing.T) {
	s := newFnTable(t)
	require.Equal(t, []string{"1024 B 1.18 MiB 1205.63 KiB 1.18 MiB 20.58 m 0.34 h 1.5 m"},
		s.cqlRows("SELECT format_bytes(1024), format_bytes(1234567), format_bytes(1234567, 'KiB'), format_bytes(1234567, 'B', 'mib'), "+
			"format_time(1234567), format_time(1234567, 'h'), format_time(90, 's', 'm') FROM n"))
	require.Equal(t, []string{"300 B 300000 us"}, s.cqlRows("SELECT format_bytes(si), format_time(si, 'ms', 'us') FROM n"))
	require.Equal(t, []string{"system.format_time(si, 'ms', 'us') varchar"}, colNames(t, s, "SELECT format_time(si, 'ms', 'us') FROM n"))
	require.Equal(t, []string{"1 GiB 1 d"}, s.cqlRows("SELECT format_bytes(1073741825), format_time(86400000) FROM n"))
	require.Equal(t, []string{"2.5 KiB"}, s.cqlRows("SELECT format_bytes('2560') FROM n"))
	s.ok("INSERT INTO n (k) VALUES (3)")
	require.Equal(t, []string{"null"}, s.cqlRows("SELECT format_bytes(b) FROM n WHERE k = 3"))
	s.fails("SELECT format_bytes(b) FROM n", "value must be non-negative")
	s.fails("SELECT format_bytes(t) FROM n", "unable to convert string 'Hello world' to a value of type long")
	s.fails("SELECT format_bytes(5, 'TB') FROM n", "Unsupported data storage unit: TB. Supported units are: B, KiB, MiB, GiB")
	s.fails("SELECT format_time(5, 'x') FROM n", "Unsupported time unit: x. Supported units are: ns, us, ms, s, m, h, d")
	s.fails("SELECT format_bytes(5, null) FROM n", "none of the arguments may be null")
	s.fails("SELECT format_bytes(f) FROM n", "none of its type signatures match")
}

func TestJavaFormat2(t *testing.T) {
	for f, want := range map[float64]string{0: "0", 1.5: "1.5", 1.005: "1", 1.015: "1.01", 2.675: "2.67", 1205.6318359375: "1205.63",
		0.125: "0.13", 1e15: "1000000000000000", 0.004: "0", 0.005: "0.01"} {
		require.Equal(t, want, javaFormat2(f), "%v", f)
	}
}

// TestMaskingFunctions checks the masking functions called directly.
func TestMaskingFunctions(t *testing.T) {
	s := newFnTable(t)
	require.Equal(t, []string{"null 0 **** {} redacted H********ld #ello wor## " +
		"0x64ec88ca00b268e5ba1a35678a1b5316d212f4f366b2477232534a8aeca37f3c 0x3e25960a79dbc69b674cd4ec67a72c62"},
		s.cqlRows("SELECT mask_null(i), mask_default(i), mask_default(t), mask_default(m), mask_replace(t, 'redacted'), "+
			"mask_inner(t, 1, 2), mask_outer(t, 1, 2, '#'), mask_hash(t), mask_hash(t, 'MD5') FROM n"))
	require.Equal(t, []string{"*********** {} 0.0 0 false"},
		s.cqlRows("SELECT mask_inner(t, null, null), mask_default(s), mask_default(f), mask_default(de), mask_default(true) FROM n"))
	require.Equal(t, []string{"a****f"}, s.cqlRows("SELECT mask_inner(a, ?, ?) FROM n", 1, 1))
	require.Equal(t, []string{"system.mask_inner(a, 1, 1) ascii"}, colNames(t, s, "SELECT mask_inner(a, 1, 1) FROM n"))
	s.fails("SELECT mask_hash(t, 'foo') FROM n", "Hash algorithm not found: foo")
	s.fails("SELECT mask_inner(t, 1, 2, 'ab') FROM n",
		"The padding argument for function system.mask_inner should be single-character, but 'ab' has 2 characters.")
	s.fails("SELECT mask_inner(i, 1, 2) FROM n", "none of its type signatures match")
}

// dmRows runs a SELECT as a user and renders rows as cqlsh does.
func dmRows(t *testing.T, d *DB, user, q string) []string {
	t.Helper()
	p, err := d.Prepare("", q)
	require.NoError(t, err)
	res := d.Execute(p, &RequestOptions{User: user})
	rows, ok := res.(*message.RowsResult)
	require.True(t, ok, "%s: %v", q, res)
	sels := p.state.Load().stmt.(*selectStmt).sels
	var out []string
	for _, r := range rows.Data {
		var cols []string
		for i, v := range r {
			if k := sels[i].typ.Kind; v != nil && (k == types.Text || k == types.Ascii || strings.HasPrefix(q, "SELECT JSON")) {
				cols = append(cols, string(v))
				continue
			}
			cols = append(cols, formatCQL(sels[i].typ, v))
		}
		out = append(out, strings.Join(cols, " "))
	}
	return out
}

// TestDynamicDataMasking checks MASKED WITH: masks in the schema, masked
// results for users without UNMASK, and the WHERE clause restriction.
func TestDynamicDataMasking(t *testing.T) {
	fs := vfs.NewMem()
	// Disabled (the default): masks can't be created, but can be dropped.
	d0, err := Open("db", Options{FS: fs})
	require.NoError(t, err)
	s0 := &session{t: t, d: d0}
	s0.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s0.fails("CREATE TABLE ks.t (k int PRIMARY KEY, v text MASKED WITH DEFAULT)", "Cannot mask columns because dynamic data masking is not enabled")
	s0.ok("CREATE TABLE ks.t (k int, c int, v text, n int, PRIMARY KEY (k, c))")
	s0.fails("ALTER TABLE ks.t ALTER v MASKED WITH mask_null()", "dynamic data masking is not enabled")
	s0.ok("ALTER TABLE ks.t ALTER v DROP MASKED")
	require.NoError(t, d0.Close())

	d, err := Open("db", Options{FS: fs, Authenticator: true, Authorizer: true, DynamicDataMasking: true})
	require.NoError(t, err)
	as := func(user string) *authSession { return &authSession{t: t, d: d, user: user} }
	admin := as("cassandra")
	admin.ok("ALTER TABLE ks.t ALTER v MASKED WITH mask_inner(1, null)")
	admin.ok("ALTER TABLE ks.t ALTER c MASKED WITH DEFAULT")
	admin.ok("ALTER TABLE ks.t ADD e text MASKED WITH system.mask_replace('xxx')")
	admin.fails("ALTER TABLE ks.t ALTER n MASKED WITH mask_inner(1, 2)", "Invalid call to function mask_inner, none of its type signatures match")
	admin.fails("ALTER TABLE ks.t ALTER n MASKED WITH abs()", "Not-masking function abs() cannot be used for masking table columns")
	admin.fails("ALTER TABLE ks.t ALTER n MASKED WITH mask_hash()",
		"Masking function mask_hash() return type is blob. This is different to the type of the masked column n of type int.")
	admin.fails("ALTER TABLE ks.t ALTER n MASKED WITH foo(1)", "Unable to find masking function for n, no declared function matches the signature foo(1)")
	admin.fails("ALTER TABLE ks.t ALTER x MASKED WITH DEFAULT", "Column with name 'x' doesn't exist on table 't'")
	admin.ok("ALTER TABLE ks.t ALTER IF EXISTS x MASKED WITH DEFAULT")
	admin.ok("INSERT INTO ks.t (k, c, v, n, e) VALUES (1, 10, 'secret', 5, 'abc')")
	admin.ok("INSERT INTO ks.t (k, c, v, n, e) VALUES (1, 20, 'hidden', 7, 'def')")

	// The superuser sees through masks.
	require.Equal(t, []string{"1 10 abc 5 secret", "1 20 def 7 hidden"}, dmRows(t, d, "cassandra", "SELECT * FROM ks.t"))
	admin.ok("CREATE ROLE alice WITH PASSWORD = 'pw' AND LOGIN = true")
	admin.ok("GRANT SELECT ON ks.t TO alice")
	// Masked values, also for functions and aggregates; rows keep their order.
	require.Equal(t, []string{"1 0 xxx 5 s*****", "1 0 xxx 7 h*****"}, dmRows(t, d, "alice", "SELECT * FROM ks.t"))
	require.Equal(t, []string{"0 0 2"}, dmRows(t, d, "alice", "SELECT max(c), sum(c), count(c) FROM ks.t"))
	require.Equal(t, []string{`{"k": 1, "c": 0, "e": "xxx", "n": 5, "v": "s*****"}`, `{"k": 1, "c": 0, "e": "xxx", "n": 7, "v": "h*****"}`},
		dmRows(t, d, "alice", "SELECT JSON * FROM ks.t"))
	require.Equal(t, []string{"s****#"}, dmRows(t, d, "alice", "SELECT mask_outer(v, 0, 1, '#') FROM ks.t WHERE k = 1 LIMIT 1"))
	// Restricting a masked column could reveal its values.
	as("alice").fails("SELECT * FROM ks.t WHERE k = 1 AND c = 10",
		"User alice has no UNMASK nor SELECT_MASKED permission on table ks.t, cannot query masked columns [c]")
	as("alice").fails("SELECT * FROM ks.t WHERE v = 'secret' ALLOW FILTERING", "cannot query masked columns [v]")
	require.Len(t, dmRows(t, d, "alice", "SELECT * FROM ks.t WHERE k = 1 AND n = 5 ALLOW FILTERING"), 1)
	admin.ok("GRANT SELECT_MASKED ON ks.t TO alice")
	require.Equal(t, []string{"1 0 xxx 5 s*****"}, dmRows(t, d, "alice", "SELECT * FROM ks.t WHERE k = 1 AND c = 10"))
	admin.ok("GRANT UNMASK ON ks.t TO alice")
	require.Equal(t, []string{"1 10 abc 5 secret"}, dmRows(t, d, "alice", "SELECT * FROM ks.t WHERE k = 1 AND c = 10"))

	// The schema shows the masks.
	require.Equal(t, []string{
		"c system mask_default [] [] []",
		"e system mask_replace ['text'] ['xxx'] [false]",
		"v system mask_inner ['int', 'int'] ['1', ''] [false, true]",
	}, dmRows(t, d, "cassandra", "SELECT column_name, function_keyspace, function_name, function_argument_types, "+
		"function_argument_values, function_argument_nulls FROM system_schema.column_masks WHERE keyspace_name = 'ks'"))
	desc := strings.Join(rowsOf(t, admin.run("DESCRIBE TABLE ks.t")), "\n")
	require.Contains(t, desc, "c int MASKED WITH system.mask_default()")
	require.Contains(t, desc, "e text MASKED WITH system.mask_replace('xxx')")
	require.Contains(t, desc, "v text MASKED WITH system.mask_inner(1, null)")

	// Masks survive a restart; disabling masking shows the values.
	require.NoError(t, d.Close())
	d, err = Open("db", Options{FS: fs, Authenticator: true, Authorizer: true, DynamicDataMasking: true})
	require.NoError(t, err)
	as("cassandra").ok("REVOKE UNMASK ON ks.t FROM alice")
	require.Equal(t, []string{"1 0 xxx 5 s*****"}, dmRows(t, d, "alice", "SELECT * FROM ks.t WHERE k = 1 AND c = 10"))
	as("cassandra").ok("ALTER TABLE ks.t ALTER v DROP MASKED")
	require.Equal(t, []string{"1 0 xxx 5 secret"}, dmRows(t, d, "alice", "SELECT * FROM ks.t WHERE k = 1 AND c = 10"))
	require.NoError(t, d.Close())
	d, err = Open("db", Options{FS: fs, Authenticator: true, Authorizer: true})
	require.NoError(t, err)
	defer d.Close()
	require.Equal(t, []string{"1 10 abc 5 secret"}, dmRows(t, d, "alice", "SELECT * FROM ks.t WHERE k = 1 AND c = 10"))
}

// TestMaskingWithoutAuthorizer: without an authorizer everyone has UNMASK.
func TestMaskingWithoutAuthorizer(t *testing.T) {
	d, err := Open("db", Options{FS: vfs.NewMem(), DynamicDataMasking: true})
	require.NoError(t, err)
	defer d.Close()
	s := &session{t: t, d: d}
	s.ok("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
	s.ok("CREATE TABLE ks.t (k int MASKED WITH DEFAULT PRIMARY KEY, v text MASKED WITH mask_outer(1, 1, '#'))")
	s.ok("INSERT INTO ks.t (k, v) VALUES (1, 'abc')")
	require.Equal(t, []string{"1 abc"}, s.cqlRows("SELECT k, v FROM ks.t WHERE k = 1"))
}

// TestClusterMasking checks that Accord reads, which replicas evaluate,
// mask as the coordinator would.
func TestClusterMasking(t *testing.T) {
	c := newTestClusterWith(t, 3, func(o *Options) { o.Authenticator, o.Authorizer, o.DynamicDataMasking = true, true, true })
	as := func(user, q string) message.Message {
		p, err := c.nodes[0].Prepare("", q)
		require.NoError(t, err)
		return c.nodes[0].Execute(p, &RequestOptions{User: user, Consistency: quorum})
	}
	ok := func(user, q string) *message.RowsResult {
		t.Helper()
		res := as(user, q)
		if e, isErr := res.(message.Error); isErr {
			t.Fatalf("%s: %s", q, e.GetErrorMessage())
		}
		r, _ := res.(*message.RowsResult)
		return r
	}
	ok("cassandra", "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
	ok("cassandra", "CREATE TABLE ks.t (k int PRIMARY KEY, v text MASKED WITH mask_inner(1, 1), n int MASKED WITH DEFAULT) WITH transactional_mode = 'full'")
	for k := 0; k < 5; k++ {
		ok("cassandra", "INSERT INTO ks.t (k, v, n) VALUES ("+string(rune('0'+k))+", 'value', 42)")
	}
	ok("cassandra", "CREATE ROLE alice WITH PASSWORD = 'pw' AND LOGIN = true")
	ok("cassandra", "GRANT SELECT ON ks.t TO alice")
	text := func(r *message.RowsResult) []string {
		var out []string
		for _, row := range r.Data {
			out = append(out, string(row[0])+" "+formatValue(types.IntType, row[1]))
		}
		return out
	}
	// A single-partition read and a range read, both Accord reads.
	require.Equal(t, []string{"v***e 0"}, text(ok("alice", "SELECT v, n FROM ks.t WHERE k = 1")))
	require.Equal(t, []string{"v***e 0", "v***e 0", "v***e 0", "v***e 0", "v***e 0"}, text(ok("alice", "SELECT v, n FROM ks.t")))
	require.Equal(t, []string{"value 42"}, text(ok("cassandra", "SELECT v, n FROM ks.t WHERE k = 1")))
	require.Len(t, ok("alice", "SELECT max(n) FROM ks.t").Data, 1)
	require.Equal(t, []byte{0, 0, 0, 0}, ok("alice", "SELECT max(n) FROM ks.t").Data[0][0])
}
