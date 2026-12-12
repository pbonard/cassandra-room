package cql

import (
	"errors"
	"testing"

	"github.com/pbonard/cassandra-room/internal/types"
	"github.com/stretchr/testify/require"
)

func TestParseStatements(t *testing.T) {
	for _, q := range []string{
		`USE my_keyspace;`,
		`USE "MyKs"`,
		`CREATE KEYSPACE IF NOT EXISTS cycling WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3} AND durable_writes = true;`,
		`CREATE TABLE IF NOT EXISTS cycling.cyclist_category (
			category text, points int, id uuid, lastname text STATIC,
			tags set<text>, scores list<int>, metadata map<text, frozen<tuple<int, text>>>,
			PRIMARY KEY ((category, points), id)
		) WITH CLUSTERING ORDER BY (id DESC) AND comment = 'test table' AND gc_grace_seconds = 10;`,
		`CREATE TABLE t (k int PRIMARY KEY, v text) WITH compaction = {'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T4'}`,
		// cassandra-stress's counter1: empty column definitions are allowed.
		"CREATE TABLE IF NOT EXISTS keyspace1.counter1 (key blob PRIMARY KEY,\n, \"C0\" counter,, \"C1\" counter,) WITH compression = {}",
		`SELECT id, WRITETIME(lastname), TTL(lastname), CAST(points AS double), token(category) FROM cycling.cyclist_category WHERE category = ? AND points IN (10, 20, 30) GROUP BY category, points ORDER BY id ASC PER PARTITION LIMIT 5 LIMIT 100 ALLOW FILTERING;`,
		`SELECT DISTINCT category, points FROM cycling.cyclist_category;`,
		`SELECT JSON id, lastname FROM cycling.cyclist_category WHERE category = :cat AND points = :pts;`,
		`SELECT * FROM t WHERE token(k) > token(5) AND token(k) <= ?`,
		`SELECT * FROM t WHERE k = 1 AND (c1, c2) >= (1, 'a') AND (c1, c2) < (2, 'b')`,
		`SELECT count(*) FROM system.local`,
		`INSERT INTO cycling.cyclist_category (category, points, id, lastname, tags) VALUES ('gc', 200, 123e4567-e89b-12d3-a456-426614174000, 'Doe', {'a', 'b'}) IF NOT EXISTS USING TTL 86400 AND TIMESTAMP 1700000000;`,
		`INSERT INTO cycling.cyclist_category JSON '{"category": "gc", "points": 100}' DEFAULT UNSET;`,
		`INSERT INTO cycling.events (id, script, dur, b, f, n) VALUES (1, $$select 'hello'$$, 12h30m, 0xCAFE, -1.5e3, -NaN);`,
		`INSERT INTO t (k, m, l, tu) VALUES (now(), {1: 'a', 2: 'b'}, [1, 2], (1, 'x'))`,
		`UPDATE cycling.cyclist_category USING TTL 300 SET lastname = 'Smith', tags = tags + {'c'}, metadata['k'] = (1, 'v'), points += 5 WHERE category = 'gc' AND points = 200 IF lastname = 'Doe';`,
		`UPDATE t SET l = [1] + l, c = c - 1 WHERE k = 0`,
		`DELETE lastname, metadata['k'], addr.zip FROM cycling.cyclist_category USING TIMESTAMP 1000 WHERE category = 'gc' AND points = 200 IF EXISTS;`,
		`BEGIN UNLOGGED BATCH USING TIMESTAMP 12345
			INSERT INTO cycling.cyclist_category (category, points, id) VALUES ('a', 1, 123e4567-e89b-12d3-a456-426614174000);
			UPDATE cycling.cyclist_category SET lastname = 'Lee' WHERE category = 'a' AND points = 1;
			DELETE FROM cycling.cyclist_category WHERE category = 'b' AND points = 2;
		APPLY BATCH;`,
		`TRUNCATE TABLE cycling.cyclist_category;`,
		`TRUNCATE t`,
		`DROP TABLE IF EXISTS cycling.cyclist_category;`,
		`DROP KEYSPACE ks`,
		`ALTER TABLE t ADD v2 int`,
		`ALTER TABLE t ADD (a int, b text)`,
		`ALTER TABLE t DROP v2`,
		`ALTER TABLE t WITH gc_grace_seconds = 0`,
		`ALTER KEYSPACE ks WITH durable_writes = false`,
		`-- comment
		/* block */ SELECT "key" FROM system.local // trailing`,
	} {
		_, err := Parse(q)
		require.NoError(t, err, q)
	}
}

func TestParseAST(t *testing.T) {
	p, err := Parse(`SELECT COUNT(*), id AS foo, Name, "Quoted", "Escaped""Quote" FROM "MyKS".riders WHERE a = :x AND b > ? LIMIT :lim`)
	require.NoError(t, err)
	s := p.Statement.(*Select)
	require.Equal(t, "MyKS", s.Keyspace)
	require.Equal(t, "riders", s.Table)
	require.Equal(t, []string{"x", "", "lim"}, p.Markers)
	require.True(t, s.Selectors[0].Expr.(*FuncSel).Star)
	require.Equal(t, "foo", s.Selectors[1].Alias)
	require.Equal(t, "name", s.Selectors[2].Expr.(*ColumnSel).Name)
	require.Equal(t, "Quoted", s.Selectors[3].Expr.(*ColumnSel).Name)
	require.Equal(t, `Escaped"Quote`, s.Selectors[4].Expr.(*ColumnSel).Name)
	require.Equal(t, ">", s.Where[1].Op)
	require.Equal(t, &Marker{Index: 2}, s.Limit)

	p, err = Parse(`CREATE TABLE ks.t (a int, b text, c frozen<map<text, int>>, s int static, PRIMARY KEY ((a, b), c)) WITH CLUSTERING ORDER BY (c DESC) AND gc_grace_seconds = 0 AND compaction = {'class': 'X'}`)
	require.NoError(t, err)
	ct := p.Statement.(*CreateTable)
	require.Equal(t, []string{"a", "b"}, ct.PartitionKey)
	require.Equal(t, []string{"c"}, ct.Clustering)
	require.Equal(t, "frozen<map<text, int>>", ct.Columns[2].Type)
	require.True(t, ct.Columns[3].Static)
	require.Equal(t, []Ordering{{Column: "c", Desc: true}}, ct.ClusteringOrder)
	require.Len(t, ct.Properties, 2)

	p, err = Parse(`UPDATE t USING TTL 5 SET a = a + 1, b = 'x', c = [1] + c, d -= {2} WHERE k = 1`)
	require.NoError(t, err)
	u := p.Statement.(*Update)
	ops := []string{}
	for _, o := range u.Operations {
		ops = append(ops, o.Op)
	}
	require.Equal(t, []string{"+", "=", "prepend", "-="}, ops)
	require.Equal(t, &Literal{Kind: types.LitInteger, Text: "5"}, u.Using.TTL)

	p, err = Parse(`INSERT INTO t (a, b, c, d) VALUES (-1, 1.5, 'it''s', 2d)`)
	require.NoError(t, err)
	ins := p.Statement.(*Insert)
	require.Equal(t, []Term{
		&Literal{types.LitInteger, "-1"}, &Literal{types.LitFloat, "1.5"},
		&Literal{types.LitString, "it's"}, &Literal{types.LitDuration, "2d"},
	}, ins.Values)

	p, err = Parse(`SELECT * FROM t WHERE k IN ? AND token(k) > 3`)
	require.NoError(t, err)
	s = p.Statement.(*Select)
	require.Equal(t, "IN", s.Where[0].Op)
	require.Equal(t, &Marker{0}, s.Where[0].Value)
	require.True(t, s.Where[1].Token)

	// IF ... IN (...) holds the values, as WHERE ... IN (...) does, not a tuple.
	p, err = Parse(`UPDATE t SET a = 1 WHERE k = 1 IF b IN (1, ?) AND c IN ? AND d IN ()`)
	require.NoError(t, err)
	u = p.Statement.(*Update)
	require.Equal(t, &ListLiteral{Elems: []Term{&Literal{types.LitInteger, "1"}, &Marker{0}}}, u.Conditions[0].Value)
	require.Equal(t, &Marker{1}, u.Conditions[1].Value)
	require.Equal(t, &ListLiteral{}, u.Conditions[2].Value)
}

func TestParseInvalid(t *testing.T) {
	for _, q := range []string{
		`SELECT FROM WHERE;`,
		`CREAT TABLE foo (id int PRIMARY KEY);`,
		`INSERT INTO foo (a, b) VALUES (1, );`,
		`SELECT * FROM ks.tbl WHERE a == 1;`,
		`SELECT * FROM t WHERE a = 'unterminated`,
		`SELECT * FROM t LIMIT 1 extra`,
	} {
		_, err := Parse(q)
		var se *SyntaxError
		require.True(t, errors.As(err, &se), "%q: %v", q, err)
	}
	_, err := Parse(`CREATE FUNCTION f (a int) RETURNS NULL ON NULL INPUT RETURNS int LANGUAGE java AS $$return a;$$`)
	var ue *UnsupportedError
	require.True(t, errors.As(err, &ue))
}

func BenchmarkParse(b *testing.B) {
	for i := 0; i < b.N; i++ {
		if _, err := Parse("SELECT peer, data_center, rack, tokens, rpc_address, schema_version FROM system.peers WHERE a = 1 AND b > ? LIMIT 10"); err != nil {
			b.Fatal(err)
		}
	}
}

func TestParseAuth(t *testing.T) {
	for _, q := range []string{
		`CREATE ROLE IF NOT EXISTS alice WITH PASSWORD = 'pw' AND LOGIN = true AND SUPERUSER = false`,
		`ALTER ROLE alice WITH PASSWORD = 'x'`,
		`DROP ROLE IF EXISTS alice`,
		`CREATE USER bob WITH PASSWORD 'pw' NOSUPERUSER`,
		`GRANT SELECT ON KEYSPACE ks TO alice`,
		`GRANT ALL PERMISSIONS ON ks.t TO alice`,
		`REVOKE MODIFY ON ALL KEYSPACES FROM alice`,
		`GRANT admin TO alice`,
		`LIST ROLES OF alice NORECURSIVE`,
		`LIST ALL PERMISSIONS OF alice`,
		`LIST SELECT ON TABLE ks.t`,
		`LIST USERS`,
	} {
		_, err := Parse(q)
		require.NoError(t, err, q)
	}
	p, err := Parse(`GRANT SELECT ON ks.t TO alice`)
	require.NoError(t, err)
	require.Equal(t, &GrantStmt{Permissions: []string{"SELECT"}, Resource: "data/ks/t", Grantee: "alice"}, p.Statement)
}

func TestParseTransaction(t *testing.T) {
	p, err := Parse(`BEGIN TRANSACTION
		LET a = (SELECT v FROM ks.t WHERE k = 1);
		LET b = (SELECT * FROM ks.t WHERE k = ?);
		SELECT a.v, b.v;
		IF a IS NOT NULL AND a.v > 3 AND 10 >= b.v THEN
			UPDATE ks.t SET v = a.v WHERE k = 2;
		ELSE IF b.v = ? THEN
			INSERT INTO ks.t (k, v) VALUES (3, b.v);
		ELSE
			DELETE FROM ks.t WHERE k = 4;
		END IF
		UPDATE ks.t SET v = 0 WHERE k = 5;
	COMMIT TRANSACTION`)
	require.NoError(t, err)
	tx := p.Statement.(*Transaction)
	require.Len(t, tx.Lets, 2)
	require.Len(t, tx.Returning, 2)
	require.Len(t, tx.Branches, 3)
	require.Len(t, tx.Branches[0].Conditions, 3)
	require.Equal(t, "IS NOT NULL", tx.Branches[0].Conditions[0].Op)
	require.Equal(t, &Reference{Tuple: "b", Column: "v"}, tx.Branches[0].Conditions[2].Right)
	require.True(t, tx.Branches[2].Else)
	require.Len(t, tx.Updates, 1)
	require.Equal(t, &Reference{Tuple: "a", Column: "v"}, tx.Branches[0].Updates[0].(*Update).Operations[0].Value)
	require.Len(t, p.Markers, 2)

	_, err = Parse("BEGIN TRANSACTION SELECT * FROM ks.t WHERE k = 1; COMMIT TRANSACTION")
	require.NoError(t, err)
	_, err = Parse("BEGIN TRANSACTION LET a = (SELECT * FROM ks.t WHERE k = 1); LET a = (SELECT * FROM ks.t WHERE k = 2); COMMIT TRANSACTION")
	require.Error(t, err)
	_, err = Parse("BEGIN TRANSACTION IF 1 = 1 THEN UPDATE ks.t SET v = 1 WHERE k = 1; END IF COMMIT TRANSACTION")
	require.Error(t, err)
}

func TestParseColumnMasks(t *testing.T) {
	p, err := Parse(`CREATE TABLE t (k int MASKED WITH DEFAULT PRIMARY KEY, v text static MASKED WITH system.mask_inner(1, null), n int MASKED WITH mask_null())`)
	require.NoError(t, err)
	ct := p.Statement.(*CreateTable)
	require.Equal(t, &ColumnMask{Function: "mask_default"}, ct.Columns[0].Mask)
	require.Equal(t, []string{"k"}, ct.PartitionKey)
	require.True(t, ct.Columns[1].Static)
	require.Equal(t, "system.mask_inner", ct.Columns[1].Mask.Function)
	require.Equal(t, []Term{&Literal{Kind: types.LitInteger, Text: "1"}, &Null{}}, ct.Columns[1].Mask.Args)
	require.Equal(t, &ColumnMask{Function: "mask_null"}, ct.Columns[2].Mask)

	p, err = Parse(`ALTER TABLE ks.t ALTER IF EXISTS v MASKED WITH mask_replace('x')`)
	require.NoError(t, err)
	a := p.Statement.(*AlterTable).Alter
	require.Equal(t, "v", a.Name)
	require.True(t, a.IfExists)
	require.Equal(t, "mask_replace", a.Mask.Function)
	p, err = Parse(`ALTER TABLE t ALTER v DROP MASKED`)
	require.NoError(t, err)
	require.Equal(t, &AlterColumn{Name: "v"}, p.Statement.(*AlterTable).Alter)
	p, err = Parse(`ALTER TABLE t ADD (a int MASKED WITH DEFAULT, b text)`)
	require.NoError(t, err)
	require.NotNil(t, p.Statement.(*AlterTable).Add[0].Mask)
	require.Nil(t, p.Statement.(*AlterTable).Add[1].Mask)
	_, err = Parse(`ALTER TABLE t ALTER v TYPE int`)
	require.Error(t, err)
}
