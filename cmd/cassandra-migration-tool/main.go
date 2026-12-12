// cassandra-migration-tool copies keyspaces from one cluster to another, such as from Apache Cassandra to
// cassandra-room: the tables, as the source's system_schema has them, then every row, each cell with its write
// timestamp and the TTL it has left, so last-write-wins and expiry go on as before. The elements of a set keep their
// own timestamps and TTLs too. Each table is then compared on both sides.
//
// Run it with the services that write to the source stopped: a write after a table was copied isn't brought over.
// Running it again only adds and overwrites: writes carry the source's timestamps, so a row copied twice ends the
// same, but rows deleted, columns set to null and set elements removed on the source since the last run stay on the
// destination. With -truncate, each destination table is emptied first, so a run copies the source as it is.
//
// A row with no regular column alive (its columns all in the primary key, or all null) is copied without a TTL of
// its own (it gets the table's default_time_to_live, from the time of the copy): the TTL of a row's primary key can't
// be read. Tables whose rows all expire this way can be left out (-skip).
//
// User-defined types are created before the tables. Lists, maps, counters and non-frozen user-defined types are
// refused. Secondary indexes, materialized views and triggers aren't copied: they are listed as warnings.
//
// It connects to the given address of each cluster only, not to the other nodes it learns of, so it works through
// a port forward. Logins come from SRC_CASSANDRA_USERNAME/SRC_CASSANDRA_PASSWORD and
// DST_CASSANDRA_USERNAME/DST_CASSANDRA_PASSWORD; with no username, it doesn't log in. For example:
//
//	SRC_CASSANDRA_USERNAME=... SRC_CASSANDRA_PASSWORD=... DST_CASSANDRA_USERNAME=... DST_CASSANDRA_PASSWORD=... \
//	go run ./cmd/cassandra-migration-tool -keyspaces app -src-port 9042 -src-ca ca.crt -dst-port 9043 -dst-ca ca.crt
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"flag"
	"fmt"
	"log"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"
)

type endpoint struct {
	host, serverName, ca, username, password string
	port                                     int
	tls                                      bool
}

type column struct {
	name, kind, order, typ string
	position               int
}

type table struct {
	keyspace, name string
	defaultTTL     int
	partition      []column
	clustering     []column
	scalars        []column // regular columns that aren't multi-cell collections
	sets           []column // non-frozen set<...>: each element has its own timestamp and TTL
}

type write struct {
	stmt string
	args []any
}

func main() {
	var src, dst endpoint
	flag.StringVar(&src.host, "src-host", "127.0.0.1", "source address")
	flag.IntVar(&src.port, "src-port", 9042, "source CQL port")
	flag.BoolVar(&src.tls, "src-tls", true, "connect to the source over TLS")
	flag.StringVar(&src.serverName, "src-server-name", "", "name the source's certificate is checked against (default: -src-host)")
	flag.StringVar(&src.ca, "src-ca", "", "PEM CA of the source's certificate (default: the system's)")
	flag.StringVar(&dst.host, "dst-host", "127.0.0.1", "destination address")
	flag.IntVar(&dst.port, "dst-port", 9042, "destination CQL port")
	flag.BoolVar(&dst.tls, "dst-tls", true, "connect to the destination over TLS")
	flag.StringVar(&dst.serverName, "dst-server-name", "", "name the destination's certificate is checked against (default: -dst-host)")
	flag.StringVar(&dst.ca, "dst-ca", "", "PEM CA of the destination's certificate (default: the system's)")
	keyspaces := flag.String("keyspaces", "", "comma-separated keyspaces to copy (required)")
	skip := flag.String("skip", "", "comma-separated tables to leave out, in every keyspace: short-lived ones whose rows have no regular column to read their TTL from")
	workers := flag.Int("workers", 16, "concurrent writes")
	dryRun := flag.Bool("dry-run", false, "print the schema and count the source's rows, write nothing")
	truncate := flag.Bool("truncate", false, "empty each destination table before copying into it, so rows deleted on the source since an earlier run go too")
	flag.Parse()
	if strings.TrimSpace(*keyspaces) == "" {
		fmt.Fprintln(os.Stderr, "-keyspaces is required")
		flag.Usage()
		os.Exit(2)
	}
	if *workers < 1 {
		fmt.Fprintln(os.Stderr, "-workers must be at least 1")
		flag.Usage()
		os.Exit(2)
	}
	if !*dryRun && src.host == dst.host && src.port == dst.port {
		log.Fatal("the source and the destination are the same address: give -dst-host or -dst-port")
	}
	src.username, src.password = os.Getenv("SRC_CASSANDRA_USERNAME"), os.Getenv("SRC_CASSANDRA_PASSWORD")
	dst.username, dst.password = os.Getenv("DST_CASSANDRA_USERNAME"), os.Getenv("DST_CASSANDRA_PASSWORD")

	ctx := context.Background()
	srcSession, err := connect(src)
	if err != nil {
		log.Fatalf("connecting to the source: %v", err)
	}
	defer srcSession.Close()
	var dstSession *gocql.Session
	if !*dryRun {
		if dstSession, err = connect(dst); err != nil {
			log.Fatalf("connecting to the destination: %v", err)
		}
		defer dstSession.Close()
	}

	skipped := map[string]bool{}
	for t := range strings.SplitSeq(*skip, ",") {
		if t = strings.TrimSpace(t); t != "" {
			skipped[t] = true
		}
	}

	failed := false
	for ks := range strings.SplitSeq(*keyspaces, ",") {
		if ks = strings.TrimSpace(ks); ks == "" {
			continue
		}
		sch, err := readSchema(ctx, srcSession, ks)
		if err != nil {
			log.Fatalf("reading %s's schema: %v", ks, err)
		}
		for _, w := range sch.warnings {
			log.Printf("WARNING: %s", w)
		}
		log.Printf("%s", sch.keyspace)
		if !*dryRun {
			if err := dstSession.Query(sch.keyspace).ExecContext(ctx); err != nil {
				log.Fatalf("creating keyspace %s: %v", ks, err)
			}
		}
		for _, stmt := range sch.types {
			log.Printf("%s", stmt)
			if !*dryRun {
				if err := dstSession.Query(stmt).ExecContext(ctx); err != nil {
					log.Fatalf("creating a type in %s: %v", ks, err)
				}
			}
		}
		tables := sch.tables
		for _, t := range tables {
			if skipped[t.name] {
				log.Printf("%s.%s: skipped", ks, t.name)
				continue
			}
			stmt := createTable(t)
			if *dryRun {
				log.Printf("%s", stmt)
				n, err := countRows(ctx, srcSession, t)
				if err != nil {
					log.Fatalf("counting %s.%s: %v", ks, t.name, err)
				}
				log.Printf("%s.%s: %d rows", ks, t.name, n)
				continue
			}
			if err := dstSession.Query(stmt).ExecContext(ctx); err != nil {
				log.Fatalf("creating %s.%s: %v", ks, t.name, err)
			}
			if *truncate {
				if err := dstSession.Query(fmt.Sprintf("TRUNCATE %q.%q", ks, t.name)).ExecContext(ctx); err != nil {
					log.Fatalf("truncating %s.%s: %v", ks, t.name, err)
				}
			}
			start := time.Now()
			rows, writes, err := copyTable(ctx, srcSession, dstSession, t, *workers)
			if err != nil {
				log.Fatalf("copying %s.%s: %v", ks, t.name, err)
			}
			srcRows, dstRows, diffs, err := compareTable(ctx, srcSession, dstSession, t, time.Since(start))
			if err != nil {
				log.Fatalf("comparing %s.%s: %v", ks, t.name, err)
			}
			status := "ok"
			if len(diffs) > 0 {
				status = fmt.Sprintf("%d DIFFERENCES", len(diffs))
				failed = true
			}
			log.Printf("%s.%s: copied %d rows (%d writes) in %s; rows now: source %d, destination %d; values, timestamps and TTLs: %s",
				ks, t.name, rows, writes, time.Since(start).Round(time.Millisecond), srcRows, dstRows, status)
			for i, d := range diffs {
				if i == 10 {
					log.Printf("  ...")
					break
				}
				log.Printf("  %s", d)
			}
		}
	}
	if failed {
		log.Fatal("some tables differ: with the writers stopped, copy again with -truncate (without it, a run only adds and overwrites), or look at those rows")
	}
}

func connect(e endpoint) (*gocql.Session, error) {
	cluster := gocql.NewCluster(e.host)
	cluster.Port = e.port
	// only the given address, not the addresses the nodes advertise, which a port forward can't reach
	cluster.DisableInitialHostLookup = true
	if e.username != "" {
		cluster.Authenticator = gocql.PasswordAuthenticator{Username: e.username, Password: e.password}
	}
	cluster.Consistency = gocql.LocalQuorum
	cluster.Timeout = time.Minute
	cluster.ConnectTimeout = 30 * time.Second
	cluster.PageSize = 1000
	if !e.tls {
		return gocql.NewSession(*cluster)
	}
	// with no ServerName, the driver checks the certificate against the host
	cfg := &tls.Config{ServerName: e.serverName, MinVersion: tls.VersionTLS12}
	if e.ca != "" {
		pem, err := os.ReadFile(e.ca)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("no certificate in %s", e.ca)
		}
		cfg.RootCAs = pool
	}
	cluster.SslOpts = &gocql.SslOptions{Config: cfg, EnableHostVerification: true}
	return gocql.NewSession(*cluster)
}

// schema is what readSchema found of a keyspace: the statements creating it and its types, in order, its tables, and
// what isn't copied.
type schema struct {
	keyspace string
	types    []string
	tables   []*table
	warnings []string
}

func readSchema(ctx context.Context, s *gocql.Session, ks string) (*schema, error) {
	sch := &schema{}
	var replication map[string]string
	if err := s.Query(`SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = ?`, ks).ScanContext(ctx, &replication); err != nil {
		return nil, fmt.Errorf("keyspace %s: %w", ks, err)
	}
	var parts []string
	for k, v := range replication {
		if k == "class" {
			v = strings.TrimPrefix(v, "org.apache.cassandra.locator.")
		}
		parts = append(parts, fmt.Sprintf("'%s': '%s'", k, v))
	}
	sort.Strings(parts)
	sch.keyspace = fmt.Sprintf("CREATE KEYSPACE IF NOT EXISTS %q WITH replication = {%s}", ks, strings.Join(parts, ", "))

	udts, err := readTypes(ctx, s, ks)
	if err != nil {
		return nil, err
	}
	if sch.types, err = createTypes(ks, udts); err != nil {
		return nil, err
	}
	if sch.warnings, err = notCopied(ctx, s, ks); err != nil {
		return nil, err
	}

	tables := map[string]*table{}
	iter := s.Query(`SELECT table_name, default_time_to_live FROM system_schema.tables WHERE keyspace_name = ?`, ks).IterContext(ctx)
	var name string
	var ttl int
	for iter.Scan(&name, &ttl) {
		tables[name] = &table{keyspace: ks, name: name, defaultTTL: ttl}
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}

	iter = s.Query(`SELECT table_name, column_name, kind, position, clustering_order, type
		FROM system_schema.columns WHERE keyspace_name = ?`, ks).IterContext(ctx)
	var c column
	for iter.Scan(&name, &c.name, &c.kind, &c.position, &c.order, &c.typ) {
		t := tables[name]
		if t == nil {
			continue
		}
		switch c.kind {
		case "partition_key":
			t.partition = append(t.partition, c)
		case "clustering":
			t.clustering = append(t.clustering, c)
		case "regular":
			switch {
			case strings.HasPrefix(c.typ, "set<"):
				t.sets = append(t.sets, c)
			case strings.HasPrefix(c.typ, "list<"), strings.HasPrefix(c.typ, "map<"), c.typ == "counter":
				return nil, fmt.Errorf("%s.%s: column %s is %s, which this tool doesn't copy", ks, name, c.name, c.typ)
			case udts.has(c.typ):
				return nil, fmt.Errorf("%s.%s: column %s is a non-frozen %s, which this tool doesn't copy", ks, name, c.name, c.typ)
			default:
				t.scalars = append(t.scalars, c)
			}
		default:
			return nil, fmt.Errorf("%s.%s: column %s is %s, which this tool doesn't copy", ks, name, c.name, c.kind)
		}
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}

	var out []*table
	for _, t := range tables {
		byPosition := func(cs []column) { sort.Slice(cs, func(i, j int) bool { return cs[i].position < cs[j].position }) }
		byPosition(t.partition)
		byPosition(t.clustering)
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	sch.tables = out
	return sch, nil
}

type udt struct {
	name               string
	fieldNames, fields []string // field names and their types, as system_schema.types has them
}

type udtSet map[string]*udt

// has reports whether typ, a column's type as system_schema.columns writes it, is one of the types (non-frozen).
func (u udtSet) has(typ string) bool {
	_, ok := u[unquote(typ)]
	return ok
}

func unquote(name string) string {
	if len(name) >= 2 && name[0] == '"' && name[len(name)-1] == '"' {
		return strings.ReplaceAll(name[1:len(name)-1], `""`, `"`)
	}
	return name
}

func readTypes(ctx context.Context, s *gocql.Session, ks string) (udtSet, error) {
	out := udtSet{}
	iter := s.Query(`SELECT type_name, field_names, field_types FROM system_schema.types WHERE keyspace_name = ?`, ks).IterContext(ctx)
	var u udt
	for iter.Scan(&u.name, &u.fieldNames, &u.fields) {
		c := u
		out[c.name] = &c
		u = udt{}
	}
	return out, iter.Close()
}

// createTypes returns the CREATE TYPE statements of the types, each after the types its fields use.
func createTypes(ks string, udts udtSet) ([]string, error) {
	pending := map[string]bool{}
	for n := range udts {
		pending[n] = true
	}
	uses := func(u *udt) bool { // whether u's fields use a type not created yet
		for _, f := range u.fields {
			for _, w := range strings.FieldsFunc(f, func(r rune) bool { return strings.ContainsRune("<>, ", r) }) {
				if n := unquote(w); n != u.name && pending[n] {
					return true
				}
			}
		}
		return false
	}
	var out []string
	for len(pending) > 0 {
		var ready []string
		for n := range pending {
			if !uses(udts[n]) {
				ready = append(ready, n)
			}
		}
		if len(ready) == 0 {
			return nil, fmt.Errorf("%s: the types %v use each other", ks, pending)
		}
		sort.Strings(ready)
		for _, n := range ready {
			u := udts[n]
			var defs []string
			for i, f := range u.fieldNames {
				defs = append(defs, fmt.Sprintf("%q %s", f, u.fields[i]))
			}
			out = append(out, fmt.Sprintf("CREATE TYPE IF NOT EXISTS %q.%q (%s)", ks, n, strings.Join(defs, ", ")))
			delete(pending, n)
		}
	}
	return out, nil
}

// notCopied lists the keyspace's secondary indexes, materialized views and triggers, which this tool doesn't create.
func notCopied(ctx context.Context, s *gocql.Session, ks string) ([]string, error) {
	var out []string
	for _, q := range []struct{ what, query string }{
		{"secondary index", `SELECT table_name, index_name FROM system_schema.indexes WHERE keyspace_name = ?`},
		{"materialized view", `SELECT base_table_name, view_name FROM system_schema.views WHERE keyspace_name = ?`},
		{"trigger", `SELECT table_name, trigger_name FROM system_schema.triggers WHERE keyspace_name = ?`},
	} {
		iter := s.Query(q.query, ks).IterContext(ctx)
		var table, name string
		for iter.Scan(&table, &name) {
			out = append(out, fmt.Sprintf("%s.%s: the %s %s isn't copied (cassandra-room has none; create it yourself on another destination)", ks, table, q.what, name))
		}
		if err := iter.Close(); err != nil {
			return nil, fmt.Errorf("%s: reading %ss: %w", ks, q.what, err)
		}
	}
	sort.Strings(out)
	return out, nil
}

func createTable(t *table) string {
	var defs, pk, order []string
	for _, c := range t.columns() {
		defs = append(defs, fmt.Sprintf("%q %s", c.name, c.typ))
	}
	for _, c := range t.partition {
		pk = append(pk, fmt.Sprintf("%q", c.name))
	}
	key := "(" + strings.Join(pk, ", ") + ")"
	for _, c := range t.clustering {
		key += fmt.Sprintf(", %q", c.name)
		order = append(order, fmt.Sprintf("%q %s", c.name, strings.ToUpper(c.order)))
	}
	stmt := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %q.%q (%s, PRIMARY KEY (%s))", t.keyspace, t.name, strings.Join(defs, ", "), key)
	var with []string
	if len(order) > 0 {
		with = append(with, "CLUSTERING ORDER BY ("+strings.Join(order, ", ")+")")
	}
	if t.defaultTTL > 0 {
		with = append(with, fmt.Sprintf("default_time_to_live = %d", t.defaultTTL))
	}
	if len(with) > 0 {
		stmt += " WITH " + strings.Join(with, " AND ")
	}
	return stmt
}

func (t *table) keys() []column { return append(append([]column{}, t.partition...), t.clustering...) }

func (t *table) columns() []column {
	return append(append(t.keys(), t.scalars...), t.sets...)
}

func countRows(ctx context.Context, s *gocql.Session, t *table) (int, error) {
	var names []string
	for _, c := range t.keys() {
		names = append(names, fmt.Sprintf("%q", c.name))
	}
	iter := s.Query(fmt.Sprintf("SELECT %s FROM %q.%q", strings.Join(names, ", "), t.keyspace, t.name)).IterContext(ctx)
	n := 0
	for {
		rd, err := iter.RowData()
		if err != nil {
			return 0, err
		}
		if !iter.Scan(rd.Values...) {
			break
		}
		n++
	}
	return n, iter.Close()
}

func copyTable(ctx context.Context, src, dst *gocql.Session, t *table, workers int) (rows int, writes int64, err error) {
	keys := t.keys()

	jobs := make(chan write, workers*4)
	var wg sync.WaitGroup
	var firstErr error
	var errOnce sync.Once
	var count atomic.Int64
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	for range workers {
		wg.Go(func() {
			for w := range jobs {
				if err := dst.Query(w.stmt, w.args...).ExecContext(ctx); err != nil {
					errOnce.Do(func() { firstErr = fmt.Errorf("%s: %w", w.stmt, err); cancel() })
					continue
				}
				count.Add(1)
			}
		})
	}
	send := func(w write) bool {
		select {
		case jobs <- w:
			return true
		case <-ctx.Done():
			return false
		}
	}

	var keyNames, keyMarks, where []string
	for _, c := range keys {
		keyNames = append(keyNames, fmt.Sprintf("%q", c.name))
		keyMarks = append(keyMarks, "?")
		where = append(where, fmt.Sprintf("%q = ?", c.name))
	}
	nk, ns, nset := len(keys), len(t.scalars), len(t.sets)

	iter := src.Query(t.selectAll(true)).IterContext(ctx)
	for ctx.Err() == nil {
		rd, rerr := iter.RowData()
		if rerr != nil {
			err = rerr
			break
		}
		for i := range ns {
			rd.Values[nk+ns+nset+2*i] = new(*int64) // nil when the cell is null, unlike a timestamp of 0
		}
		if !iter.Scan(rd.Values...) {
			break
		}
		v := make([]any, len(rd.Values))
		for i, p := range rd.Values {
			v[i] = reflect.ValueOf(p).Elem().Interface()
		}
		keyVals := v[:nk]
		meta := v[nk+ns+nset:]
		wrote := false

		// scalars written together share a timestamp and TTL: one insert per (timestamp, TTL)
		type stamp struct {
			ts  int64
			ttl int
		}
		groups := map[stamp][]int{}
		for i := range ns {
			wt := meta[2*i].(*int64)
			if wt == nil { // null: no cell
				continue
			}
			ts, ttl := *wt, int(asInt64(meta[2*i+1]))
			groups[stamp{ts, ttl}] = append(groups[stamp{ts, ttl}], i)
		}
		for st, cols := range groups {
			names, marks, args := append([]string{}, keyNames...), append([]string{}, keyMarks...), append([]any{}, keyVals...)
			for _, i := range cols {
				names = append(names, fmt.Sprintf("%q", t.scalars[i].name))
				marks = append(marks, "?")
				args = append(args, v[nk+i])
			}
			args = append(args, st.ts, st.ttl)
			if !send(write{fmt.Sprintf("INSERT INTO %q.%q (%s) VALUES (%s) USING TIMESTAMP ? AND TTL ?",
				t.keyspace, t.name, strings.Join(names, ", "), strings.Join(marks, ", ")), args}) {
				break
			}
			wrote = true
		}

		// set elements: appended in groups of the same timestamp and TTL, as an update, which adds no row marker
		for j, c := range t.sets {
			elems := reflect.ValueOf(v[nk+ns+j])
			tss := reflect.ValueOf(meta[2*(ns+j)])
			ttls := reflect.ValueOf(meta[2*(ns+j)+1])
			if elems.Kind() != reflect.Slice || elems.Len() == 0 {
				continue
			}
			if tss.Kind() != reflect.Slice || tss.Len() != elems.Len() {
				err = fmt.Errorf("%s.%s: writetime(%s) has %v for %d elements", t.keyspace, t.name, c.name, meta[2*(ns+j)], elems.Len())
				break
			}
			setGroups := map[stamp]reflect.Value{}
			var order []stamp
			for e := range elems.Len() {
				st := stamp{ts: asInt64(tss.Index(e).Interface())}
				if ttls.Kind() == reflect.Slice && e < ttls.Len() {
					st.ttl = int(asInt64(ttls.Index(e).Interface()))
				}
				g, ok := setGroups[st]
				if !ok {
					g = reflect.MakeSlice(elems.Type(), 0, 1)
					order = append(order, st)
				}
				setGroups[st] = reflect.Append(g, elems.Index(e))
			}
			for _, st := range order {
				args := append([]any{st.ts, st.ttl, setGroups[st].Interface()}, keyVals...)
				if !send(write{fmt.Sprintf("UPDATE %q.%q USING TIMESTAMP ? AND TTL ? SET %q = %q + ? WHERE %s",
					t.keyspace, t.name, c.name, c.name, strings.Join(where, " AND ")), args}) {
					break
				}
				wrote = true
			}
		}
		if err != nil {
			break
		}

		// nothing but the primary key: the row marker alone, whose timestamp and TTL can't be read
		if !wrote {
			if !send(write{fmt.Sprintf("INSERT INTO %q.%q (%s) VALUES (%s)",
				t.keyspace, t.name, strings.Join(keyNames, ", "), strings.Join(keyMarks, ", ")), append([]any{}, keyVals...)}) {
				break
			}
		}
		rows++
	}
	if cerr := iter.Close(); cerr != nil && err == nil {
		err = cerr
	}
	close(jobs)
	wg.Wait()
	if err == nil {
		err = firstErr
	}
	return rows, count.Load(), err
}

// asInt64 reads writetime (bigint) and ttl (int) values, plain or in pointers, nil as 0.
func asInt64(v any) int64 {
	rv := reflect.ValueOf(v)
	for rv.IsValid() && rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return 0
		}
		rv = rv.Elem()
	}
	if !rv.IsValid() {
		return 0
	}
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int()
	}
	return 0
}

// selectAll selects the keys, scalars and sets, then writetime and ttl of each scalar, then, with setMeta, of each set
// (a list, one per element: Cassandra 5 has them, cassandra-room doesn't).
func (t *table) selectAll(setMeta bool) string {
	var sel []string
	for _, c := range t.columns() {
		sel = append(sel, fmt.Sprintf("%q", c.name))
	}
	meta := t.scalars
	if setMeta {
		meta = append(append([]column{}, t.scalars...), t.sets...)
	}
	for _, c := range meta {
		sel = append(sel, fmt.Sprintf("writetime(%q)", c.name), fmt.Sprintf("ttl(%q)", c.name))
	}
	return fmt.Sprintf("SELECT %s FROM %q.%q", strings.Join(sel, ", "), t.keyspace, t.name)
}

type rowSnapshot struct {
	cells string  // the values, and the scalars' write timestamps
	ttls  []int64 // of each scalar
}

// cqlText formats a value unambiguously: strings quoted, blobs in hex, collections and UDTs element by element (with
// their strings quoted too), so that distinct values never print the same.
func cqlText(v any) string {
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		return "null"
	}
	if (rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Map || rv.Kind() == reflect.Slice) && rv.IsNil() {
		return "null"
	}
	switch x := v.(type) {
	case string:
		return strconv.Quote(x)
	case []byte:
		return "0x" + hex.EncodeToString(x)
	case fmt.Stringer: // uuid, inet, timestamp, decimal, ...
		return x.String()
	}
	switch rv.Kind() {
	case reflect.Pointer:
		return cqlText(rv.Elem().Interface())
	case reflect.Slice, reflect.Array:
		elems := make([]string, rv.Len())
		for i := range elems {
			elems[i] = cqlText(rv.Index(i).Interface())
		}
		return "[" + strings.Join(elems, ", ") + "]"
	case reflect.Map:
		var entries []string
		for _, k := range rv.MapKeys() {
			entries = append(entries, cqlText(k.Interface())+": "+cqlText(rv.MapIndex(k).Interface()))
		}
		sort.Strings(entries)
		return "{" + strings.Join(entries, ", ") + "}"
	}
	return fmt.Sprintf("%v", v)
}

func snapshot(ctx context.Context, s *gocql.Session, t *table) (map[string]rowSnapshot, error) {
	nk, ns, nv := len(t.keys()), len(t.scalars), len(t.scalars)+len(t.sets)
	out := map[string]rowSnapshot{}
	iter := s.Query(t.selectAll(false)).IterContext(ctx)
	for {
		rd, err := iter.RowData()
		if err != nil {
			return nil, err
		}
		for i := range ns {
			rd.Values[nk+nv+2*i] = new(*int64) // nil when the cell is null, unlike a timestamp of 0
		}
		if !iter.Scan(rd.Values...) {
			break
		}
		v := make([]any, len(rd.Values))
		for i, p := range rd.Values {
			v[i] = reflect.ValueOf(p).Elem().Interface()
		}
		var r rowSnapshot
		var cells []string
		for i := range ns {
			wt, ttl := v[nk+nv+2*i].(*int64), v[nk+nv+2*i+1]
			if wt == nil {
				cells = append(cells, "null") // a null scalar reads as its type's zero value
				continue
			}
			cells = append(cells, fmt.Sprintf("%s@%d", cqlText(v[nk+i]), *wt))
			r.ttls = append(r.ttls, asInt64(ttl))
		}
		for i := ns; i < nv; i++ {
			// an empty set is null: either reads as nothing
			if rv := reflect.ValueOf(v[nk+i]); rv.Kind() == reflect.Slice && rv.Len() == 0 {
				cells = append(cells, "[]")
				continue
			}
			cells = append(cells, cqlText(v[nk+i]))
		}
		r.cells = strings.Join(cells, " ")
		keys := make([]string, nk)
		for i := range keys {
			keys[i] = cqlText(v[i])
		}
		out[strings.Join(keys, ", ")] = r
	}
	return out, iter.Close()
}

// compareTable compares every row on both sides: values, the scalars' write timestamps, and their TTLs, which may have
// gone down by the time the copy took and a few seconds more. Sets are compared by value: cassandra-room has no
// writetime or ttl of a set's elements.
func compareTable(ctx context.Context, src, dst *gocql.Session, t *table, took time.Duration) (srcRows, dstRows int, diffs []string, err error) {
	a, err := snapshot(ctx, src, t)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("source: %w", err)
	}
	b, err := snapshot(ctx, dst, t)
	if err != nil {
		return 0, 0, nil, fmt.Errorf("destination: %w", err)
	}
	slack := int64(took.Seconds()) + 5
	for k, ra := range a {
		rb, ok := b[k]
		switch {
		case !ok:
			diffs = append(diffs, fmt.Sprintf("[%s] missing in the destination", k))
		case ra.cells != rb.cells:
			diffs = append(diffs, fmt.Sprintf("[%s] source %s, destination %s", k, ra.cells, rb.cells))
		case len(ra.ttls) != len(rb.ttls):
			diffs = append(diffs, fmt.Sprintf("[%s] TTLs: source %v, destination %v", k, ra.ttls, rb.ttls))
		default:
			for i := range ra.ttls {
				if (ra.ttls[i] == 0) != (rb.ttls[i] == 0) || ra.ttls[i]-rb.ttls[i] > slack || rb.ttls[i]-ra.ttls[i] > slack {
					diffs = append(diffs, fmt.Sprintf("[%s] TTLs: source %v, destination %v", k, ra.ttls, rb.ttls))
					break
				}
			}
		}
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			diffs = append(diffs, fmt.Sprintf("[%s] only in the destination", k))
		}
	}
	sort.Strings(diffs)
	return len(a), len(b), diffs, nil
}
