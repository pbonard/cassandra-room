package dc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	gocql "github.com/apache/cassandra-gocql-driver/v2"

	"github.com/pbonard/cassandra-room/internal/operator/catalog"
)

// SchemaError is a schema a restore cannot create as asked: retrying does
// not help.
type SchemaError struct{ Msg string }

func (e *SchemaError) Error() string { return e.Msg }

const ntsClass = "org.apache.cassandra.locator.NetworkTopologyStrategy"

// DescribeSchema records keyspaces' schema: their replication, then their
// types and tables as DESCRIBE KEYSPACE gives them. A keyspace that no
// longer exists is left out.
func (CQLRoles) DescribeSchema(ctx context.Context, c Conn, user, password string, keyspaces []string) (*catalog.Schema, error) {
	s, err := session(c, user, password)
	if err != nil {
		return nil, err
	}
	defer s.Close()
	out := &catalog.Schema{RecordedAt: time.Now().UTC()}
	for _, ks := range keyspaces {
		k, ok, err := keyspaceOf(ctx, s, ks)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		if k.Elements, err = describe(ctx, s, ks); err != nil {
			return nil, err
		}
		out.Keyspaces = append(out.Keyspaces, k)
	}
	return out, nil
}

// CreateSchema creates the keyspaces, types and tables of a backup's
// schema that the cluster lacks, and returns them ("keyspace",
// "keyspace.name"). What exists is left as it is. replication, if set,
// replaces the replication of the keyspaces it creates
// (NetworkTopologyStrategy, factor by data center); otherwise every data
// center a keyspace replicates to must be one of the cluster's.
func (CQLRoles) CreateSchema(ctx context.Context, c Conn, user, password string, schema *catalog.Schema, replication map[string]int32) ([]string, error) {
	s, err := session(c, user, password)
	if err != nil {
		return nil, err
	}
	defer s.Close()
	dcs, err := datacenters(ctx, s)
	if err != nil {
		return nil, err
	}
	var created []string
	for _, k := range schema.Keyspaces {
		_, exists, err := keyspaceOf(ctx, s, k.Name)
		if err != nil {
			return created, err
		}
		if !exists {
			repl, err := RestoredReplication(k, replication, dcs)
			if err != nil {
				return created, err
			}
			if err := s.Query(KeyspaceCQL(k.Name, repl, k.DurableWrites)).WithContext(ctx).Exec(); err != nil {
				return created, fmt.Errorf("creating keyspace %s: %w", k.Name, err)
			}
			created = append(created, k.Name)
		}
		have, err := describe(ctx, s, k.Name)
		if err != nil {
			return created, err
		}
		for _, e := range MissingElements(k.Elements, have) {
			stmt, ok := IfNotExists(e.CQL)
			if !ok {
				continue // a virtual table, or nothing CQL creates
			}
			if err := s.Query(stmt).WithContext(ctx).Exec(); err != nil {
				return created, fmt.Errorf("creating %s %s.%s: %w", e.Type, k.Name, e.Name, err)
			}
			created = append(created, k.Name+"."+e.Name)
		}
	}
	return created, nil
}

// keyspaceOf reads a keyspace's replication; ok is false if it does not
// exist.
func keyspaceOf(ctx context.Context, s *gocql.Session, name string) (k catalog.KeyspaceSchema, ok bool, err error) {
	k.Name = name
	err = s.Query("SELECT replication, durable_writes FROM system_schema.keyspaces WHERE keyspace_name = ?", name).
		WithContext(ctx).Scan(&k.Replication, &k.DurableWrites)
	if errors.Is(err, gocql.ErrNotFound) {
		return k, false, nil
	}
	if err != nil {
		return k, false, fmt.Errorf("reading keyspace %s: %w", name, err)
	}
	return k, true, nil
}

// describe lists a keyspace's types and tables.
func describe(ctx context.Context, s *gocql.Session, keyspace string) ([]catalog.SchemaElement, error) {
	iter := s.Query("DESCRIBE KEYSPACE " + quoteIdent(keyspace)).WithContext(ctx).Iter()
	var out []catalog.SchemaElement
	var ks, typ, name, stmt string
	for iter.Scan(&ks, &typ, &name, &stmt) {
		if typ == "keyspace" {
			continue
		}
		out = append(out, catalog.SchemaElement{Type: typ, Name: name, CQL: stmt})
	}
	if err := iter.Close(); err != nil {
		return nil, fmt.Errorf("describing keyspace %s: %w", keyspace, err)
	}
	return out, nil
}

// datacenters are the cluster's data centers, as the node connected to
// sees them.
func datacenters(ctx context.Context, s *gocql.Session) ([]string, error) {
	seen := map[string]bool{}
	for _, q := range []string{"SELECT data_center FROM system.local", "SELECT data_center FROM system.peers_v2"} {
		iter := s.Query(q).WithContext(ctx).Iter()
		var dc string
		for iter.Scan(&dc) {
			if dc != "" {
				seen[dc] = true
			}
		}
		if err := iter.Close(); err != nil {
			return nil, fmt.Errorf("listing data centers: %w", err)
		}
	}
	out := make([]string, 0, len(seen))
	for dc := range seen {
		out = append(out, dc)
	}
	sort.Strings(out)
	return out, nil
}

// RestoredReplication is the replication a restore creates a keyspace
// with: override's (NetworkTopologyStrategy), or the backup's, whose data
// centers must all be in dcs.
func RestoredReplication(k catalog.KeyspaceSchema, override map[string]int32, dcs []string) (map[string]string, error) {
	has := func(dc string) bool { return slices.Contains(dcs, dc) }
	if len(override) > 0 {
		out := map[string]string{"class": ntsClass}
		for dc, rf := range override {
			if !has(dc) {
				return nil, &SchemaError{fmt.Sprintf("replication names data center %s, which the cluster does not have (it has %s)",
					dc, strings.Join(dcs, ", "))}
			}
			out[dc] = strconv.Itoa(int(rf))
		}
		return out, nil
	}
	out := map[string]string{}
	nts := strings.HasSuffix(k.Replication["class"], "NetworkTopologyStrategy")
	for opt, v := range k.Replication {
		out[opt] = v
		if nts && opt != "class" && opt != "replication_factor" && !has(opt) {
			return nil, &SchemaError{fmt.Sprintf("keyspace %s replicates to data center %s, which the cluster does not have (it has %s): set the restore's replication",
				k.Name, opt, strings.Join(dcs, ", "))}
		}
	}
	return out, nil
}

// KeyspaceCQL creates a keyspace unless it exists.
func KeyspaceCQL(name string, replication map[string]string, durable bool) string {
	return fmt.Sprintf("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {%s} AND durable_writes = %t",
		quoteIdent(name), replicationOptions(replication), durable)
}

// MissingElements are want's elements that have does not hold, in want's
// order.
func MissingElements(want, have []catalog.SchemaElement) []catalog.SchemaElement {
	got := map[[2]string]bool{}
	for _, e := range have {
		got[[2]string{e.Type, e.Name}] = true
	}
	var out []catalog.SchemaElement
	for _, e := range want {
		if !got[[2]string{e.Type, e.Name}] {
			out = append(out, e)
		}
	}
	return out
}

// IfNotExists makes a DESCRIBE statement creating a type or table
// idempotent; ok is false for any other statement (a virtual table's is a
// comment).
func IfNotExists(stmt string) (string, bool) {
	stmt = strings.TrimSuffix(strings.TrimSpace(stmt), ";")
	for _, p := range []string{"CREATE TABLE ", "CREATE TYPE "} {
		if rest, ok := strings.CutPrefix(stmt, p); ok {
			if strings.HasPrefix(rest, "IF NOT EXISTS ") {
				return stmt, true
			}
			return p + "IF NOT EXISTS " + rest, true
		}
	}
	return "", false
}

// Replication reads the replication of every user keyspace (not the
// system ones, whose replication the server manages).
func (CQLRoles) Replication(ctx context.Context, c Conn, user, password string) (map[string]map[string]string, error) {
	s, err := session(c, user, password)
	if err != nil {
		return nil, err
	}
	defer s.Close()
	iter := s.Query("SELECT keyspace_name, replication FROM system_schema.keyspaces").WithContext(ctx).Iter()
	out := map[string]map[string]string{}
	var name string
	var repl map[string]string
	for iter.Scan(&name, &repl) {
		if !SystemKeyspace(name) {
			out[name] = repl
		}
		repl = nil
	}
	if err := iter.Close(); err != nil {
		return nil, fmt.Errorf("reading keyspaces: %w", err)
	}
	return out, nil
}

// AlterReplication sets a keyspace's replication.
func (CQLRoles) AlterReplication(ctx context.Context, c Conn, user, password, keyspace string, replication map[string]string) error {
	s, err := session(c, user, password)
	if err != nil {
		return err
	}
	defer s.Close()
	if err := s.Query(AlterKeyspaceCQL(keyspace, replication)).WithContext(ctx).Exec(); err != nil {
		return fmt.Errorf("altering keyspace %s: %w", keyspace, err)
	}
	return nil
}

// SystemKeyspace reports whether a keyspace is the server's own.
func SystemKeyspace(name string) bool {
	return name == "system" || strings.HasPrefix(name, "system_")
}

// AlterKeyspaceCQL sets a keyspace's replication.
func AlterKeyspaceCQL(name string, replication map[string]string) string {
	return fmt.Sprintf("ALTER KEYSPACE %s WITH replication = {%s}", quoteIdent(name), replicationOptions(replication))
}

func replicationOptions(replication map[string]string) string {
	opts := make([]string, 0, len(replication))
	for k := range replication {
		opts = append(opts, k)
	}
	sort.Strings(opts)
	for i, k := range opts {
		opts[i] = quoteString(k) + ": " + quoteString(replication[k])
	}
	return strings.Join(opts, ", ")
}
