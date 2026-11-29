// Package dalgo2duckdb adapts embedded DuckDB to DALgo using dalgo2sql,
// following the composition used by dalgo2sqlite. DuckDB requires cgo.
package dalgo2duckdb

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/dal-go/dalgo/dal"
	"github.com/dal-go/dalgo2sql"
	"github.com/duckdb/duckdb-go/v2"
)

// Database embeds the DALgo SQL adapter and owns its connection pool.
type Database struct {
	dal.DB
	sqlDB   *sql.DB
	cleanup func() error // removes a private read-only session file, if any
}

// NewDatabase opens a DuckDB file; an empty path creates an in-memory database.
func NewDatabase(path string) (*Database, error) {
	return NewDatabaseWithOptions(path, dal.NewSchema(nil, nil), dalgo2sql.DbOptions{})
}

// NewDatabaseWithOptions supplies DALgo schema and SQL adapter options.
func NewDatabaseWithOptions(path string, schema dal.Schema, opts dalgo2sql.DbOptions) (*Database, error) {
	c, err := duckdb.NewConnector(path, nil)
	if err != nil {
		return nil, fmt.Errorf("dalgo2duckdb: open: %w", err)
	}
	db := sql.OpenDB(connector{c})
	if err = db.PingContext(context.Background()); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("dalgo2duckdb: connect: %w", err)
	}
	return &Database{DB: dalgo2sql.NewDatabase(db, schema, opts), sqlDB: db}, nil
}

// SQLDB returns the underlying pool, for DuckDB-native operations such as COPY.
func (d *Database) SQLDB() *sql.DB { return d.sqlDB }

// Close releases the connection pool and any private read-only session file.
func (d *Database) Close() error {
	err := d.sqlDB.Close()
	if d.cleanup != nil {
		if cleanupErr := d.cleanup(); err == nil {
			err = cleanupErr
		}
	}
	return err
}

// Adapter identifies this adapter.
func (d *Database) Adapter() dal.Adapter { return dal.NewAdapter("dalgo2duckdb", "0.1.0") }

var _ dal.DB = (*Database)(nil)

// NewReadOnlyDatabase opens a DuckDB database with access_mode=read_only, so
// DuckDB itself rejects writes to that database. A file DSN gets
// access_mode=read_only added when it has none. Any other access_mode, or a
// path containing '#', is an error, and the constructor fails unless DuckDB
// reports the opened database as read-only.
//
// An empty DSN, or ":memory:", opens a private empty database in os.TempDir
// that is deleted on Close: DuckDB cannot open an in-memory database
// read-only, so this needs a writable temporary directory.
//
// The pool holds one connection, so TEMP objects persist across calls. No
// transaction is held open, so a failed statement never leaves the connection
// unusable, and sql.Conn.Raw yields *duckdb.Conn for duckdb-go helpers such as
// RegisterScalarUDF. RunReadonlyTransaction is not supported on this
// database: duckdb-go rejects read-only transaction options.
//
// Read-only access prevents writes to this database only. Statements can
// still read external files and URLs, COPY ... TO can still write files, and
// ATTACH can open another database file read-write and write to it. This
// constructor does not restrict statements sent through the embedded dal.DB
// or SQLDB. Call ValidateReadQuery before executing untrusted SQL to require
// exactly one SELECT; resource access requires a separate operator-level
// authorization decision.
func NewReadOnlyDatabase(dsn string) (*Database, error) {
	path, params, err := splitDSN(dsn)
	if err != nil {
		return nil, err
	}
	if err = requireReadOnlyAccessMode(params); err != nil {
		return nil, err
	}
	var cleanup func() error
	if path == "" || path == ":memory:" {
		if path, cleanup, err = newEmptyDatabaseFile(); err != nil {
			return nil, err
		}
	}
	fail := func(err error) (*Database, error) {
		if cleanup != nil {
			_ = cleanup()
		}
		return nil, err
	}
	if strings.Contains(path, "#") {
		// duckdb-go parses the DSN as a URL: a '#' starts a fragment and drops
		// the query, and with it access_mode=read_only.
		return fail(fmt.Errorf("dalgo2duckdb: read-only database path must not contain '#'"))
	}
	c, err := duckdb.NewConnector(path+"?"+params.Encode(), nil)
	if err != nil {
		return fail(err)
	}
	db := sql.OpenDB(c)
	db.SetMaxOpenConns(1)
	if err = requireReadOnlyDatabase(db); err != nil {
		_ = db.Close()
		return fail(err)
	}
	return &Database{DB: dalgo2sql.NewDatabase(db, dal.NewSchema(nil, nil), dalgo2sql.DbOptions{}), sqlDB: db, cleanup: cleanup}, nil
}

// requireReadOnlyAccessMode sets access_mode=read_only, accepting an existing
// access_mode key in any letter case only when every value is read_only.
func requireReadOnlyAccessMode(params url.Values) error {
	for key, values := range params {
		if !strings.EqualFold(key, "access_mode") {
			continue
		}
		for _, value := range values {
			if !strings.EqualFold(value, "read_only") {
				return fmt.Errorf("dalgo2duckdb: read-only database requires access_mode=read_only, got %q", value)
			}
		}
		delete(params, key)
	}
	params.Set("access_mode", "read_only")
	return nil
}

// requireReadOnlyDatabase connects and fails closed unless DuckDB reports the
// database as read-only, whatever the DSN parsing did with access_mode.
func requireReadOnlyDatabase(db *sql.DB) error {
	var readOnly bool
	if err := db.QueryRow("SELECT readonly FROM duckdb_databases() WHERE database_name = current_database()").Scan(&readOnly); err != nil {
		return err
	}
	if !readOnly {
		return fmt.Errorf("dalgo2duckdb: database did not open read-only")
	}
	return nil
}

// splitDSN separates a DuckDB DSN into its path and its query parameters.
func splitDSN(dsn string) (string, url.Values, error) {
	path, query, _ := strings.Cut(dsn, "?")
	params, err := url.ParseQuery(query)
	if err != nil {
		return "", nil, fmt.Errorf("dalgo2duckdb: invalid DSN parameters: %w", err)
	}
	return path, params, nil
}

// newEmptyDatabaseFile creates an empty DuckDB file in a private temporary
// directory and returns its path and a function that removes the directory.
func newEmptyDatabaseFile() (string, func() error, error) {
	dir, err := os.MkdirTemp("", "dalgo2duckdb-readonly-")
	if err != nil {
		return "", nil, fmt.Errorf("dalgo2duckdb: create read-only session directory: %w", err)
	}
	cleanup := func() error { return os.RemoveAll(dir) }
	// DuckDB names the catalog after the file, so "memory" keeps the
	// catalog name of a real in-memory database.
	path := filepath.Join(dir, "memory.duckdb")
	c, err := duckdb.NewConnector(path, nil)
	if err == nil {
		err = c.Close()
	}
	if err != nil {
		_ = cleanup()
		return "", nil, fmt.Errorf("dalgo2duckdb: create read-only session database: %w", err)
	}
	return path, cleanup, nil
}

// ValidateReadQuery asks DuckDB to parse exactly one SELECT without executing
// preceding statements. Deliberately use the driver's legacy Prepare method:
// PrepareContext executes all but the last statement of a multi-statement input.
func (d *Database) ValidateReadQuery(ctx context.Context, text string) error {
	conn, err := d.sqlDB.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	return conn.Raw(func(raw any) error {
		var duck *duckdb.Conn
		switch c := raw.(type) {
		case *duckdb.Conn:
			duck = c
		case *connection:
			duck = c.Conn
		default:
			return fmt.Errorf("dalgo2duckdb: unexpected connection type")
		}
		stmt, err := duck.Prepare(text)
		if err != nil {
			return fmt.Errorf("dalgo2duckdb: expected one SELECT query: %w", err)
		}
		defer stmt.Close()
		kind, err := stmt.(*duckdb.Stmt).StatementType()
		if err != nil {
			return err
		}
		if kind != duckdb.STATEMENT_TYPE_SELECT {
			return fmt.Errorf("dalgo2duckdb: expected one SELECT query")
		}
		return nil
	})
}
