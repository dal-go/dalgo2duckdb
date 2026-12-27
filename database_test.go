package dalgo2duckdb

import (
	"compress/gzip"
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/dal-go/dalgo/dal"
	"github.com/duckdb/duckdb-go/v2"
)

func TestDatabaseTextQuery(t *testing.T) {
	db, err := NewDatabase(filepath.Join(t.TempDir(), "test.duckdb"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.SQLDB().ExecContext(context.Background(), "CREATE TABLE items(id INTEGER, name VARCHAR); INSERT INTO items VALUES (1, 'DuckDB')"); err != nil {
		t.Fatal(err)
	}
	reader, err := db.ExecuteQueryToRecordsReader(context.Background(), dal.NewTextQuery("SELECT name FROM items WHERE id = ?", nil, dal.QueryArg{Value: 1}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = reader.Next(); err != nil {
		t.Fatal(err)
	}
	if err = reader.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReadOnlySingleSelect(t *testing.T) {
	db, err := NewReadOnlyDatabase("")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, text := range []string{"SELECT 1; SELECT 2", "CREATE TABLE forbidden(id INTEGER); SELECT 1", "COMMIT; CREATE TABLE forbidden(id INTEGER)", "COPY (SELECT 1) TO '/tmp/dalgo-duckdb-forbidden.parquet' (FORMAT PARQUET)", "SET enable_external_access=true", "SELECT 1) AS datatug_query; CREATE TABLE forbidden(id INTEGER); SELECT (1"} {
		if err = db.ValidateReadQuery(context.Background(), text); err == nil {
			t.Fatalf("accepted %q", text)
		}
	}
	if err = db.ValidateReadQuery(context.Background(), "WITH t AS (SELECT ';' AS value) SELECT * FROM t"); err != nil {
		t.Fatal(err)
	}
	var count int
	if err = db.SQLDB().QueryRow("SELECT count(*) FROM information_schema.tables WHERE table_name='forbidden'").Scan(&count); err != nil || count != 0 {
		t.Fatalf("side effect count=%d err=%v", count, err)
	}
	conn, err := db.SQLDB().Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = conn.Close()
	if err = db.ValidateReadQuery(context.Background(), "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	if _, err = db.SQLDB().Exec("CREATE TABLE forbidden(id INTEGER)"); err == nil {
		t.Fatal("read-only connection accepted write")
	}
}

func TestReadonlyTransaction(t *testing.T) {
	db, err := NewDatabase("")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.ValidateReadQuery(context.Background(), "SELECT 1"); err != nil {
		t.Fatal(err)
	}
	err = db.RunReadonlyTransaction(context.Background(), func(ctx context.Context, tx dal.ReadTransaction) error {
		reader, err := tx.ExecuteQueryToRecordsReader(ctx, dal.NewTextQuery("SELECT 42 AS answer", nil))
		if err != nil {
			return err
		}
		defer reader.Close()
		_, err = reader.Next()
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := db.SQLDB().BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = raw.Exec("CREATE TABLE forbidden(id INTEGER)"); err == nil {
		t.Fatal("readonly transaction accepted DDL")
	}
	_ = raw.Rollback()
	if _, err = db.SQLDB().Exec("CREATE TABLE writable(id INTEGER)"); err != nil {
		t.Fatalf("transaction did not release connection: %v", err)
	}
}

func TestReadOnlyDatabaseSessionRecovery(t *testing.T) {
	ctx := context.Background()
	db, err := NewReadOnlyDatabase("")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	selectOne := func(label string) {
		t.Helper()
		var one int
		if err := db.SQLDB().QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
			t.Fatalf("query %s: one=%d err=%v", label, one, err)
		}
	}
	rejectsWrite := func(label string) {
		t.Helper()
		if _, err := db.SQLDB().ExecContext(ctx, "CREATE TABLE forbidden(id INTEGER)"); err == nil {
			t.Fatalf("read-only database accepted a write %s", label)
		}
	}

	// DuckDB 2.x aborts an explicit transaction on any error. No transaction
	// is held open, so a failed statement must not break the connection.
	if err = db.ValidateReadQuery(ctx, "SELECT * FROM nonexistent_table"); err == nil {
		t.Fatal("accepted query against nonexistent table")
	}
	selectOne("after catalog error")
	if _, err = db.SQLDB().ExecContext(ctx, "SELEC 1"); err == nil {
		t.Fatal("accepted invalid SQL")
	}
	selectOne("after parse error")
	rejectsWrite("")
	selectOne("after rejected write")
	rejectsWrite("after recovery")

	// Ending or starting a transaction must not make the database writable.
	if _, err = db.SQLDB().ExecContext(ctx, "COMMIT"); err == nil {
		t.Fatal("COMMIT succeeded with no active transaction")
	}
	rejectsWrite("after explicit COMMIT")
	if _, err = db.SQLDB().ExecContext(ctx, "BEGIN TRANSACTION"); err != nil {
		t.Fatal(err)
	}
	rejectsWrite("inside an explicit read-write transaction")
	if _, err = db.SQLDB().ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	selectOne("after ROLLBACK")

	// Prepared statements keep working across calls.
	stmt, err := db.SQLDB().PrepareContext(ctx, "SELECT ?")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	for _, want := range []int{7, 8} {
		var got int
		if err = stmt.QueryRowContext(ctx, want).Scan(&got); err != nil || got != want {
			t.Fatalf("prepared stmt want=%d got=%d err=%v", want, got, err)
		}
	}

	// TEMP objects persist across calls: the pool holds one connection.
	if _, err = db.SQLDB().ExecContext(ctx, "CREATE TEMP TABLE scratch AS SELECT 5 AS v"); err != nil {
		t.Fatal(err)
	}
	var v int
	if err = db.SQLDB().QueryRowContext(ctx, "SELECT v FROM scratch").Scan(&v); err != nil || v != 5 {
		t.Fatalf("temp table across calls: v=%d err=%v", v, err)
	}
}

func TestReadOnlyDatabaseRawConnIsDuckDBConn(t *testing.T) {
	ctx := context.Background()
	db, err := NewReadOnlyDatabase("")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.SQLDB().Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err = conn.Raw(func(raw any) error {
		if _, ok := raw.(*duckdb.Conn); !ok {
			return fmt.Errorf("raw connection is %T, want *duckdb.Conn", raw)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// duckdb-go helpers type-assert *duckdb.Conn and panic on anything else.
	if _, err = duckdb.GetTableNames(conn, "SELECT 1", true); err != nil {
		t.Fatal(err)
	}
	resultType, err := duckdb.NewTypeInfo(duckdb.TYPE_BIGINT)
	if err != nil {
		t.Fatal(err)
	}
	if err = duckdb.RegisterScalarUDF(conn, "plus_one", plusOne{resultType: resultType}); err != nil {
		t.Fatal(err)
	}
	if err = conn.Close(); err != nil {
		t.Fatal(err)
	}
	var got int64
	if err = db.SQLDB().QueryRowContext(ctx, "SELECT plus_one(41::BIGINT)").Scan(&got); err != nil || got != 42 {
		t.Fatalf("scalar UDF on read-only database: got=%d err=%v", got, err)
	}
}

type plusOne struct{ resultType duckdb.TypeInfo }

func (f plusOne) Config() duckdb.ScalarFuncConfig {
	return duckdb.ScalarFuncConfig{InputTypeInfos: []duckdb.TypeInfo{f.resultType}, ResultTypeInfo: f.resultType}
}

func (plusOne) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowExecutor: func(values []driver.Value) (any, error) {
		return values[0].(int64) + 1, nil
	}}
}

func TestReadOnlyDatabaseDSN(t *testing.T) {
	ctx := context.Background()
	filePath := filepath.Join(t.TempDir(), "ro.duckdb")
	rw, err := NewDatabase(filePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = rw.SQLDB().ExecContext(ctx, "CREATE TABLE items(id INTEGER); INSERT INTO items VALUES (42)"); err != nil {
		_ = rw.Close()
		t.Fatal(err)
	}
	if err = rw.Close(); err != nil {
		t.Fatal(err)
	}
	for _, dsn := range []string{filePath, filePath + "?access_mode=read_only", filePath + "?access_mode=READ_ONLY&threads=2"} {
		t.Run(dsn[len(filePath):], func(t *testing.T) {
			ro, err := NewReadOnlyDatabase(dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer ro.Close()
			var id int
			if err = ro.SQLDB().QueryRowContext(ctx, "SELECT id FROM items").Scan(&id); err != nil || id != 42 {
				t.Fatalf("read: id=%d err=%v", id, err)
			}
			if _, err = ro.SQLDB().ExecContext(ctx, "INSERT INTO items VALUES (7)"); err == nil {
				t.Fatal("read-only file accepted a write")
			}
		})
	}
	hashDir := filepath.Join(t.TempDir(), "a#b")
	if err = os.Mkdir(hashDir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, dsn := range []string{
		filePath + "?access_mode=read_write",
		filePath + "?access_mode=automatic",
		filePath + "?ACCESS_MODE=read_write",
		filePath + "?Access_Mode=read_only&access_mode=read_write",
		"?access_mode=read_write",
		filePath + "?%zz",
		filepath.Join(hashDir, "x.duckdb"),
	} {
		if ro, err := NewReadOnlyDatabase(dsn); err == nil {
			_ = ro.Close()
			t.Errorf("NewReadOnlyDatabase(%q) succeeded, want an error", dsn)
		}
	}
	// The '#' path is refused before DuckDB opens it read-write and creates it.
	if _, err = os.Stat(filepath.Join(hashDir, "x.duckdb")); !os.IsNotExist(err) {
		t.Errorf("a path with '#' was opened and created: %v", err)
	}
}

func TestRequireReadOnlyDatabase(t *testing.T) {
	rw, err := NewDatabase("")
	if err != nil {
		t.Fatal(err)
	}
	defer rw.Close()
	if err = requireReadOnlyDatabase(rw.SQLDB()); err == nil {
		t.Error("requireReadOnlyDatabase accepted a read-write database")
	}
	ro, err := NewReadOnlyDatabase("")
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if err = requireReadOnlyDatabase(ro.SQLDB()); err != nil {
		t.Errorf("requireReadOnlyDatabase rejected a read-only database: %v", err)
	}
}

// setTempDir points os.TempDir at dir: TMPDIR on Unix, TMP and TEMP on Windows.
func setTempDir(t *testing.T, dir string) {
	t.Helper()
	for _, name := range []string{"TMPDIR", "TMP", "TEMP"} {
		t.Setenv(name, dir)
	}
	if got := os.TempDir(); got != dir {
		t.Fatalf("os.TempDir() = %q after setting the environment, want %q", got, dir)
	}
}

func TestReadOnlyDatabaseInMemoryCleansUp(t *testing.T) {
	for _, dsn := range []string{"", ":memory:", ":memory:?threads=2"} {
		db, err := NewReadOnlyDatabase(dsn)
		if err != nil {
			t.Fatalf("NewReadOnlyDatabase(%q): %v", dsn, err)
		}
		var path string
		if err = db.SQLDB().QueryRow("SELECT path FROM duckdb_databases() WHERE NOT internal").Scan(&path); err != nil {
			t.Fatal(err)
		}
		if _, err = os.Stat(path); err != nil {
			t.Fatalf("session file %q: %v", path, err)
		}
		var catalog string
		if err = db.SQLDB().QueryRow("SELECT current_database()").Scan(&catalog); err != nil || catalog != "memory" {
			t.Fatalf("current_database() = %q, %v; want memory, as for a real in-memory database", catalog, err)
		}
		if err = db.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err = os.Stat(filepath.Dir(path)); !os.IsNotExist(err) {
			t.Fatalf("Close left the session directory %q behind: %v", filepath.Dir(path), err)
		}
	}
}

// The fixture was written by DuckDB v1.5.3, the engine before DuckDB 2.
func TestOpensFileWrittenByDuckDB1(t *testing.T) {
	ctx := context.Background()
	open := map[string]func(string) (*Database, error){
		"NewDatabase":         NewDatabase,
		"NewReadOnlyDatabase": NewReadOnlyDatabase,
	}
	for name, openDB := range open {
		t.Run(name, func(t *testing.T) {
			db, err := openDB(copyGzippedFixture(t, "testdata/written-by-duckdb-v1.5.3.duckdb.gz"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			var id int
			var text string
			if err = db.SQLDB().QueryRowContext(ctx, "SELECT id, name FROM items").Scan(&id, &text); err != nil {
				t.Fatal(err)
			}
			if id != 42 || text != "written by duckdb 1.x" {
				t.Fatalf("got id=%d name=%q", id, text)
			}
		})
	}
}

func copyGzippedFixture(t *testing.T, name string) string {
	t.Helper()
	f, err := os.Open(name)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "fixture.duckdb")
	out, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.Copy(out, zr); err != nil {
		t.Fatal(err)
	}
	if err = out.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReadOnlyDatabaseOpenFailures(t *testing.T) {
	dir := t.TempDir()
	broken := filepath.Join(dir, "broken.duckdb")
	if err := os.WriteFile(broken, []byte("not a DuckDB database"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, dsn := range []string{filepath.Join(dir, "missing.duckdb"), broken} {
		if db, err := NewReadOnlyDatabase(dsn); err == nil {
			_ = db.Close()
			t.Errorf("NewReadOnlyDatabase(%q) succeeded, want an error", dsn)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "missing.duckdb")); !os.IsNotExist(err) {
		t.Errorf("read-only open created the missing file: %v", err)
	}
}

// ATTACH is not blocked: it can open another file read-write. Untrusted SQL
// must go through ValidateReadQuery, which accepts a single SELECT only.
func TestReadOnlyDatabaseAttachIsNotBlocked(t *testing.T) {
	ctx := context.Background()
	db, err := NewReadOnlyDatabase("")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	attached := filepath.Join(t.TempDir(), "attached.duckdb")
	attach := "ATTACH '" + attached + "' AS other (READ_WRITE)"
	if err = db.ValidateReadQuery(ctx, attach); err == nil {
		t.Fatal("ValidateReadQuery accepted ATTACH")
	}
	if _, err = db.SQLDB().ExecContext(ctx, attach); err != nil {
		t.Fatalf("ATTACH through SQLDB: %v (if DuckDB now blocks it, update the docs)", err)
	}
	if _, err = db.SQLDB().ExecContext(ctx, "CREATE TABLE other.t(i INTEGER)"); err != nil {
		t.Fatalf("write to the attached database: %v (if DuckDB now blocks it, update the docs)", err)
	}
	if _, err = db.SQLDB().ExecContext(ctx, "CREATE TABLE t(i INTEGER)"); err == nil {
		t.Fatal("the read-only database itself accepted a write")
	}
}

func TestReadOnlyDatabaseFailurePathsRemoveSessionDir(t *testing.T) {
	tmp := t.TempDir()
	setTempDir(t, tmp)
	for _, dsn := range []string{":memory:?no_such_option=1", "?threads=not-a-number"} {
		if db, err := NewReadOnlyDatabase(dsn); err == nil {
			_ = db.Close()
			t.Errorf("NewReadOnlyDatabase(%q) succeeded, want an error", dsn)
		}
	}
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		t.Errorf("failed open left %q in the temporary directory", e.Name())
	}
}

func TestReadOnlyDatabaseRejectsHashInSessionDir(t *testing.T) {
	tmp := filepath.Join(t.TempDir(), "a#b")
	if err := os.Mkdir(tmp, 0o700); err != nil {
		t.Fatal(err)
	}
	setTempDir(t, tmp)
	if db, err := NewReadOnlyDatabase(""); err == nil {
		_ = db.Close()
		t.Fatal("NewReadOnlyDatabase opened a session file under a path with '#'")
	}
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("rejected open left %d entries behind", len(entries))
	}
}

// ValidateReadQuery must execute nothing. A read-only database would refuse
// the leading writes anyway, so check on a writable one, where they would land.
func TestValidateReadQueryExecutesNothing(t *testing.T) {
	ctx := context.Background()
	db, err := NewDatabase("")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	attached := filepath.Join(t.TempDir(), "attached.duckdb")
	for _, text := range []string{
		"CREATE TABLE forbidden(id INTEGER); SELECT 1",
		"COMMIT; CREATE TABLE forbidden(id INTEGER); SELECT 1",
		"ATTACH '" + attached + "' AS other; CREATE TABLE other.t(i INTEGER); SELECT 1",
	} {
		if err = db.ValidateReadQuery(ctx, text); err == nil {
			t.Errorf("accepted %q", text)
		}
	}
	var count int
	if err = db.SQLDB().QueryRowContext(ctx, "SELECT count(*) FROM information_schema.tables WHERE table_name='forbidden'").Scan(&count); err != nil || count != 0 {
		t.Fatalf("validation executed a statement: count=%d err=%v", count, err)
	}
	if _, err = os.Stat(attached); !os.IsNotExist(err) {
		t.Fatalf("validation executed ATTACH: %v", err)
	}
}

func TestTransactionOptionsAndClosedPool(t *testing.T) {
	db, err := NewDatabase("")
	if err != nil {
		t.Fatal(err)
	}
	pool := db.SQLDB()
	t.Cleanup(func() { _ = db.Close() })
	if got := db.Adapter().Name(); got != "dalgo2duckdb" {
		t.Errorf("adapter name = %q", got)
	}
	ctx := t.Context()
	if _, err = pool.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelSerializable}); err == nil {
		t.Fatal("unsupported isolation accepted")
	}
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = tx.ExecContext(ctx, "CREATE TABLE writable(id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	if err = db.ValidateReadQuery(ctx, "SELECT 1"); err == nil {
		t.Error("validated against a closed pool")
	}
	if err = requireReadOnlyDatabase(pool); err == nil {
		t.Error("accepted a closed pool")
	}
}

func TestUnavailableDatabaseDirectory(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "absent")
	if db, err := NewDatabase(filepath.Join(missing, "data.duckdb")); err == nil {
		_ = db.Close()
		t.Fatal("opened database in missing directory")
	}
	setTempDir(t, missing)
	if db, err := NewReadOnlyDatabase(":memory:"); err == nil {
		_ = db.Close()
		t.Fatal("opened session without a temporary directory")
	}
}
