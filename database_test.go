package dalgo2duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"github.com/dal-go/dalgo/dal"
	"path/filepath"
	"testing"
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

	// Catalog error during ValidateReadQuery aborts DuckDB 2.x transactions; next query must recover.
	if err = db.ValidateReadQuery(ctx, "SELECT * FROM nonexistent_table"); err == nil {
		t.Fatal("accepted query against nonexistent table")
	}
	var one int
	if err = db.SQLDB().QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("query after catalog error: one=%d err=%v", one, err)
	}

	// Rejected write aborts the transaction; subsequent read must succeed and writes must remain blocked.
	if _, err = db.SQLDB().ExecContext(ctx, "CREATE TABLE forbidden(id INTEGER)"); err == nil {
		t.Fatal("read-only connection accepted write")
	}
	if err = db.SQLDB().QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("query after rejected write: one=%d err=%v", one, err)
	}
	if _, err = db.SQLDB().ExecContext(ctx, "CREATE TABLE forbidden(id INTEGER)"); err == nil {
		t.Fatal("read-only connection accepted write after recovery")
	}

	// Explicit COMMIT ends the active transaction; ResetSession must replace the connection in READ ONLY mode.
	if _, err = db.SQLDB().ExecContext(ctx, "COMMIT"); err != nil {
		t.Fatalf("explicit commit: %v", err)
	}
	if _, err = db.SQLDB().ExecContext(ctx, "CREATE TABLE forbidden(id INTEGER)"); err == nil {
		t.Fatal("read-only connection accepted write after explicit COMMIT")
	}

	// Prepared statements must keep working across session resets.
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

	// File-backed read-only database must also recover after parse errors.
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
	ro, err := NewReadOnlyDatabase(filePath + "?access_mode=read_only")
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	if err = ro.ValidateReadQuery(ctx, "SELECT 1)"); err == nil {
		t.Fatal("accepted invalid SQL")
	}
	var id int
	if err = ro.SQLDB().QueryRowContext(ctx, "SELECT id FROM items").Scan(&id); err != nil || id != 42 {
		t.Fatalf("file-backed query after parse error: id=%d err=%v", id, err)
	}
}
