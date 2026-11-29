# dalgo2duckdb

Embedded DuckDB adapter for DALgo, following dalgo2sqlite's composition of
`dalgo2sql` and `database/sql`.

```go
db, err := dalgo2duckdb.NewDatabase("analytics.duckdb") // "" for in-memory
if err != nil { return err }
defer db.Close()
reader, err := db.ExecuteQueryToRecordsReader(ctx,
    dal.NewTextQuery("SELECT * FROM read_parquet('data.parquet')", nil))
```

Uses the official `github.com/duckdb/duckdb-go/v2` driver and requires
`CGO_ENABLED=1` and a C/C++ toolchain. DuckDB's Parquet reader is built in;
no preview flag or extension installation is required.

`NewDatabaseWithOptions` accepts DALgo schema and SQL adapter options.
`SQLDB()` exposes the underlying pool for native operations such as `COPY`.
This adapter currently provides DALgo's SQL query/transaction surface;
DuckDB-specific schema introspection and DDL interfaces are not implemented.

`NewReadOnlyDatabase` opens the database with DuckDB's `access_mode=read_only`,
so DuckDB rejects writes to that database. A file DSN without `access_mode`
gets it added. Any other `access_mode`, or a path containing `#`, is an error,
and the constructor fails unless DuckDB reports the opened database as
read-only. An empty DSN or `:memory:` opens a private empty database in the
temporary directory that is deleted on `Close`, because DuckDB cannot open an
in-memory database read-only, so it needs a writable temporary directory. Its
catalog is still named `memory`. The file is removed only by `Close`: a process
killed before `Close` leaves a `dalgo2duckdb-readonly-*` directory behind. A bare-path DSN now differs from a read-write
handle on the same file: while one is open in a process, opening the other
there fails, and a read-only open fails while another process holds the file
read-write.

No transaction is held open, so a failed statement never leaves the pooled
connection unusable, and `sql.Conn.Raw` yields `*duckdb.Conn` for duckdb-go
helpers such as `RegisterScalarUDF`. The pool holds one connection, so `TEMP`
objects persist across calls. `RunReadonlyTransaction` is not supported on a
read-only database, because duckdb-go rejects read-only transaction options.

It does not classify statements automatically: callers accepting SQL text must
call `ValidateReadQuery` before execution to require one SELECT. Read-only
access protects only this database. SELECT queries can read external files and
URLs, `COPY ... TO` can write files, and `ATTACH` can open another database
file read-write and write to it. So read-only database access is not a
filesystem or network sandbox. Authorize external resource access separately
before accepting user queries.

## DuckDB 2

This module uses DuckDB 2 (duckdb-go v2.20001+). DuckDB 2 opens files written
by DuckDB 1.x (see `TestOpensFileWrittenByDuckDB1`). A file that DuckDB 2 has
written to may not open in DuckDB 1.x any more, so after upgrading, keep every
reader of a shared file on DuckDB 2. DuckDB 2 also aborts an explicit
transaction on any failed statement: after an error inside
`RunReadwriteTransaction` or `RunReadonlyTransaction`, return the error rather
than continuing in the same transaction.
