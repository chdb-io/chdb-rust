# chdb-rust Examples

This document provides simple and easy-to-follow examples for using chdb-rust, a Rust wrapper for chDB (embedded ClickHouse).

## Table of Contents

1. [Basic Setup](#basic-setup)
2. [Stateless Queries](#stateless-queries)
3. [Stateful Sessions](#stateful-sessions)
4. [Parameterized Queries](#parameterized-queries)
5. [Working with Query Results](#working-with-query-results)
6. [Output Formats](#output-formats)
7. [Reading from Files](#reading-from-files)
8. [Error Handling](#error-handling)
9. [Fast Bulk Inserts (Arrow)](#fast-bulk-inserts-arrow)
10. [Durable Objects](#durable-objects)
11. [Streaming INSERT](#streaming-insert)
12. [One-Shot Arrow Export](#one-shot-arrow-export)
13. [Runtime Control](#runtime-control)
14. [Scalar Functions](#scalar-functions)

## Basic Setup

First, add `chdb-rust` to your `Cargo.toml`:

```toml
[dependencies]
chdb-rust = "2.2"
```

By default, the build downloads the matching `chdb-core v26.12.1-rc.1` library and header. See the main README if you prefer to provide a matching `libchdb` yourself.

## Stateless Queries

For one-off queries that don't require persistent storage, use the `execute` function:

```rust
use chdb_rust::execute;
use chdb_rust::arg::Arg;
use chdb_rust::format::OutputFormat;

fn main() -> Result<(), chdb_rust::error::Error> {
    // Simple query with default format (TabSeparated)
    let result = execute("SELECT 1 + 1 AS sum", None)?;
    println!("Result: {}", result.data_utf8_lossy());
    
    // Query with JSON output format
    let result = execute(
        "SELECT 'Hello' AS greeting, 42 AS answer",
        Some(&[Arg::OutputFormat(OutputFormat::JSONEachRow)])
    )?;
    println!("JSON Result: {}", result.data_utf8_lossy());
    
    Ok(())
}
```

## Stateful Sessions

For queries that need persistent storage (creating tables, inserting data, etc.), use a `Session`:

```rust
use chdb_rust::session::SessionBuilder;
use chdb_rust::arg::Arg;
use chdb_rust::format::OutputFormat;
use std::path::PathBuf;

fn main() -> Result<(), chdb_rust::error::Error> {
    // Create a session with a temporary directory
    let tmp_dir = std::env::temp_dir().join("chdb-example");
    let session = SessionBuilder::new()
        .with_data_path(tmp_dir)
        .with_auto_cleanup(true) // Automatically delete data on drop
        .build()?;
    
    // Create a database
    session.execute(
        "CREATE DATABASE mydb; USE mydb",
        Some(&[Arg::MultiQuery])
    )?;
    
    // Create a table
    session.execute(
        "CREATE TABLE users (id UInt64, name String, age UInt8) \
         ENGINE = MergeTree() ORDER BY id",
        None
    )?;
    
    // Insert data
    session.execute(
        "INSERT INTO users (id, name, age) VALUES (1, 'Alice', 30), (2, 'Bob', 25)",
        None
    )?;
    
    // Query data
    let result = session.execute(
        "SELECT * FROM users",
        Some(&[Arg::OutputFormat(OutputFormat::JSONEachRow)])
    )?;
    
    println!("Users: {}", result.data_utf8_lossy());
    
    Ok(())
}
```

## Parameterized Queries

ClickHouse `{name:Type}` placeholders bind values in the chDB library. The SQL names
the type; the Rust value is encoded and substituted during planning. Names
match placeholders by name, not by order.

```rust
use chdb_rust::arg::Arg;
use chdb_rust::execute_with_params;
use chdb_rust::format::OutputFormat;
use chdb_rust::query_param::QueryParams;

fn main() -> Result<(), chdb_rust::error::Error> {
    let result = execute_with_params(
        "SELECT {x:UInt64} + {y:UInt64} AS total",
        Some(&[Arg::OutputFormat(OutputFormat::CSV)]),
        [("y", 5_u64), ("x", 7_u64)],
    )?;
    println!("{}", result.data_utf8_lossy());

    let params = QueryParams::new()
        .bind("sku", "SKU-101")
        .bind("min_qty", 10_u64);
    let result = execute_with_params(
        "SELECT {sku:String} AS sku, {min_qty:UInt64} AS min_qty",
        Some(&[Arg::OutputFormat(OutputFormat::CSV)]),
        params,
    )?;
    println!("{}", result.data_utf8_lossy());

    Ok(())
}
```

`Session::execute_with_params` is the same binding on a persistent session.
[`examples/13_query_with_params.rs`](../examples/13_query_with_params.rs) uses it
for an inventory lookup with mixed-type filters.

## Working with Query Results

The `QueryResult` type provides several methods to access query results:

```rust
use chdb_rust::execute;
use chdb_rust::arg::Arg;
use chdb_rust::format::OutputFormat;

fn main() -> Result<(), chdb_rust::error::Error> {
    let result = execute(
        "SELECT number, number * 2 AS doubled FROM numbers(5)",
        Some(&[Arg::OutputFormat(OutputFormat::JSONEachRow)])
    )?;
    
    // Get result as UTF-8 string (returns error if invalid UTF-8)
    match result.data_utf8() {
        Ok(data) => println!("UTF-8: {}", data),
        Err(e) => eprintln!("Error: {}", e),
    }
    
    // Borrow it as &str without copying (returns error if invalid UTF-8)
    println!("&str: {}", result.data_str()?);
    
    // Get result as UTF-8 string (lossy conversion for invalid UTF-8)
    println!("Lossy UTF-8: {}", result.data_utf8_lossy());
    
    // Get raw bytes
    let bytes = result.data_ref();
    println!("Bytes length: {}", bytes.len());
    
    // Get query statistics
    println!("Rows read: {}", result.rows_read());
    println!("Bytes read: {}", result.bytes_read());
    println!("Elapsed time: {:?}", result.elapsed());
    
    Ok(())
}
```

### Streaming Results

For large result sets, avoid loading everything into a `QueryResult` at once. Use streaming instead:

- **Text or other output formats** — [`examples/10_query_streaming.rs`](../examples/10_query_streaming.rs) shows how to pull result chunks with `Session::execute_stream` and a format such as `JSONEachRow`.
- **Arrow IPC stream bytes** — [`examples/11_query_streaming_arrow.rs`](../examples/11_query_streaming_arrow.rs) streams raw Arrow IPC data through `execute_stream` with `OutputFormat::ArrowStream`, then decodes each chunk with the Arrow `StreamReader`.
- **Typed Arrow record batches** — [`examples/12_arrow_query_stream.rs`](../examples/12_arrow_query_stream.rs) uses `Session::execute_stream_arrow` to receive `RecordBatch` values directly via the Arrow C Data Interface, with no IPC serialization. Requires the `arrow` feature: `cargo run --example 12_arrow_query_stream`.

## Output Formats

chdb-rust supports many output formats. Here are some common ones:

```rust
use chdb_rust::execute;
use chdb_rust::arg::Arg;
use chdb_rust::format::OutputFormat;

fn main() -> Result<(), chdb_rust::error::Error> {
    let query = "SELECT 1 AS a, 'test' AS b";
    
    // JSONEachRow - one JSON object per line
    let result = execute(
        query,
        Some(&[Arg::OutputFormat(OutputFormat::JSONEachRow)])
    )?;
    println!("JSONEachRow:\n{}", result.data_utf8_lossy());
    
    // CSV with column names
    let result = execute(
        query,
        Some(&[Arg::OutputFormat(OutputFormat::CSVWithNames)])
    )?;
    println!("CSV:\n{}", result.data_utf8_lossy());
    
    // Pretty format (human-readable table)
    let result = execute(
        query,
        Some(&[Arg::OutputFormat(OutputFormat::Pretty)])
    )?;
    println!("Pretty:\n{}", result.data_utf8_lossy());
    
    // TabSeparated (default)
    let result = execute(query, None)?;
    println!("TabSeparated:\n{}", result.data_utf8_lossy());
    
    Ok(())
}
```

## Reading from Files

You can query data directly from files using ClickHouse's `file()` function:

```rust
use chdb_rust::execute;
use chdb_rust::arg::Arg;
use chdb_rust::format::{InputFormat, OutputFormat};

fn main() -> Result<(), chdb_rust::error::Error> {
    // Read from a CSV file
    let query = format!(
        "SELECT * FROM file('data.csv', {})",
        InputFormat::CSV.as_str()
    );
    
    let result = execute(
        &query,
        Some(&[Arg::OutputFormat(OutputFormat::JSONEachRow)])
    )?;
    
    println!("CSV data:\n{}", result.data_utf8_lossy());
    
    // Read from a JSON file
    let query = format!(
        "SELECT * FROM file('data.json', {})",
        InputFormat::JSONEachRow.as_str()
    );
    
    let result = execute(
        &query,
        Some(&[Arg::OutputFormat(OutputFormat::Pretty)])
    )?;
    
    println!("JSON data:\n{}", result.data_utf8_lossy());
    
    Ok(())
}
```

## Error Handling

Always handle errors properly:

```rust
use chdb_rust::execute;
use chdb_rust::arg::Arg;
use chdb_rust::format::OutputFormat;
use chdb_rust::error::Error;

fn main() {
    match execute(
        "SELECT * FROM nonexistent_table",
        Some(&[Arg::OutputFormat(OutputFormat::JSONEachRow)])
    ) {
        Ok(result) => {
            println!("Success: {}", result.data_utf8_lossy());
        }
        Err(Error::QueryError(msg)) => {
            eprintln!("Query error: {}", msg);
        }
        Err(Error::ConnectionFailed) => {
            eprintln!("Failed to connect to database");
        }
        Err(e) => {
            eprintln!("Other error: {}", e);
        }
    }
}
```

## Complete Example: Building a Simple Analytics Query

Here's a complete example that demonstrates a typical use case:

```rust
use chdb_rust::session::SessionBuilder;
use chdb_rust::arg::Arg;
use chdb_rust::format::OutputFormat;

fn main() -> Result<(), chdb_rust::error::Error> {
    // Create session
    let tmp_dir = std::env::temp_dir().join("chdb-analytics");
    let session = SessionBuilder::new()
        .with_data_path(tmp_dir)
        .with_auto_cleanup(true)
        .build()?;
    
    // Create database and table
    session.execute(
        "CREATE DATABASE analytics; USE analytics",
        Some(&[Arg::MultiQuery])
    )?;
    
    session.execute(
        "CREATE TABLE events (
            id UInt64,
            event_type String,
            timestamp DateTime,
            value Float64
        ) ENGINE = MergeTree() ORDER BY timestamp",
        None
    )?;
    
    // Insert sample events
    session.execute(
        "INSERT INTO events VALUES
        (1, 'page_view', '2024-01-01 10:00:00', 1.0),
        (2, 'click', '2024-01-01 10:05:00', 2.5),
        (3, 'page_view', '2024-01-01 10:10:00', 1.0),
        (4, 'purchase', '2024-01-01 10:15:00', 99.99),
        (5, 'page_view', '2024-01-01 10:20:00', 1.0)",
        None
    )?;
    
    // Aggregate query
    let result = session.execute(
        "SELECT 
            event_type,
            COUNT(*) AS count,
            SUM(value) AS total_value,
            AVG(value) AS avg_value
        FROM events
        GROUP BY event_type
        ORDER BY count DESC",
        Some(&[Arg::OutputFormat(OutputFormat::Pretty)])
    )?;
    
    println!("Event Statistics:\n{}", result.data_utf8_lossy());
    
    // Time-based query
    let result = session.execute(
        "SELECT 
            toStartOfHour(timestamp) AS hour,
            COUNT(*) AS events_per_hour
        FROM events
        GROUP BY hour
        ORDER BY hour",
        Some(&[Arg::OutputFormat(OutputFormat::JSONEachRow)])
    )?;
    
    println!("\nHourly Events:\n{}", result.data_utf8_lossy());
    
    Ok(())
}
```

## Fast Bulk Inserts (Arrow)

For bulk ingest, use the high-level helpers with in-memory Arrow data. They avoid temp-file Arrow IPC and SQL `VALUES` parsing. The raw registration APIs are for callers that need to manage the C Data pointers and their lifetimes themselves.

### Choose an ingest path

| Input | Recommended Rust API | Notes |
|------|----------------------|-------|
| One `RecordBatch` | `insert_record_batch_direct` | Uses direct FFI when the engine provides it, otherwise a scoped registration and SQL insert. |
| Several in-memory batches | `insert_record_batches` | All batches share one schema. |
| An existing lazy `RecordBatchReader` | `insert_record_batch_reader` | The reader is consumed once. |
| Raw C Data stream or schema/array | `register_arrow_stream` / `register_arrow_array` | Advanced path: keep the FFI objects and buffers alive until the query completes and unregister explicitly. |

Other formats such as Native, RowBinary, Arrow IPC and Parquet files remain available when the input is already encoded that way; they are not the direct in-memory Arrow path.

`OutputFormat` on `query()` / `execute()` affects **result** encoding only, not ingest speed.

### SQL syntax

Registration exposes a **table function**, not a MergeTree table:

```sql
-- Correct
INSERT INTO dest SELECT * FROM ArrowStream('my_batch');

-- Wrong (UNKNOWN_TABLE)
SELECT * FROM my_batch;
```

In Rust, build the expression with `arrow_stream_table_sql("my_batch")`.

### FFI lifetime rules

- Pass raw `FFI_ArrowArrayStream` / `FFI_ArrowSchema` / `FFI_ArrowArray` pointers via [`ArrowStream::from_raw`](https://docs.rs/chdb-rust/latest/chdb_rust/arrow_stream/struct.ArrowStream.html) (not the opaque `chdb_arrow_stream_` typedef in `chdb.h`).
- Keep backing `RecordBatch` data and FFI structs alive until `unregister_arrow_table` or the connection closes.
- `chdb_arrow_scan` does not take ownership of the stream; do not free it before unregister.

### High-level helpers

```rust
use std::sync::Arc;
use chdb_rust::arrow::array::{Int64Array, RecordBatch};
use chdb_rust::arrow::datatypes::{DataType, Field, Schema};
use chdb_rust::session::SessionBuilder;
use chdb_rust::InsertOptions;

let session = SessionBuilder::new()
    .with_data_path("/tmp/chdb-ingest")
    .with_auto_cleanup(true)
    .build()?;

session.execute(
    "CREATE TABLE IF NOT EXISTS metrics (id Int64) ENGINE=MergeTree ORDER BY id",
    None,
)?;

let batch = RecordBatch::try_new(
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
    vec![Arc::new(Int64Array::from(vec![1i64, 2, 3]))],
)
.map_err(|e| chdb_rust::error::Error::QueryError(e.to_string()))?;

session.insert_record_batch("metrics", "flush_1", batch, InsertOptions::default_bulk())?;
```

`insert_record_batches` takes several batches at once as a `Vec<RecordBatch>` plus
their `SchemaRef`; `insert_record_batch_reader` is the one that takes an Arrow
`RecordBatchReader`, for batches produced lazily.

`dest_table` must be a bare ClickHouse table identifier (e.g. `metrics`); dotted names (`db.table`) and reserved words are not quoted automatically.

See `examples/08_arrow_insert.rs` for a runnable program.

## Durable Objects

Enabled by `--features durable`. A durable object is a chDB database whose
authoritative state lives in storage you own — a full checkpoint plus a
statement write-ahead log under one compare-and-set `head.json` — in the layout
the Python, Node and Go bindings share, so any of them can recover an object the
others wrote.

```rust
use chdb_rust::durable::{Namespace, OpenOptions};
use chdb_rust::format::OutputFormat;

let namespace = Namespace::new("file:///var/lib/chdb-durable")?
    .with_owner("worker-1");

// `existed` tells "restored" from "created" without a second round-trip.
let (object, existed) = namespace.open("tenant-123", OpenOptions {
    database: Some("mem".to_string()),
    ..OpenOptions::default()
})?;

if !existed {
    object.execute(
        "CREATE TABLE events (id UInt64, tag String) ENGINE = MergeTree ORDER BY id",
    )?;
}

// execute() runs the statement here and buffers it for the WAL. It is not a
// durability barrier; flush_through() is.
let ticket = object.execute("INSERT INTO events VALUES (1, 'first')")?;
object.flush_through(ticket)?;

let rows = object.query("SELECT count() FROM events", OutputFormat::CSV)?;
println!("{}", String::from_utf8_lossy(&rows));

// Fold the WAL into a fresh full checkpoint, so recovery reads one archive
// rather than replaying a long chain.
object.checkpoint()?;

// close() drains, flushes and releases the lease. Dropping the handle instead
// reclaims local resources but leaves the lease to expire on its own.
object.close()?;
# Ok::<(), chdb_rust::durable::Error>(())
```

### What can be logged

Recovery re-executes the logged SQL, so a statement has to mean the same thing
twice:

```rust
// DO: compute the value in the caller and log the literal.
let now = "2026-09-07 12:00:00";
object.execute(&format!("INSERT INTO events VALUES (1, '{now}')"))?;

// DON'T: now(), rand(), generateUUIDv4(), or INSERT ... SELECT from anything
// that can change underneath you. Replay would produce different rows.
# Ok::<(), chdb_rust::durable::Error>(())
```

Every statement goes to ClickHouse's own parser before it runs, and the answer
is the gate: exactly one statement, the right class, every persistent write
inside this object's database, no embedded credential. Refusals come back as
`Category::ClassificationRefused` or `Category::SecretRefused`, and the message
never quotes the statement.

### Handling failure

```rust
use chdb_rust::durable::Category;

match object.flush() {
    Ok(published) => { /* committed, and another process can recover it */ }
    Err(e) if e.category() == Category::CommitAmbiguous => {
        // The remote may or may not have committed. Never retried blindly:
        // reopen the object and look at the manifest.
    }
    Err(e) if e.category() == Category::LeaseFenced => {
        // Another writer took the object. This handle is done.
    }
    Err(e) => return Err(e),
}
# Ok::<(), chdb_rust::durable::Error>(())
```

### Backends

A local directory (`file:///path`, `local:/path`, or a bare absolute path; on
Windows `file:///C:/path`) comes with `--features durable`, and is for
development, tests and single-host use. On Windows it needs a file system with
hard links, such as NTFS.

`--features durable-s3` adds S3-compatible storage — AWS, R2, MinIO — which is
what lets a different machine recover the object:

```rust
use chdb_rust::durable::Namespace;

let namespace = Namespace::new("s3://my-bucket/durable?region=eu-central-1")?;
# Ok::<(), chdb_rust::durable::Error>(())
```

Credentials come from the environment or `~/.aws/credentials`, never from the
URL. For an SSO profile, export them first:

```bash
eval "$(aws configure export-credentials --profile my-profile --format env)"
```

Any other provider is plugged in by implementing `durable::Backend` — seven
methods, of which the two conditional writes carry the whole protocol — and
handing it to `Namespace::with_backend`.

See `examples/09_durable_object.rs` for a runnable program, and
[CHDB_DURABLE_V1_CONTRACT.md](https://github.com/chdb-io/chdb/blob/main/dev-docs/CHDB_DURABLE_V1_CONTRACT.md)
for the protocol itself, which is the source of truth rather than this crate.

## Streaming INSERT

`Connection::insert_stream` opens a write-side counterpart to query streaming: send the `INSERT` statement without data, then push rows in chunks via `std::io::Write`. The connection applies backpressure, so a producer faster than the engine is throttled rather than buffered without bound.

```rust
use std::io::Write as _;
use chdb_rust::connection::Connection;
use chdb_rust::format::{InputFormat, OutputFormat};

let mut conn = Connection::open_in_memory()?;
conn.query(
    "CREATE TABLE events (id UInt64, name String) ENGINE = MergeTree ORDER BY id",
    OutputFormat::TabSeparated,
)?;

let mut ins = conn.insert_stream("INSERT INTO events (id, name)", InputFormat::JSONEachRow)?;
writeln!(ins, r#"{{"id":1,"name":"event-1"}}"#)?;
let stats = ins.finish()?;
println!("wrote {} rows", stats.rows_written);
```

The INSERT statement must carry no `FORMAT` clause and no inline data — the format is the `format` argument.

Writes through `std::io::Write` are buffered (64 KiB by default) so a `writeln!` per row stays fast. Change the size with `.with_write_buffer(bytes)`, or pass `0` to send each write straight away.

See `examples/14_insert_stream.rs` for a runnable program.


An INSERT statement can carry `{name:Type}` placeholders too — see
[Parameterized Queries](#parameterized-queries) for the binding rules, and use
`Connection::insert_stream_with_params` to open the stream.

## One-Shot Arrow Export

`Connection::query_arrow` takes a whole result as an Arrow stream without an IPC serialization or compression round-trip. Conversion from ClickHouse columns into Arrow buffers may still copy data. It returns an `ArrowReader` that implements both `Iterator` and `arrow::array::RecordBatchReader`:

```rust
use arrow::array::RecordBatchReader;
use chdb_rust::connection::Connection;

let conn = Connection::open_in_memory()?;
let reader = conn.query_arrow("SELECT number FROM numbers(1000)")?;
println!("schema: {}", reader.schema());
for batch in reader {
    println!("rows: {}", batch?.num_rows());
}
```

`ArrowOptions` controls the ClickHouse-to-Arrow type mapping — for example, `low_cardinality_as_dictionary` emits `LowCardinality(T)` as an Arrow dictionary array instead of materializing it to `T`:

```rust
use chdb_rust::arrow_options::ArrowOptions;

let opts = ArrowOptions {
    low_cardinality_as_dictionary: true,
    ..ArrowOptions::default()
};
let reader = conn.query_arrow_with_opts("SELECT ...", &opts)?;
```

Prefer `query_stream_arrow` instead when the result is too large to hold at once.

See `examples/15_arrow_query.rs` for a runnable program.

## Runtime Control

chDB installs process-wide signal handlers and starts threads that outlive a dropped connection. `chdb_rust::runtime` is the control surface for both.

```rust
use chdb_rust::connection::Connection;
use chdb_rust::format::OutputFormat;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Durable opt-out: the engine will not install deadly-signal handlers.
    chdb_rust::runtime::signal_handlers(false);

    let conn = Connection::open_in_memory()?;
    let result = conn.query("SELECT 1 + 1 AS sum", OutputFormat::TabSeparated)?;
    println!("sum={}", result.data_utf8_lossy().trim());

    // Restore SIG_DFL without setting the disable flag. Subsequent queries
    // on this connection do not put the handlers back; a later connect might.
    chdb_rust::runtime::reset_signal_handlers();

    drop(conn);
    chdb_rust::runtime::shutdown()?;
    Ok(())
}
```

Call `shutdown` before a host teardown sequence of its own — global destructors, a finalizing language runtime, a sanitizer exit handler. A plain exit needs care too: exiting with a connection still open while MergeTree merges run in the background can crash the process on its way out. Drop every connection before the process exits, and call `shutdown` after the last one is gone. `std::process::exit` runs no destructors, and a connection held in a `static` is never dropped. Once `shutdown` succeeds, no further connection can be opened in this process.

See `examples/16_runtime.rs` for a runnable program.

## Scalar Functions

A Rust function can be called from SQL. A closure registered with
`register_row_function` gets each row's arguments as `Value`s; a type
implementing `VArrowScalar`, the shape of duckdb-rs's trait, gets a whole batch
as an Arrow `RecordBatch` and returns one array. Signatures name ClickHouse
types, and chDB checks them at registration.

```rust
use chdb_rust::connection::Connection;
use chdb_rust::format::OutputFormat;
use chdb_rust::scalar_function::{drop_scalar_function, ScalarFunctionSignature, Value};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let conn = Connection::open_in_memory()?;
    conn.register_row_function(
        "is_missing",
        ScalarFunctionSignature::exact(&["String"], "Bool").with_special_null_handling(true),
        |args| Ok(Value::from(args[0].is_null())),
    )?;

    let result = conn.query(
        "SELECT is_missing(if(number = 1, NULL, 'x')) FROM numbers(3)",
        OutputFormat::CSV,
    )?;
    assert_eq!(result.data_utf8_lossy(), "false\ntrue\nfalse\n");

    // Functions belong to the process rather than the connection.
    drop_scalar_function("is_missing")?;
    Ok(())
}
```

chDB calls a function from several of its own threads at once, and the
function must not call back into chDB. The registry is process-wide: a function
registered through one connection is visible to all of them and outlives them,
until `drop_scalar_function`. It needs chdb-core v26.11.2-rc.3 or newer. See the
[README](../README.md#scalar-functions) for the type mapping and the NULL,
volatility and binary-string options, and run
`cargo run --example 17_scalar_function`.

## Additional Resources

- For more information about chDB, visit: https://github.com/chdb-io/chdb
- For ClickHouse SQL reference: https://clickhouse.com/docs/en/sql-reference/
- Check the `tests/examples.rs` file in this repository for more examples

