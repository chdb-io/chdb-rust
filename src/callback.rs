//! Which threads are running a scalar function, and what that forbids.
//!
//! chDB calls a scalar function on its own threads, inside the query that uses
//! it, and destroys the function's state on any thread, sometimes inside
//! another chDB call. Neither may call back into chDB. A query on the
//! connection whose query is running the function waits for that query, which
//! waits for the function, and the engine reports nothing: it stops. So the
//! thread is marked while the function or its destructor runs, and on a marked
//! thread this crate refuses to connect, run a statement, go on with a stream
//! or an insert, register or drop anything, or shut the engine down.
//!
//! A cancel or a drop cannot refuse. A cancel does nothing on a marked thread,
//! leaving the stream for a later one, and a connection, stream or insert
//! dropped there is leaked rather than closed, as an Arrow registration whose
//! unregister fails leaks its source. Measured against v26.11.2-rc.3, chDB
//! still closes a connection whose stream or insert was leaked, and until then
//! a connection with an insert left open refuses other statements.
//!
//! That covers what can be seen from here. A function that hands the call to
//! a thread of its own is not caught.

use std::cell::Cell;

use crate::error::{Error, Result};

thread_local! {
    // Read through `try_with`: chDB may destroy a function's state on one of
    // its threads as that thread exits, after this is gone, and the state still
    // has to be dropped then.
    static INSIDE: Cell<bool> = const { Cell::new(false) };
}

/// Marks the current thread as running a scalar function until it is dropped.
#[cfg(all(feature = "arrow", has_scalar_function_abi))]
pub(crate) struct Scope {
    outer: bool,
}

#[cfg(all(feature = "arrow", has_scalar_function_abi))]
impl Scope {
    pub(crate) fn enter() -> Self {
        Self {
            outer: INSIDE
                .try_with(|inside| inside.replace(true))
                .unwrap_or(false),
        }
    }
}

#[cfg(all(feature = "arrow", has_scalar_function_abi))]
impl Drop for Scope {
    fn drop(&mut self) {
        let _ = INSIDE.try_with(|inside| inside.set(self.outer));
    }
}

/// Whether the current thread is running a scalar function or dropping its
/// state. For the paths that cannot return an error: a cancel or a drop.
pub(crate) fn inside_function() -> bool {
    INSIDE.try_with(Cell::get).unwrap_or(false)
}

/// Refuses `call`, the chDB function about to be called, on a thread that is
/// running a scalar function.
pub(crate) fn refuse_inside(call: &'static str) -> Result<()> {
    if inside_function() {
        return Err(Error::CalledFromScalarFunction { call });
    }
    Ok(())
}

#[cfg(all(test, feature = "arrow", has_scalar_function_abi))]
mod tests {
    use super::*;

    #[test]
    fn only_a_marked_thread_is_refused() {
        assert!(refuse_inside("chdb_query_n").is_ok());
        {
            let _scope = Scope::enter();
            let err = refuse_inside("chdb_query_n").unwrap_err();
            assert!(matches!(
                err,
                Error::CalledFromScalarFunction {
                    call: "chdb_query_n"
                }
            ));
            // Another thread is not inside the function.
            std::thread::spawn(|| assert!(refuse_inside("chdb_query_n").is_ok()))
                .join()
                .unwrap();
        }
        assert!(refuse_inside("chdb_query_n").is_ok());
    }

    #[test]
    fn a_nested_scope_restores_the_outer_one() {
        let outer = Scope::enter();
        drop(Scope::enter());
        assert!(refuse_inside("chdb_query_n").is_err());
        drop(outer);
        assert!(refuse_inside("chdb_query_n").is_ok());
    }

    #[test]
    fn a_panic_inside_the_scope_still_unmarks_the_thread() {
        // The callback catches a function's panic and goes on, on the same
        // thread, which must not stay marked.
        let caught = std::panic::catch_unwind(|| {
            let _scope = Scope::enter();
            panic!("inside a function");
        });
        assert!(caught.is_err());
        assert!(refuse_inside("chdb_query_n").is_ok());
    }

    /// Asserts that `result` is this crate refusing `call` inside a function.
    fn refused<T>(result: Result<T>, call: &str) {
        match result {
            Err(Error::CalledFromScalarFunction { call: refused }) => assert_eq!(refused, call),
            Err(e) => panic!("{call}: expected a refusal, got {e}"),
            Ok(_) => panic!("{call} was not refused"),
        }
    }

    #[test]
    fn starting_work_in_chdb_is_refused_inside_a_function() {
        use std::sync::Arc;

        use crate::arrow_stream::{ArrowArray, ArrowSchema, ArrowStream};
        use crate::connection::Connection;
        use crate::format::{InputFormat, OutputFormat};
        use crate::scalar_function::{drop_scalar_function, ScalarFunctionSignature, Value};

        let mut conn = Connection::open_in_memory().unwrap();
        let state = Arc::new(());
        let held = Arc::clone(&state);
        let inside = Scope::enter();

        refused(Connection::open_in_memory(), "chdb_connect");
        refused(crate::execute("SELECT 1", None), "chdb_connect");
        refused(conn.query("SELECT 1", OutputFormat::CSV), "chdb_query_n");
        refused(
            conn.query_with_params("SELECT {x:UInt8}", OutputFormat::CSV, [("x", 1_u8)]),
            "chdb_query_with_params_n",
        );
        refused(conn.query_arrow("SELECT 1"), "chdb_query_arrow_n");
        refused(
            conn.query_stream("SELECT 1", OutputFormat::CSV),
            "chdb_stream_query_n",
        );
        refused(
            conn.query_stream_with_params("SELECT {x:UInt8}", OutputFormat::CSV, [("x", 1_u8)]),
            "chdb_stream_query_with_params_n",
        );
        refused(
            conn.query_stream_arrow("SELECT 1"),
            "chdb_stream_query_arrow_n",
        );
        refused(
            conn.query_stream_arrow_with_params("SELECT {x:UInt8}", [("x", 1_u8)], None),
            "chdb_stream_query_arrow_with_params_n",
        );
        refused(
            conn.insert_stream("INSERT INTO t", InputFormat::CSV),
            "chdb_stream_insert_n",
        );
        refused(
            conn.insert_stream_with_params("INSERT INTO t", InputFormat::CSV, [("x", 1_u8)]),
            "chdb_stream_insert_with_params_n",
        );
        // Refused before a handle is read, so null handles are enough.
        let (stream, schema, array) = unsafe {
            (
                ArrowStream::from_raw(std::ptr::null_mut()),
                ArrowSchema::from_raw(std::ptr::null_mut()),
                ArrowArray::from_raw(std::ptr::null_mut()),
            )
        };
        refused(conn.register_arrow_stream("t", &stream), "chdb_arrow_scan");
        refused(
            conn.register_arrow_array("t", &schema, &array),
            "chdb_arrow_array_scan",
        );
        refused(
            conn.unregister_arrow_table("t"),
            "chdb_arrow_unregister_table",
        );
        #[cfg(direct_arrow_insert)]
        {
            let options = crate::arrow_options::InsertOptions::default();
            refused(
                conn.insert_arrow_array("t", &schema, &array, &options),
                "chdb_insert_arrow_array",
            );
            refused(
                conn.insert_arrow_stream("t", &stream, &options),
                "chdb_insert_arrow_stream",
            );
        }
        #[cfg(has_durable_abi)]
        {
            let archive = std::path::Path::new("/nonexistent/backup.tar.gz");
            refused(conn.backup_database("d", archive), "chdb_backup_database_n");
            refused(
                conn.restore_database("d", archive),
                "chdb_restore_database_n",
            );
            refused(
                conn.classify_query("SELECT 1", None),
                "chdb_classify_query_n",
            );
        }
        refused(
            conn.register_row_function(
                "rs_refused_inside",
                ScalarFunctionSignature::exact(&[], "UInt8"),
                move |_| {
                    let _ = &held;
                    Ok(Value::UInt8(1))
                },
            ),
            "chdb_create_scalar_function",
        );
        assert_eq!(
            Arc::strong_count(&state),
            1,
            "the refused registration dropped its state"
        );
        refused(
            drop_scalar_function("rs_refused_inside"),
            "chdb_drop_scalar_function",
        );
        // This test holds a connection, so not even a missing refusal could
        // shut the engine down under the other tests.
        refused(crate::runtime::shutdown(), "chdb_shutdown");

        drop(inside);
        assert_eq!(
            conn.query("SELECT 1", OutputFormat::CSV)
                .unwrap()
                .data_utf8_lossy(),
            "1\n"
        );
    }

    #[test]
    fn going_on_with_a_stream_or_an_insert_is_refused_inside_a_function() {
        use std::io::Write;

        use crate::connection::Connection;
        use crate::format::{InputFormat, OutputFormat};

        let sql = "SELECT number FROM numbers(10) SETTINGS max_block_size = 1";
        let (mut text, mut arrow, mut writer) = (
            Connection::open_in_memory().unwrap(),
            Connection::open_in_memory().unwrap(),
            Connection::open_in_memory().unwrap(),
        );
        writer
            .query(
                "CREATE TABLE rs_refused_rows (x Int64) ENGINE = Memory",
                OutputFormat::CSV,
            )
            .unwrap();
        let mut chunks = text.query_stream(sql, OutputFormat::CSV).unwrap();
        let mut batches = arrow.query_stream_arrow(sql).unwrap();
        let mut rows = writer
            .insert_stream("INSERT INTO rs_refused_rows", InputFormat::CSV)
            .unwrap();

        let inside = Scope::enter();
        refused(chunks.next_chunk(), "chdb_stream_fetch_result");
        refused(chunks.next().expect("an item"), "chdb_stream_fetch_result");
        refused(batches.next_batch(), "chdb_stream_fetch_arrow");
        refused(batches.next().expect("an item"), "chdb_stream_fetch_arrow");
        refused(rows.append(b"1\n"), "chdb_stream_append");
        // io::Write has room for a message only, and buffers nothing refused.
        for result in [rows.write(b"2\n").map(drop), rows.flush()] {
            let err = result.unwrap_err();
            assert!(
                err.to_string()
                    .starts_with("chdb_stream_append was called from inside a scalar function"),
                "{err}"
            );
        }
        // A cancel cannot refuse, so it leaves the stream alone.
        chunks.cancel();
        batches.cancel();
        drop(inside);

        // Each goes on where it was, as if nothing had been asked of it.
        assert!(chunks.next_chunk().unwrap().is_some());
        assert!(batches.next_batch().unwrap().is_some());
        rows.append(b"3\n").unwrap();
        assert_eq!(rows.finish().unwrap().rows_written, 1);
    }

    #[test]
    fn an_insert_finished_cancelled_or_dropped_inside_a_function_is_left_open() {
        use crate::connection::Connection;
        use crate::format::{InputFormat, OutputFormat};

        let check = Connection::open_in_memory().unwrap();
        check
            .query(
                "CREATE TABLE rs_left_open (x Int64) ENGINE = Memory",
                OutputFormat::CSV,
            )
            .unwrap();
        for how in ["finish", "cancel", "drop"] {
            let mut conn = Connection::open_in_memory().unwrap();
            let mut rows = conn
                .insert_stream("INSERT INTO rs_left_open", InputFormat::CSV)
                .unwrap();
            rows.append(b"1\n").unwrap();
            {
                let _inside = Scope::enter();
                match how {
                    "finish" => refused(rows.finish(), "chdb_stream_done"),
                    "cancel" => rows.cancel(),
                    _ => drop(rows),
                }
            }
            // Leaked, not cancelled: the engine still has the insert open on
            // the connection, and nothing was committed.
            let err = conn.query("SELECT 1", OutputFormat::CSV).unwrap_err();
            assert!(
                err.to_string().contains("streaming insert is active"),
                "{how}: {err}"
            );
            assert_eq!(
                check
                    .query("SELECT count() FROM rs_left_open", OutputFormat::CSV)
                    .unwrap()
                    .data_utf8_lossy(),
                "0\n",
                "{how}"
            );
            // chDB still lets the connection close here, insert and all.
        }
    }
}
