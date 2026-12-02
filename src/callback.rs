//! Which threads are running a scalar function, and what that forbids.
//!
//! chDB calls a scalar function on its own threads, inside the query that uses
//! it, and destroys the function's state on any thread, sometimes inside
//! another chDB call. Neither may call back into chDB. A query on the
//! connection whose query is running the function waits for that query, which
//! waits for the function, and the engine reports nothing: it stops. So the
//! thread is marked while the function or its destructor runs, and on a marked
//! thread this crate refuses to connect, run a statement, register or drop
//! anything, or shut the engine down.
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

/// Refuses `call`, the chDB function about to be called, on a thread that is
/// running a scalar function.
pub(crate) fn refuse_inside(call: &'static str) -> Result<()> {
    if INSIDE.try_with(Cell::get).unwrap_or(false) {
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
}
