//! What a scalar function's state takes with it when chDB destroys it.
//!
//! chDB drops the state on a thread of its choosing, sometimes inside another
//! chDB call, and the state must not call back into chDB as it goes. A drop
//! cannot refuse, so a connection the state owns is leaked rather than closed.
//!
//! In a binary of its own: the leaked connection holds the engine for the rest
//! of the process, and every other test binary needs the engine free.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use chdb_rust::active_engine_refs;
use chdb_rust::connection::Connection;
use chdb_rust::error::Error;
use chdb_rust::format::OutputFormat;
use chdb_rust::scalar_function::{drop_scalar_function, ScalarFunctionSignature};
use chdb_rust::session::SessionBuilder;

mod common;

/// Counts its drops, to show that chDB destroyed the state.
struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn a_connection_dropped_with_the_state_is_leaked_rather_than_closed() {
    let conn = Connection::open_in_memory().expect("a connection");
    let drops = Arc::new(AtomicUsize::new(0));
    let state = (
        Mutex::new(Connection::open_in_memory().expect("the state's connection")),
        DropCounter(drops.clone()),
    );
    assert_eq!(active_engine_refs(), 2);
    conn.register_row_function(
        "rs_owns_a_connection",
        ScalarFunctionSignature::exact(&["Int64"], "Int64"),
        move |args| {
            let _ = &state;
            Ok(args[0].clone())
        },
    )
    .expect("registered");

    // Unused, the function's state is destroyed within the drop.
    drop_scalar_function("rs_owns_a_connection").expect("dropped");
    assert_eq!(drops.load(Ordering::SeqCst), 1, "chDB destroyed the state");
    assert_eq!(
        active_engine_refs(),
        2,
        "the state's connection was leaked, and is still counted"
    );

    // The engine still holds it, so it stays bound to its path even after the
    // last connection anyone can reach is gone.
    drop(conn);
    assert_eq!(active_engine_refs(), 1);
    let dir = common::tempdir();
    let err = SessionBuilder::new()
        .with_data_path(dir.path())
        .build()
        .expect_err("another data path while the engine is held");
    assert!(matches!(err, Error::PathConflict { .. }), "{err}");
    let later = Connection::open_in_memory().expect("the same path is still open");
    assert_eq!(
        later
            .query("SELECT 1", OutputFormat::CSV)
            .expect("a query")
            .data_utf8_lossy(),
        "1\n"
    );
}
