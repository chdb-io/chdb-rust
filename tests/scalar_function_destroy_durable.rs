//! A durable object dropped with a scalar function's state.
//!
//! chDB destroys the state where chDB must not be called, so the object's
//! connection is leaked rather than closed, and its scratch tree, which holds
//! that connection's data path, has to stay with it.
//!
//! In a binary of its own: the leaked connection holds the engine on the
//! object's path for the rest of the process, and every other test binary needs
//! the engine free. For the same reason the scratch tree outlives the test.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chdb_rust::active_engine_refs;
use chdb_rust::connection::Connection;
use chdb_rust::durable::{DurableObject, Namespace, OpenOptions, Tuning};
use chdb_rust::scalar_function::{drop_scalar_function, ScalarFunctionSignature};

mod common;

/// Counts its drops, to show that chDB destroyed the state.
struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn an_object_dropped_with_the_state_keeps_its_scratch_tree_and_connection() {
    // Registered first, on an in-memory connection closed again at once, so
    // that the object can bind its own path afterwards.
    let held: Arc<Mutex<Option<DurableObject>>> = Arc::default();
    let drops = Arc::new(AtomicUsize::new(0));
    let state = (Arc::clone(&held), DropCounter(drops.clone()));
    Connection::open_in_memory()
        .expect("a connection")
        .register_row_function(
            "rs_owns_an_object",
            ScalarFunctionSignature::exact(&["Int64"], "Int64"),
            move |args| {
                let _ = &state;
                Ok(args[0].clone())
            },
        )
        .expect("registered");
    assert_eq!(active_engine_refs(), 0);

    let dir = common::tempdir();
    let (object, _) = Namespace::new(dir.path().join("store").to_str().expect("UTF-8"))
        .expect("a local namespace")
        .open(
            "tenant",
            OpenOptions {
                database: Some("mem".to_string()),
                scratch_root: Some(dir.path().join("scratch")),
                // Dropping the object joins its heartbeat, which can sleep a
                // whole interval first.
                tuning: Tuning {
                    heartbeat_interval: Duration::from_millis(100),
                    ..Tuning::default()
                },
                ..OpenOptions::default()
            },
        )
        .expect("a writer");
    let tree = object.scratch_path().to_path_buf();
    assert_eq!(active_engine_refs(), 1);
    // The function's state becomes the object's only owner.
    *held.lock().unwrap() = Some(object);
    drop(held);

    drop_scalar_function("rs_owns_an_object").expect("dropped");
    assert_eq!(drops.load(Ordering::SeqCst), 1, "chDB destroyed the state");
    assert_eq!(
        active_engine_refs(),
        1,
        "the object's connection was leaked, not closed"
    );
    assert!(
        tree.join("data").is_dir(),
        "the leaked connection's data path is still there"
    );

    // Removing it now would pull the data path from under the engine.
    std::mem::forget(dir);
}
