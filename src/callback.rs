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
}
