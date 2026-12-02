//! Error types for chdb-rust.
//!
//! This module defines the error types used throughout the crate.

use std::ffi::NulError;
use std::string::FromUtf8Error;

/// Errors that can occur when using chdb-rust.
///
/// This enum represents all possible errors that can be returned by the library.
/// Most errors are self-explanatory, with `QueryError` containing the actual error
/// message from the underlying chDB library.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// An unknown error has occurred.
    #[error("An unknown error has occurred")]
    Unknown,
    /// No result was returned from the query.
    #[error("No result")]
    NoResult,
    /// Failed to establish a connection to chDB.
    #[error("Connection failed")]
    ConnectionFailed,
    /// The engine is already bound to a different data path.
    ///
    /// One engine per process serves one storage path. An in-memory connection
    /// counts as a path of its own, since the engine binds `:memory:` when none
    /// is given.
    #[error(
        "the engine is already open on {active}; chDB serves one data path per \
         process, so {requested} cannot be opened until every connection to \
         {active} is closed"
    )]
    PathConflict {
        /// The path the engine is bound to.
        active: String,
        /// The path that was asked for.
        requested: String,
    },
    /// Invalid data was encountered.
    #[error("Invalid data: {0}")]
    InvalidData(String),
    /// Invalid path was provided.
    #[error("Invalid path")]
    PathError,
    /// An I/O error occurred.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// A null byte was found in a string where it's not allowed.
    #[error(transparent)]
    Nul(#[from] NulError),
    /// Insufficient permissions to access the directory.
    #[error("Insufficient dir permissions")]
    InsufficientPermissions,
    /// The data contains invalid UTF-8 sequences.
    #[error("Non UTF-8 sequence: {0}")]
    NonUtf8Sequence(FromUtf8Error),
    /// The result data is not valid UTF-8.
    ///
    /// Returned by [`QueryResult::data_str`](crate::query_result::QueryResult::data_str),
    /// which checks the bytes in place rather than copying them first.
    #[error("Invalid UTF-8 in result: {0}")]
    InvalidUtf8(std::str::Utf8Error),
    /// The linked library cannot report which chdb-core release it is.
    ///
    /// `chdb_version()` arrived in chdb-core v26.7.0; an older library does not
    /// export it, so there is nothing to call. Deliberately not answered with
    /// `SELECT version()`, which reports a ClickHouse version — a different
    /// scheme, and so not a substitute.
    #[error("the linked libchdb does not export chdb_version(); it predates chdb-core v26.7.0")]
    EngineVersionUnavailable,
    /// The linked library cannot register scalar functions.
    ///
    /// `chdb_create_scalar_function` and `chdb_drop_scalar_function` arrived
    /// in chdb-core v26.11.2-rc.3. The build reads them from the header, so
    /// against an older library the crate still builds and everything else
    /// works, and the scalar function calls report this instead.
    #[error(
        "this libchdb lacks the scalar function ABI (chdb_create_scalar_function); \
         it needs chdb-core v26.11.2-rc.3 or later"
    )]
    ScalarFunctionsUnavailable,
    /// A chDB call was made from inside a scalar function.
    ///
    /// chDB runs a scalar function on its own threads, inside the query that
    /// calls it, and drops the function's state on any thread, possibly
    /// inside another chDB call. Neither may call back into chDB: a query on
    /// the connection running the outer query waits for it, and it waits for
    /// the function. The engine cannot report that — it stops — so on such a
    /// thread this crate refuses to connect, run a statement, go on with a
    /// stream or an insert, register or drop anything, or shut down. A cancel
    /// or a drop cannot refuse: there it leaves the stream alone, or leaks what
    /// it would have closed. `call` names the C function that was refused.
    #[error("{call} was called from inside a scalar function, which must not call back into chDB")]
    CalledFromScalarFunction {
        /// The chDB C function that was refused.
        call: &'static str,
    },
    /// A durable-object operation failed.
    ///
    /// Carries the durable error whole, so its
    /// [`Category`](crate::durable::Error::category) and the detail
    /// accessors survive the conversion — a caller can still branch on the
    /// specifics after the error has crossed into a crate-level [`Result`].
    ///
    /// This exists so a function returning [`Result`] can apply `?` to a
    /// durable call directly, instead of mapping the error by hand.
    #[cfg(all(feature = "durable", has_durable_abi))]
    #[error(transparent)]
    Durable(#[from] crate::durable::Error),

    /// A chDB call reported failure without saying why.
    ///
    /// `call` names the C function, so the two cases this covers — a shutdown
    /// that could not stop every engine thread, and an insert-stream append
    /// that failed with no error recorded on the stream — can be told apart.
    #[error("{call} failed without reporting a reason")]
    EngineCallFailed {
        /// The chDB C function that failed.
        call: &'static str,
    },

    /// A query execution error occurred.
    ///
    /// This contains the error message from the underlying chDB library,
    /// which typically includes details about SQL syntax errors, missing tables, etc.
    #[error("{0}")]
    QueryError(String),
    /// Shutdown was asked for while connections were still open.
    ///
    /// The engine refuses this rather than tearing itself down under a live
    /// connection. Close every connection and drop every result first.
    #[error(
        "the engine cannot be shut down while {count} connection(s) are open; \
         drop them first"
    )]
    ConnectionsStillOpen {
        /// How many connection handles are still holding the engine.
        count: usize,
    },
    /// The engine was shut down earlier in this process.
    ///
    /// [`runtime::shutdown`](crate::runtime::shutdown) is one-way: once it
    /// succeeds the library is closed for business for the rest of the process.
    #[error("the engine was shut down; a new connection cannot be opened in this process")]
    EngineShutDown,
}

/// A type alias for `Result<T, Error>`.
///
/// This is the standard result type used throughout the crate.
pub type Result<T, Err = Error> = std::result::Result<T, Err>;

#[cfg(test)]
mod tests {
    use super::Error;

    #[test]
    fn engine_call_failed_names_the_call() {
        let err = Error::EngineCallFailed {
            call: "chdb_shutdown",
        };
        assert_eq!(
            err.to_string(),
            "chdb_shutdown failed without reporting a reason"
        );
    }
}
