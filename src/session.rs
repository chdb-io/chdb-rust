//! Session management for persistent chDB databases.
//!
//! This module provides the [`Session`] and [`SessionBuilder`] types for managing
//! persistent database connections with automatic cleanup.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{fs, io};

#[cfg(feature = "arrow")]
use arrow::array::{RecordBatch, RecordBatchReader};
#[cfg(feature = "arrow")]
use arrow::datatypes::SchemaRef;

use crate::arg::{extract_output_format, Arg};
#[cfg(feature = "arrow")]
use crate::arrow_insert::{
    insert_record_batch, insert_record_batch_direct, insert_record_batch_reader,
    insert_record_batches,
};
#[cfg(feature = "arrow")]
use crate::arrow_options::{ArrowOptions, InsertOptions};
#[cfg(feature = "arrow")]
use crate::arrow_query_stream::ArrowQueryStream;
use crate::connection::Connection;
use crate::error::{Error, Result};
use crate::format::{InputFormat, OutputFormat};
use crate::insert_stream::InsertStream;
use crate::query_param::QueryParams;
use crate::query_result::QueryResult;
use crate::query_stream::QueryStream;

/// Builder for creating [`Session`] instances.
///
/// `SessionBuilder` provides a fluent API for configuring and creating sessions.
/// Use [`new`](Self::new) to create a new builder, configure it with the desired
/// options, and call [`build`](Self::build) to create the session.
///
/// # Examples
///
/// ```no_run
/// use chdb_rust::session::SessionBuilder;
///
/// // Create a session with default settings
/// let session = SessionBuilder::new()
///     .with_data_path("/tmp/mydb")
///     .with_auto_cleanup(true)
///     .build()?;
/// # Ok::<(), chdb_rust::error::Error>(())
/// ```
pub struct SessionBuilder<'a> {
    data_path: PathBuf,
    default_format: OutputFormat,
    arguments: Vec<Arg<'a>>,
    auto_cleanup: bool,
}

/// A session representing a persistent connection to a chDB database.
///
/// A `Session` manages a connection to a persistent database stored on disk.
/// Unlike stateless queries, sessions allow you to create tables, insert data,
/// and maintain state across multiple queries.
///
/// # Thread Safety
///
/// `Session` contains a [`Connection`] which implements
/// `Send`, so sessions can be safely transferred between threads. However, concurrent
/// access to the same session should be synchronized.
///
/// # Examples
///
/// ```no_run
/// use chdb_rust::session::SessionBuilder;
/// use chdb_rust::arg::Arg;
/// use chdb_rust::format::OutputFormat;
///
/// let session = SessionBuilder::new()
///     .with_data_path("/tmp/mydb")
///     .with_auto_cleanup(true)
///     .build()?;
///
/// // Create a table
/// session.execute(
///     "CREATE TABLE users (id UInt64, name String) ENGINE = MergeTree() ORDER BY id",
///     None
/// )?;
///
/// // Insert data
/// session.execute("INSERT INTO users VALUES (1, 'Alice')", None)?;
///
/// // Query data
/// let result = session.execute(
///     "SELECT * FROM users",
///     Some(&[Arg::OutputFormat(OutputFormat::JSONEachRow)])
/// )?;
/// println!("{}", result.data_utf8_lossy());
/// # Ok::<(), chdb_rust::error::Error>(())
/// ```
#[derive(Debug)]
pub struct Session {
    /// An `Option` so that [`Drop`] can release the connection before removing
    /// the directory it was using.
    conn: Option<Connection>,
    data_path: PathBuf,
    default_format: OutputFormat,
}

impl<'a> SessionBuilder<'a> {
    /// Create a new `SessionBuilder` with default settings.
    ///
    /// The default settings are:
    /// - Data path: current working directory. The `build` method will create a `chdb`
    ///   subdirectory if the path is not set.
    /// - Output format: `TabSeparated`
    /// - Auto cleanup: `false`
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chdb_rust::session::SessionBuilder;
    ///
    /// let builder = SessionBuilder::new();
    /// # Ok::<(), chdb_rust::error::Error>(())
    /// ```
    pub fn new() -> Self {
        Self {
            data_path: PathBuf::new(),
            default_format: OutputFormat::TabSeparated,
            arguments: Vec::new(),
            auto_cleanup: false,
        }
    }

    /// Set the data path for the session.
    ///
    /// This specifies the filesystem path where the database will be stored.
    /// The directory will be created if it doesn't exist.
    ///
    /// # Arguments
    ///
    /// * `path` - The path where the database should be stored
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chdb_rust::session::SessionBuilder;
    ///
    /// let builder = SessionBuilder::new()
    ///     .with_data_path("/tmp/mydb");
    /// # Ok::<(), chdb_rust::error::Error>(())
    /// ```
    pub fn with_data_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.data_path = path.into();
        self
    }

    /// Add a query argument to the session builder.
    ///
    /// If `OutputFormat` argument is provided it will be used
    /// as the default output format for queries executed on this session.
    ///
    /// Moreover, `OutputFormat` is consumed by the session layer and is not
    /// forwarded as a command-line argument to the connection.
    ///
    /// # Arguments
    ///
    /// * `arg` - The argument to add
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chdb_rust::session::SessionBuilder;
    /// use chdb_rust::arg::Arg;
    /// use chdb_rust::format::OutputFormat;
    /// use std::borrow::Cow;
    ///
    /// let builder = SessionBuilder::new()
    ///     .with_arg(Arg::OutputFormat(OutputFormat::JSONEachRow))
    ///     .with_arg(Arg::ConfigFilePath(Cow::from("chdb_ssl.xml")))
    ///     .with_arg(Arg::Custom(Cow::from("progress"), Some(Cow::from("err"))));
    /// # Ok::<(), chdb_rust::error::Error>(())
    /// ```
    /// Custom arguments can be used to specify any additional command-line arguments
    /// that can be found by running `clickhouse-client --help` in
    /// the terminal.
    pub fn with_arg(mut self, arg: Arg<'a>) -> Self {
        if let Some(fmt) = arg.as_output_format() {
            self.default_format = fmt;
        } else {
            self.arguments.push(arg);
        }
        self
    }

    /// Enable or disable automatic cleanup of the data directory.
    ///
    /// If set to `true`, the session will automatically delete the data directory
    /// when it is dropped. This is useful for temporary databases.
    ///
    /// # Arguments
    ///
    /// * `value` - Whether to enable automatic cleanup
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chdb_rust::session::SessionBuilder;
    ///
    /// // Session will clean up data directory on drop
    /// let session = SessionBuilder::new()
    ///     .with_data_path("/tmp/tempdb")
    ///     .with_auto_cleanup(true)
    ///     .build()?;
    /// # Ok::<(), chdb_rust::error::Error>(())
    /// ```
    pub fn with_auto_cleanup(mut self, value: bool) -> Self {
        self.auto_cleanup = value;
        self
    }

    /// Build the session with the configured settings.
    ///
    /// This creates the data directory if it doesn't exist and establishes
    /// a connection to the database. All configured arguments are passed to
    /// the connection.
    ///
    /// # Returns
    ///
    /// Returns a [`Session`] if successful, or an [`Error`] if
    /// the session cannot be created.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The data path cannot be created
    /// - The data path has insufficient permissions
    /// - The connection cannot be established
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chdb_rust::session::SessionBuilder;
    ///
    /// let session = SessionBuilder::new()
    ///     .with_data_path("/tmp/mydb")
    ///     .build()?;
    /// # Ok::<(), chdb_rust::error::Error>(())
    /// ```
    pub fn build(mut self) -> Result<Session> {
        if self.data_path.as_os_str().is_empty() {
            let mut default_path = std::env::current_dir()?;
            default_path.push("chdb");
            self.data_path = default_path;
        }

        let dir_already_existed = self.data_path.exists();
        fs::create_dir_all(&self.data_path)?;
        // A name of its own: Windows refuses to open a file that another session,
        // which probes the same directory, is just removing.
        static PROBES: AtomicU64 = AtomicU64::new(0);
        let probe = PROBES.fetch_add(1, Ordering::Relaxed);
        let probe_path = self
            .data_path
            .join(format!(".write_probe-{}-{probe}", std::process::id()));
        if let Err(e) = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&probe_path)
        {
            if !dir_already_existed {
                fs::remove_dir(&self.data_path).ok();
            }
            return Err(match e.kind() {
                io::ErrorKind::PermissionDenied => Error::InsufficientPermissions,
                _ => Error::Io(e),
            });
        }
        fs::remove_file(&probe_path).ok(); // best-effort cleanup of write probe

        // The engine compares path strings verbatim, so spellings converge
        // before it sees them: "db", "./db" and "db/" reach it as one string
        // and share an engine. Only the argument is canonical; data_path stays
        // as given, so cleanup removes what the caller named rather than what a
        // symlink pointed at.
        let canonical = self.data_path.canonicalize()?;
        let canonical = canonical.to_str().ok_or(Error::PathError)?;
        #[cfg(windows)]
        let canonical = &without_verbatim_prefix(canonical);
        let path_arg = format!("--path={canonical}");
        let owned: Vec<String> = self.arguments.iter().map(|a| a.to_string()).collect();
        let mut args: Vec<&str> = Vec::with_capacity(1 + owned.len());
        args.push(&path_arg);
        args.extend(owned.iter().map(String::as_str));

        let mut conn = Connection::open(&args)?;
        if self.auto_cleanup {
            conn.remove_dir_on_last(self.data_path.clone());
        }

        Ok(Session {
            conn: Some(conn),
            data_path: self.data_path,
            default_format: self.default_format,
        })
    }
}

impl Default for SessionBuilder<'_> {
    fn default() -> Self {
        Self::new()
    }
}

impl Session {
    /// Execute a query on this session.
    ///
    /// This executes a SQL query against the database associated with this session.
    /// The query can create tables, insert data, or query existing data.
    ///
    /// # Arguments
    ///
    /// * `query` - The SQL query string to execute
    /// * `query_args` - Optional array of query arguments (e.g., output format).
    ///
    /// Only `OutputFormat` is currently supported and will override the
    /// session's default output format for this query.
    ///
    /// # Returns
    ///
    /// Returns a [`QueryResult`] containing the query output,
    /// or an [`Error`] if the query fails.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chdb_rust::session::SessionBuilder;
    /// use chdb_rust::arg::Arg;
    /// use chdb_rust::format::OutputFormat;
    ///
    /// let session = SessionBuilder::new()
    ///     .with_data_path("/tmp/mydb")
    ///     .with_auto_cleanup(true)
    ///     .build()?;
    ///
    /// // Create a table
    /// session.execute(
    ///     "CREATE TABLE test (id UInt64) ENGINE = MergeTree() ORDER BY id",
    ///     None
    /// )?;
    ///
    /// // Query with JSON output
    /// let result = session.execute(
    ///     "SELECT * FROM test",
    ///     Some(&[Arg::OutputFormat(OutputFormat::JSONEachRow)])
    /// )?;
    /// # Ok::<(), chdb_rust::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The query syntax is invalid
    /// - The query references non-existent tables or columns
    /// - The query execution fails for any other reason
    pub fn execute(&self, query: &str, query_args: Option<&[Arg]>) -> Result<QueryResult> {
        let fmt = extract_output_format(query_args, self.default_format);
        self.connection().query(query, fmt)
    }

    /// Execute a query and return a streaming result.
    ///
    /// Like [`execute`](Self::execute), but returns a [`QueryStream`] that yields
    /// result data in chunks instead of materializing the full output at once.
    ///
    /// # Arguments
    ///
    /// * `query` - The SQL query string to execute
    /// * `query_args` - Optional array of query arguments (e.g., output format).
    ///
    /// Only `OutputFormat` is currently supported and will override the
    /// session's default output format for this query.
    ///
    /// # Returns
    ///
    /// Returns a [`QueryStream`] tied to this session's connection, or an [`Error`]
    /// if the query cannot be started.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chdb_rust::session::SessionBuilder;
    /// use chdb_rust::arg::Arg;
    /// use chdb_rust::format::OutputFormat;
    ///
    /// let mut session = SessionBuilder::new()
    ///     .with_data_path("/tmp/mydb")
    ///     .with_auto_cleanup(true)
    ///     .build()?;
    ///
    /// let mut stream = session.execute_stream(
    ///     "SELECT number FROM numbers(100_000)",
    ///     Some(&[Arg::OutputFormat(OutputFormat::JSONEachRow)]),
    /// )?;
    ///
    /// while let Some(chunk) = stream.next_chunk()? {
    ///     print!("{}", chunk.data_utf8_lossy());
    /// }
    /// # Ok::<(), chdb_rust::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The query syntax is invalid
    /// - The query references non-existent tables or columns
    /// - The query execution fails for any other reason
    pub fn execute_stream<'a>(
        &'a mut self,
        query: &str,
        query_args: Option<&[Arg]>,
    ) -> Result<QueryStream<'a>> {
        let fmt = extract_output_format(query_args, self.default_format);
        self.connection_mut().query_stream(query, fmt)
    }

    /// Execute a query with ClickHouse `{name:Type}` parameter binding and stream the result in chunks.
    ///
    /// Like [`Self::execute_stream`], but SQL placeholders are bound from `params`
    /// before streaming begins. The session is exclusively borrowed for the
    /// stream's lifetime. Output format may be supplied via `query_args`; other
    /// [`Arg`] variants are ignored here, matching [`Self::execute_stream`].
    /// Syntax errors fail when the stream is created. A missing placeholder
    /// binding is reported on the first [`QueryStream::next_chunk`], not at start.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chdb_rust::arg::Arg;
    /// use chdb_rust::format::OutputFormat;
    /// use chdb_rust::session::SessionBuilder;
    ///
    /// let mut session = SessionBuilder::new()
    ///     .with_data_path("/tmp/mydb")
    ///     .with_auto_cleanup(true)
    ///     .build()?;
    ///
    /// let mut stream = session.execute_stream_with_params(
    ///     "SELECT {x:UInt64} AS v",
    ///     Some(&[Arg::OutputFormat(OutputFormat::CSV)]),
    ///     [("x", 11_u64)],
    /// )?;
    /// while let Some(chunk) = stream.next_chunk()? {
    ///     print!("{}", chunk.data_utf8_lossy());
    /// }
    /// # Ok::<(), chdb_rust::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The query syntax is invalid
    /// - The query cannot be started
    pub fn execute_stream_with_params<'a>(
        &'a mut self,
        query: &str,
        query_args: Option<&[Arg]>,
        params: impl Into<QueryParams>,
    ) -> Result<QueryStream<'a>> {
        let fmt = extract_output_format(query_args, self.default_format);
        self.connection_mut()
            .query_stream_with_params(query, fmt, params)
    }

    /// Open a streaming INSERT on this session's connection.
    ///
    /// Session-level counterpart of [`Connection::insert_stream`](crate::connection::Connection::insert_stream).
    /// The session is exclusively borrowed until the stream is finished, cancelled
    /// or dropped.
    ///
    /// # Errors
    ///
    /// Returns an error if the INSERT statement is invalid when the stream is opened.
    pub fn insert_stream<'a>(
        &'a mut self,
        sql: &str,
        format: InputFormat,
    ) -> Result<InsertStream<'a>> {
        self.connection_mut().insert_stream(sql, format)
    }

    /// Open a streaming INSERT whose statement carries `{name:Type}` placeholders.
    ///
    /// Session-level counterpart of
    /// [`Connection::insert_stream_with_params`](crate::connection::Connection::insert_stream_with_params).
    pub fn insert_stream_with_params<'a>(
        &'a mut self,
        sql: &str,
        format: InputFormat,
        params: impl Into<QueryParams>,
    ) -> Result<InsertStream<'a>> {
        self.connection_mut()
            .insert_stream_with_params(sql, format, params)
    }

    /// Execute a query with ClickHouse `{name:Type}` parameter binding.
    ///
    /// Like [`Self::execute`], but SQL placeholders are bound from `params`
    /// in the chDB library and never interpolated into the SQL text. Output format may
    /// be supplied via `query_args`; other [`Arg`] variants are ignored here,
    /// matching [`Self::execute`].
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chdb_rust::arg::Arg;
    /// use chdb_rust::format::OutputFormat;
    /// use chdb_rust::session::SessionBuilder;
    ///
    /// let session = SessionBuilder::new()
    ///     .with_data_path("/tmp/mydb")
    ///     .with_auto_cleanup(true)
    ///     .build()?;
    ///
    /// let result = session.execute_with_params(
    ///     "SELECT {x:UInt64} AS v",
    ///     Some(&[Arg::OutputFormat(OutputFormat::CSV)]),
    ///     [("x", 7_u64)],
    /// )?;
    /// # Ok::<(), chdb_rust::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The query syntax is invalid
    /// - A `{name:Type}` placeholder has no matching param
    /// - A value cannot be parsed as the type declared in the placeholder
    /// - The query execution fails for any other reason
    pub fn execute_with_params(
        &self,
        query: &str,
        query_args: Option<&[Arg]>,
        params: impl Into<QueryParams>,
    ) -> Result<QueryResult> {
        let fmt = extract_output_format(query_args, self.default_format);
        self.connection().query_with_params(query, fmt, params)
    }

    /// Access the session's [`Connection`] for Arrow registration and low-level queries.
    pub fn connection(&self) -> &Connection {
        self.conn
            .as_ref()
            .expect("a session holds its connection until it is dropped")
    }

    /// Access the session's [`Connection`] mutably for APIs that exist only on
    /// [`Connection`] today (for example [`Connection::query_stream_arrow_with_opts`](crate::connection::Connection::query_stream_arrow_with_opts)).
    ///
    /// Streaming query and INSERT methods on [`Session`] borrow the connection
    /// exclusively while a stream is open because chDB accepts no other
    /// statement on that connection meanwhile.
    pub fn connection_mut(&mut self) -> &mut Connection {
        self.conn
            .as_mut()
            .expect("a session holds its connection until it is dropped")
    }

    /// The data path this session is on, as it was given.
    pub fn path(&self) -> &Path {
        &self.data_path
    }

    /// Closes this session and removes its data directory, whether or not
    /// [`SessionBuilder::with_auto_cleanup`] was set, and only once this is the
    /// last handle on the path.
    ///
    /// Removal is best effort, as it is on drop: it happens while the engine
    /// record is locked, so there is no error to hand back.
    pub fn cleanup(mut self) {
        let dir = self.data_path.clone();
        if let Some(conn) = self.conn.as_mut() {
            conn.remove_dir_on_last(dir);
        }
        drop(self.conn.take());
    }

    /// See [`insert_record_batch`].
    #[cfg(feature = "arrow")]
    pub fn insert_record_batch(
        &self,
        dest_table: &str,
        stream_name: &str,
        batch: RecordBatch,
        options: InsertOptions,
    ) -> Result<()> {
        insert_record_batch(self.connection(), dest_table, stream_name, batch, options)
    }

    /// See [`insert_record_batch_direct`].
    #[cfg(feature = "arrow")]
    pub fn insert_record_batch_direct(
        &self,
        dest_table: &str,
        batch: RecordBatch,
        options: InsertOptions,
    ) -> Result<()> {
        insert_record_batch_direct(self.connection(), dest_table, batch, options)
    }

    /// See [`insert_record_batches`].
    #[cfg(feature = "arrow")]
    pub fn insert_record_batches(
        &self,
        dest_table: &str,
        stream_name: &str,
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        options: InsertOptions,
    ) -> Result<()> {
        insert_record_batches(
            self.connection(),
            dest_table,
            stream_name,
            schema,
            batches,
            options,
        )
    }

    /// See [`insert_record_batch_reader`].
    #[cfg(feature = "arrow")]
    pub fn insert_record_batch_reader(
        &self,
        dest_table: &str,
        stream_name: &str,
        reader: Box<dyn RecordBatchReader + Send>,
        options: InsertOptions,
    ) -> Result<()> {
        insert_record_batch_reader(self.connection(), dest_table, stream_name, reader, options)
    }

    /// Execute a query and stream the result as Arrow record batches.
    ///
    /// Session-level counterpart of
    /// [`Connection::query_stream_arrow`](crate::connection::Connection::query_stream_arrow).
    ///
    /// Available when the crate is built with the `arrow` feature.
    #[cfg(feature = "arrow")]
    pub fn execute_stream_arrow<'a>(
        &'a mut self,
        query: &str,
    ) -> Result<crate::arrow_query_stream::ArrowQueryStream<'a>> {
        self.connection_mut().query_stream_arrow(query)
    }

    /// Execute a query with ClickHouse `{name:Type}` parameter binding and stream Arrow record batches.
    ///
    /// Session-level counterpart of
    /// [`Connection::query_stream_arrow_with_params`](crate::connection::Connection::query_stream_arrow_with_params).
    /// The session is exclusively borrowed for the stream's lifetime.
    ///
    /// Available when the crate is built with the `arrow` feature.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use chdb_rust::session::SessionBuilder;
    ///
    /// let mut session = SessionBuilder::new()
    ///     .with_data_path("/tmp/mydb")
    ///     .with_auto_cleanup(true)
    ///     .build()?;
    ///
    /// let mut stream = session.execute_stream_arrow_with_params(
    ///     "SELECT {x:UInt64} AS v",
    ///     [("x", 11_u64)],
    ///     None,
    /// )?;
    /// while let Some(batch) = stream.next_batch()? {
    ///     println!("rows: {}", batch.num_rows());
    /// }
    /// # Ok::<(), chdb_rust::error::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The query syntax is invalid
    /// - The query cannot be started
    #[cfg(feature = "arrow")]
    pub fn execute_stream_arrow_with_params<'a>(
        &'a mut self,
        query: &str,
        params: impl Into<QueryParams>,
        opts: Option<&ArrowOptions>,
    ) -> Result<ArrowQueryStream<'a>> {
        self.connection_mut()
            .query_stream_arrow_with_params(query, params, opts)
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        // Releasing the connection is the whole teardown. Whether this was the
        // last handle, and so whether the directory goes, is decided while the
        // engine record is locked; deciding it here would race both a fresh
        // connection on the same path and another session releasing at the same
        // moment.
        drop(self.conn.take());
    }
}

/// `C:\dir` for the `\\?\C:\dir` that `canonicalize` returns on Windows.
///
/// The engine works with paths in forward slashes, and Windows takes a path
/// with this prefix literally.
#[cfg(any(windows, test))]
fn without_verbatim_prefix(path: &str) -> String {
    if let Some(share) = path.strip_prefix(r"\\?\UNC\") {
        return format!(r"\\{share}");
    }
    match path.strip_prefix(r"\\?\") {
        Some(rest) if rest.as_bytes().get(1) == Some(&b':') => rest.to_string(),
        // A volume without a drive letter has no other spelling.
        _ => path.to_string(),
    }
}

#[cfg(test)]
mod test {
    use crate::test_utils::tempdir;

    use super::*;

    #[test]
    fn test_session_builder_no_args_still_builds() -> Result<()> {
        let tmp = tempdir();
        SessionBuilder::new().with_data_path(tmp.path()).build()?;
        Ok(())
    }

    #[test]
    fn test_query_uses_default_output_format() -> Result<()> {
        let tmp = tempdir();
        let session = SessionBuilder::new().with_data_path(tmp.path()).build()?;

        let resp = session.execute("SELECT 'foo' AS name, 1 AS count", None)?;

        assert_eq!(resp.data_utf8_lossy(), "foo\t1\n");

        Ok(())
    }

    #[test]
    fn test_query_output_format_overrides_session_builder_output_format() -> Result<()> {
        let tmp = tempdir();
        let session = SessionBuilder::new()
            .with_data_path(tmp.path())
            .with_arg(Arg::OutputFormat(OutputFormat::Parquet))
            .build()?;

        let resp = session.execute(
            "SELECT 1 AS count",
            Some(&[Arg::OutputFormat(OutputFormat::JSONEachRow)]),
        )?;

        assert_eq!(resp.data_utf8_lossy(), "{\"count\":1}\n");

        Ok(())
    }

    #[test]
    fn test_a_verbatim_path_reaches_the_engine_in_its_usual_spelling() {
        for (canonical, usual) in [
            (r"\\?\C:\data\db", r"C:\data\db"),
            (r"\\?\UNC\server\share\db", r"\\server\share\db"),
            (r"C:\data\db", r"C:\data\db"),
            (r"\\?\Volume{0a1b}\db", r"\\?\Volume{0a1b}\db"),
        ] {
            assert_eq!(without_verbatim_prefix(canonical), usual);
        }
    }
}
