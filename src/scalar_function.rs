//! Scalar functions written in Rust, called from SQL.
//!
//! Two ways to write one, registered on any [`Connection`]:
//!
//! - [`VArrowScalar`], the shape of duckdb-rs's trait of the same name: chDB
//!   hands it each batch of rows as an Arrow [`RecordBatch`] and takes one
//!   Arrow array back. Register it with
//!   [`Connection::register_scalar_function`] or
//!   [`Connection::register_scalar_function_with_state`].
//! - A closure called once per row with the row's arguments as [`Value`]s,
//!   registered with [`Connection::register_row_function`].
//!
//! ```no_run
//! use chdb_rust::connection::Connection;
//! use chdb_rust::format::OutputFormat;
//! use chdb_rust::scalar_function::{ScalarFunctionSignature, Value};
//!
//! let conn = Connection::open_in_memory()?;
//! conn.register_row_function(
//!     "plus_one",
//!     ScalarFunctionSignature::exact(&["Int64"], "Int64"),
//!     |args| Ok(Value::from(args[0].as_i64().ok_or("expected an Int64")? + 1)),
//! )?;
//! let result = conn.query("SELECT plus_one(41)", OutputFormat::CSV)?;
//! assert_eq!(result.data_utf8_lossy(), "42\n");
//! # Ok::<(), chdb_rust::error::Error>(())
//! ```
//!
//! # The registry is process-wide
//!
//! Unlike DuckDB's, which belong to a connection, a chDB function belongs to
//! the process. Registered through one connection, it is callable from every
//! connection, including ones opened later, and it stays registered after the
//! last connection closes, until [`drop_scalar_function`], which needs no
//! connection. The name must be free: a built-in function (in any case, for
//! the case-insensitive ones), an aggregate function, a SQL, executable or
//! Python UDF, or another registered function under it fails the registration.
//!
//! # Types
//!
//! A [`ScalarFunctionSignature`] declares ClickHouse type names, which chDB
//! checks at registration. `Nullable` and `LowCardinality` around an argument
//! type mean the type itself: NULL handling belongs to the function. A
//! column of another type is accepted when it converts to the declared one
//! without loss and arrives converted, so an `Int32` column is accepted for an
//! `Int64` parameter; `UInt64`, which `numbers()` produces, is not, and needs
//! `toInt64` first. A result may come back in any Arrow type chDB can convert
//! to the declared return type like `CAST`, except that a value which does not
//! fit is an error rather than a wrapped value.
//!
//! # NULLs, volatility and binary strings
//!
//! By default a row with a NULL in any argument never reaches the function:
//! it yields NULL, and the result type becomes `Nullable`.
//! [`with_special_null_handling`](ScalarFunctionSignature::with_special_null_handling)
//! passes those rows to the function instead and keeps the declared return
//! type. A function without
//! [`with_volatile`](ScalarFunctionSignature::with_volatile) is taken to return
//! the same result for the same arguments, so a call with constant arguments,
//! one without arguments included, is evaluated once for the whole query.
//! [`with_binary_strings`](ScalarFunctionSignature::with_binary_strings) passes
//! `String` arguments as Arrow binary rather than UTF-8; otherwise a value that
//! is not valid UTF-8 fails the query.
//!
//! # Threads
//!
//! chDB calls a function once per block of rows, from several of its own
//! threads at once, so its state, or its closure, is `Send + Sync`. The
//! function must not call back into chDB, and neither may the state's `Drop`,
//! which chDB runs on any thread once the function is dropped and no query
//! uses it: a query on the connection whose query is running the function
//! waits for that query, which waits for the function. On such a thread,
//! connecting, running a statement, going on with a stream or an insert,
//! registering or dropping anything and shutting down through this crate
//! return
//! [`Error::CalledFromScalarFunction`](crate::error::Error::CalledFromScalarFunction)
//! rather than wait. A cancel, which cannot say so, does nothing there, and a
//! [`Connection`], stream or insert dropped there is leaked rather than
//! closed, so the state should own none.
//!
//! An error the function returns, or a panic, fails the query with its message
//! and leaves the process and the connection usable. That takes unwinding: a
//! build with `panic = "abort"` aborts on the panic instead. The state is used
//! again after a panic, so whatever it mutates has to stay consistent through
//! one; a `Mutex` held across the panic comes back poisoned.
//!
//! # Engine
//!
//! The scalar function ABI arrived in chdb-core v26.11.2-rc.3. Built against an
//! older library, everything else keeps working and the calls here return
//! [`Error::ScalarFunctionsUnavailable`](crate::error::Error::ScalarFunctionsUnavailable).

use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch};
use arrow::datatypes::TimeUnit;

use crate::connection::Connection;
use crate::error::Result;

/// What a scalar function's call returns when it fails.
type FunctionError = Box<dyn std::error::Error>;

/// A registered function as chDB holds it, from a successful registration
/// until chDB destroys it.
type Invoke = Box<dyn Fn(RecordBatch) -> Result<ArrayRef, FunctionError> + Send + Sync>;

/// The ClickHouse types a scalar function takes and returns, and how chDB
/// calls it.
///
/// chDB registers one signature per name, so unlike DuckDB there are no
/// overloads, and the call flags travel with the signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScalarFunctionSignature {
    argument_types: Vec<String>,
    return_type: String,
    volatile: bool,
    special_null_handling: bool,
    binary_strings: bool,
}

impl ScalarFunctionSignature {
    /// A function taking exactly `argument_types` and returning `return_type`,
    /// both ClickHouse type names, e.g. `&["Int64", "Array(String)"]` and
    /// `"Nullable(String)"`. An empty slice declares a function without
    /// arguments.
    pub fn exact(argument_types: &[&str], return_type: &str) -> Self {
        Self {
            argument_types: argument_types.iter().map(|t| t.to_string()).collect(),
            return_type: return_type.to_string(),
            volatile: false,
            special_null_handling: false,
            binary_strings: false,
        }
    }

    /// The function may return different results for the same arguments, like
    /// `rand()`, so chDB evaluates it for every row instead of folding a call
    /// with constant arguments into one value.
    pub fn with_volatile(mut self, yes: bool) -> Self {
        self.volatile = yes;
        self
    }

    /// Rows with NULL arguments reach the function, as Arrow nulls, and the
    /// result keeps the declared type. An argument that can be NULL is then
    /// refused for a declared type that cannot hold one, such as `Array`.
    pub fn with_special_null_handling(mut self, yes: bool) -> Self {
        self.special_null_handling = yes;
        self
    }

    /// `String` values, at any depth, arrive as Arrow binary instead of UTF-8,
    /// and so does the text of `Enum` and 128/256-bit integer arguments.
    pub fn with_binary_strings(mut self, yes: bool) -> Self {
        self.binary_strings = yes;
        self
    }

    /// The `chdb_scalar_function_flag` bits.
    #[cfg(has_scalar_function_abi)]
    fn flags(&self) -> u32 {
        use crate::bindings::{
            chdb_scalar_function_flag_CHDB_SCALAR_FUNCTION_BINARY_STRINGS as BINARY_STRINGS,
            chdb_scalar_function_flag_CHDB_SCALAR_FUNCTION_SPECIAL_NULL_HANDLING as SPECIAL_NULLS,
            chdb_scalar_function_flag_CHDB_SCALAR_FUNCTION_VOLATILE as VOLATILE,
        };
        [
            (self.volatile, VOLATILE),
            (self.special_null_handling, SPECIAL_NULLS),
            (self.binary_strings, BINARY_STRINGS),
        ]
        .into_iter()
        .filter(|&(on, _)| on)
        .fold(0, |flags, (_, flag)| flags | flag) as _
    }
}

/// A scalar function over Arrow batches.
///
/// The shape of duckdb-rs's `VArrowScalar`, adapted to chDB: one
/// [`signature`](Self::signature) rather than a list of overloads, with the
/// call flags in it, and ClickHouse type names rather than Arrow types.
///
/// ```no_run
/// use std::sync::Arc;
///
/// use chdb_rust::arrow::array::{ArrayRef, AsArray, RecordBatch, StringArray};
/// use chdb_rust::connection::Connection;
/// use chdb_rust::scalar_function::{ScalarFunctionSignature, VArrowScalar};
///
/// struct Greet;
///
/// impl VArrowScalar for Greet {
///     type State = String;
///
///     fn invoke(
///         greeting: &String,
///         input: RecordBatch,
///     ) -> Result<ArrayRef, Box<dyn std::error::Error>> {
///         let names = input.column(0).as_string::<i32>();
///         let greeted: StringArray = names
///             .iter()
///             .map(|name| name.map(|name| format!("{greeting} {name}")))
///             .collect();
///         Ok(Arc::new(greeted))
///     }
///
///     fn signature() -> ScalarFunctionSignature {
///         ScalarFunctionSignature::exact(&["String"], "String")
///     }
/// }
///
/// let conn = Connection::open_in_memory()?;
/// conn.register_scalar_function_with_state::<Greet>("greet", "Hello".to_string())?;
/// # Ok::<(), chdb_rust::error::Error>(())
/// ```
pub trait VArrowScalar {
    /// State set at registration and shared by every call of the function, on
    /// several threads at once, so any interior mutation must be
    /// synchronized. chDB drops it once the function is dropped and no query
    /// uses it, on any thread.
    type State: Send + Sync + 'static;

    /// Computes one batch of rows.
    ///
    /// `input` has a column per argument, in declaration order, named `c0`,
    /// `c1`, ..., and exactly as many rows as the result needs values; a
    /// function without arguments gets no columns. The batch owns its
    /// buffers, so a column may be returned or kept.
    fn invoke(
        state: &Self::State,
        input: RecordBatch,
    ) -> Result<ArrayRef, Box<dyn std::error::Error>>;

    /// The function's ClickHouse types, and how chDB calls it.
    fn signature() -> ScalarFunctionSignature;
}

impl Connection {
    /// Register `S` under `name`, with its default state.
    ///
    /// The function is process-wide: see the [module documentation](self).
    ///
    /// # Errors
    ///
    /// Returns [`Error::QueryError`](crate::error::Error::QueryError) with
    /// chDB's message when the name is taken or a declared type is unknown or
    /// unsupported, and
    /// [`Error::ScalarFunctionsUnavailable`](crate::error::Error::ScalarFunctionsUnavailable)
    /// when the library predates the scalar function ABI. A failed
    /// registration drops the state.
    pub fn register_scalar_function<S: VArrowScalar>(&self, name: &str) -> Result<()>
    where
        S::State: Default,
    {
        self.register_scalar_function_with_state::<S>(name, S::State::default())
    }

    /// Register `S` under `name`, with `state`.
    ///
    /// duckdb-rs clones the state once per overload; chDB has no overloads, so
    /// it is moved in instead, and needs no `Clone`.
    ///
    /// # Errors
    ///
    /// As for [`register_scalar_function`](Self::register_scalar_function).
    pub fn register_scalar_function_with_state<S: VArrowScalar>(
        &self,
        name: &str,
        state: S::State,
    ) -> Result<()> {
        register(
            self,
            name,
            &S::signature(),
            Box::new(move |input| S::invoke(&state, input)),
        )
    }

    /// Register a closure under `name`, called once per row with that row's
    /// arguments.
    ///
    /// The arguments arrive as [`Value`]s, described there, and a NULL as
    /// [`Value::Null`] when the signature asks for NULLs. The values returned
    /// for a batch become one Arrow array that chDB converts to the declared
    /// return type, so a `Decimal`, `UUID` or `Date` result can also be
    /// returned as a string. Use [`VArrowScalar`] for nested results, and to
    /// avoid the per-row conversion.
    ///
    /// # Errors
    ///
    /// As for [`register_scalar_function`](Self::register_scalar_function).
    pub fn register_row_function<F>(
        &self,
        name: &str,
        signature: ScalarFunctionSignature,
        function: F,
    ) -> Result<()>
    where
        F: Fn(&[Value]) -> Result<Value, Box<dyn std::error::Error>> + Send + Sync + 'static,
    {
        register(
            self,
            name,
            &signature,
            Box::new(move |input| rows::call(&function, &input)),
        )
    }
}

/// Unregister the scalar function `name`.
///
/// A query that already uses it finishes with it, and its state is dropped
/// once nothing uses it: within this call when nothing does. Registrations
/// outlive every connection, so this needs none and works after the last one
/// closed, or after [`runtime::shutdown`](crate::runtime::shutdown).
///
/// # Errors
///
/// Returns [`Error::QueryError`](crate::error::Error::QueryError) when no
/// function is registered under `name`.
pub fn drop_scalar_function(name: &str) -> Result<()> {
    crate::callback::refuse_inside("chdb_drop_scalar_function")?;
    #[cfg(has_scalar_function_abi)]
    {
        abi::drop_function(name)
    }
    #[cfg(not(has_scalar_function_abi))]
    {
        let _ = name;
        Err(crate::error::Error::ScalarFunctionsUnavailable)
    }
}

fn register(
    conn: &Connection,
    name: &str,
    signature: &ScalarFunctionSignature,
    invoke: Invoke,
) -> Result<()> {
    crate::callback::refuse_inside("chdb_create_scalar_function")?;
    #[cfg(has_scalar_function_abi)]
    {
        abi::create(conn, name, signature, invoke)
    }
    #[cfg(not(has_scalar_function_abi))]
    {
        let _ = (conn, name, signature, invoke);
        Err(crate::error::Error::ScalarFunctionsUnavailable)
    }
}

/// One argument or result of a row function.
///
/// What each ClickHouse argument type arrives as:
///
/// | ClickHouse type | Arrow type chDB sends | `Value` |
/// | --- | --- | --- |
/// | `Bool` | `Boolean` | `Bool` |
/// | `Int8` ... `Int64`, `UInt8` ... `UInt64` | the same | `Int8` ... `UInt64` |
/// | `Float32`, `BFloat16` / `Float64` | `Float32` / `Float64` | `Float32` / `Float64` |
/// | `String` | `Utf8`, or `Binary` with binary strings | `String`, or `Bytes` |
/// | `Enum8`, `Enum16`, `Int128` ... `UInt256` | as `String` | `String`, or `Bytes` |
/// | `FixedString(N)` | `FixedSizeBinary(N)` | `Bytes` |
/// | `Date`, `Date32` | `Date32` | `Date`, days since 1970-01-01 |
/// | `DateTime` | `Timestamp(Second, tz)` | `Timestamp` |
/// | `DateTime64(P)` | `Timestamp(Second` ... `Nanosecond, tz)` | `Timestamp` |
/// | `Decimal(P, S)` | `Decimal128` or `Decimal256` | `String`, e.g. `"-12.34"` |
/// | `UUID` | `FixedSizeBinary(16)`, extension `arrow.uuid` | `String`, e.g. `"123e4567-..."` |
/// | `IPv4` / `IPv6` | `UInt32` / `FixedSizeBinary(16)` | `UInt32` / `Bytes` |
/// | `Array(T)` | `List` | `Array` |
/// | `Tuple(...)` | `Struct` | `Tuple`, by position |
/// | `Map(K, V)` | `Map` | `Map`, in order |
/// | NULL, with special NULL handling | a null | `Null` |
///
/// A `LowCardinality` column arrives as its base type. `DateTime64(P)` takes
/// the coarsest unit that holds `P` digits, and a `DateTime` without a time
/// zone carries the session's. Other types, such as `Time`, need
/// [`VArrowScalar`].
///
/// A result may be `Null`, for a `Nullable` return type, `Bool`, an integer, a
/// float, `String`, `Bytes`, `Date` or `Timestamp`. The results of one batch
/// become one Arrow array:
/// integers become `Int64`, or `UInt64` when every one is unsigned; integers
/// mixed with floats become `Float64`; strings mixed with bytes become
/// `Binary`. A batch mixing other kinds, a `Timestamp` with another unit or
/// time zone, or a nested result fails the call.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum Value {
    /// NULL.
    Null,
    /// `Bool`.
    Bool(bool),
    /// `Int8`.
    Int8(i8),
    /// `Int16`.
    Int16(i16),
    /// `Int32`.
    Int32(i32),
    /// `Int64`.
    Int64(i64),
    /// `UInt8`.
    UInt8(u8),
    /// `UInt16`.
    UInt16(u16),
    /// `UInt32`, which `IPv4` also arrives as.
    UInt32(u32),
    /// `UInt64`.
    UInt64(u64),
    /// `Float32`, which `BFloat16` also arrives as.
    Float32(f32),
    /// `Float64`.
    Float64(f64),
    /// Text: `String`, `Enum`, 128/256-bit integers, `Decimal` and `UUID`.
    String(String),
    /// Bytes: `String` with binary strings, `FixedString`, `IPv6`.
    Bytes(Vec<u8>),
    /// `Date` or `Date32`, as days since 1970-01-01.
    Date(i32),
    /// `DateTime` or `DateTime64`.
    Timestamp {
        /// Units since 1970-01-01 00:00:00 UTC.
        value: i64,
        /// The unit `value` counts.
        unit: TimeUnit,
        /// The column's time zone, if it has one.
        timezone: Option<Arc<str>>,
    },
    /// `Array`.
    Array(Vec<Value>),
    /// `Tuple`, its elements in order.
    Tuple(Vec<Value>),
    /// `Map`, its entries in order.
    Map(Vec<(Value, Value)>),
}

impl Value {
    /// Whether this is [`Value::Null`].
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// The value of a `Bool`.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Value::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// Any integer that fits in an `i64`.
    pub fn as_i64(&self) -> Option<i64> {
        match *self {
            Value::Int8(v) => Some(v.into()),
            Value::Int16(v) => Some(v.into()),
            Value::Int32(v) => Some(v.into()),
            Value::Int64(v) => Some(v),
            Value::UInt8(v) => Some(v.into()),
            Value::UInt16(v) => Some(v.into()),
            Value::UInt32(v) => Some(v.into()),
            Value::UInt64(v) => i64::try_from(v).ok(),
            _ => None,
        }
    }

    /// Any integer that fits in a `u64`.
    pub fn as_u64(&self) -> Option<u64> {
        match *self {
            Value::UInt8(v) => Some(v.into()),
            Value::UInt16(v) => Some(v.into()),
            Value::UInt32(v) => Some(v.into()),
            Value::UInt64(v) => Some(v),
            Value::Int8(_) | Value::Int16(_) | Value::Int32(_) | Value::Int64(_) => {
                self.as_i64().and_then(|v| u64::try_from(v).ok())
            }
            _ => None,
        }
    }

    /// A float, or an integer converted to one, which rounds beyond 2^53.
    pub fn as_f64(&self) -> Option<f64> {
        match *self {
            Value::Float32(v) => Some(v.into()),
            Value::Float64(v) => Some(v),
            Value::UInt64(v) => Some(v as f64),
            _ => self.as_i64().map(|v| v as f64),
        }
    }

    /// The text of a `String`.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::String(s) => Some(s),
            _ => None,
        }
    }

    /// The bytes of `Bytes`, or of a `String`.
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bytes(b) => Some(b),
            Value::String(s) => Some(s.as_bytes()),
            _ => None,
        }
    }

    /// What kind of value this is, for error messages.
    fn kind(&self) -> &'static str {
        match self {
            Value::Null => "Null",
            Value::Bool(_) => "Bool",
            Value::Int8(_) => "Int8",
            Value::Int16(_) => "Int16",
            Value::Int32(_) => "Int32",
            Value::Int64(_) => "Int64",
            Value::UInt8(_) => "UInt8",
            Value::UInt16(_) => "UInt16",
            Value::UInt32(_) => "UInt32",
            Value::UInt64(_) => "UInt64",
            Value::Float32(_) => "Float32",
            Value::Float64(_) => "Float64",
            Value::String(_) => "String",
            Value::Bytes(_) => "Bytes",
            Value::Date(_) => "Date",
            Value::Timestamp { .. } => "Timestamp",
            Value::Array(_) => "Array",
            Value::Tuple(_) => "Tuple",
            Value::Map(_) => "Map",
        }
    }
}

macro_rules! value_from {
    ($($t:ty => $variant:ident),* $(,)?) => {
        $(impl From<$t> for Value {
            fn from(v: $t) -> Self {
                Value::$variant(v.into())
            }
        })*
    };
}

value_from! {
    bool => Bool,
    i8 => Int8,
    i16 => Int16,
    i32 => Int32,
    i64 => Int64,
    u8 => UInt8,
    u16 => UInt16,
    u32 => UInt32,
    u64 => UInt64,
    f32 => Float32,
    f64 => Float64,
    String => String,
    &str => String,
    Vec<u8> => Bytes,
    &[u8] => Bytes,
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(v: Option<T>) -> Self {
        v.map_or(Value::Null, Into::into)
    }
}

/// The row executor: Arrow columns to [`Value`]s, and results back.
mod rows {
    use std::sync::Arc;

    use arrow::array::{
        Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, Float64Array, Int64Array,
        NullArray, RecordBatch, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
        TimestampNanosecondArray, TimestampSecondArray, UInt64Array,
    };
    use arrow::datatypes::{
        DataType, Date32Type, Field, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type,
        Int8Type, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
        TimestampNanosecondType, TimestampSecondType, UInt16Type, UInt32Type, UInt64Type,
        UInt8Type,
    };
    use arrow::util::display::{ArrayFormatter, FormatOptions};

    use super::{FunctionError, Value};

    /// Reads one row of a column.
    type Reader<'a> = Box<dyn Fn(usize) -> Value + 'a>;

    /// Runs `function` over every row of `input`.
    pub(super) fn call<F>(function: &F, input: &RecordBatch) -> Result<ArrayRef, FunctionError>
    where
        F: Fn(&[Value]) -> Result<Value, FunctionError>,
    {
        let schema = input.schema();
        let readers = input
            .columns()
            .iter()
            .zip(schema.fields())
            .enumerate()
            .map(|(i, (column, field))| {
                reader(column.as_ref(), field).map_err(|e| format!("argument {}: {e}", i + 1))
            })
            .collect::<Result<Vec<_>, _>>()?;

        // Reused from row to row, so a row costs no allocation of its own
        // beyond what its values need.
        let mut row = vec![Value::Null; readers.len()];
        let mut results = Vec::with_capacity(input.num_rows());
        for index in 0..input.num_rows() {
            for (value, read) in row.iter_mut().zip(&readers) {
                *value = read(index);
            }
            results.push(function(&row)?);
        }
        Ok(build(&results)?)
    }

    pub(super) fn reader<'a>(array: &'a dyn Array, field: &Field) -> Result<Reader<'a>, String> {
        let read = non_null_reader(array, field)?;
        if array.null_count() == 0 {
            return Ok(read);
        }
        Ok(Box::new(move |row| {
            if array.is_null(row) {
                Value::Null
            } else {
                read(row)
            }
        }))
    }

    fn primitive<'a, T: arrow::datatypes::ArrowPrimitiveType>(
        array: &'a dyn Array,
        to_value: fn(T::Native) -> Value,
    ) -> Reader<'a> {
        let values = array.as_primitive::<T>().values();
        Box::new(move |row| to_value(values[row]))
    }

    fn non_null_reader<'a>(array: &'a dyn Array, field: &Field) -> Result<Reader<'a>, String> {
        let is_uuid = field
            .metadata()
            .get("ARROW:extension:name")
            .is_some_and(|name| name == "arrow.uuid");
        Ok(match array.data_type() {
            DataType::FixedSizeBinary(16) if is_uuid => {
                let a = array.as_fixed_size_binary();
                Box::new(move |row| Value::String(format_uuid(a.value(row))))
            }
            DataType::Null => Box::new(|_| Value::Null),
            DataType::Boolean => {
                let a = array.as_boolean();
                Box::new(move |row| Value::Bool(a.value(row)))
            }
            DataType::Int8 => primitive::<Int8Type>(array, Value::Int8),
            DataType::Int16 => primitive::<Int16Type>(array, Value::Int16),
            DataType::Int32 => primitive::<Int32Type>(array, Value::Int32),
            DataType::Int64 => primitive::<Int64Type>(array, Value::Int64),
            DataType::UInt8 => primitive::<UInt8Type>(array, Value::UInt8),
            DataType::UInt16 => primitive::<UInt16Type>(array, Value::UInt16),
            DataType::UInt32 => primitive::<UInt32Type>(array, Value::UInt32),
            DataType::UInt64 => primitive::<UInt64Type>(array, Value::UInt64),
            DataType::Float32 => primitive::<Float32Type>(array, Value::Float32),
            DataType::Float64 => primitive::<Float64Type>(array, Value::Float64),
            DataType::Date32 => primitive::<Date32Type>(array, Value::Date),
            DataType::Utf8 => {
                let a = array.as_string::<i32>();
                Box::new(move |row| Value::String(a.value(row).to_owned()))
            }
            DataType::LargeUtf8 => {
                let a = array.as_string::<i64>();
                Box::new(move |row| Value::String(a.value(row).to_owned()))
            }
            DataType::Binary => {
                let a = array.as_binary::<i32>();
                Box::new(move |row| Value::Bytes(a.value(row).to_vec()))
            }
            DataType::LargeBinary => {
                let a = array.as_binary::<i64>();
                Box::new(move |row| Value::Bytes(a.value(row).to_vec()))
            }
            DataType::FixedSizeBinary(_) => {
                let a = array.as_fixed_size_binary();
                Box::new(move |row| Value::Bytes(a.value(row).to_vec()))
            }
            DataType::Timestamp(unit, timezone) => {
                let values = match unit {
                    TimeUnit::Second => array.as_primitive::<TimestampSecondType>().values(),
                    TimeUnit::Millisecond => {
                        array.as_primitive::<TimestampMillisecondType>().values()
                    }
                    TimeUnit::Microsecond => {
                        array.as_primitive::<TimestampMicrosecondType>().values()
                    }
                    TimeUnit::Nanosecond => {
                        array.as_primitive::<TimestampNanosecondType>().values()
                    }
                };
                let (unit, timezone) = (*unit, timezone.clone());
                Box::new(move |row| Value::Timestamp {
                    value: values[row],
                    unit,
                    timezone: timezone.clone(),
                })
            }
            DataType::Decimal32(..)
            | DataType::Decimal64(..)
            | DataType::Decimal128(..)
            | DataType::Decimal256(..) => {
                let formatter = ArrayFormatter::try_new(array, &FormatOptions::default())
                    .map_err(|e| e.to_string())?;
                Box::new(move |row| Value::String(formatter.value(row).to_string()))
            }
            DataType::List(item) => {
                let a = array.as_list::<i32>();
                let items = reader(a.values().as_ref(), item)?;
                Box::new(move |row| {
                    let range =
                        a.value_offsets()[row] as usize..a.value_offsets()[row + 1] as usize;
                    Value::Array(range.map(&items).collect())
                })
            }
            DataType::LargeList(item) => {
                let a = array.as_list::<i64>();
                let items = reader(a.values().as_ref(), item)?;
                Box::new(move |row| {
                    let range =
                        a.value_offsets()[row] as usize..a.value_offsets()[row + 1] as usize;
                    Value::Array(range.map(&items).collect())
                })
            }
            DataType::FixedSizeList(item, size) => {
                let a = array.as_fixed_size_list();
                let items = reader(a.values().as_ref(), item)?;
                let size = *size as usize;
                Box::new(move |row| {
                    Value::Array((row * size..(row + 1) * size).map(&items).collect())
                })
            }
            DataType::Struct(fields) => {
                let a = array.as_struct();
                let elements = a
                    .columns()
                    .iter()
                    .zip(fields)
                    .map(|(column, field)| reader(column.as_ref(), field))
                    .collect::<Result<Vec<_>, _>>()?;
                Box::new(move |row| Value::Tuple(elements.iter().map(|read| read(row)).collect()))
            }
            DataType::Map(..) => {
                let a = array.as_map();
                let entries = a.entries().fields();
                let keys = reader(a.keys().as_ref(), &entries[0])?;
                let values = reader(a.values().as_ref(), &entries[1])?;
                Box::new(move |row| {
                    let range =
                        a.value_offsets()[row] as usize..a.value_offsets()[row + 1] as usize;
                    Value::Map(range.map(|i| (keys(i), values(i))).collect())
                })
            }
            other => {
                return Err(format!(
                "a row function cannot read Arrow type {other}; implement VArrowScalar to take it"
            ))
            }
        })
    }

    fn format_uuid(bytes: &[u8]) -> String {
        let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        format!(
            "{}-{}-{}-{}-{}",
            &hex[0..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..32]
        )
    }

    /// The Arrow type a batch of results is built as.
    #[derive(Debug, Clone, PartialEq)]
    enum Kind {
        Null,
        Bool,
        Int,
        UInt,
        Float,
        String,
        Bytes,
        Date,
        Timestamp(TimeUnit, Option<Arc<str>>),
    }

    impl Kind {
        fn of(value: &Value) -> Option<Kind> {
            Some(match value {
                Value::Null => Kind::Null,
                Value::Bool(_) => Kind::Bool,
                Value::Int8(_) | Value::Int16(_) | Value::Int32(_) | Value::Int64(_) => Kind::Int,
                Value::UInt8(_) | Value::UInt16(_) | Value::UInt32(_) | Value::UInt64(_) => {
                    Kind::UInt
                }
                Value::Float32(_) | Value::Float64(_) => Kind::Float,
                Value::String(_) => Kind::String,
                Value::Bytes(_) => Kind::Bytes,
                Value::Date(_) => Kind::Date,
                Value::Timestamp { unit, timezone, .. } => Kind::Timestamp(*unit, timezone.clone()),
                Value::Array(_) | Value::Tuple(_) | Value::Map(_) => return None,
            })
        }

        fn is_number(&self) -> bool {
            matches!(self, Kind::Int | Kind::UInt | Kind::Float)
        }

        /// One kind that holds both, if there is one.
        fn merge(self, other: Kind) -> Option<Kind> {
            Some(match (self, other) {
                (a, b) if a == b => a,
                (Kind::Null, b) => b,
                (a, Kind::Null) => a,
                (a, b) if a.is_number() && b.is_number() => {
                    if a == Kind::Float || b == Kind::Float {
                        Kind::Float
                    } else {
                        Kind::Int
                    }
                }
                (Kind::String, Kind::Bytes) | (Kind::Bytes, Kind::String) => Kind::Bytes,
                _ => return None,
            })
        }
    }

    /// One Arrow array holding a batch of results.
    pub(super) fn build(values: &[Value]) -> Result<ArrayRef, String> {
        let mut kind = Kind::Null;
        for (row, value) in values.iter().enumerate() {
            let Some(next) = Kind::of(value) else {
                return Err(format!(
                    "a row function cannot return {}; implement VArrowScalar to return \
                     nested values",
                    value.kind()
                ));
            };
            kind = kind.merge(next).ok_or_else(|| {
                format!(
                    "the row function returned {} for row {row} after values of another kind",
                    describe_kind(value)
                )
            })?;
        }

        Ok(match kind {
            Kind::Null => Arc::new(NullArray::new(values.len())),
            Kind::Bool => Arc::new(values.iter().map(Value::as_bool).collect::<BooleanArray>()),
            Kind::Int => {
                let ints = values
                    .iter()
                    .enumerate()
                    .map(|(row, value)| match value {
                        Value::Null => Ok(None),
                        _ => value.as_i64().map(Some).ok_or_else(|| {
                            format!("row {row}: {value:?} does not fit the Int64 of the others")
                        }),
                    })
                    .collect::<Result<Int64Array, _>>()?;
                Arc::new(ints)
            }
            Kind::UInt => Arc::new(values.iter().map(Value::as_u64).collect::<UInt64Array>()),
            Kind::Float => Arc::new(values.iter().map(Value::as_f64).collect::<Float64Array>()),
            Kind::String => Arc::new(values.iter().map(Value::as_str).collect::<StringArray>()),
            Kind::Bytes => Arc::new(values.iter().map(Value::as_bytes).collect::<BinaryArray>()),
            Kind::Date => Arc::new(
                values
                    .iter()
                    .map(|value| match value {
                        Value::Date(days) => Some(*days),
                        _ => None,
                    })
                    .collect::<Date32Array>(),
            ),
            Kind::Timestamp(unit, timezone) => {
                let instants = values.iter().map(|value| match value {
                    Value::Timestamp { value, .. } => Some(*value),
                    _ => None,
                });
                match unit {
                    TimeUnit::Second => Arc::new(
                        instants
                            .collect::<TimestampSecondArray>()
                            .with_timezone_opt(timezone),
                    ),
                    TimeUnit::Millisecond => Arc::new(
                        instants
                            .collect::<TimestampMillisecondArray>()
                            .with_timezone_opt(timezone),
                    ),
                    TimeUnit::Microsecond => Arc::new(
                        instants
                            .collect::<TimestampMicrosecondArray>()
                            .with_timezone_opt(timezone),
                    ),
                    TimeUnit::Nanosecond => Arc::new(
                        instants
                            .collect::<TimestampNanosecondArray>()
                            .with_timezone_opt(timezone),
                    ),
                }
            }
        })
    }

    fn describe_kind(value: &Value) -> String {
        match value {
            Value::Timestamp { unit, timezone, .. } => match timezone {
                Some(timezone) => format!("a Timestamp in {unit:?} at {timezone}"),
                None => format!("a Timestamp in {unit:?}"),
            },
            _ => value.kind().to_string(),
        }
    }
}

/// The C side: registration, and the callbacks chDB calls.
#[cfg(has_scalar_function_abi)]
mod abi {
    use std::any::Any;
    use std::ffi::{c_char, c_int, c_void, CString};
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::ptr;
    use std::sync::Arc;

    use arrow::array::{Array, RecordBatch, RecordBatchOptions, StructArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::error::ArrowError;
    use arrow::ffi::{from_ffi, FFI_ArrowArray, FFI_ArrowSchema};

    use super::{FunctionError, Invoke, ScalarFunctionSignature};
    use crate::bindings;
    use crate::callback::Scope;
    use crate::connection::Connection;
    use crate::error::{Error, Result};
    use crate::query_result::QueryResult;

    /// How many causes of a function's error its message names.
    const MAX_CAUSES: usize = 16;

    pub(super) fn create(
        conn: &Connection,
        name: &str,
        signature: &ScalarFunctionSignature,
        invoke: Invoke,
    ) -> Result<()> {
        let name = CString::new(name)?;
        let argument_types = signature
            .argument_types
            .iter()
            .map(|t| CString::new(t.as_str()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let argument_type_ptrs: Vec<*const c_char> =
            argument_types.iter().map(|t| t.as_ptr()).collect();
        let return_type = CString::new(signature.return_type.as_str())?;

        let user_data = Box::into_raw(Box::new(invoke));
        let options = bindings::chdb_scalar_function_options {
            struct_size: std::mem::size_of::<bindings::chdb_scalar_function_options>(),
            argument_types: if argument_type_ptrs.is_empty() {
                ptr::null()
            } else {
                argument_type_ptrs.as_ptr()
            },
            argument_count: argument_type_ptrs.len(),
            return_type: return_type.as_ptr(),
            flags: signature.flags(),
            callback: Some(call),
            user_data: user_data.cast(),
            destroy: Some(destroy),
        };

        // The options and the strings they point to are only read during the
        // call. On success chDB owns user_data and frees it through destroy.
        let result =
            unsafe { bindings::chdb_create_scalar_function(conn.raw(), name.as_ptr(), &options) };
        if result.is_null() {
            // Whether chDB kept user_data is unknown, so it is leaked rather
            // than freed under a function that may be registered.
            return Err(Error::NoResult);
        }
        match QueryResult::new(result).check_error() {
            Ok(_) => Ok(()),
            Err(e) => {
                // A failed registration leaves user_data with the caller.
                drop(unsafe { Box::from_raw(user_data) });
                Err(e)
            }
        }
    }

    pub(super) fn drop_function(name: &str) -> Result<()> {
        let name = CString::new(name)?;
        let result = unsafe { bindings::chdb_drop_scalar_function(ptr::null_mut(), name.as_ptr()) };
        if result.is_null() {
            return Err(Error::NoResult);
        }
        QueryResult::new(result).check_error().map(drop)
    }

    /// Evaluates one batch, on one of chDB's threads.
    ///
    /// Nothing may unwind out of here into chDB: a panic in the function, in
    /// formatting its error or in dropping anything of the user's is caught
    /// and becomes the batch's error.
    unsafe extern "C" fn call(
        user_data: *mut c_void,
        argument_schema: bindings::chdb_arrow_schema,
        arguments: bindings::chdb_arrow_array,
        result_schema: bindings::chdb_arrow_schema,
        result: bindings::chdb_arrow_array,
        error: *mut c_char,
        error_size: usize,
    ) -> c_int {
        let outcome = catch_unwind(AssertUnwindSafe(|| {
            let _inside = Scope::enter();
            let invoke = unsafe { &*user_data.cast::<Invoke>() };
            unsafe {
                evaluate(
                    invoke,
                    argument_schema.cast(),
                    arguments.cast(),
                    result_schema.cast(),
                    result.cast(),
                )
            }
        }));
        let message = match outcome {
            Ok(Ok(())) => return 0,
            Ok(Err(message)) => message,
            Err(payload) => panic_message(payload),
        };
        unsafe { write_error(&message, error, error_size) };
        1
    }

    /// Drops a function's state once chDB is done with it: exactly once, on
    /// any thread, possibly inside another chDB call.
    unsafe extern "C" fn destroy(user_data: *mut c_void) {
        let invoke = unsafe { Box::from_raw(user_data.cast::<Invoke>()) };
        without_unwinding(move || {
            let _inside = Scope::enter();
            drop(invoke);
        });
    }

    unsafe fn evaluate(
        invoke: &Invoke,
        argument_schema: *mut FFI_ArrowSchema,
        arguments: *mut FFI_ArrowArray,
        result_schema: *mut FFI_ArrowSchema,
        result: *mut FFI_ArrowArray,
    ) -> std::result::Result<(), String> {
        let input = unsafe { import(argument_schema, arguments) }
            .map_err(|e| format!("cannot read the arguments: {e}"))?;
        let rows = input.num_rows();
        let output = invoke(input).map_err(describe)?;
        if output.len() != rows {
            return Err(format!(
                "returned {} values for a batch of {rows} rows",
                output.len()
            ));
        }
        let schema =
            FFI_ArrowSchema::try_from(Field::new("result", output.data_type().clone(), true))
                .map_err(|e| format!("cannot describe the result: {e}"))?;
        // chDB zeroed both structs, and owns what is written into them from
        // here. Their release callbacks keep the result's buffers alive until
        // chDB calls them, on whichever thread it does.
        unsafe {
            ptr::write(result_schema, schema);
            ptr::write(result, FFI_ArrowArray::new(&output.to_data()));
        }
        Ok(())
    }

    /// The arguments as a batch that owns their buffers.
    ///
    /// The array is moved out of chDB's struct, which leaves that struct
    /// released, so the buffers live as long as anything holds them: a
    /// function may return a column of its input, and chDB then releases the
    /// input together with the result. The schema is only read, and chDB
    /// releases it after the call.
    unsafe fn import(
        schema: *mut FFI_ArrowSchema,
        array: *mut FFI_ArrowArray,
    ) -> std::result::Result<RecordBatch, ArrowError> {
        let array = unsafe { FFI_ArrowArray::from_raw(array) };
        let data = unsafe { from_ffi(array, &*schema) }?;
        if !matches!(data.data_type(), DataType::Struct(_)) {
            return Err(ArrowError::CDataInterface(format!(
                "expected a struct of arguments, got {}",
                data.data_type()
            )));
        }
        let rows = data.len();
        let (fields, columns, nulls) = StructArray::from(data).into_parts();
        if nulls.is_some_and(|nulls| nulls.null_count() > 0) {
            return Err(ArrowError::CDataInterface(
                "the struct of arguments has null rows".to_string(),
            ));
        }
        // The row count is explicit because a function without arguments has
        // no column to take it from.
        RecordBatch::try_new_with_options(
            Arc::new(Schema::new(fields)),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
    }

    /// A function's error message, followed by its causes.
    fn describe(error: FunctionError) -> String {
        let mut message = error.to_string();
        let mut cause = error.source();
        // Bounded, because nothing stops a chain of causes from being a cycle.
        for _ in 0..MAX_CAUSES {
            let Some(next) = cause else { break };
            message.push_str(": ");
            message.push_str(&next.to_string());
            cause = next.source();
        }
        message
    }

    fn panic_message(payload: Box<dyn Any + Send>) -> String {
        let message = if let Some(message) = payload.downcast_ref::<&str>() {
            (*message).to_string()
        } else if let Some(message) = payload.downcast_ref::<String>() {
            message.clone()
        } else {
            "a panic payload that is not a string".to_string()
        };
        without_unwinding(move || drop(payload));
        format!("panicked: {message}")
    }

    /// Runs `f` without letting a panic in it unwind into chDB. The panic hook
    /// has reported the panic by the time it is caught.
    fn without_unwinding(f: impl FnOnce()) {
        if let Err(payload) = catch_unwind(AssertUnwindSafe(f)) {
            // The payload's own destructor could panic in turn: leaking it
            // ends the chain.
            std::mem::forget(payload);
        }
    }

    /// Copies `message` into chDB's error buffer: cut to fit at a character
    /// boundary, with interior NULs escaped so that they cannot end it early.
    unsafe fn write_error(message: &str, buffer: *mut c_char, size: usize) {
        if buffer.is_null() || size == 0 {
            return;
        }
        let message = message.replace('\0', "\\0");
        let mut len = message.len().min(size - 1);
        while !message.is_char_boundary(len) {
            len -= 1;
        }
        unsafe {
            ptr::copy_nonoverlapping(message.as_ptr(), buffer.cast::<u8>(), len);
            *buffer.add(len) = 0;
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        use arrow::array::{
            make_array, ArrayData, ArrayRef, AsArray, BooleanArray, Int64Array, StringArray,
            UInt64Array,
        };
        use arrow::buffer::{Buffer, NullBuffer};
        use arrow::datatypes::{Fields, Int64Type, UInt64Type};

        use super::*;
        use crate::callback::refuse_inside;

        /// A struct of arguments as the C Data chDB hands the callback.
        fn exported(arguments: &StructArray) -> (FFI_ArrowSchema, FFI_ArrowArray) {
            let schema = FFI_ArrowSchema::try_from(arguments.data_type()).expect("exportable");
            (schema, FFI_ArrowArray::new(&arguments.to_data()))
        }

        /// One Int64 argument column as C Data, and the buffer behind it, whose
        /// reference count shows whether anything still holds the arguments.
        fn int64_arguments(values: Vec<i64>) -> (Buffer, FFI_ArrowSchema, FFI_ArrowArray) {
            let values = Int64Array::from(values);
            let buffer = values.values().inner().clone();
            let (schema, array) = exported(&StructArray::from(vec![(
                Arc::new(Field::new("c0", DataType::Int64, false)),
                Arc::new(values) as ArrayRef,
            )]));
            (buffer, schema, array)
        }

        /// Runs `call` on one batch the way chDB does: the arguments as C Data,
        /// zeroed result structs and an error buffer, then releasing whatever
        /// is left in the argument structs. Returns the result's field and
        /// values, or the error the callback wrote.
        fn run(
            invoke: &Invoke,
            mut schema: FFI_ArrowSchema,
            mut arguments: FFI_ArrowArray,
        ) -> std::result::Result<(Field, ArrayRef), String> {
            let mut result_schema = FFI_ArrowSchema::empty();
            let mut result = FFI_ArrowArray::empty();
            let mut error = [0 as c_char; 256];
            let code = unsafe {
                call(
                    ptr::from_ref(invoke).cast_mut().cast(),
                    ptr::addr_of_mut!(schema).cast(),
                    ptr::addr_of_mut!(arguments).cast(),
                    ptr::addr_of_mut!(result_schema).cast(),
                    ptr::addr_of_mut!(result).cast(),
                    error.as_mut_ptr(),
                    error.len(),
                )
            };
            drop((schema, arguments));
            if code != 0 {
                assert!(
                    result.is_released(),
                    "a failed batch leaves the result zeroed"
                );
                let end = error.iter().position(|&c| c == 0).expect("NUL-terminated");
                let bytes: Vec<u8> = error[..end].iter().map(|&c| c as u8).collect();
                return Err(String::from_utf8(bytes).expect("UTF-8"));
            }
            let field = Field::try_from(&result_schema).expect("a result schema");
            let data = unsafe { from_ffi(result, &result_schema) }.expect("a result array");
            Ok((field, make_array(data)))
        }

        fn plus_one() -> Invoke {
            Box::new(
                |input: RecordBatch| -> std::result::Result<ArrayRef, FunctionError> {
                    let x = input.column(0).as_primitive::<Int64Type>();
                    Ok(Arc::new(x.unary::<_, Int64Type>(|v| v + 1)))
                },
            )
        }

        #[test]
        fn a_batch_crosses_the_callback_and_its_arguments_are_released() {
            let (buffer, schema, arguments) = int64_arguments(vec![1, 2, 3]);
            assert_eq!(
                buffer.strong_count(),
                2,
                "this test and the exported arguments"
            );

            let (field, result) = run(&plus_one(), schema, arguments).unwrap();
            assert_eq!(
                result.as_primitive::<Int64Type>(),
                &Int64Array::from(vec![2, 3, 4])
            );
            // Nullable, so that a function may answer NULL for a Nullable type.
            assert!(field.is_nullable());
            assert_eq!(
                buffer.strong_count(),
                1,
                "the arguments were released with the batch"
            );
        }

        #[test]
        fn a_result_made_of_its_input_holds_the_arguments_until_it_is_released() {
            let echo: Invoke = Box::new(|input| Ok(input.column(0).clone()));
            let (buffer, schema, arguments) = int64_arguments(vec![1, 2, 3]);

            let (_, result) = run(&echo, schema, arguments).unwrap();
            assert_eq!(
                result.as_primitive::<Int64Type>(),
                &Int64Array::from(vec![1, 2, 3])
            );
            assert_eq!(buffer.strong_count(), 2, "the result still holds them");
            drop(result);
            assert_eq!(
                buffer.strong_count(),
                1,
                "releasing the result released them"
            );
        }

        #[derive(Debug)]
        struct PanicsOnDisplay;

        impl std::fmt::Display for PanicsOnDisplay {
            fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                panic!("display panic")
            }
        }

        impl std::error::Error for PanicsOnDisplay {}

        #[test]
        fn a_failed_batch_says_why_and_still_releases_its_arguments() {
            let failing: [(Invoke, &str); 4] = [
                (Box::new(|_| Err("no such key".into())), "no such key"),
                (Box::new(|_| panic!("kaboom")), "panicked: kaboom"),
                // Formatting the error happens inside the containment too.
                (
                    Box::new(|_| Err(Box::new(PanicsOnDisplay))),
                    "panicked: display panic",
                ),
                (
                    Box::new(|input| Ok(Arc::new(Int64Array::from(vec![0; input.num_rows() + 1])))),
                    "returned 4 values for a batch of 3 rows",
                ),
            ];
            for (invoke, expected) in failing {
                let (buffer, schema, arguments) = int64_arguments(vec![1, 2, 3]);
                assert_eq!(run(&invoke, schema, arguments).unwrap_err(), expected);
                assert_eq!(buffer.strong_count(), 1, "{expected}: arguments released");
                assert!(
                    refuse_inside("chdb_query_n").is_ok(),
                    "{expected}: the thread is no longer marked"
                );
            }
        }

        #[test]
        fn arguments_that_cannot_be_read_fail_the_batch_and_are_still_released() {
            let never: Invoke =
                Box::new(|_| unreachable!("unreadable arguments reach no function"));

            // A NULL row in the struct of arguments.
            let values = Int64Array::from(vec![1, 2]);
            let buffer = values.values().inner().clone();
            let (schema, arguments) = exported(
                &StructArray::try_new(
                    Fields::from(vec![Field::new("c0", DataType::Int64, false)]),
                    vec![Arc::new(values) as ArrayRef],
                    Some(NullBuffer::from(vec![true, false])),
                )
                .unwrap(),
            );
            let error = run(&never, schema, arguments).unwrap_err();
            assert!(
                error.contains("the struct of arguments has null rows"),
                "{error}"
            );
            assert_eq!(buffer.strong_count(), 1);

            // A plain column where the struct of arguments belongs.
            let plain = Int64Array::from(vec![1]);
            let error = run(
                &never,
                FFI_ArrowSchema::try_from(plain.data_type()).unwrap(),
                FFI_ArrowArray::new(&plain.to_data()),
            )
            .unwrap_err();
            assert!(
                error.contains("expected a struct of arguments, got Int64"),
                "{error}"
            );

            // A format arrow-rs does not know.
            let (buffer, _, arguments) = int64_arguments(vec![1]);
            let child = FFI_ArrowSchema::try_new("?", vec![], None).unwrap();
            let unknown =
                FFI_ArrowSchema::try_new("+s", vec![child.with_name("c0").unwrap()], None).unwrap();
            let error = run(&never, unknown, arguments).unwrap_err();
            assert!(error.starts_with("cannot read the arguments: "), "{error}");
            assert_eq!(buffer.strong_count(), 1);

            // A schema with more children than the array, on which arrow-rs panics.
            let (buffer, _, arguments) = int64_arguments(vec![1]);
            let two = FFI_ArrowSchema::try_from(&DataType::Struct(Fields::from(vec![
                Field::new("c0", DataType::Int64, false),
                Field::new("c1", DataType::Int64, false),
            ])))
            .unwrap();
            let error = run(&never, two, arguments).unwrap_err();
            assert!(error.starts_with("panicked: "), "{error}");
            assert_eq!(buffer.strong_count(), 1, "released while unwinding");
        }

        #[test]
        fn an_offset_is_honoured_at_every_level() {
            // A struct whose own offset skips a row of its full-length
            // children, which is how a C producer slices one.
            let fields = Fields::from(vec![
                Field::new("c0", DataType::Int64, true),
                Field::new("c1", DataType::Utf8, false),
            ]);
            let data = ArrayData::builder(DataType::Struct(fields))
                .len(3)
                .offset(1)
                .child_data(vec![
                    Int64Array::from(vec![Some(10), None, Some(12), Some(13)]).into_data(),
                    StringArray::from(vec!["w", "x", "y", "z"]).into_data(),
                ])
                .build()
                .unwrap();
            let mut schema = FFI_ArrowSchema::try_from(data.data_type()).unwrap();
            let mut array = FFI_ArrowArray::new(&data);
            let batch = unsafe { import(&mut schema, &mut array) }.unwrap();
            assert!(
                array.is_released(),
                "the arguments moved out of chDB's struct"
            );
            assert_eq!(batch.num_rows(), 3);
            assert_eq!(
                batch.column(0).as_primitive::<Int64Type>(),
                &Int64Array::from(vec![None, Some(12), Some(13)])
            );
            assert_eq!(
                batch.column(1).as_string::<i32>(),
                &StringArray::from(vec!["x", "y", "z"])
            );

            // Children with offsets of their own, NULL bits off a byte boundary.
            let ints = Int64Array::from(vec![Some(0), Some(1), Some(2), None, Some(4)]).slice(2, 3);
            let strings = StringArray::from(vec!["a", "bb", "ccc", "dddd"]).slice(1, 3);
            let (mut schema, mut array) = exported(&StructArray::from(vec![
                (
                    Arc::new(Field::new("c0", DataType::Int64, true)),
                    Arc::new(ints) as ArrayRef,
                ),
                (
                    Arc::new(Field::new("c1", DataType::Utf8, false)),
                    Arc::new(strings) as ArrayRef,
                ),
            ]));
            let batch = unsafe { import(&mut schema, &mut array) }.unwrap();
            assert_eq!(
                batch.column(0).as_primitive::<Int64Type>(),
                &Int64Array::from(vec![Some(2), None, Some(4)])
            );
            assert_eq!(
                batch.column(1).as_string::<i32>(),
                &StringArray::from(vec!["bb", "ccc", "dddd"])
            );
        }

        #[test]
        fn a_batch_without_arguments_keeps_its_row_count() {
            let batch_rows: Invoke = Box::new(
                |input: RecordBatch| -> std::result::Result<ArrayRef, FunctionError> {
                    assert_eq!(input.num_columns(), 0);
                    let rows = input.num_rows();
                    Ok(Arc::new(UInt64Array::from(vec![rows as u64; rows])))
                },
            );
            let (schema, arguments) = exported(&StructArray::new_empty_fields(5, None));
            let (_, result) = run(&batch_rows, schema, arguments).unwrap();
            assert_eq!(
                result.as_primitive::<UInt64Type>(),
                &UInt64Array::from(vec![5; 5])
            );
        }

        #[test]
        fn the_function_runs_with_its_thread_marked() {
            let refused: Invoke = Box::new(
                |input: RecordBatch| -> std::result::Result<ArrayRef, FunctionError> {
                    let refused = refuse_inside("chdb_query_n").is_err();
                    Ok(Arc::new(BooleanArray::from(vec![
                        refused;
                        input.num_rows()
                    ])))
                },
            );
            let (_, schema, arguments) = int64_arguments(vec![1]);
            let (_, result) = run(&refused, schema, arguments).unwrap();
            assert!(
                result.as_boolean().value(0),
                "a call from inside was refused"
            );
            assert!(
                refuse_inside("chdb_query_n").is_ok(),
                "the thread is unmarked after"
            );
        }

        /// Counts its drops, and records whether its thread was marked as
        /// running a scalar function when it was dropped.
        struct DropProbe {
            drops: Arc<AtomicUsize>,
            marked: Arc<AtomicBool>,
        }

        impl Drop for DropProbe {
            fn drop(&mut self) {
                let marked = refuse_inside("chdb_query_n").is_err();
                self.marked.store(marked, Ordering::SeqCst);
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }

        #[test]
        fn destroy_drops_the_state_once_with_its_thread_marked() {
            let drops = Arc::new(AtomicUsize::new(0));
            let marked = Arc::new(AtomicBool::new(false));
            let probe = DropProbe {
                drops: drops.clone(),
                marked: marked.clone(),
            };
            let invoke: Invoke = Box::new(move |input| {
                let _ = &probe;
                Ok(input.column(0).clone())
            });

            let user_data = Box::into_raw(Box::new(invoke));
            unsafe { destroy(user_data.cast()) };
            assert_eq!(drops.load(Ordering::SeqCst), 1);
            assert!(
                marked.load(Ordering::SeqCst),
                "dropped as if inside the function"
            );
            assert!(
                refuse_inside("chdb_query_n").is_ok(),
                "the thread is unmarked after"
            );
        }

        struct PanicsOnDrop;

        impl Drop for PanicsOnDrop {
            fn drop(&mut self) {
                panic!("state drop")
            }
        }

        #[test]
        fn destroy_contains_a_state_whose_drop_panics() {
            let rest = Arc::new(());
            let state = (PanicsOnDrop, Arc::clone(&rest));
            let invoke: Invoke = Box::new(move |input| {
                let _ = &state;
                Ok(input.column(0).clone())
            });

            // A panic escaping destroy would abort the process here.
            let user_data = Box::into_raw(Box::new(invoke));
            unsafe { destroy(user_data.cast()) };
            assert_eq!(
                Arc::strong_count(&rest),
                1,
                "the rest of the state was dropped"
            );
            assert!(
                refuse_inside("chdb_query_n").is_ok(),
                "the thread is unmarked after"
            );
        }

        fn written(message: &str, size: usize) -> String {
            let mut buffer = vec![0x7f as c_char; size];
            unsafe { write_error(message, buffer.as_mut_ptr(), size) };
            let end = buffer.iter().position(|&c| c == 0).expect("NUL-terminated");
            let bytes: Vec<u8> = buffer[..end].iter().map(|&c| c as u8).collect();
            String::from_utf8(bytes).expect("cut at a character boundary")
        }

        #[test]
        fn an_error_is_cut_to_the_buffer_at_a_character_boundary() {
            assert_eq!(written("boom", 64), "boom");
            assert_eq!(written("boom", 3), "bo");
            // "aé" is three bytes, and a buffer of three holds two and the NUL,
            // which would split the 'é'.
            assert_eq!(written("aé", 3), "a");
            assert_eq!(written("before\0after", 64), "before\\0after");
            assert_eq!(written("anything", 1), "");
        }

        #[test]
        fn a_cut_never_splits_a_character_or_writes_past_the_terminator() {
            // "a😀" is a one-byte and a four-byte character, and every buffer
            // too short for both keeps the "a" alone.
            for size in 2..=5 {
                assert_eq!(written("a😀", size), "a", "a buffer of {size}");
            }
            assert_eq!(written("a😀", 6), "a😀");
            assert_eq!(written("boom", 5), "boom", "an exact fit");
            // Escaping comes first, so the cut counts the escaped text.
            assert_eq!(written("\0\0", 5), "\\0\\0");
            assert_eq!(written("\0\0", 3), "\\0");

            let mut buffer = [0x7f as c_char; 8];
            unsafe { write_error("ab", buffer.as_mut_ptr(), buffer.len()) };
            assert_eq!(buffer[..3], [b'a' as c_char, b'b' as c_char, 0]);
            assert!(
                buffer[3..].iter().all(|&c| c == 0x7f),
                "what follows the terminator is left as it was"
            );
        }

        #[test]
        fn no_buffer_or_no_room_writes_nothing() {
            unsafe { write_error("boom", ptr::null_mut(), 16) };
            let mut buffer = [0x7f as c_char; 4];
            unsafe { write_error("boom", buffer.as_mut_ptr(), 0) };
            assert!(buffer.iter().all(|&c| c == 0x7f));
        }

        #[derive(Debug)]
        struct Outer(Inner);
        #[derive(Debug)]
        struct Inner;

        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("lookup failed")
            }
        }
        impl std::fmt::Display for Inner {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("no such key")
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        impl std::error::Error for Inner {}

        #[test]
        fn an_error_names_its_causes() {
            assert_eq!(
                describe(Box::new(Outer(Inner))),
                "lookup failed: no such key"
            );
            assert_eq!(describe("plain".into()), "plain");
        }

        /// An error with `causes` more errors behind it.
        #[derive(Debug)]
        struct Chain(Option<Box<Chain>>);

        impl Chain {
            fn with_causes(causes: usize) -> Self {
                Self((causes > 0).then(|| Box::new(Self::with_causes(causes - 1))))
            }
        }

        impl std::fmt::Display for Chain {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("link")
            }
        }

        impl std::error::Error for Chain {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                self.0.as_deref().map(|cause| cause as _)
            }
        }

        /// An error that is its own cause.
        #[derive(Debug)]
        struct Cycle;

        impl std::fmt::Display for Cycle {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("cycle")
            }
        }

        impl std::error::Error for Cycle {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(self)
            }
        }

        #[test]
        fn a_chain_of_causes_is_bounded_even_when_it_is_a_cycle() {
            let parts = |error: FunctionError| describe(error).split(": ").count();
            assert_eq!(
                parts(Box::new(Chain::with_causes(MAX_CAUSES))),
                MAX_CAUSES + 1,
                "a chain at the bound is shown whole"
            );
            assert_eq!(
                parts(Box::new(Chain::with_causes(MAX_CAUSES + 5))),
                MAX_CAUSES + 1
            );
            assert_eq!(parts(Box::new(Cycle)), MAX_CAUSES + 1);
        }

        #[test]
        fn a_panic_payload_becomes_a_message() {
            let caught = |f: fn()| panic_message(catch_unwind(f).unwrap_err());
            assert_eq!(caught(|| panic!("kaboom")), "panicked: kaboom");
            assert_eq!(caught(|| panic!("{}", 42)), "panicked: 42");
            assert_eq!(
                caught(|| std::panic::panic_any(7_u8)),
                "panicked: a panic payload that is not a string"
            );
        }

        #[test]
        fn a_payload_whose_drop_panics_is_contained() {
            let payload = catch_unwind(|| std::panic::panic_any(PanicsOnDrop)).unwrap_err();
            assert_eq!(
                panic_message(payload),
                "panicked: a panic payload that is not a string"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::rows::{build, call, reader};
    use super::*;
    use arrow::array::{
        Array, AsArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Decimal256Array,
        FixedSizeBinaryArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array,
        Int8Array, LargeBinaryArray, LargeStringArray, ListArray, MapBuilder, NullArray,
        RecordBatchOptions, StringArray, StringBuilder, StructArray, Time32SecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
        TimestampSecondArray, UInt16Array, UInt32Array, UInt64Array, UInt8Array,
    };
    use arrow::datatypes::{
        i256, DataType, Field, Float64Type, Int64Type, Schema, TimeUnit, UInt64Type,
    };
    use std::cell::{Cell, RefCell};
    use std::collections::HashMap;

    use crate::error::Error;

    fn read_all(array: &dyn Array, field: &Field) -> Vec<Value> {
        let read = reader(array, field).expect("readable");
        (0..array.len()).map(read).collect()
    }

    fn field_of(array: &dyn Array) -> Field {
        Field::new("c0", array.data_type().clone(), true)
    }

    #[test]
    fn scalars_arrive_as_their_own_variants() {
        let ints = Int32Array::from(vec![Some(1), None, Some(-3)]);
        assert_eq!(
            read_all(&ints, &field_of(&ints)),
            [Value::Int32(1), Value::Null, Value::Int32(-3)]
        );
        let strings = StringArray::from(vec!["héllo", ""]);
        assert_eq!(
            read_all(&strings, &field_of(&strings)),
            [Value::from("héllo"), Value::from("")]
        );
        let bytes = BinaryArray::from(vec![&[0xff_u8, 0][..]]);
        assert_eq!(
            read_all(&bytes, &field_of(&bytes)),
            [Value::Bytes(vec![0xff, 0])]
        );
        let bools = BooleanArray::from(vec![true, false]);
        assert_eq!(
            read_all(&bools, &field_of(&bools)),
            [Value::Bool(true), Value::Bool(false)]
        );
        let dates = Date32Array::from(vec![19782]);
        assert_eq!(read_all(&dates, &field_of(&dates)), [Value::Date(19782)]);

        let fixed = FixedSizeBinaryArray::try_from_iter([[1_u8, 2, 3]].into_iter()).unwrap();
        let columns: [(ArrayRef, Value); 13] = [
            (Arc::new(Int8Array::from(vec![-8])), Value::Int8(-8)),
            (Arc::new(Int16Array::from(vec![-16])), Value::Int16(-16)),
            (
                Arc::new(Int64Array::from(vec![i64::MIN])),
                Value::Int64(i64::MIN),
            ),
            (
                Arc::new(UInt8Array::from(vec![u8::MAX])),
                Value::UInt8(u8::MAX),
            ),
            (Arc::new(UInt16Array::from(vec![16])), Value::UInt16(16)),
            (Arc::new(UInt32Array::from(vec![32])), Value::UInt32(32)),
            (
                Arc::new(UInt64Array::from(vec![u64::MAX])),
                Value::UInt64(u64::MAX),
            ),
            (Arc::new(Float32Array::from(vec![1.5])), Value::Float32(1.5)),
            (
                Arc::new(Float64Array::from(vec![-2.25])),
                Value::Float64(-2.25),
            ),
            (
                Arc::new(LargeStringArray::from(vec!["large"])),
                Value::from("large"),
            ),
            (
                Arc::new(LargeBinaryArray::from(vec![&b"\x00\x01"[..]])),
                Value::Bytes(vec![0, 1]),
            ),
            (Arc::new(fixed), Value::Bytes(vec![1, 2, 3])),
            (Arc::new(NullArray::new(1)), Value::Null),
        ];
        for (column, expected) in columns {
            assert_eq!(
                read_all(column.as_ref(), &field_of(column.as_ref())),
                [expected],
                "{}",
                column.data_type()
            );
        }
    }

    #[test]
    fn sliced_columns_are_read_from_their_offset() {
        // The NULL bit of row 1 sits at bit 3, off a byte boundary.
        let ints = Int64Array::from(vec![Some(0), Some(1), Some(2), None, Some(4)]).slice(2, 3);
        assert_eq!(
            read_all(&ints, &field_of(&ints)),
            [Value::Int64(2), Value::Null, Value::Int64(4)]
        );
        let strings = StringArray::from(vec!["a", "bb", "ccc"]).slice(1, 2);
        assert_eq!(
            read_all(&strings, &field_of(&strings)),
            [Value::from("bb"), Value::from("ccc")]
        );
        let lists = ListArray::from_iter_primitive::<Int64Type, _, _>([
            Some(vec![Some(1)]),
            Some(vec![Some(2), Some(3)]),
            None,
        ])
        .slice(1, 2);
        assert_eq!(
            read_all(&lists, &field_of(&lists)),
            [
                Value::Array(vec![Value::Int64(2), Value::Int64(3)]),
                Value::Null
            ]
        );
        let tuples = StructArray::from(vec![(
            Arc::new(Field::new("a", DataType::Int64, false)),
            Arc::new(Int64Array::from(vec![7, 8, 9])) as ArrayRef,
        )])
        .slice(2, 1);
        assert_eq!(
            read_all(&tuples, &field_of(&tuples)),
            [Value::Tuple(vec![Value::Int64(9)])]
        );
    }

    #[test]
    fn dates_and_timestamps_come_back_as_they_went_in() {
        let shanghai: Option<Arc<str>> = Some("Asia/Shanghai".into());
        let columns: [ArrayRef; 5] = [
            Arc::new(Date32Array::from(vec![Some(19782), None, Some(-1)])),
            Arc::new(
                TimestampSecondArray::from(vec![Some(1), None]).with_timezone_opt(shanghai.clone()),
            ),
            Arc::new(TimestampMillisecondArray::from(vec![Some(2), None])),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(-3), None])
                    .with_timezone_opt(shanghai.clone()),
            ),
            Arc::new(TimestampNanosecondArray::from(vec![Some(4), None]).with_timezone("UTC")),
        ];
        for column in &columns {
            // Read as a row function's arguments, returned as its results: the
            // same Arrow type, unit and time zone included, and the same values.
            let values = read_all(column.as_ref(), &field_of(column.as_ref()));
            let rebuilt = build(&values).unwrap();
            assert_eq!(
                rebuilt.to_data(),
                column.to_data(),
                "{}",
                column.data_type()
            );
        }
        assert_eq!(
            read_all(columns[3].as_ref(), &field_of(columns[3].as_ref()))[0],
            Value::Timestamp {
                value: -3,
                unit: TimeUnit::Microsecond,
                timezone: shanghai,
            }
        );
    }

    #[test]
    fn decimals_uuids_and_timestamps_keep_their_meaning() {
        let decimals = Decimal128Array::from(vec![-1234_i128])
            .with_precision_and_scale(18, 2)
            .unwrap();
        assert_eq!(
            read_all(&decimals, &field_of(&decimals)),
            [Value::from("-12.34")]
        );

        let uuid = FixedSizeBinaryArray::try_from_iter(
            [[
                0x12_u8, 0x3e, 0x45, 0x67, 0xe8, 0x9b, 0x12, 0xd3, 0xa4, 0x56, 0x42, 0x66, 0x14,
                0x17, 0x40, 0x00,
            ]]
            .into_iter(),
        )
        .unwrap();
        let tagged = field_of(&uuid).with_metadata(HashMap::from([(
            "ARROW:extension:name".to_string(),
            "arrow.uuid".to_string(),
        )]));
        assert_eq!(
            read_all(&uuid, &tagged),
            [Value::from("123e4567-e89b-12d3-a456-426614174000")]
        );
        // Without the extension it is sixteen bytes, as an IPv6 is.
        assert!(matches!(&read_all(&uuid, &field_of(&uuid))[0], Value::Bytes(b) if b.len() == 16));

        let instants =
            TimestampMillisecondArray::from(vec![1_704_164_645_678]).with_timezone("UTC");
        assert_eq!(
            read_all(&instants, &field_of(&instants)),
            [Value::Timestamp {
                value: 1_704_164_645_678,
                unit: TimeUnit::Millisecond,
                timezone: Some("UTC".into()),
            }]
        );

        // Decimal(76, 10), which chDB sends as a 256-bit decimal.
        let wide = Decimal256Array::from(vec![Some(i256::from_i128(15_000_000_000)), None])
            .with_precision_and_scale(76, 10)
            .unwrap();
        assert_eq!(
            read_all(&wide, &field_of(&wide)),
            [Value::from("1.5000000000"), Value::Null]
        );
    }

    #[test]
    fn nested_values_arrive_nested() {
        let lists = ListArray::from_iter_primitive::<Int64Type, _, _>([
            Some(vec![Some(1), None]),
            Some(vec![]),
        ]);
        assert_eq!(
            read_all(&lists, &field_of(&lists)),
            [
                Value::Array(vec![Value::Int64(1), Value::Null]),
                Value::Array(vec![]),
            ]
        );

        let tuples = StructArray::from(vec![
            (
                Arc::new(Field::new("a", DataType::UInt64, false)),
                Arc::new(UInt64Array::from(vec![7])) as ArrayRef,
            ),
            (
                Arc::new(Field::new("b", DataType::Utf8, true)),
                Arc::new(StringArray::from(vec![None::<&str>])) as ArrayRef,
            ),
        ]);
        assert_eq!(
            read_all(&tuples, &field_of(&tuples)),
            [Value::Tuple(vec![Value::UInt64(7), Value::Null])]
        );

        let mut maps = MapBuilder::new(
            None,
            StringBuilder::new(),
            arrow::array::Float64Builder::new(),
        );
        maps.keys().append_value("k");
        maps.values().append_value(1.5);
        maps.append(true).unwrap();
        let maps = maps.finish();
        assert_eq!(
            read_all(&maps, &field_of(&maps)),
            [Value::Map(vec![(Value::from("k"), Value::Float64(1.5))])]
        );
    }

    #[test]
    fn an_unreadable_type_names_the_alternative() {
        let times = arrow::array::Time32SecondArray::from(vec![1]);
        let err = reader(&times, &field_of(&times)).err().unwrap();
        assert!(err.contains("implement VArrowScalar"), "{err}");
    }

    #[test]
    fn results_are_built_as_one_arrow_type() {
        let array = build(&[Value::Null, Value::Null]).unwrap();
        assert_eq!(array.data_type(), &DataType::Null);
        assert_eq!(array.len(), 2);

        let array = build(&[Value::Int8(1), Value::Null, Value::UInt64(3)]).unwrap();
        assert_eq!(
            array.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(1), None, Some(3)])
        );

        let array = build(&[Value::UInt8(1), Value::UInt64(u64::MAX)]).unwrap();
        assert_eq!(
            array.as_any().downcast_ref::<UInt64Array>().unwrap(),
            &UInt64Array::from(vec![1, u64::MAX])
        );

        let array = build(&[Value::Int64(1), Value::Float32(0.5)]).unwrap();
        assert_eq!(
            array.as_any().downcast_ref::<Float64Array>().unwrap(),
            &Float64Array::from(vec![1.0, 0.5])
        );

        let array = build(&[Value::from("a"), Value::Bytes(vec![0xff])]).unwrap();
        assert_eq!(
            array.as_any().downcast_ref::<BinaryArray>().unwrap(),
            &BinaryArray::from(vec![&b"a"[..], &[0xff][..]])
        );

        let array = build(&[Value::Bool(true), Value::Null]).unwrap();
        assert_eq!(
            array.as_boolean(),
            &BooleanArray::from(vec![Some(true), None])
        );

        let instant = Value::Timestamp {
            value: 5,
            unit: TimeUnit::Second,
            timezone: Some("UTC".into()),
        };
        let array = build(&[instant, Value::Null]).unwrap();
        assert_eq!(
            array.data_type(),
            &DataType::Timestamp(TimeUnit::Second, Some("UTC".into()))
        );
    }

    #[test]
    fn results_of_incompatible_kinds_fail() {
        let err = build(&[Value::Int64(1), Value::from("a")]).unwrap_err();
        assert!(err.contains("returned String for row 1"), "{err}");

        let err = build(&[Value::Int64(-1), Value::UInt64(u64::MAX)]).unwrap_err();
        assert!(err.contains("does not fit the Int64"), "{err}");

        let err = build(&[Value::Array(vec![])]).unwrap_err();
        assert!(err.contains("implement VArrowScalar"), "{err}");

        let seconds = Value::Timestamp {
            value: 1,
            unit: TimeUnit::Second,
            timezone: None,
        };
        let millis = Value::Timestamp {
            value: 1,
            unit: TimeUnit::Millisecond,
            timezone: None,
        };
        assert!(build(&[seconds, millis]).is_err());
    }

    #[test]
    fn mixed_results_unify_whatever_their_order() {
        // Unsigned first, then signed: Int64, since every value fits.
        let array = build(&[Value::UInt32(7), Value::Int8(-1)]).unwrap();
        assert_eq!(
            array.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![7, -1])
        );
        let array = build(&[Value::Int64(i64::MIN), Value::UInt64(i64::MAX as u64)]).unwrap();
        assert_eq!(
            array.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![i64::MIN, i64::MAX])
        );

        // A float anywhere makes the batch Float64, unsigned integers too.
        let array = build(&[Value::UInt64(u64::MAX), Value::Null, Value::Float64(0.5)]).unwrap();
        assert_eq!(
            array.as_primitive::<Float64Type>(),
            &Float64Array::from(vec![Some(u64::MAX as f64), None, Some(0.5)])
        );
        let array = build(&[Value::Null, Value::Float32(0.25), Value::Int64(-3)]).unwrap();
        assert_eq!(
            array.as_primitive::<Float64Type>(),
            &Float64Array::from(vec![None, Some(0.25), Some(-3.0)])
        );

        // Bytes first, then text: Binary, the text as its UTF-8 bytes.
        let array = build(&[Value::Bytes(vec![0xff]), Value::Null, Value::from("é")]).unwrap();
        assert_eq!(
            array.as_binary::<i32>(),
            &BinaryArray::from(vec![Some(&[0xff][..]), None, Some("é".as_bytes())])
        );
        // Text alone stays UTF-8, NULLs included.
        let array = build(&[Value::from("a"), Value::Null]).unwrap();
        assert_eq!(
            array.as_string::<i32>(),
            &StringArray::from(vec![Some("a"), None])
        );

        assert_eq!(build(&[]).unwrap().len(), 0, "a batch of no rows");
    }

    #[test]
    fn dates_timestamps_and_booleans_mix_with_no_other_kind() {
        let instant = |unit, timezone: Option<&str>| Value::Timestamp {
            value: 1,
            unit,
            timezone: timezone.map(Arc::from),
        };
        let cases = [
            (
                vec![Value::Date(1), Value::Int32(1)],
                "returned Int32 for row 1",
            ),
            (
                vec![Value::Bool(true), Value::Int64(1)],
                "returned Int64 for row 1",
            ),
            (
                vec![Value::Bytes(vec![]), Value::Bool(false)],
                "returned Bool for row 1",
            ),
            (
                vec![Value::Date(1), instant(TimeUnit::Second, None)],
                "returned a Timestamp in Second for row 1",
            ),
            (
                vec![
                    instant(TimeUnit::Millisecond, Some("UTC")),
                    instant(TimeUnit::Millisecond, Some("Asia/Shanghai")),
                ],
                "returned a Timestamp in Millisecond at Asia/Shanghai for row 1",
            ),
            (
                vec![
                    instant(TimeUnit::Millisecond, Some("UTC")),
                    instant(TimeUnit::Millisecond, None),
                ],
                "returned a Timestamp in Millisecond for row 1",
            ),
            (
                vec![Value::Null, Value::Tuple(vec![])],
                "cannot return Tuple; implement VArrowScalar",
            ),
            (
                vec![Value::Map(vec![])],
                "cannot return Map; implement VArrowScalar",
            ),
        ];
        for (values, fragment) in cases {
            let err = build(&values).unwrap_err();
            assert!(err.contains(fragment), "{values:?}: {err}");
        }
    }

    #[test]
    fn a_row_function_sees_each_row_in_order() {
        let batch = RecordBatch::try_from_iter([
            (
                "c0",
                Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
            ),
            (
                "c1",
                Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let rows = RefCell::new(Vec::new());
        let result = call(
            &|args: &[Value]| -> Result<Value, FunctionError> {
                rows.borrow_mut().push(args.to_vec());
                Ok(Value::from(args.len() as u64))
            },
            &batch,
        )
        .unwrap();
        assert_eq!(
            rows.into_inner(),
            [
                vec![Value::Int64(1), Value::from("a")],
                vec![Value::Null, Value::from("b")],
                vec![Value::Int64(3), Value::from("c")],
            ]
        );
        assert_eq!(
            result.as_primitive::<UInt64Type>(),
            &UInt64Array::from(vec![2, 2, 2])
        );
    }

    #[test]
    fn the_first_failing_row_fails_the_batch() {
        let batch = RecordBatch::try_from_iter([(
            "c0",
            Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4])) as ArrayRef,
        )])
        .unwrap();
        let calls = Cell::new(0);
        let err = call(
            &|args: &[Value]| -> Result<Value, FunctionError> {
                calls.set(calls.get() + 1);
                match args[0] {
                    Value::Int64(2) => Err("row two".into()),
                    ref value => Ok(value.clone()),
                }
            },
            &batch,
        )
        .unwrap_err();
        assert_eq!(err.to_string(), "row two");
        assert_eq!(calls.get(), 3, "the rows after it were not computed");
    }

    #[test]
    fn an_unreadable_argument_fails_before_any_row_runs() {
        let batch = RecordBatch::try_from_iter([
            ("c0", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            ("c1", Arc::new(Time32SecondArray::from(vec![1])) as ArrayRef),
        ])
        .unwrap();
        let err = call(
            &|_: &[Value]| -> Result<Value, FunctionError> { unreachable!("no row runs") },
            &batch,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.starts_with("argument 2: ") && err.contains("implement VArrowScalar"),
            "{err}"
        );
    }

    #[test]
    fn a_function_without_arguments_runs_once_per_row() {
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(4)),
        )
        .unwrap();
        let calls = Cell::new(0_i64);
        let result = call(
            &|args: &[Value]| -> Result<Value, FunctionError> {
                assert!(args.is_empty());
                calls.set(calls.get() + 1);
                Ok(Value::from(calls.get()))
            },
            &batch,
        )
        .unwrap();
        assert_eq!(
            result.as_primitive::<Int64Type>(),
            &Int64Array::from(vec![1, 2, 3, 4])
        );
    }

    #[test]
    fn values_convert_from_rust_types() {
        assert_eq!(Value::from(Some(5_i64)), Value::Int64(5));
        assert_eq!(Value::from(None::<i64>), Value::Null);
        assert_eq!(Value::from(&b"ab"[..]), Value::Bytes(b"ab".to_vec()));
        assert_eq!(Value::UInt64(u64::MAX).as_i64(), None);
        assert_eq!(Value::Int8(-1).as_u64(), None);
        assert_eq!(Value::UInt32(7).as_i64(), Some(7));
        assert_eq!(Value::Int16(2).as_f64(), Some(2.0));
        assert_eq!(Value::from("x").as_bytes(), Some(&b"x"[..]));

        // Each Rust type becomes the variant of its own name.
        assert_eq!(Value::from(true), Value::Bool(true));
        assert_eq!(Value::from(-1_i8), Value::Int8(-1));
        assert_eq!(Value::from(-2_i16), Value::Int16(-2));
        assert_eq!(Value::from(-3_i32), Value::Int32(-3));
        assert_eq!(Value::from(-4_i64), Value::Int64(-4));
        assert_eq!(Value::from(1_u8), Value::UInt8(1));
        assert_eq!(Value::from(2_u16), Value::UInt16(2));
        assert_eq!(Value::from(3_u32), Value::UInt32(3));
        assert_eq!(Value::from(4_u64), Value::UInt64(4));
        assert_eq!(Value::from(0.5_f32), Value::Float32(0.5));
        assert_eq!(Value::from(0.25_f64), Value::Float64(0.25));
        assert_eq!(Value::from(String::from("s")), Value::String("s".into()));
        assert_eq!(Value::from(vec![1_u8]), Value::Bytes(vec![1]));
        assert_eq!(Value::from(Some("t")), Value::from("t"));
    }

    #[test]
    fn accessors_answer_only_for_what_fits() {
        assert_eq!(Value::Int64(i64::MIN).as_i64(), Some(i64::MIN));
        assert_eq!(Value::Int64(5).as_u64(), Some(5));
        assert_eq!(Value::Int64(-1).as_u64(), None);
        assert_eq!(Value::UInt64(u64::MAX).as_u64(), Some(u64::MAX));
        // Nothing is truncated, parsed or reinterpreted along the way.
        assert_eq!(Value::Float64(1.5).as_i64(), None);
        assert_eq!(Value::from("1").as_i64(), None);
        assert_eq!(Value::Bool(true).as_i64(), None);
        assert_eq!(Value::Date(3).as_i64(), None);
        assert_eq!(Value::from("1").as_f64(), None);
        assert_eq!(Value::Int8(1).as_bool(), None);
        assert_eq!(Value::Bytes(b"a".to_vec()).as_str(), None);
        assert_eq!(Value::Int64(1).as_bytes(), None);
        assert_eq!(Value::Null.as_i64(), None);
        assert!(Value::Null.is_null());
        assert!(!Value::Int64(0).is_null() && !Value::from("").is_null());
    }

    #[test]
    fn registration_says_whether_the_engine_has_the_abi() {
        let conn = Connection::open_in_memory().unwrap();
        let signature = ScalarFunctionSignature::exact(&["Int64"], "Int64");
        let state = Arc::new(());
        let held = Arc::clone(&state);
        let registered = conn.register_row_function("rs_unit_abi", signature, move |args| {
            let _ = &held;
            Ok(args[0].clone())
        });
        let dropped = drop_scalar_function("rs_unit_abi");
        assert_eq!(
            Arc::strong_count(&state),
            1,
            "the state went with the dropped function, or with the refused registration"
        );
        if cfg!(has_scalar_function_abi) {
            registered.unwrap();
            dropped.unwrap();
        } else {
            for result in [registered, dropped] {
                let err = result.unwrap_err();
                assert!(matches!(err, Error::ScalarFunctionsUnavailable), "{err}");
                assert!(
                    err.to_string()
                        .contains("needs chdb-core v26.11.2-rc.3 or later"),
                    "{err}"
                );
            }
        }
    }

    #[test]
    fn flags_are_off_unless_asked_for() {
        let signature = ScalarFunctionSignature::exact(&["Int64"], "Int64");
        assert!(
            !signature.volatile && !signature.special_null_handling && !signature.binary_strings
        );
        let signature = signature
            .with_volatile(true)
            .with_special_null_handling(true)
            .with_binary_strings(true);
        assert!(signature.volatile && signature.special_null_handling && signature.binary_strings);
    }

    #[cfg(has_scalar_function_abi)]
    #[test]
    fn each_option_sets_its_own_flag_bit() {
        // The values chdb.h gives chdb_scalar_function_flag.
        let signature = ScalarFunctionSignature::exact(&["Int64"], "Int64");
        assert_eq!(signature.flags(), 0);
        assert_eq!(signature.clone().with_volatile(true).flags(), 1 << 0);
        assert_eq!(
            signature.clone().with_special_null_handling(true).flags(),
            1 << 1
        );
        assert_eq!(signature.clone().with_binary_strings(true).flags(), 1 << 2);
        let every = signature
            .with_volatile(true)
            .with_special_null_handling(true)
            .with_binary_strings(true);
        assert_eq!(every.flags(), 0b111);
        assert_eq!(
            every.with_special_null_handling(false).flags(),
            0b101,
            "an option can be turned off again"
        );
    }

    #[test]
    fn a_signature_keeps_its_types_as_written() {
        // chDB, not the binding, reads them, Nullable and LowCardinality included.
        let signature = ScalarFunctionSignature::exact(
            &["Int64", "Array(Nullable(String))"],
            "LowCardinality(String)",
        );
        assert_eq!(
            signature.argument_types,
            ["Int64", "Array(Nullable(String))"]
        );
        assert_eq!(signature.return_type, "LowCardinality(String)");
        assert!(ScalarFunctionSignature::exact(&[], "UInt64")
            .argument_types
            .is_empty());
        assert_ne!(
            signature.clone(),
            signature.with_volatile(true),
            "the options are part of a signature"
        );
    }
}
