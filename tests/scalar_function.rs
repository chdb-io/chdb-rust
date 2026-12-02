//! Scalar functions written in Rust, run by the engine on its own threads.
//!
//! chDB's function registry belongs to the process, and the tests of this
//! binary share one, so every test registers names of its own and drops them
//! through a guard that also runs when the test fails.

use std::collections::HashSet;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::{Duration, Instant};

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow::datatypes::{DataType, Int64Type, TimeUnit};
use chdb_rust::arg::Arg;
use chdb_rust::connection::Connection;
use chdb_rust::error::Error;
use chdb_rust::format::OutputFormat;
use chdb_rust::scalar_function::{
    drop_scalar_function, ScalarFunctionSignature, VArrowScalar, Value,
};

/// Drops the functions it names when it goes out of scope.
struct Dropping(&'static [&'static str]);

impl Drop for Dropping {
    fn drop(&mut self) {
        for name in self.0 {
            let _ = drop_scalar_function(name);
        }
    }
}

/// Counts its own drops, to show when chDB destroys a function's state.
struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn open() -> Connection {
    Connection::open_in_memory().expect("open an in-memory connection")
}

fn sig(argument_types: &[&str], return_type: &str) -> ScalarFunctionSignature {
    ScalarFunctionSignature::exact(argument_types, return_type)
}

fn csv(conn: &Connection, sql: &str) -> String {
    conn.query(sql, OutputFormat::CSV)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .data_utf8_lossy()
        .into_owned()
}

fn query_error(conn: &Connection, sql: &str) -> String {
    match conn.query(sql, OutputFormat::CSV) {
        Ok(result) => panic!("{sql} succeeded with {:?}", result.data_utf8_lossy()),
        Err(e) => e.to_string(),
    }
}

fn int64(value: &Value) -> Result<i64, Box<dyn std::error::Error>> {
    value
        .as_i64()
        .ok_or_else(|| format!("expected an integer, got {value:?}").into())
}

static PLUS_ONE_CALLS: AtomicUsize = AtomicUsize::new(0);

/// plus_one(Int64) -> Int64, counting its calls.
struct PlusOne;

impl VArrowScalar for PlusOne {
    type State = ();

    fn invoke(_: &(), input: RecordBatch) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        PLUS_ONE_CALLS.fetch_add(1, Ordering::SeqCst);
        let x = input.column(0).as_primitive::<Int64Type>();
        Ok(Arc::new(x.unary::<_, Int64Type>(|v| v + 1)))
    }

    fn signature() -> ScalarFunctionSignature {
        sig(&["Int64"], "Int64")
    }
}

#[test]
fn an_arrow_function_is_called_once_per_block() {
    let _drop = Dropping(&["rs_plus_one"]);
    let conn = open();
    conn.register_scalar_function::<PlusOne>("rs_plus_one")
        .unwrap();

    assert_eq!(csv(&conn, "SELECT rs_plus_one(41)"), "42\n");
    assert_eq!(
        csv(&conn, "SELECT rs_plus_one(toInt64(number)) FROM numbers(3)"),
        "1\n2\n3\n"
    );
    assert_eq!(
        csv(&conn, "SELECT toTypeName(rs_plus_one(1))"),
        "\"Int64\"\n"
    );

    let before = PLUS_ONE_CALLS.load(Ordering::SeqCst);
    assert_eq!(
        csv(
            &conn,
            "SELECT sum(rs_plus_one(toInt64(number))) FROM numbers(200000)"
        ),
        "20000100000\n"
    );
    let calls = PLUS_ONE_CALLS.load(Ordering::SeqCst) - before;
    assert!(
        (2..1000).contains(&calls),
        "{calls} calls for 200000 rows: want a few, one per block"
    );
}

/// A greeting shared by every call of `greet`.
struct Greeting {
    prefix: String,
    _drops: DropCounter,
}

/// greet(String) -> String, with its greeting as state.
struct Greet;

impl VArrowScalar for Greet {
    type State = Greeting;

    fn invoke(
        state: &Greeting,
        input: RecordBatch,
    ) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        let names = input.column(0).as_string::<i32>();
        let greeted: StringArray = names
            .iter()
            .map(|name| name.map(|name| format!("{} {name}", state.prefix)))
            .collect();
        Ok(Arc::new(greeted))
    }

    fn signature() -> ScalarFunctionSignature {
        sig(&["String"], "String")
    }
}

#[test]
fn a_dropped_function_drops_its_state_once_and_frees_its_name() {
    let _drop = Dropping(&["rs_greet"]);
    let conn = open();
    let drops = Arc::new(AtomicUsize::new(0));
    let greeting = |prefix: &str| Greeting {
        prefix: prefix.to_string(),
        _drops: DropCounter(drops.clone()),
    };

    conn.register_scalar_function_with_state::<Greet>("rs_greet", greeting("Hello"))
        .unwrap();
    assert_eq!(csv(&conn, "SELECT rs_greet('chDB')"), "\"Hello chDB\"\n");
    assert_eq!(
        drops.load(Ordering::SeqCst),
        0,
        "a registered function keeps its state"
    );

    drop_scalar_function("rs_greet").unwrap();
    assert_eq!(
        drops.load(Ordering::SeqCst),
        1,
        "an unused function's state is dropped within the drop"
    );
    let err = query_error(&conn, "SELECT rs_greet('chDB')");
    assert!(err.contains("UNKNOWN_FUNCTION"), "{err}");

    let err = drop_scalar_function("rs_greet").unwrap_err();
    assert!(err.to_string().contains("is not registered"), "{err}");
    assert_eq!(
        drops.load(Ordering::SeqCst),
        1,
        "a failed drop drops nothing"
    );

    // The name is free again.
    conn.register_scalar_function_with_state::<Greet>("rs_greet", greeting("Bye"))
        .unwrap();
    assert_eq!(csv(&conn, "SELECT rs_greet('chDB')"), "\"Bye chDB\"\n");
    drop_scalar_function("rs_greet").unwrap();
    assert_eq!(drops.load(Ordering::SeqCst), 2);
}

#[test]
fn a_query_already_using_a_dropped_function_finishes_with_it() {
    let _drop = Dropping(&["rs_held"]);
    let mut conn = open();
    let drops = Arc::new(AtomicUsize::new(0));
    let state = DropCounter(drops.clone());
    conn.register_row_function("rs_held", sig(&["Int64"], "Int64"), move |args| {
        let _ = &state;
        Ok(args[0].clone())
    })
    .unwrap();

    let mut stream = conn
        .query_stream_arrow(
            "SELECT rs_held(toInt64(number)) FROM numbers(1000000) SETTINGS max_block_size = 1000",
        )
        .unwrap();
    let mut rows = stream
        .next_batch()
        .unwrap()
        .expect("a first batch")
        .num_rows();
    drop_scalar_function("rs_held").unwrap();
    assert_eq!(
        drops.load(Ordering::SeqCst),
        0,
        "the running query still uses it"
    );
    while let Some(batch) = stream.next_batch().unwrap() {
        rows += batch.num_rows();
    }
    assert_eq!(rows, 1_000_000);
    drop(stream);

    // chDB destroys the state once nothing uses it, on a thread of its choosing.
    let deadline = Instant::now() + Duration::from_secs(10);
    while drops.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    let err = query_error(&conn, "SELECT rs_held(1)");
    assert!(err.contains("UNKNOWN_FUNCTION"), "{err}");
}

#[test]
fn a_row_function_receives_each_type_as_its_value() {
    let _drop = Dropping(&["rs_capture"]);
    let conn = open();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let captured = seen.clone();
    conn.register_row_function(
        "rs_capture",
        sig(
            &[
                "Int32",
                "Int64",
                "UInt64",
                "Float64",
                "Bool",
                "String",
                "Date",
                "DateTime('UTC')",
                "DateTime64(3, 'UTC')",
                "Decimal(18, 2)",
                "UUID",
                "FixedString(2)",
                "IPv4",
                "Array(Int64)",
                "Tuple(a UInt8, b String)",
                "Map(String, Float64)",
                "Enum8('x' = 1)",
                "Int128",
            ],
            "UInt8",
        ),
        move |args| {
            captured.lock().unwrap().push(args.to_vec());
            Ok(Value::UInt8(1))
        },
    )
    .unwrap();

    let sql = "SELECT rs_capture(toInt32(-3), toInt64(-4), toUInt64(18446744073709551615), \
               toFloat64(2.5), true, 'héllo', toDate('2024-02-29'), \
               toDateTime('2024-01-02 03:04:05', 'UTC'), \
               toDateTime64('2024-01-02 03:04:05.678', 3, 'UTC'), toDecimal64('-12.34', 2), \
               toUUID('123e4567-e89b-12d3-a456-426614174000'), toFixedString('ab', 2), \
               toIPv4('1.2.3.4'), [1, 2], (7, 'z'), map('k', 1.5), \
               CAST('x', 'Enum8(\\'x\\' = 1)'), toInt128(-5))";
    assert_eq!(csv(&conn, sql), "1\n");

    let utc: Option<Arc<str>> = Some("UTC".into());
    assert_eq!(
        *seen.lock().unwrap(),
        [vec![
            Value::Int32(-3),
            Value::Int64(-4),
            Value::UInt64(u64::MAX),
            Value::Float64(2.5),
            Value::Bool(true),
            Value::from("héllo"),
            Value::Date(19782),
            Value::Timestamp {
                value: 1_704_164_645,
                unit: TimeUnit::Second,
                timezone: utc.clone(),
            },
            Value::Timestamp {
                value: 1_704_164_645_678,
                unit: TimeUnit::Millisecond,
                timezone: utc,
            },
            Value::from("-12.34"),
            Value::from("123e4567-e89b-12d3-a456-426614174000"),
            Value::Bytes(b"ab".to_vec()),
            Value::UInt32(0x0102_0304),
            Value::Array(vec![Value::Int64(1), Value::Int64(2)]),
            Value::Tuple(vec![Value::UInt8(7), Value::from("z")]),
            Value::Map(vec![(Value::from("k"), Value::Float64(1.5))]),
            Value::from("x"),
            Value::from("-5"),
        ]]
    );
}

#[test]
fn arguments_must_convert_to_the_declared_type_without_loss() {
    let _drop = Dropping(&["rs_identity"]);
    let conn = open();
    conn.register_row_function("rs_identity", sig(&["Int64"], "Int64"), |args| {
        Ok(args[0].clone())
    })
    .unwrap();

    // An Int32 widens to the declared Int64, and arrives converted.
    assert_eq!(csv(&conn, "SELECT rs_identity(toInt32(-5))"), "-5\n");
    // numbers() is UInt64, which does not fit an Int64 without loss.
    let err = query_error(&conn, "SELECT rs_identity(number) FROM numbers(1)");
    assert!(
        err.contains("does not convert to the declared Int64"),
        "{err}"
    );
    assert_eq!(
        csv(&conn, "SELECT rs_identity(toInt64(number)) FROM numbers(1)"),
        "0\n"
    );
    let err = query_error(&conn, "SELECT rs_identity('x')");
    assert!(
        err.contains("does not convert to the declared Int64"),
        "{err}"
    );
    let err = query_error(&conn, "SELECT rs_identity(1, 2)");
    assert!(err.contains("NUMBER_OF_ARGUMENTS_DOESNT_MATCH"), "{err}");
}

#[test]
fn results_convert_to_the_declared_return_type() {
    let _drop = Dropping(&[
        "rs_decimal",
        "rs_add_hour",
        "rs_next_day",
        "rs_narrow",
        "rs_max_u64",
        "rs_half",
        "rs_negate",
    ]);
    let conn = open();

    // A string parses as the declared Decimal.
    conn.register_row_function("rs_decimal", sig(&["String"], "Decimal(10, 2)"), |args| {
        Ok(args[0].clone())
    })
    .unwrap();
    assert_eq!(
        csv(
            &conn,
            "SELECT rs_decimal('12.34'), toTypeName(rs_decimal('1'))"
        ),
        "12.34,\"Decimal(10, 2)\"\n"
    );

    conn.register_row_function(
        "rs_add_hour",
        sig(&["DateTime64(3, 'UTC')"], "DateTime64(3, 'UTC')"),
        |args| match &args[0] {
            Value::Timestamp {
                value,
                unit,
                timezone,
            } => Ok(Value::Timestamp {
                value: value + 3_600_000,
                unit: *unit,
                timezone: timezone.clone(),
            }),
            other => Err(format!("expected a Timestamp, got {other:?}").into()),
        },
    )
    .unwrap();
    assert_eq!(
        csv(
            &conn,
            "SELECT rs_add_hour(toDateTime64('2024-01-02 03:04:05.678', 3, 'UTC'))"
        ),
        "\"2024-01-02 04:04:05.678\"\n"
    );

    conn.register_row_function("rs_next_day", sig(&["Date"], "Date"), |args| {
        match args[0] {
            Value::Date(days) => Ok(Value::Date(days + 1)),
            ref other => Err(format!("expected a Date, got {other:?}").into()),
        }
    })
    .unwrap();
    assert_eq!(
        csv(
            &conn,
            "SELECT rs_next_day(toDate('2024-02-28')), rs_next_day(toDate('2024-02-29'))"
        ),
        "\"2024-02-29\",\"2024-03-01\"\n"
    );

    // An Int64 result narrows to the declared UInt8, and one that does not fit fails.
    conn.register_row_function("rs_narrow", sig(&["Int64"], "UInt8"), |args| {
        Ok(Value::from(int64(&args[0])? * 100))
    })
    .unwrap();
    assert_eq!(
        csv(&conn, "SELECT rs_narrow(2), toTypeName(rs_narrow(2))"),
        "200,\"UInt8\"\n"
    );
    let err = query_error(&conn, "SELECT rs_narrow(3)");
    assert!(
        err.contains("while converting the result of Scalar function 'rs_narrow'"),
        "{err}"
    );

    conn.register_row_function("rs_max_u64", sig(&[], "UInt64"), |_| {
        Ok(Value::UInt64(u64::MAX))
    })
    .unwrap();
    assert_eq!(csv(&conn, "SELECT rs_max_u64()"), "18446744073709551615\n");

    conn.register_row_function("rs_half", sig(&["Int32"], "Float64"), |args| {
        Ok(Value::from(
            args[0].as_f64().ok_or("expected a number")? / 2.0,
        ))
    })
    .unwrap();
    assert_eq!(csv(&conn, "SELECT rs_half(toInt32(3))"), "1.5\n");

    conn.register_row_function("rs_negate", sig(&["Bool"], "Bool"), |args| {
        Ok(Value::from(!args[0].as_bool().ok_or("expected a Bool")?))
    })
    .unwrap();
    assert_eq!(
        csv(&conn, "SELECT rs_negate(true), rs_negate(false)"),
        "false,true\n"
    );
}

#[test]
fn a_row_function_can_return_null() {
    let _drop = Dropping(&["rs_odd_or_null", "rs_always_null", "rs_null_for_int64"]);
    let conn = open();
    conn.register_row_function(
        "rs_odd_or_null",
        sig(&["Int64"], "Nullable(Int64)"),
        |args| {
            let x = int64(&args[0])?;
            Ok(if x % 2 == 1 {
                Value::from(x)
            } else {
                Value::Null
            })
        },
    )
    .unwrap();
    assert_eq!(
        csv(
            &conn,
            "SELECT rs_odd_or_null(toInt64(number)), toTypeName(rs_odd_or_null(1)) FROM numbers(4)"
        ),
        "\\N,\"Nullable(Int64)\"\n1,\"Nullable(Int64)\"\n\
         \\N,\"Nullable(Int64)\"\n3,\"Nullable(Int64)\"\n"
    );

    // A batch of nothing but NULLs is an Arrow null array.
    conn.register_row_function(
        "rs_always_null",
        sig(&["Int64"], "Nullable(String)"),
        |_| Ok(Value::Null),
    )
    .unwrap();
    assert_eq!(
        csv(
            &conn,
            "SELECT rs_always_null(toInt64(number)) FROM numbers(2)"
        ),
        "\\N\n\\N\n"
    );

    // A NULL needs a Nullable return type.
    conn.register_row_function("rs_null_for_int64", sig(&["Int64"], "Int64"), |_| {
        Ok(Value::Null)
    })
    .unwrap();
    let err = query_error(&conn, "SELECT rs_null_for_int64(1)");
    assert!(
        err.contains("Cannot convert NULL to a non-nullable type"),
        "{err}"
    );
}

#[test]
fn rows_with_a_null_argument_skip_the_function_by_default() {
    let _drop = Dropping(&["rs_counting_plus_one"]);
    let conn = open();
    let rows = Arc::new(AtomicUsize::new(0));
    let nulls = Arc::new(AtomicUsize::new(0));
    let (seen_rows, seen_nulls) = (rows.clone(), nulls.clone());
    conn.register_row_function(
        "rs_counting_plus_one",
        sig(&["Int64"], "Int64"),
        move |args| {
            seen_rows.fetch_add(1, Ordering::SeqCst);
            if args[0].is_null() {
                seen_nulls.fetch_add(1, Ordering::SeqCst);
                return Ok(Value::Null);
            }
            Ok(Value::from(int64(&args[0])? + 1))
        },
    )
    .unwrap();

    assert_eq!(
        csv(
            &conn,
            "SELECT rs_counting_plus_one(if(number % 2 = 0, NULL, toInt64(number))) FROM numbers(4)"
        ),
        "\\N\n2\n\\N\n4\n"
    );
    assert_eq!(
        rows.load(Ordering::SeqCst),
        2,
        "only the rows without NULL ran"
    );
    assert_eq!(
        csv(
            &conn,
            "SELECT toTypeName(rs_counting_plus_one(toNullable(toInt64(1))))"
        ),
        "\"Nullable(Int64)\"\n"
    );
    let before = rows.load(Ordering::SeqCst);
    assert_eq!(csv(&conn, "SELECT rs_counting_plus_one(NULL)"), "\\N\n");
    assert_eq!(
        rows.load(Ordering::SeqCst),
        before,
        "a batch of NULLs only is not evaluated"
    );
    assert_eq!(
        nulls.load(Ordering::SeqCst),
        0,
        "no NULL reached the function"
    );
}

/// is_null(Int64) -> Bool over Arrow, with special NULL handling, counting the
/// NULLs it is handed.
struct ArrowIsNull;

impl VArrowScalar for ArrowIsNull {
    type State = Arc<AtomicUsize>;

    fn invoke(
        nulls: &Self::State,
        input: RecordBatch,
    ) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        let column = input.column(0);
        nulls.fetch_add(column.null_count(), Ordering::SeqCst);
        let is_null: BooleanArray = (0..column.len()).map(|i| Some(column.is_null(i))).collect();
        Ok(Arc::new(is_null))
    }

    fn signature() -> ScalarFunctionSignature {
        sig(&["Int64"], "Bool").with_special_null_handling(true)
    }
}

#[test]
fn special_null_handling_passes_nulls_and_keeps_the_type() {
    let _drop = Dropping(&["rs_is_null", "rs_arrow_is_null"]);
    let conn = open();
    conn.register_row_function(
        "rs_is_null",
        sig(&["String"], "Bool").with_special_null_handling(true),
        |args| Ok(Value::from(args[0].is_null())),
    )
    .unwrap();
    assert_eq!(
        csv(
            &conn,
            "SELECT rs_is_null(if(number = 1, NULL, 'a')), toTypeName(rs_is_null(toNullable('a'))) \
             FROM numbers(3)"
        ),
        "false,\"Bool\"\ntrue,\"Bool\"\nfalse,\"Bool\"\n"
    );
    assert_eq!(csv(&conn, "SELECT rs_is_null(NULL)"), "true\n");

    let nulls = Arc::new(AtomicUsize::new(0));
    conn.register_scalar_function_with_state::<ArrowIsNull>("rs_arrow_is_null", nulls.clone())
        .unwrap();
    assert_eq!(
        csv(
            &conn,
            "SELECT rs_arrow_is_null(if(number = 1, NULL, toInt64(number))) FROM numbers(3)"
        ),
        "false\ntrue\nfalse\n"
    );
    assert_eq!(
        nulls.load(Ordering::SeqCst),
        1,
        "the NULL arrived as an Arrow null"
    );
}

/// byte_length(String) -> UInt64 over Arrow, checking that binary strings
/// arrive as Arrow binary.
struct ByteLength;

impl VArrowScalar for ByteLength {
    type State = ();

    fn invoke(_: &(), input: RecordBatch) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        let column = input.column(0);
        if column.data_type() != &DataType::Binary {
            return Err(format!("expected Arrow binary, got {}", column.data_type()).into());
        }
        let lengths: UInt64Array = column
            .as_binary::<i32>()
            .iter()
            .map(|bytes| bytes.map(|bytes| bytes.len() as u64))
            .collect();
        Ok(Arc::new(lengths))
    }

    fn signature() -> ScalarFunctionSignature {
        sig(&["String"], "UInt64").with_binary_strings(true)
    }
}

#[test]
fn binary_strings_arrive_as_bytes_and_text_must_be_utf8() {
    let _drop = Dropping(&["rs_char_count", "rs_byte_count", "rs_arrow_byte_count"]);
    let conn = open();
    conn.register_row_function("rs_char_count", sig(&["String"], "UInt64"), |args| {
        let text = args[0].as_str().ok_or("expected text")?;
        Ok(Value::from(text.chars().count() as u64))
    })
    .unwrap();
    assert_eq!(csv(&conn, "SELECT rs_char_count('héllo')"), "5\n");
    let err = query_error(&conn, "SELECT rs_char_count(unhex('FF'))");
    assert!(err.contains("not valid UTF-8"), "{err}");

    conn.register_row_function(
        "rs_byte_count",
        sig(&["String"], "UInt64").with_binary_strings(true),
        |args| match &args[0] {
            Value::Bytes(bytes) => Ok(Value::from(bytes.len() as u64)),
            other => Err(format!("expected Bytes, got {other:?}").into()),
        },
    )
    .unwrap();
    assert_eq!(
        csv(
            &conn,
            "SELECT rs_byte_count(unhex('FF00FF')), rs_byte_count('héllo')"
        ),
        "3,6\n"
    );

    conn.register_scalar_function::<ByteLength>("rs_arrow_byte_count")
        .unwrap();
    assert_eq!(
        csv(&conn, "SELECT rs_arrow_byte_count(unhex('FF00FF'))"),
        "3\n"
    );
}

/// batch_rows() -> UInt64: every row gets the size of the batch it was
/// computed in.
struct BatchRows;

impl VArrowScalar for BatchRows {
    type State = ();

    fn invoke(_: &(), input: RecordBatch) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        if input.num_columns() != 0 {
            return Err("expected no argument columns".into());
        }
        let rows = input.num_rows();
        Ok(Arc::new(UInt64Array::from(vec![rows as u64; rows])))
    }

    fn signature() -> ScalarFunctionSignature {
        sig(&[], "UInt64")
    }
}

/// [`BatchRows`], volatile.
struct VolatileBatchRows;

impl VArrowScalar for VolatileBatchRows {
    type State = ();

    fn invoke(state: &(), input: RecordBatch) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        BatchRows::invoke(state, input)
    }

    fn signature() -> ScalarFunctionSignature {
        BatchRows::signature().with_volatile(true)
    }
}

#[test]
fn only_a_volatile_function_runs_for_every_row() {
    let _drop = Dropping(&[
        "rs_batch_rows",
        "rs_batch_rows_volatile",
        "rs_next",
        "rs_next_volatile",
    ]);
    let conn = open();

    // Without arguments, a deterministic call is folded into one value
    // computed on a batch of one row; a volatile one gets the query's rows.
    conn.register_scalar_function::<BatchRows>("rs_batch_rows")
        .unwrap();
    conn.register_scalar_function::<VolatileBatchRows>("rs_batch_rows_volatile")
        .unwrap();
    assert_eq!(
        csv(
            &conn,
            "SELECT rs_batch_rows(), rs_batch_rows_volatile() FROM numbers(3)"
        ),
        "1,3\n1,3\n1,3\n"
    );

    let counter = Arc::new(AtomicI64::new(0));
    for (name, volatile) in [("rs_next", false), ("rs_next_volatile", true)] {
        let counter = counter.clone();
        conn.register_row_function(name, sig(&[], "Int64").with_volatile(volatile), move |_| {
            Ok(Value::from(counter.fetch_add(1, Ordering::SeqCst)))
        })
        .unwrap();
    }
    assert_eq!(
        csv(
            &conn,
            "SELECT count(DISTINCT rs_next()), count(DISTINCT rs_next_volatile()) FROM numbers(5)"
        ),
        "1,5\n"
    );
}

/// Panics in the middle of a batch.
struct Panics;

impl VArrowScalar for Panics {
    type State = ();

    fn invoke(_: &(), _: RecordBatch) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        panic!("arrow kaboom")
    }

    fn signature() -> ScalarFunctionSignature {
        sig(&["Int64"], "Int64")
    }
}

/// Returns one value more than its batch has rows.
struct OneTooMany;

impl VArrowScalar for OneTooMany {
    type State = ();

    fn invoke(_: &(), input: RecordBatch) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        Ok(Arc::new(Int64Array::from(vec![0; input.num_rows() + 1])))
    }

    fn signature() -> ScalarFunctionSignature {
        sig(&["Int64"], "Int64")
    }
}

#[test]
fn errors_and_panics_fail_the_query_with_their_message() {
    let _drop = Dropping(&[
        "rs_fail_on_zero",
        "rs_panic",
        "rs_arrow_panic",
        "rs_one_too_many",
        "rs_nested",
        "rs_nul",
        "rs_parse",
    ]);
    let conn = open();

    conn.register_row_function(
        "rs_fail_on_zero",
        sig(&["Int64"], "Int64"),
        |args| match int64(&args[0])? {
            0 => Err("zero is not allowed".into()),
            _ => Ok(args[0].clone()),
        },
    )
    .unwrap();
    let err = query_error(
        &conn,
        "SELECT rs_fail_on_zero(toInt64(number)) FROM numbers(2)",
    );
    assert!(
        err.contains("zero is not allowed") && err.contains("UDF_EXECUTION_FAILED"),
        "{err}"
    );
    // Short-circuit evaluation hands the function only the rows its branch takes.
    assert_eq!(
        csv(
            &conn,
            "SELECT if(number > 0, rs_fail_on_zero(toInt64(number)), -1) FROM numbers(2)"
        ),
        "-1\n1\n"
    );

    conn.register_row_function("rs_panic", sig(&["Int64"], "Int64"), |_| panic!("kaboom"))
        .unwrap();
    let err = query_error(&conn, "SELECT rs_panic(1)");
    assert!(err.contains("panicked: kaboom"), "{err}");
    conn.register_scalar_function::<Panics>("rs_arrow_panic")
        .unwrap();
    let err = query_error(
        &conn,
        "SELECT rs_arrow_panic(toInt64(number)) FROM numbers(10)",
    );
    assert!(err.contains("panicked: arrow kaboom"), "{err}");
    // The process and the connection outlive the panics, and so do the functions.
    assert_eq!(csv(&conn, "SELECT 1"), "1\n");
    assert_eq!(csv(&conn, "SELECT rs_fail_on_zero(5)"), "5\n");

    conn.register_scalar_function::<OneTooMany>("rs_one_too_many")
        .unwrap();
    let err = query_error(&conn, "SELECT rs_one_too_many(1)");
    assert!(
        err.contains("returned 2 values for a batch of 1 rows"),
        "{err}"
    );

    conn.register_row_function("rs_nested", sig(&["Int64"], "Array(Int64)"), |args| {
        Ok(Value::Array(vec![args[0].clone()]))
    })
    .unwrap();
    let err = query_error(&conn, "SELECT rs_nested(1)");
    assert!(
        err.contains("implement VArrowScalar to return nested values"),
        "{err}"
    );

    conn.register_row_function("rs_nul", sig(&["Int64"], "Int64"), |_| {
        Err("before\0after".into())
    })
    .unwrap();
    let err = query_error(&conn, "SELECT rs_nul(1)");
    assert!(err.contains("before\\0after"), "{err}");

    // `?` works on any error, and its message reaches the query.
    conn.register_row_function("rs_parse", sig(&["String"], "Int64"), |args| {
        let n: i64 = args[0].as_str().ok_or("expected text")?.parse()?;
        Ok(Value::from(n))
    })
    .unwrap();
    assert_eq!(csv(&conn, "SELECT rs_parse('17')"), "17\n");
    let err = query_error(&conn, "SELECT rs_parse('x')");
    assert!(err.contains("invalid digit found in string"), "{err}");
}

#[test]
fn a_taken_name_or_a_bad_type_fails_registration_and_drops_the_state() {
    let _drop = Dropping(&["rs_taken", "rs_bad_argument", "rs_bad_return"]);
    let conn = open();
    let drops = Arc::new(AtomicUsize::new(0));
    let register = |name: &str, signature: ScalarFunctionSignature| {
        let state = DropCounter(drops.clone());
        conn.register_row_function(name, signature, move |args| {
            let _ = &state;
            Ok(args[0].clone())
        })
    };

    for (name, signature, fragment) in [
        (
            "plus",
            sig(&["Int64"], "Int64"),
            "a built-in function with that name already exists",
        ),
        // Case-insensitive built-ins are taken in any case.
        (
            "LOWER",
            sig(&["Int64"], "Int64"),
            "a built-in function with that name already exists",
        ),
        (
            "sum",
            sig(&["Int64"], "Int64"),
            "an aggregate function with that name already exists",
        ),
        ("rs_bad_argument", sig(&["NotAType"], "Int64"), "NotAType"),
        (
            "rs_bad_return",
            sig(&["Int64"], "AggregateFunction(sum, UInt64)"),
            "has no Arrow form",
        ),
    ] {
        let err = register(name, signature).unwrap_err();
        assert!(
            matches!(err, Error::QueryError(_)) && err.to_string().contains(fragment),
            "{name}: {err}"
        );
    }
    assert_eq!(
        drops.load(Ordering::SeqCst),
        5,
        "each failed registration dropped its state"
    );

    register("rs_taken", sig(&["Int64"], "Int64")).unwrap();
    let err = register("rs_taken", sig(&["Int64"], "Int64")).unwrap_err();
    assert!(err.to_string().contains("is already registered"), "{err}");
    assert_eq!(
        drops.load(Ordering::SeqCst),
        6,
        "only the refused one was dropped"
    );

    // A NUL byte cannot cross into C anywhere in the registration, and the
    // binding refuses it before chDB is called.
    for (name, signature) in [
        ("rs\0nul", sig(&["Int64"], "Int64")),
        ("rs_nul_argument", sig(&["Int64", "Str\0ing"], "Int64")),
        ("rs_nul_return", sig(&["Int64"], "Int64\0")),
    ] {
        let err = register(name, signature).unwrap_err();
        assert!(matches!(err, Error::Nul(_)), "{name:?}: {err}");
    }
    assert_eq!(drops.load(Ordering::SeqCst), 9);
}

#[test]
fn a_function_is_process_wide_and_outlives_its_connections() {
    let _drop = Dropping(&["rs_everywhere"]);
    let registering = open();
    registering
        .register_row_function("rs_everywhere", sig(&["Int64"], "Int64"), |args| {
            Ok(args[0].clone())
        })
        .unwrap();

    let other = open();
    assert_eq!(csv(&other, "SELECT rs_everywhere(7)"), "7\n");
    let one_shot = chdb_rust::execute(
        "SELECT rs_everywhere(8)",
        Some(&[Arg::OutputFormat(OutputFormat::CSV)]),
    )
    .unwrap();
    assert_eq!(one_shot.data_utf8_lossy(), "8\n");

    drop(registering);
    drop(other);
    let later = open();
    assert_eq!(csv(&later, "SELECT rs_everywhere(9)"), "9\n");
    drop(later);

    // Dropping takes no connection.
    drop_scalar_function("rs_everywhere").unwrap();
    let err = query_error(&open(), "SELECT rs_everywhere(9)");
    assert!(err.contains("UNKNOWN_FUNCTION"), "{err}");
}

/// plus_one(Int64) -> Int64, recording the threads that run it.
struct ThreadRecordingPlusOne;

impl VArrowScalar for ThreadRecordingPlusOne {
    type State = Arc<Mutex<HashSet<ThreadId>>>;

    fn invoke(
        threads: &Self::State,
        input: RecordBatch,
    ) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        threads.lock().unwrap().insert(thread::current().id());
        let x = input.column(0).as_primitive::<Int64Type>();
        Ok(Arc::new(x.unary::<_, Int64Type>(|v| v + 1)))
    }

    fn signature() -> ScalarFunctionSignature {
        PlusOne::signature()
    }
}

#[test]
fn a_function_runs_on_several_engine_threads_at_once() {
    let _drop = Dropping(&["rs_mt_plus_one"]);
    let conn = open();
    let threads = Arc::new(Mutex::new(HashSet::new()));
    conn.register_scalar_function_with_state::<ThreadRecordingPlusOne>(
        "rs_mt_plus_one",
        threads.clone(),
    )
    .unwrap();

    assert_eq!(
        csv(
            &conn,
            "SELECT sum(rs_mt_plus_one(toInt64(number))) FROM numbers(2000000) \
             SETTINGS max_threads = 8"
        ),
        "2000001000000\n"
    );
    assert_eq!(
        csv(
            &conn,
            "SELECT sum(rs_mt_plus_one(toInt64(number))) FROM numbers_mt(1000000) \
             SETTINGS max_threads = 8, max_block_size = 8192"
        ),
        "500000500000\n"
    );
    let threads = threads.lock().unwrap().len();
    assert!(threads > 1, "the calls ran on {threads} thread(s)");
}

#[test]
fn queries_from_several_host_threads_share_one_function() {
    let _drop = Dropping(&["rs_square"]);
    open()
        .register_row_function("rs_square", sig(&["Int64"], "Int64"), |args| {
            let x = int64(&args[0])?;
            Ok(Value::from(x * x))
        })
        .unwrap();

    let workers: Vec<_> = (1..=4_i64)
        .map(|i| {
            thread::spawn(move || {
                let n = 10_000 * i;
                let sql = format!(
                    "SELECT sum(rs_square(toInt64(number))) FROM numbers({n}) \
                     SETTINGS max_threads = 2"
                );
                (n, csv(&open(), &sql))
            })
        })
        .collect();
    for worker in workers {
        let (n, sum) = worker.join().unwrap();
        // The sum of the squares below n.
        assert_eq!(sum, format!("{}\n", (n - 1) * n * (2 * n - 1) / 6));
    }
}

#[test]
fn every_query_entry_point_runs_functions() {
    let _drop = Dropping(&["rs_double"]);
    let mut conn = open();
    conn.register_row_function("rs_double", sig(&["Int64"], "Int64"), |args| {
        Ok(Value::from(int64(&args[0])? * 2))
    })
    .unwrap();
    let sql = "SELECT rs_double(toInt64(number)) FROM numbers(3)";

    assert_eq!(csv(&conn, sql), "0\n2\n4\n");
    let bound = conn
        .query_with_params(
            "SELECT rs_double({x:Int64})",
            OutputFormat::CSV,
            [("x", 21_i64)],
        )
        .unwrap();
    assert_eq!(bound.data_utf8_lossy(), "42\n");

    let mut streamed = String::new();
    let mut stream = conn.query_stream(sql, OutputFormat::CSV).unwrap();
    while let Some(chunk) = stream.next_chunk().unwrap() {
        streamed.push_str(&chunk.data_utf8_lossy());
    }
    drop(stream);
    assert_eq!(streamed, "0\n2\n4\n");

    let doubled = |batch: RecordBatch| {
        batch
            .column(0)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec()
    };
    let whole: Vec<i64> = conn
        .query_arrow(sql)
        .unwrap()
        .flat_map(|batch| doubled(batch.unwrap()))
        .collect();
    assert_eq!(whole, [0, 2, 4]);
    let mut batches = Vec::new();
    let mut stream = conn.query_stream_arrow(sql).unwrap();
    while let Some(batch) = stream.next_batch().unwrap() {
        batches.extend(doubled(batch));
    }
    drop(stream);
    assert_eq!(batches, [0, 2, 4]);

    conn.query(
        "CREATE TABLE rs_doubled (v Int64) ENGINE = Memory",
        OutputFormat::CSV,
    )
    .unwrap();
    conn.query(
        "INSERT INTO rs_doubled SELECT rs_double(toInt64(number)) FROM numbers(3)",
        OutputFormat::CSV,
    )
    .unwrap();
    assert_eq!(csv(&conn, "SELECT sum(v) FROM rs_doubled"), "6\n");
    conn.query("DROP TABLE rs_doubled", OutputFormat::CSV)
        .unwrap();
}

/// echo(String) -> String: returns its input column as it is.
struct Echo;

impl VArrowScalar for Echo {
    type State = ();

    fn invoke(_: &(), input: RecordBatch) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        Ok(input.column(0).clone())
    }

    fn signature() -> ScalarFunctionSignature {
        sig(&["String"], "String")
    }
}

#[test]
fn an_arrow_function_may_return_a_column_of_its_input() {
    let _drop = Dropping(&["rs_echo"]);
    let conn = open();
    conn.register_scalar_function::<Echo>("rs_echo").unwrap();
    assert_eq!(csv(&conn, "SELECT rs_echo('héllo')"), "\"héllo\"\n");
    // The input's buffers outlive the call, until chDB releases the result.
    assert_eq!(
        csv(
            &conn,
            "SELECT sum(length(rs_echo(toString(number)))) FROM numbers_mt(1000000) \
             SETTINGS max_threads = 8"
        ),
        "5888890\n"
    );
}

#[test]
fn a_function_calling_back_into_chdb_is_refused_rather_than_left_to_hang() {
    // Declared before the guard, so that it is closed here after the functions
    // holding it are dropped: a function's state must not call into chDB as
    // it is dropped either.
    let lookup = Arc::new(Mutex::new(open()));
    let _drop = Dropping(&["rs_reenter_open", "rs_reenter_query", "rs_reenter_drop"]);
    let conn = open();

    conn.register_row_function("rs_reenter_open", sig(&["Int64"], "Int64"), |args| {
        chdb_rust::execute("SELECT 1", None)?;
        Ok(args[0].clone())
    })
    .unwrap();
    let err = query_error(&conn, "SELECT rs_reenter_open(1)");
    assert!(
        err.contains("chdb_connect was called from inside a scalar function"),
        "{err}"
    );

    let shared = lookup.clone();
    conn.register_row_function("rs_reenter_query", sig(&["Int64"], "Int64"), move |args| {
        shared
            .lock()
            .unwrap()
            .query("SELECT 1", OutputFormat::CSV)?;
        Ok(args[0].clone())
    })
    .unwrap();
    let err = query_error(
        &conn,
        "SELECT rs_reenter_query(toInt64(number)) FROM numbers(3)",
    );
    assert!(
        err.contains("chdb_query_n was called from inside a scalar function"),
        "{err}"
    );

    conn.register_row_function("rs_reenter_drop", sig(&["Int64"], "Int64"), |args| {
        drop_scalar_function("rs_reenter_open")?;
        Ok(args[0].clone())
    })
    .unwrap();
    let err = query_error(&conn, "SELECT rs_reenter_drop(1)");
    assert!(
        err.contains("chdb_drop_scalar_function was called from inside a scalar function"),
        "{err}"
    );

    // Outside a function, the same calls work.
    assert_eq!(
        lookup
            .lock()
            .unwrap()
            .query("SELECT 1", OutputFormat::CSV)
            .unwrap()
            .data_utf8_lossy(),
        "1\n"
    );
}
