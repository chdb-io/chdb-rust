//! Scalar functions written in Rust and called from SQL: one per row with
//! `Value`s, and one per batch with Arrow arrays.

use std::sync::Arc;

use chdb_rust::arrow::array::{ArrayRef, AsArray, RecordBatch};
use chdb_rust::arrow::datatypes::Int64Type;
use chdb_rust::connection::Connection;
use chdb_rust::format::OutputFormat;
use chdb_rust::scalar_function::{
    drop_scalar_function, ScalarFunctionSignature, VArrowScalar, Value,
};

/// scale(Int64) -> Int64, multiplying by the factor it was registered with.
struct Scale;

impl VArrowScalar for Scale {
    type State = i64;

    fn invoke(factor: &i64, input: RecordBatch) -> Result<ArrayRef, Box<dyn std::error::Error>> {
        let values = input.column(0).as_primitive::<Int64Type>();
        Ok(Arc::new(values.unary::<_, Int64Type>(|v| v * factor)))
    }

    fn signature() -> ScalarFunctionSignature {
        ScalarFunctionSignature::exact(&["Int64"], "Int64")
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let conn = Connection::open_in_memory()?;

    // Called once per row. A row with a NULL argument yields NULL without a call.
    conn.register_row_function(
        "plus_one",
        ScalarFunctionSignature::exact(&["Int64"], "Int64"),
        |args| {
            Ok(Value::from(
                args[0].as_i64().ok_or("expected an Int64")? + 1,
            ))
        },
    )?;
    // Called once per block of rows, from several engine threads at once.
    conn.register_scalar_function_with_state::<Scale>("scale", 10)?;

    // numbers() is UInt64, which does not convert to Int64 without loss.
    let result = conn.query(
        "SELECT number, plus_one(scale(toInt64(number))) FROM numbers(3)",
        OutputFormat::CSV,
    )?;
    print!("{}", result.data_utf8_lossy());

    // Special NULL handling hands the NULLs to the function instead.
    conn.register_row_function(
        "describe_value",
        ScalarFunctionSignature::exact(&["String"], "String").with_special_null_handling(true),
        |args| {
            Ok(Value::from(match args[0].as_str() {
                Some(text) => format!("{} characters", text.chars().count()),
                None => "nothing".to_string(),
            }))
        },
    )?;
    let result = conn.query(
        "SELECT describe_value(if(number = 1, NULL, 'héllo')) FROM numbers(2)",
        OutputFormat::CSV,
    )?;
    print!("{}", result.data_utf8_lossy());

    // An error, or a panic, fails the query with its message; the connection
    // stays usable.
    conn.register_row_function(
        "checked_div",
        ScalarFunctionSignature::exact(&["Int64", "Int64"], "Int64"),
        |args| match (args[0].as_i64(), args[1].as_i64()) {
            (_, Some(0)) => Err("division by zero".into()),
            (Some(a), Some(b)) => Ok(Value::from(a / b)),
            _ => Err("expected two Int64 values".into()),
        },
    )?;
    if let Err(e) = conn.query("SELECT checked_div(7, 0)", OutputFormat::CSV) {
        println!("error: {e}");
    }

    // Functions belong to the process, not to the connection: dropping one
    // takes no connection.
    for name in ["plus_one", "scale", "describe_value", "checked_div"] {
        drop_scalar_function(name)?;
    }
    Ok(())
}
