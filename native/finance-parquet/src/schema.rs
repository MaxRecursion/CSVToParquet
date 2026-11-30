//! Explicit `{ "column": "TYPE" }` schemas using DuckDB type names.

use std::collections::HashSet;

use arrow_schema::{DataType, Field, TimeUnit};
use serde_json::{Map, Value};

use crate::{Error, scalar::UTC};

pub(crate) fn parse(map: &Map<String, Value>) -> Result<Vec<Field>, Error> {
    if map.is_empty() {
        return Err(Error::options("the schema must name at least one column"));
    }
    let mut names = HashSet::new();
    map.iter()
        .map(|(name, ty)| {
            if name.is_empty() {
                return Err(Error::options("schema column names cannot be empty"));
            }
            if !names.insert(name.to_ascii_lowercase()) {
                return Err(Error::options(format!(
                    "schema column {name:?} is repeated (DuckDB column names are case-insensitive)"
                )));
            }
            let text = ty
                .as_str()
                .ok_or_else(|| Error::options(format!("schema column {name:?}: expected a type name string")))?;
            Ok(Field::new(name, parse_type(text).map_err(|e| Error::options(format!("schema column {name:?}: {e}")))?, true))
        })
        .collect()
}

fn parse_type(text: &str) -> Result<DataType, String> {
    let normalized = text.split_whitespace().collect::<Vec<_>>().join(" ").to_ascii_uppercase();
    Ok(match normalized.as_str() {
        "VARCHAR" | "TEXT" | "STRING" | "CHAR" | "BPCHAR" => DataType::Utf8,
        "BOOLEAN" | "BOOL" | "LOGICAL" => DataType::Boolean,
        "TINYINT" | "INT1" => DataType::Int8,
        "SMALLINT" | "INT2" | "SHORT" => DataType::Int16,
        "INTEGER" | "INT" | "INT4" | "INT32" | "SIGNED" => DataType::Int32,
        "BIGINT" | "INT8" | "INT64" | "LONG" => DataType::Int64,
        "FLOAT" | "REAL" | "FLOAT4" => DataType::Float32,
        "DOUBLE" | "FLOAT8" => DataType::Float64,
        "DATE" => DataType::Date32,
        "TIMESTAMP" | "DATETIME" | "TIMESTAMP_US" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "TIMESTAMP_NS" => DataType::Timestamp(TimeUnit::Nanosecond, None),
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())),
        "TIME" => DataType::Time64(TimeUnit::Microsecond),
        "DECIMAL" | "NUMERIC" => DataType::Decimal128(18, 3),
        other => {
            let inner = other
                .strip_prefix("DECIMAL(")
                .or_else(|| other.strip_prefix("NUMERIC("))
                .and_then(|v| v.strip_suffix(')'))
                .ok_or_else(|| format!("unsupported type {text:?}"))?;
            let (precision, scale) = inner.split_once(',').unwrap_or((inner, "0"));
            let precision = precision.trim().parse::<u8>().map_err(|_| format!("bad DECIMAL precision in {text:?}"))?;
            let scale = scale.trim().parse::<i8>().map_err(|_| format!("bad DECIMAL scale in {text:?}"))?;
            if !(1..=38).contains(&precision) || scale < 0 || scale as u8 > precision {
                return Err("DECIMAL needs precision 1-38 and scale 0-precision".into());
            }
            DataType::Decimal128(precision, scale)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn types() {
        assert_eq!(parse_type("decimal(18, 2)").unwrap(), DataType::Decimal128(18, 2));
        assert_eq!(parse_type("NUMERIC(10)").unwrap(), DataType::Decimal128(10, 0));
        assert_eq!(parse_type("decimal").unwrap(), DataType::Decimal128(18, 3));
        assert_eq!(parse_type("timestamp with  time zone").unwrap(), DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into())));
        assert!(parse_type("DECIMAL(39,2)").is_err());
        assert!(parse_type("DECIMAL(5,6)").is_err());
        assert!(parse_type("BLOB").is_err());
    }

    #[test]
    fn duplicate_names_differing_in_case() {
        let map: Map<String, Value> = serde_json::from_str(r#"{"Amount":"DOUBLE","amount":"DOUBLE"}"#).unwrap();
        assert!(parse(&map).is_err());
    }
}
