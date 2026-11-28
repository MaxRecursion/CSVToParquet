use arrow_schema::{DataType, Field, Schema, TimeUnit};
use serde_json::Value;

use crate::Error;

pub(crate) fn parse(json: &str) -> Result<Schema, Error> {
    let value: Value = serde_json::from_str(json).map_err(Error::invalid)?;
    let map = value
        .as_object()
        .ok_or_else(|| Error::invalid("schema must be a name-to-type object"))?;
    if map.is_empty() {
        return Err(Error::invalid("schema must contain at least one column"));
    }
    let fields = map
        .iter()
        .map(|(name, ty)| {
            let text = ty
                .as_str()
                .ok_or_else(|| Error::invalid("expected a type name"))?;
            let data_type = parse_type(text)?;
            Ok(Field::new(name, data_type, true))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    Ok(Schema::new(fields))
}

fn parse_type(text: &str) -> Result<DataType, Error> {
    let normalized = text.trim().to_ascii_uppercase();
    Ok(match normalized.as_str() {
        "VARCHAR" | "TEXT" | "STRING" => DataType::Utf8,
        "BOOLEAN" | "BOOL" => DataType::Boolean,
        "INTEGER" | "INT" | "INT32" => DataType::Int32,
        "BIGINT" | "INT64" => DataType::Int64,
        "FLOAT" | "REAL" => DataType::Float32,
        "DOUBLE" => DataType::Float64,
        "DATE" => DataType::Date32,
        "TIMESTAMP" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => {
            DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
        }
        other => {
            let parts = other
                .strip_prefix("DECIMAL(")
                .and_then(|v| v.strip_suffix(')'))
                .and_then(|v| v.split_once(','));
            let Some((precision, scale)) = parts else {
                return Err(Error::invalid(format!(
                    "unsupported native column type: {text}"
                )));
            };
            let precision = precision.trim().parse::<u8>().map_err(Error::invalid)?;
            let scale = scale.trim().parse::<i8>().map_err(Error::invalid)?;
            if !(1..=38).contains(&precision) || !(0..=precision as i8).contains(&scale) {
                return Err(Error::invalid(
                    "DECIMAL requires precision 1..38 and scale 0..precision",
                ));
            }
            DataType::Decimal128(precision, scale)
        }
    })
}
