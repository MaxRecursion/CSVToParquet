//! Explicit `{ "column": "TYPE" }` schemas using DuckDB type names.

use std::{collections::HashSet, sync::Arc};

use arrow_schema::{DataType, Field, TimeUnit};
use serde_json::{Map, Value};

use crate::{
    Error,
    json::{MAX_LEVEL, max_definition},
    scalar::UTC,
};

/// An expected schema for JSON: every key's type as the summaries name it, nested ones included. The names are checked
/// like an exact schema's; a type inference never gives (or nesting deeper than Parquet readers take) makes the whole
/// guess unusable: `None`, converted as if no schema were given.
pub(crate) fn parse_expected(map: &Map<String, Value>) -> Result<Option<Vec<Field>>, Error> {
    if map.is_empty() {
        return Err(Error::options("the schema must name at least one column"));
    }
    let mut names = HashSet::new();
    let mut fields = Vec::with_capacity(map.len());
    let mut usable = true;
    for (name, ty) in map {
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
        match summary_type(text) {
            Some(t) if max_definition(&t) <= MAX_LEVEL => fields.push(Field::new(name, t, true)),
            _ => usable = false,
        }
    }
    Ok(usable.then_some(fields))
}

/// A type exactly as a summary names it (`duckdb_name`): VARCHAR, DECIMAL(18,2), BIGINT[], STRUCT("a" BIGINT, "b"
/// VARCHAR[]), a quote in a field name doubled. `None` for anything else.
pub(crate) fn summary_type(text: &str) -> Option<DataType> {
    let mut p = TypeParser { s: text.as_bytes(), pos: 0, nesting: 0 };
    let t = p.parse()?;
    (p.pos == p.s.len()).then_some(t)
}

/// STRUCT and list levels a summary type may have: more never passes the level check anyway.
const TYPE_NESTING: usize = 300;

struct TypeParser<'a> {
    s: &'a [u8],
    pos: usize,
    nesting: usize,
}

impl TypeParser<'_> {
    fn take(&mut self, text: &str) -> bool {
        if self.s[self.pos..].starts_with(text.as_bytes()) {
            self.pos += text.len();
            true
        } else {
            false
        }
    }

    /// A number from 0 to 99 as `{}` formats one.
    fn int(&mut self) -> Option<u8> {
        let digits = self.s[self.pos..].iter().take_while(|b| b.is_ascii_digit()).count();
        if digits == 0 || digits > 2 || (digits == 2 && self.s[self.pos] == b'0') {
            return None;
        }
        let v = self.s[self.pos..self.pos + digits].iter().fold(0u8, |v, d| v * 10 + (d - b'0'));
        self.pos += digits;
        Some(v)
    }

    fn parse(&mut self) -> Option<DataType> {
        self.nesting += 1;
        let mut levels = 1;
        let mut t = if self.nesting > TYPE_NESTING {
            None
        } else if self.take("STRUCT(") {
            self.fields()
        } else if self.take("DECIMAL(") {
            let precision = self.int()?;
            let scale = if self.take(",") { self.int()? } else { return None };
            (self.take(")") && (1..=38).contains(&precision) && scale <= precision)
                .then_some(DataType::Decimal128(precision, scale as i8))
        } else {
            let word = self.s[self.pos..].iter().take_while(|&&b| b.is_ascii_uppercase() || b == b'_').count();
            let name = &self.s[self.pos..self.pos + word];
            self.pos += word;
            match name {
                b"VARCHAR" => Some(DataType::Utf8),
                b"BOOLEAN" => Some(DataType::Boolean),
                b"TINYINT" => Some(DataType::Int8),
                b"SMALLINT" => Some(DataType::Int16),
                b"INTEGER" => Some(DataType::Int32),
                b"BIGINT" => Some(DataType::Int64),
                b"FLOAT" => Some(DataType::Float32),
                b"DOUBLE" => Some(DataType::Float64),
                b"DATE" => Some(DataType::Date32),
                b"TIMESTAMP" => Some(DataType::Timestamp(TimeUnit::Microsecond, None)),
                b"TIMESTAMP_NS" => Some(DataType::Timestamp(TimeUnit::Nanosecond, None)),
                b"TIMESTAMPTZ" => Some(DataType::Timestamp(TimeUnit::Microsecond, Some(UTC.into()))),
                b"TIME" => Some(DataType::Time64(TimeUnit::Microsecond)),
                _ => None,
            }
        };
        while t.is_some() && self.take("[]") {
            levels += 1;
            self.nesting += 1;
            t = if self.nesting > TYPE_NESTING {
                None
            } else {
                Some(DataType::List(Arc::new(Field::new("item", t.take().expect("a type"), true))))
            };
        }
        self.nesting -= levels;
        t
    }

    /// The fields of a STRUCT, after its opening parenthesis.
    fn fields(&mut self) -> Option<DataType> {
        let mut fields = Vec::new();
        let mut lower = HashSet::new();
        loop {
            if !self.take("\"") {
                return None;
            }
            let mut name = Vec::new();
            loop {
                match self.s.get(self.pos)? {
                    b'"' if self.s.get(self.pos + 1) == Some(&b'"') => {
                        name.push(b'"');
                        self.pos += 2;
                    }
                    b'"' => {
                        self.pos += 1;
                        break;
                    }
                    &b => {
                        name.push(b);
                        self.pos += 1;
                    }
                }
            }
            // whole characters: the text is UTF-8 and a name ends at an ASCII quote
            let name = String::from_utf8(name).ok()?;
            // inference never gives an empty key, or two that differ only in case
            if name.is_empty() || !lower.insert(name.to_ascii_lowercase()) || !self.take(" ") {
                return None;
            }
            fields.push(Field::new(name, self.parse()?, true));
            if !self.take(", ") {
                break;
            }
        }
        self.take(")").then(|| DataType::Struct(fields.into()))
    }
}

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
    fn summary_types_round_trip() {
        use crate::scalar::duckdb_name;
        for text in [
            "VARCHAR",
            "DECIMAL(18,2)",
            "DECIMAL(38,0)",
            "TIMESTAMPTZ",
            "TIMESTAMP_NS",
            "TIME",
            "BIGINT[][]",
            "STRUCT(\"a\" BIGINT, \"tags\" VARCHAR[])",
            "STRUCT(\"q\"\"k\" STRUCT(\"x, y\" DATE)[], \"é\" BOOLEAN)[]",
        ] {
            assert_eq!(duckdb_name(&summary_type(text).unwrap()), text);
        }
        for bad in [
            "",
            "varchar",
            "DECIMAL(18, 2)",
            "DECIMAL(039,2)",
            "DECIMAL(39,2)",
            "DECIMAL(5,6)",
            "BIGINT[",
            "STRUCT()",
            "STRUCT(\"\" BIGINT)",
            "STRUCT(\"a\" BIGINT, \"A\" BIGINT)",
            "STRUCT(\"a\" BIGINT,\"b\" BIGINT)",
            "STRUCT(\"a\" BIGINT",
            "TIMESTAMP WITH TIME ZONE",
            "BLOB",
        ] {
            assert!(summary_type(bad).is_none(), "{bad}");
        }
        assert!(summary_type(&format!("BIGINT{}", "[]".repeat(400))).is_none());
        assert!(summary_type(&format!("{}BIGINT{}", "STRUCT(\"a\" ".repeat(400), ")".repeat(400))).is_none());
        let map: Map<String, Value> = serde_json::from_str(r#"{"a":"BIGINT","b":"STRUCT(\"x\" BLOB)"}"#).unwrap();
        assert!(parse_expected(&map).unwrap().is_none());
        let map: Map<String, Value> = serde_json::from_str(r#"{"a":"BIGINT","A":"BIGINT"}"#).unwrap();
        assert!(parse_expected(&map).is_err());
    }

    #[test]
    fn duplicate_names_differing_in_case() {
        let map: Map<String, Value> = serde_json::from_str(r#"{"Amount":"DOUBLE","amount":"DOUBLE"}"#).unwrap();
        assert!(parse(&map).is_err());
    }
}
