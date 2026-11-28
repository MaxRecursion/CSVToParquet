//! Arrow builders for scalar columns. Every typed append parses the text exactly and fails rather
//! than round, truncate or guess.

use std::sync::Arc;

use arrow_array::{
    ArrayRef,
    builder::{
        BooleanBuilder, Date32Builder, Decimal128Builder, Float32Builder, Float64Builder, Int8Builder, Int16Builder,
        Int32Builder, Int64Builder, StringBuilder, Time64MicrosecondBuilder, Time64NanosecondBuilder,
        TimestampMicrosecondBuilder, TimestampNanosecondBuilder,
    },
};
use arrow_schema::{DataType, TimeUnit};

use crate::{Error, scalar};

pub(crate) enum Builder {
    Utf8(StringBuilder),
    Bool(BooleanBuilder),
    I8(Int8Builder),
    I16(Int16Builder),
    I32(Int32Builder),
    I64(Int64Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    Dec(Decimal128Builder, u8, i8),
    Date(Date32Builder),
    TsUs(TimestampMicrosecondBuilder),
    TsNs(TimestampNanosecondBuilder),
    TimeUs(Time64MicrosecondBuilder),
    TimeNs(Time64NanosecondBuilder),
}

impl Builder {
    pub(crate) fn new(data_type: &DataType, capacity: usize) -> Result<Self, Error> {
        Ok(match data_type {
            DataType::Utf8 => Self::Utf8(StringBuilder::with_capacity(capacity, capacity * 8)),
            DataType::Boolean => Self::Bool(BooleanBuilder::with_capacity(capacity)),
            DataType::Int8 => Self::I8(Int8Builder::with_capacity(capacity)),
            DataType::Int16 => Self::I16(Int16Builder::with_capacity(capacity)),
            DataType::Int32 => Self::I32(Int32Builder::with_capacity(capacity)),
            DataType::Int64 => Self::I64(Int64Builder::with_capacity(capacity)),
            DataType::Float32 => Self::F32(Float32Builder::with_capacity(capacity)),
            DataType::Float64 => Self::F64(Float64Builder::with_capacity(capacity)),
            DataType::Decimal128(p, s) => Self::Dec(
                Decimal128Builder::with_capacity(capacity).with_precision_and_scale(*p, *s)?,
                *p,
                *s,
            ),
            DataType::Date32 => Self::Date(Date32Builder::with_capacity(capacity)),
            DataType::Timestamp(TimeUnit::Microsecond, tz) => {
                Self::TsUs(TimestampMicrosecondBuilder::with_capacity(capacity).with_timezone_opt(tz.clone()))
            }
            DataType::Timestamp(TimeUnit::Nanosecond, tz) => {
                Self::TsNs(TimestampNanosecondBuilder::with_capacity(capacity).with_timezone_opt(tz.clone()))
            }
            DataType::Time64(TimeUnit::Microsecond) => Self::TimeUs(Time64MicrosecondBuilder::with_capacity(capacity)),
            DataType::Time64(TimeUnit::Nanosecond) => Self::TimeNs(Time64NanosecondBuilder::with_capacity(capacity)),
            other => return Err(Error::internal(format!("no scalar builder for {other}"))),
        })
    }

    pub(crate) fn is_text(&self) -> bool {
        matches!(self, Self::Utf8(_))
    }

    pub(crate) fn append_null(&mut self) {
        match self {
            Self::Utf8(b) => b.append_null(),
            Self::Bool(b) => b.append_null(),
            Self::I8(b) => b.append_null(),
            Self::I16(b) => b.append_null(),
            Self::I32(b) => b.append_null(),
            Self::I64(b) => b.append_null(),
            Self::F32(b) => b.append_null(),
            Self::F64(b) => b.append_null(),
            Self::Dec(b, ..) => b.append_null(),
            Self::Date(b) => b.append_null(),
            Self::TsUs(b) => b.append_null(),
            Self::TsNs(b) => b.append_null(),
            Self::TimeUs(b) => b.append_null(),
            Self::TimeNs(b) => b.append_null(),
        }
    }

    /// Appends text to a VARCHAR column. The caller has validated UTF-8.
    pub(crate) fn append_str(&mut self, s: &str) {
        if let Self::Utf8(b) = self {
            b.append_value(s);
        }
    }

    /// Parses `s` for a typed column. The error text completes "value X ...".
    pub(crate) fn append_parsed(&mut self, s: &[u8]) -> Result<(), String> {
        fn integer(s: &[u8], min: i128, max: i128, name: &str) -> Result<i128, String> {
            let v = scalar::parse_decimal(s, 38, 0).map_err(|e| format!("{e} for {name}"))?;
            if v < min || v > max {
                return Err(format!("is out of range for {name}"));
            }
            Ok(v)
        }
        match self {
            Self::Utf8(b) => {
                b.append_value(std::str::from_utf8(s).map_err(|_| "is not valid UTF-8".to_string())?);
            }
            Self::Bool(b) => b.append_value(scalar::parse_bool(s).ok_or("is not a boolean")?),
            Self::I8(b) => b.append_value(integer(s, i8::MIN as i128, i8::MAX as i128, "TINYINT")? as i8),
            Self::I16(b) => b.append_value(integer(s, i16::MIN as i128, i16::MAX as i128, "SMALLINT")? as i16),
            Self::I32(b) => b.append_value(integer(s, i32::MIN as i128, i32::MAX as i128, "INTEGER")? as i32),
            Self::I64(b) => {
                // Fast path for the plain form inferred columns always have.
                let v = match fast_i64(s) {
                    Some(v) => v,
                    None => integer(s, i64::MIN as i128, i64::MAX as i128, "BIGINT")? as i64,
                };
                b.append_value(v)
            }
            Self::F32(b) => b.append_value(scalar::parse_f32(s).ok_or("is not a number")?),
            Self::F64(b) => b.append_value(scalar::parse_f64(s).ok_or("is not a number")?),
            Self::Dec(b, p, sc) => b.append_value(
                scalar::parse_decimal(s, *p, *sc).map_err(|e| format!("{e} (DECIMAL({p},{sc}))"))?,
            ),
            Self::Date(b) => b.append_value(scalar::parse_date(scalar::trim(s)).ok_or("is not an ISO date (YYYY-MM-DD)")?),
            Self::TsUs(b) => {
                let t = scalar::parse_timestamp_or_date(scalar::trim(s)).ok_or("is not an ISO timestamp")?;
                b.append_value(t.to_micros().ok_or("has sub-microsecond precision; declare TIMESTAMP_NS")?)
            }
            Self::TsNs(b) => {
                let t = scalar::parse_timestamp_or_date(scalar::trim(s)).ok_or("is not an ISO timestamp")?;
                b.append_value(t.to_nanos().ok_or("is outside the TIMESTAMP_NS range (1677-2262)")?)
            }
            Self::TimeUs(b) => {
                let (nanos, _) = scalar::parse_time(scalar::trim(s)).ok_or("is not a time (HH:MM:SS)")?;
                if nanos % 1000 != 0 {
                    return Err("has sub-microsecond precision".into());
                }
                b.append_value(nanos / 1000)
            }
            Self::TimeNs(b) => {
                let (nanos, _) = scalar::parse_time(scalar::trim(s)).ok_or("is not a time (HH:MM:SS)")?;
                b.append_value(nanos)
            }
        }
        Ok(())
    }

    pub(crate) fn finish(&mut self) -> ArrayRef {
        match self {
            Self::Utf8(b) => Arc::new(b.finish()),
            Self::Bool(b) => Arc::new(b.finish()),
            Self::I8(b) => Arc::new(b.finish()),
            Self::I16(b) => Arc::new(b.finish()),
            Self::I32(b) => Arc::new(b.finish()),
            Self::I64(b) => Arc::new(b.finish()),
            Self::F32(b) => Arc::new(b.finish()),
            Self::F64(b) => Arc::new(b.finish()),
            Self::Dec(b, ..) => Arc::new(b.finish()),
            Self::Date(b) => Arc::new(b.finish()),
            Self::TsUs(b) => Arc::new(b.finish()),
            Self::TsNs(b) => Arc::new(b.finish()),
            Self::TimeUs(b) => Arc::new(b.finish()),
            Self::TimeNs(b) => Arc::new(b.finish()),
        }
    }
}

#[inline]
fn fast_i64(s: &[u8]) -> Option<i64> {
    let (negative, digits) = match s.first()? {
        b'-' => (true, &s[1..]),
        _ => (false, s),
    };
    if digits.is_empty() || digits.len() > 18 {
        return None;
    }
    let mut v: i64 = 0;
    for &c in digits {
        let d = c.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        v = v * 10 + d as i64;
    }
    Some(if negative { -v } else { v })
}

/// Shortens a value for an error message.
pub(crate) fn preview(s: &[u8]) -> String {
    let text = String::from_utf8_lossy(s);
    if text.chars().count() > 60 {
        format!("{:?}…", text.chars().take(60).collect::<String>())
    } else {
        format!("{text:?}")
    }
}
