use std::sync::Arc;

use arrow_array::RecordBatchReader;
use arrow_json::reader::{ReaderBuilder, infer_json_schema_from_iterator};
use arrow_schema::{ArrowError, Schema};
use serde::Deserialize;
use serde_json::{Value, value::RawValue};

use crate::{Cancellation, Error};

fn whitespace(c: &u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\r' | b'\n')
}

// Arrow's tape decoder accepts separators more liberally than the JSON grammar. Validate
// framing and object syntax before decoding. RawValue borrows each object from the mapping
// without allocating a JSON tree when the caller supplies a schema.
fn records<'a, T: Deserialize<'a>>(
    bytes: &'a [u8],
    cancel: Cancellation,
) -> impl Iterator<Item = Result<T, ArrowError>> {
    let mut rest = bytes;
    let array = rest.starts_with(b"[");
    if array {
        rest = &rest[1..];
    }
    let mut rows = 0usize;
    let mut ended = false;
    std::iter::from_fn(move || {
        if ended {
            return None;
        }
        let step = (|| {
            if rows.is_multiple_of(1024) && cancel.requested() {
                return Err(ArrowError::JsonError("conversion cancelled".into()));
            }
            let boundary = rest.iter().take_while(|c| whitespace(c)).count();
            let separated = !array && rest[..boundary].contains(&b'\n');
            rest = &rest[boundary..];
            if array && rest.starts_with(b"]") {
                if !rest[1..].iter().all(whitespace) {
                    return Err(ArrowError::JsonError(
                        "trailing content after JSON array".into(),
                    ));
                }
                return Ok(None);
            }
            if !array && rest.is_empty() {
                return Ok(None);
            }
            if rows > 0 {
                if array {
                    rest = rest.strip_prefix(b",").ok_or_else(|| {
                        ArrowError::JsonError("expected comma between JSON records".into())
                    })?;
                    while rest.first().is_some_and(whitespace) {
                        rest = &rest[1..];
                    }
                } else if !separated {
                    return Err(ArrowError::JsonError(
                        "expected newline between JSON records".into(),
                    ));
                }
            }
            if !rest.starts_with(b"{") {
                return Err(ArrowError::JsonError("expected an object record".into()));
            }
            let mut parser = serde_json::Deserializer::from_slice(rest).into_iter::<T>();
            let row = parser
                .next()
                .expect("record starts with '{'")
                .map_err(|error| ArrowError::JsonError(error.to_string()))?;
            let offset = parser.byte_offset();
            if !array && rest[..offset].contains(&b'\n') {
                return Err(ArrowError::JsonError(
                    "expected one JSON object per line".into(),
                ));
            }
            rest = &rest[offset..];
            rows += 1;
            Ok(Some(row))
        })();
        ended = !matches!(step, Ok(Some(_)));
        step.transpose()
    })
}

pub(crate) fn reader(
    bytes: &[u8],
    schema: Option<Schema>,
    cancel: Cancellation,
    batch_size: usize,
) -> Result<impl RecordBatchReader + '_, Error> {
    let start = bytes
        .iter()
        .position(|c| !whitespace(c))
        .ok_or_else(|| Error::invalid("empty JSON input"))?;
    let bytes = &bytes[start..];
    let schema = match schema {
        Some(schema) => {
            for row in records::<&RawValue>(bytes, cancel) {
                row.map_err(Error::invalid)?;
            }
            schema
        }
        None => infer_json_schema_from_iterator(records::<Value>(bytes, cancel))
            .map_err(Error::invalid)?,
    };
    if schema.fields.is_empty() {
        return Err(Error::invalid("empty JSON needs an explicit schema"));
    }
    ReaderBuilder::new(Arc::new(schema))
        .with_flatten(true)
        .with_batch_size(batch_size)
        .build(bytes)
        .map_err(Error::invalid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType, Field};
    use std::ptr;

    fn count_rows(data: &[u8]) -> Result<usize, Error> {
        let schema = Schema::new(vec![Field::new("id", DataType::Int32, true)]);
        let cancel = Cancellation {
            callback: None,
            context: ptr::null_mut(),
        };
        reader(data, Some(schema), cancel, 2)?.try_fold(0, |rows, batch| {
            Ok(rows + batch.map_err(Error::invalid)?.num_rows())
        })
    }

    #[test]
    fn rejects_blank_upload_and_non_json_whitespace() {
        assert!(count_rows(b" \t\r\n").is_err());
        assert!(count_rows(b"\x0c[{\"id\":1}]").is_err());
        assert_eq!(count_rows(b" \t\r\n [ ] ").unwrap(), 0);
    }

    #[test]
    fn enforces_ndjson_record_boundaries() {
        assert!(count_rows(b"{\n\"id\":1\n}\n{\"id\":2}").is_err());
        assert!(count_rows(b"{\"id\":1} {\"id\":2}\n").is_err());
        assert_eq!(count_rows(b"\r\n{\"id\":1}\r\n\n{\"id\":2}").unwrap(), 2);
        assert_eq!(count_rows(b"[{\n\"id\":1\n},\n{\"id\":2}]").unwrap(), 2);
    }
}
