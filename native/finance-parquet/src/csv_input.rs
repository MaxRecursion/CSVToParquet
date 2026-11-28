use std::{
    collections::HashSet,
    io::{self, Read},
    sync::Arc,
};

use arrow_array::RecordBatchReader;
use arrow_csv::reader::{Format, ReaderBuilder};
use arrow_schema::{DataType, Field, Schema};
use base64::{engine::general_purpose::STANDARD, read::DecoderReader};
use memchr::memchr;

use crate::{Cancellation, Error};

struct Base64Text<'a>(&'a [u8]);

impl Read for Base64Text<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let mut written = 0;
        while written < output.len() && !self.0.is_empty() {
            let n = (output.len() - written).min(self.0.len());
            let (chunk, rest) = self.0.split_at(n);
            self.0 = rest;
            for &c in chunk {
                if !matches!(c, b' ' | b'\t' | b'\n' | b'\r') {
                    output[written] = c;
                    written += 1;
                }
            }
        }
        Ok(written)
    }
}

struct CsvInput<R> {
    inner: R,
    cancel: Cancellation,
    syntax: CsvSyntax,
}

impl<R: Read> Read for CsvInput<R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        if self.cancel.requested() {
            return Err(io::Error::other("conversion cancelled"));
        }
        let read = self.inner.read(out)?;
        if read == 0 && self.syntax.state == FieldState::Quoted {
            return Err(invalid_quote("unterminated quoted CSV field"));
        }
        self.syntax.validate(&out[..read])?;
        Ok(read)
    }
}

#[derive(Default, PartialEq)]
enum FieldState {
    #[default]
    Start,
    Unquoted,
    Quoted,
    ClosingQuote,
}

#[derive(Default)]
struct CsvSyntax {
    state: FieldState,
    bom_bytes: usize,
}

impl CsvSyntax {
    // The CSV readers accept EOF inside quotes. Validate quoting in the decoded
    // stream while leaving field values and record widths to Arrow.
    fn validate(&mut self, mut data: &[u8]) -> io::Result<()> {
        const BOM: &[u8] = b"\xef\xbb\xbf";
        while self.bom_bytes < BOM.len() {
            let Some((&first, rest)) = data.split_first() else {
                return Ok(());
            };
            if first == BOM[self.bom_bytes] {
                self.bom_bytes += 1;
                data = rest;
            } else {
                if self.bom_bytes > 0 {
                    self.state = FieldState::Unquoted;
                }
                self.bom_bytes = BOM.len();
            }
        }

        while let Some((&first, rest)) = data.split_first() {
            match self.state {
                FieldState::Start | FieldState::Unquoted => {
                    let Some(quote) = memchr(b'"', data) else {
                        self.state = if separator(data[data.len() - 1]) {
                            FieldState::Start
                        } else {
                            FieldState::Unquoted
                        };
                        return Ok(());
                    };
                    let at_field_start = if quote == 0 {
                        self.state == FieldState::Start
                    } else {
                        separator(data[quote - 1])
                    };
                    if !at_field_start {
                        return Err(invalid_quote("quote inside unquoted CSV field"));
                    }
                    self.state = FieldState::Quoted;
                    data = &data[quote + 1..];
                }
                FieldState::Quoted => {
                    let Some(quote) = memchr(b'"', data) else {
                        return Ok(());
                    };
                    self.state = FieldState::ClosingQuote;
                    data = &data[quote + 1..];
                }
                FieldState::ClosingQuote => {
                    self.state = match first {
                        b'"' => FieldState::Quoted,
                        value if separator(value) => FieldState::Start,
                        _ => return Err(invalid_quote("unexpected byte after closing CSV quote")),
                    };
                    data = rest;
                }
            }
        }
        Ok(())
    }
}

fn separator(byte: u8) -> bool {
    matches!(byte, b',' | b'\r' | b'\n')
}

fn invalid_quote(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub(crate) fn reader(
    bytes: &[u8],
    encoded: bool,
    explicit: Option<Schema>,
    cancel: Cancellation,
    batch_size: usize,
) -> Result<impl RecordBatchReader + '_, Error> {
    let input = || {
        let inner: Box<dyn Read> = if encoded {
            Box::new(DecoderReader::new(Base64Text(bytes), &STANDARD))
        } else {
            Box::new(bytes)
        };
        CsvInput {
            inner,
            cancel,
            syntax: CsvSyntax::default(),
        }
    };
    let format = Format::default().with_header(true);
    let (layout, projection) = if let Some(schema) = explicit {
        let mut header_reader = csv::ReaderBuilder::new().from_reader(input());
        let header = header_reader.headers().map_err(Error::invalid)?;
        let mut indices = Vec::with_capacity(schema.fields.len());
        let mut fields: Vec<_> = header
            .iter()
            .map(|name| Field::new(name, DataType::Utf8, true))
            .collect();
        for column in schema.fields() {
            let index = header
                .iter()
                .position(|name| name == column.name())
                .ok_or_else(|| {
                    Error::invalid(format!("CSV header lacks column {}", column.name()))
                })?;
            fields[index] = (**column).clone();
            indices.push(index);
        }
        (Schema::new(fields), Some(indices))
    } else {
        let (schema, _) = format.infer_schema(input(), None).map_err(Error::invalid)?;
        (schema, None)
    };
    let mut names = HashSet::new();
    if layout.fields.is_empty()
        || layout
            .fields
            .iter()
            .any(|f| f.name().is_empty() || !names.insert(f.name()))
    {
        return Err(Error::invalid(
            "expected distinct nonempty CSV header names",
        ));
    }
    let mut builder = ReaderBuilder::new(Arc::new(layout))
        .with_format(format)
        .with_batch_size(batch_size);
    if let Some(indices) = projection {
        builder = builder.with_projection(indices);
    }
    builder.build(input()).map_err(Error::invalid)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::StringArray;
    use base64::Engine;
    use std::ptr;

    fn uncancelled() -> Cancellation {
        Cancellation {
            callback: None,
            context: ptr::null_mut(),
        }
    }

    fn read_in_chunks(data: &[u8], chunk_size: usize) -> io::Result<()> {
        let mut csv = CsvInput {
            inner: data,
            cancel: uncancelled(),
            syntax: CsvSyntax::default(),
        };
        let mut buffer = vec![0; chunk_size];
        while csv.read(&mut buffer)? != 0 {}
        Ok(())
    }

    #[test]
    fn rejects_bad_quotes_at_every_read_boundary() {
        for data in [
            b"id,name\n1,\"unterminated".as_slice(),
            b"id,name\n1,unquoted\"inside",
            b"id,name\n1,\"closed\"trailing",
            b"id,name\n1,\"escaped-quote\"\"",
        ] {
            for chunk in 1..=data.len() {
                assert_eq!(
                    read_in_chunks(data, chunk).unwrap_err().kind(),
                    io::ErrorKind::InvalidData
                );
            }
        }
    }

    #[test]
    fn preserves_quotes_and_newlines_through_raw_and_base64_readers() {
        let valid = b"\xef\xbb\xbf\"id\",name\r\n1,\"line 1\nline 2 \"\"quoted\"\"\"".as_slice();
        for chunk in 1..=valid.len() {
            read_in_chunks(valid, chunk).unwrap();
        }

        let encoded = STANDARD.encode(valid);
        let mut wrapped = Vec::new();
        for chunk in encoded.as_bytes().chunks(7) {
            wrapped.extend_from_slice(chunk);
            wrapped.extend_from_slice(b"\r\n");
        }
        for (bytes, encoded) in [(valid, false), (wrapped.as_slice(), true)] {
            let mut records = reader(bytes, encoded, None, uncancelled(), 2).unwrap();
            let batch = records.next().unwrap().unwrap();
            let name = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(name.value(0), "line 1\nline 2 \"quoted\"");
            assert!(records.next().is_none());
        }
        let malformed = STANDARD.encode(b"id,name\n1,\"unterminated");
        assert!(reader(malformed.as_bytes(), true, None, uncancelled(), 2).is_err());
    }
}
