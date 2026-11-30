//! Strict RFC 4180 CSV, converted in parallel.
//!
//! The input is split into row-group-sized chunks at record boundaries. A boundary is a line feed
//! preceded by an even number of quote characters: in strict CSV every quote either opens, closes or
//! escapes (`""`) a quoted field, so the parity says whether a position is inside quotes. Any stray
//! quote is a syntax error in the chunk that contains it, and errors are reported from the earliest
//! failing chunk, so a chunked parse gives exactly the result a serial parse would.
//!
//! Pass 1 infers every column's type from all values; pass 2 builds Arrow columns and encodes them.
//! Unquoted empty fields are NULL. A quoted empty field (`""`) is an empty string in a VARCHAR column
//! and NULL in a typed one. Blank lines are skipped.

use std::{collections::HashSet, path::Path, sync::Arc};

use rayon::prelude::*;

use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema};
use memchr::{memchr, memchr2, memchr3};

use crate::{
    Cancel, Error, Summary,
    columns::{Builder, preview},
    pipeline::{self, Stop, WriterConfig},
    scalar::{Infer, duckdb_name},
};

const BOM: &[u8] = b"\xef\xbb\xbf";

#[derive(Clone, Copy)]
pub(crate) struct RawField<'a> {
    raw: &'a [u8],
    quoted: bool,
    escaped: bool,
}

impl<'a> RawField<'a> {
    fn is_null(&self) -> bool {
        self.raw.is_empty() && !self.quoted
    }

    /// The field's value: borrowed, or unescaped into `scratch` when it contains `""`.
    fn value<'s>(&self, scratch: &'s mut Vec<u8>) -> &'s [u8]
    where
        'a: 's,
    {
        if !self.escaped {
            return self.raw;
        }
        scratch.clear();
        let mut rest = self.raw;
        while let Some(q) = memchr(b'"', rest) {
            scratch.extend_from_slice(&rest[..=q]);
            rest = &rest[q + 2..];
        }
        scratch.extend_from_slice(rest);
        scratch
    }
}

struct Syntax {
    offset: usize,
    message: String,
}

/// Parses records from `data[pos..]`. `pos` must be a record start.
struct Parser<'a> {
    data: &'a [u8],
    pos: usize,
    delimiter: u8,
}

impl<'a> Parser<'a> {
    fn new(data: &'a [u8], delimiter: u8) -> Self {
        Self { data, pos: 0, delimiter }
    }

    fn offset_of(&self, field: &RawField<'_>) -> usize {
        field.raw.as_ptr() as usize - self.data.as_ptr() as usize
    }

    /// Reads the next record into `fields`. Returns false at the end of the data.
    fn next_record(&mut self, fields: &mut Vec<RawField<'a>>) -> Result<bool, Syntax> {
        let data = self.data;
        let len = data.len();
        // Skip blank lines.
        loop {
            if self.pos >= len {
                return Ok(false);
            }
            match data[self.pos] {
                b'\n' => self.pos += 1,
                b'\r' if data.get(self.pos + 1) == Some(&b'\n') => self.pos += 2,
                _ => break,
            }
        }
        fields.clear();
        loop {
            let start = self.pos;
            if start < len && data[start] == b'"' {
                let content = start + 1;
                let mut search = content;
                let mut escaped = false;
                let close = loop {
                    let Some(q) = memchr(b'"', &data[search..]) else {
                        return Err(Syntax { offset: start, message: "a quoted field is never closed".into() });
                    };
                    let q = search + q;
                    if data.get(q + 1) == Some(&b'"') {
                        escaped = true;
                        search = q + 2;
                    } else {
                        break q;
                    }
                };
                fields.push(RawField { raw: &data[content..close], quoted: true, escaped });
                let after = close + 1;
                match data.get(after) {
                    None => {
                        self.pos = len;
                        return Ok(true);
                    }
                    Some(&c) if c == self.delimiter => self.pos = after + 1,
                    Some(b'\n') => {
                        self.pos = after + 1;
                        return Ok(true);
                    }
                    Some(b'\r') if data.get(after + 1) == Some(&b'\n') => {
                        self.pos = after + 2;
                        return Ok(true);
                    }
                    Some(_) => {
                        return Err(Syntax {
                            offset: after,
                            message: "unexpected character after a closing quote (quotes inside a quoted field must be doubled)"
                                .into(),
                        });
                    }
                }
            } else {
                let end = memchr3(self.delimiter, b'\n', b'"', &data[start..]).map_or(len, |i| start + i);
                if end < len && data[end] == b'"' {
                    return Err(Syntax {
                        offset: end,
                        message: "a quote inside an unquoted field (quote the whole field and double inner quotes)".into(),
                    });
                }
                let mut value_end = end;
                if end < len && data[end] == b'\n' && end > start && data[end - 1] == b'\r' {
                    value_end -= 1;
                }
                fields.push(RawField { raw: &data[start..value_end], quoted: false, escaped: false });
                if end >= len {
                    self.pos = len;
                    return Ok(true);
                }
                self.pos = end + 1;
                if data[end] == b'\n' {
                    return Ok(true);
                }
            }
        }
    }
}

fn line_of(bytes: &[u8], offset: usize) -> usize {
    1 + bytes[..offset.min(bytes.len())].iter().filter(|&&b| b == b'\n').count()
}

fn count_quotes(s: &[u8]) -> usize {
    s.iter().filter(|&&b| b == b'"').count()
}

/// Fine chunk boundaries (offsets into `body`): the first record start at or after every multiple of
/// `block`. Block quote counts (counted in parallel) give the quote parity at each block start, and
/// each scan ends where the next can begin, so the whole search is linear in the body.
fn chunk_bounds(body: &[u8], block: usize) -> Vec<usize> {
    let len = body.len();
    if len <= block {
        return vec![0, len];
    }
    let blocks = len.div_ceil(block);
    let counts = pipeline::parallel_map(blocks, &|b| count_quotes(&body[b * block..((b + 1) * block).min(len)]));
    let mut bounds = vec![0];
    let (mut quotes, mut last) = (0usize, 0usize);
    for b in 1..blocks {
        quotes += counts[b - 1];
        let pos = b * block;
        if pos < last {
            continue;
        }
        let mut odd = quotes & 1 == 1;
        let mut i = pos;
        let boundary = loop {
            match memchr2(b'"', b'\n', &body[i..]) {
                None => break len,
                Some(k) => {
                    let at = i + k;
                    if body[at] == b'"' {
                        odd = !odd;
                    } else if !odd {
                        break at + 1;
                    }
                    i = at + 1;
                }
            }
        };
        if boundary >= len {
            break;
        }
        if boundary > *bounds.last().unwrap_or(&0) {
            bounds.push(boundary);
        }
        last = boundary;
    }
    bounds.push(len);
    bounds
}

/// Bytes per fine chunk: a power of two from 64 KiB to 1 MiB, at least eight chunks per worker
/// when the body is small, so every pass ends with little idle time.
fn block_size(len: usize) -> usize {
    let per = len / (pipeline::threads() * 8 + 1);
    let mut block = 64 << 10;
    while block < per && block < (1 << 20) {
        block <<= 1;
    }
    block
}

/// Row groups of whole chunks: up to `max_rows` rows when inference counted them, else about
/// `max_rows` rows' worth of bytes (a larger group is split when it is written).
fn plan_groups(bounds: &[usize], rows: Option<&[usize]>, body: &[u8], max_rows: usize) -> Vec<(usize, usize)> {
    let chunks = bounds.len() - 1;
    let target_bytes = rows.is_none().then(|| {
        let sample = &body[..body.len().min(4 << 20)];
        let lines = sample.iter().filter(|&&b| b == b'\n').count();
        let row_bytes = if lines == 0 { sample.len().max(1) } else { sample.len().div_ceil(lines) };
        row_bytes.saturating_mul(max_rows)
    });
    let mut groups = Vec::new();
    let mut k = 0;
    while k < chunks {
        let first = k;
        let (mut group_rows, mut group_bytes) = (0usize, 0usize);
        while k < chunks {
            let (r, b) = (rows.map_or(0, |x| x[k]), bounds[k + 1] - bounds[k]);
            let full = match target_bytes {
                None => group_rows + r > max_rows,
                Some(target) => group_bytes + b > target,
            };
            if k > first && full {
                break;
            }
            group_rows += r;
            group_bytes += b;
            k += 1;
        }
        groups.push((first, k));
    }
    groups
}

pub(crate) fn convert(
    bytes: &[u8],
    delimiter: u8,
    explicit: Option<Vec<Field>>,
    output: &Path,
    writer: &WriterConfig,
    cancel: &Cancel,
) -> Result<Summary, Error> {
    if bytes.starts_with(b"\xff\xfe") || bytes.starts_with(b"\xfe\xff") {
        return Err(Error::invalid("the CSV is UTF-16 (\"Unicode Text\"); save it as CSV UTF-8"));
    }
    let bytes = bytes.strip_prefix(BOM).unwrap_or(bytes);
    if bytes.iter().all(|b| b.is_ascii_whitespace()) {
        return Err(Error::invalid("the upload is empty"));
    }
    let syntax = |base: usize, e: Syntax| {
        let at = base + e.offset;
        Error::invalid(format!("CSV syntax error on line {} (byte {}): {}", line_of(bytes, at), at, e.message))
    };

    // Header.
    let mut header_parser = Parser::new(bytes, delimiter);
    let mut fields = Vec::new();
    header_parser.next_record(&mut fields).map_err(|e| syntax(0, e))?;
    let mut scratch = Vec::new();
    let mut names = Vec::with_capacity(fields.len());
    let mut seen = HashSet::new();
    for (i, f) in fields.iter().enumerate() {
        let name = std::str::from_utf8(f.value(&mut scratch))
            .map_err(|_| Error::invalid("the CSV header is not valid UTF-8"))?
            .to_string();
        if name.contains('\r') {
            // A header holding a carriage return means the file ends lines with CR alone (classic Mac). Parsed as is,
            // every row would land in the header and the output would silently hold no rows.
            return Err(Error::invalid(
                "the CSV header contains a carriage return: lines must end with LF or CRLF, not CR alone; save the file as CSV UTF-8",
            ));
        }
        if name.contains('\0') {
            return Err(Error::invalid(format!("CSV header column {} contains a NUL character", i + 1)));
        }
        if name.trim_ascii().is_empty() {
            return Err(Error::invalid(format!("CSV header column {} has no name", i + 1)));
        }
        // DuckDB folds ASCII letters only: "A" and "a" collide, "Ä" and "ä" do not.
        if !seen.insert(name.to_ascii_lowercase()) {
            return Err(Error::invalid(format!(
                "CSV header repeats column {name:?} (DuckDB column names are case-insensitive)"
            )));
        }
        names.push(name);
    }
    let width = names.len();
    let body_start = header_parser.pos;
    let body = &bytes[body_start..];
    let bounds = chunk_bounds(body, block_size(body.len()));
    let chunks = bounds.len() - 1;
    let range = |i: usize| (bounds[i], bounds[i + 1]);
    let field_count_error = |base: usize, found: usize| {
        let at = body_start + base;
        Error::invalid(format!(
            "CSV line {} has {found} fields but the header has {width}",
            line_of(bytes, at)
        ))
    };

    // Every chunk's UTF-8 is validated before any record is parsed, so invalid UTF-8 anywhere is the reported error
    // however the file is chunked. Chunks end at line feeds, so no sequence spans two chunks.
    let utf8 = |i: usize, _: &Stop<'_>| -> Result<(), Error> {
        let (start, end) = range(i);
        validate_utf8(bytes, body_start + start, &body[start..end])
    };

    // Output columns: (input column, field).
    let (columns, row_counts): (Vec<(usize, Field)>, Option<Vec<usize>>) = match explicit {
        Some(schema) => {
            let mut columns = Vec::with_capacity(schema.len());
            for field in schema {
                let index = names.iter().position(|n| n == field.name()).ok_or_else(|| {
                    Error::invalid(format!(
                        "the schema names column {:?} but the CSV header has: {}",
                        field.name(),
                        names.iter().map(|n| format!("{n:?}")).collect::<Vec<_>>().join(", ")
                    ))
                })?;
                columns.push((index, field));
            }
            pipeline::run_ordered(chunks, &utf8, |_, ()| Ok(()), cancel)?;
            (columns, None)
        }
        None => {
            pipeline::run_ordered(chunks, &utf8, |_, ()| Ok(()), cancel)?;
            let mut merged = vec![Infer::default(); width];
            let mut counts = Vec::with_capacity(chunks);
            let infer = |i: usize, stop: &Stop<'_>| -> Result<(Vec<Infer>, usize), Error> {
                let (start, end) = range(i);
                let data = &body[start..end];
                let mut parser = Parser::new(data, delimiter);
                let mut fields = Vec::with_capacity(width);
                let mut scratch = Vec::new();
                let mut state = vec![Infer::default(); width];
                let mut rows = 0usize;
                while parser.next_record(&mut fields).map_err(|e| syntax(body_start + start, e))? {
                    if fields.len() != width {
                        return Err(field_count_error(start + parser.offset_of(&fields[0]), fields.len()));
                    }
                    for (f, s) in fields.iter().zip(state.iter_mut()) {
                        if !f.raw.is_empty() {
                            s.observe_text(f.value(&mut scratch));
                        }
                    }
                    rows += 1;
                    if rows % 16_384 == 0 {
                        stop.check()?;
                    }
                }
                Ok((state, rows))
            };
            pipeline::run_ordered(
                chunks,
                &infer,
                |_, (state, rows)| {
                    for (m, s) in merged.iter_mut().zip(&state) {
                        m.merge(s);
                    }
                    counts.push(rows);
                    Ok(())
                },
                cancel,
            )?;
            let columns = names
                .iter()
                .zip(&merged)
                .enumerate()
                .map(|(i, (name, state))| (i, Field::new(name, state.finish(), true)))
                .collect();
            (columns, Some(counts))
        }
    };

    let schema = Arc::new(Schema::new(columns.iter().map(|(_, f)| f.clone()).collect::<Vec<_>>()));
    // target[input column] = output column
    let mut target = vec![None; width];
    for (out, (input, _)) in columns.iter().enumerate() {
        target[*input] = Some(out);
    }
    let parse_chunk = |i: usize, stop: &Stop<'_>| -> Result<RecordBatch, Error> {
        let (start, end) = range(i);
        let data = &body[start..end];
        let capacity = row_counts.as_ref().map_or(1024, |c| c[i]);
        let mut builders = columns
            .iter()
            .map(|(_, f)| Builder::new(f.data_type(), capacity))
            .collect::<Result<Vec<_>, _>>()?;
        let mut parser = Parser::new(data, delimiter);
        let mut fields = Vec::with_capacity(width);
        let mut scratch = Vec::new();
        let mut rows = 0usize;
        while parser.next_record(&mut fields).map_err(|e| syntax(body_start + start, e))? {
            if fields.len() != width {
                return Err(field_count_error(start + parser.offset_of(&fields[0]), fields.len()));
            }
            for (input, f) in fields.iter().enumerate() {
                let Some(out) = target[input] else { continue };
                let builder = &mut builders[out];
                if f.is_null() {
                    builder.append_null();
                } else if builder.is_text() {
                    // Every chunk's UTF-8 was validated before the build, and fields end on ASCII bytes.
                    builder.append_str(unsafe { std::str::from_utf8_unchecked(f.value(&mut scratch)) });
                } else if f.raw.is_empty() {
                    builder.append_null();
                } else {
                    let value = f.value(&mut scratch);
                    builder.append_parsed(value).map_err(|message| {
                        let at = body_start + start + parser.offset_of(f);
                        let (name, ty) = (&columns[out].1.name(), duckdb_name(columns[out].1.data_type()));
                        Error::invalid(format!(
                            "CSV line {}, column {name:?} ({ty}): value {} {message}",
                            line_of(bytes, at),
                            preview(value)
                        ))
                    })?;
                }
            }
            rows += 1;
            if rows % 16_384 == 0 {
                stop.check()?;
            }
        }
        let arrays = builders.iter_mut().map(Builder::finish).collect();
        Ok(RecordBatch::try_new(Arc::clone(&schema), arrays)?)
    };
    // The earliest failing chunk of a row group decides its error, as in a serial parse; see `nested` below for
    // when its chunks are parsed in parallel.
    let groups = plan_groups(&bounds, row_counts.as_deref(), body, writer.max_row_group_rows);
    // With fewer row groups than workers (small files) a row group's chunks are also parsed in parallel; otherwise
    // the row groups in flight already occupy every worker, and nesting would only make waiting tasks steal others.
    let nested = groups.len() < pipeline::threads();
    let build = |g: usize, stop: &Stop<'_>| -> Result<Vec<Vec<RecordBatch>>, Error> {
        let (first, last) = groups[g];
        let parsed: Vec<Result<RecordBatch, Error>> = if nested {
            (first..last).into_par_iter().map(|k| parse_chunk(k, stop)).collect()
        } else {
            (first..last).map(|k| parse_chunk(k, stop)).collect()
        };
        let batches = parsed.into_iter().collect::<Result<Vec<_>, Error>>()?;
        Ok(pipeline::split_groups(batches, writer.max_row_group_rows))
    };
    let (rows, row_groups) =
        pipeline::write_parquet(output, Arc::clone(&schema), writer, groups.len(), &build, cancel)?;
    Ok(Summary {
        rows,
        row_groups,
        columns: schema.fields().iter().map(|f| (f.name().clone(), duckdb_name(f.data_type()))).collect(),
    })
}

fn validate_utf8(bytes: &[u8], at: usize, data: &[u8]) -> Result<(), Error> {
    if simdutf8::basic::from_utf8(data).is_ok() {
        return Ok(());
    }
    let valid = simdutf8::compat::from_utf8(data).map_or_else(|e| e.valid_up_to(), |_| data.len());
    let offset = at + valid;
    Err(Error::invalid(format!(
        "the CSV is not valid UTF-8 at line {} (byte {offset}); re-save it as UTF-8",
        line_of(bytes, offset)
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Format, test_support::Scratch};
    use arrow_array::{Array, Decimal128Array, Int64Array, StringArray, cast::AsArray, types::*};

    fn records(data: &[u8]) -> Result<Vec<Vec<(String, bool)>>, String> {
        let mut p = Parser::new(data, b',');
        let mut out = Vec::new();
        let mut fields = Vec::new();
        let mut scratch = Vec::new();
        while p.next_record(&mut fields).map_err(|e| e.message)? {
            out.push(
                fields
                    .iter()
                    .map(|f| (String::from_utf8(f.value(&mut scratch).to_vec()).unwrap(), f.quoted))
                    .collect(),
            );
        }
        Ok(out)
    }

    #[test]
    fn parses_rfc4180() {
        let r = records(b"a,\"b,c\",\"d\"\"e\"\r\n\n1,,\"\"\n\"x\ny\",2,3").unwrap();
        assert_eq!(r.len(), 3);
        assert_eq!(r[0][1].0, "b,c");
        assert_eq!(r[0][2].0, "d\"e");
        assert_eq!(r[1], vec![("1".into(), false), ("".into(), false), ("".into(), true)]);
        assert_eq!(r[2][0].0, "x\ny");
        assert_eq!(records(b"a,b,\n").unwrap()[0].len(), 3);
        assert_eq!(records(b"a\rb\n").unwrap()[0][0].0, "a\rb");
    }

    #[test]
    fn rejects_bad_quotes() {
        for bad in [&b"a,\"unterminated"[..], b"a,b\"c\n", b"\"closed\"trailing\n", b"\"esc\"\"\n"] {
            assert!(records(bad).is_err(), "{:?}", String::from_utf8_lossy(bad));
        }
    }

    #[test]
    fn chunking_matches_serial_parsing() {
        let mut csv = String::new();
        for i in 0..20_000 {
            csv.push_str(&format!("{i},\"multi\nline \"\"{i}\"\"\",plain{i}\n"));
        }
        let body = csv.as_bytes();
        let serial = records(body).unwrap();
        for target in [7usize, 64, 1000, 65_536] {
            let bounds = chunk_bounds(body, target);
            let mut chunked = Vec::new();
            for w in bounds.windows(2) {
                chunked.extend(records(&body[w[0]..w[1]]).unwrap());
            }
            assert_eq!(chunked, serial, "target {target}");
        }
    }

    #[test]
    fn converts_exact_values_across_many_row_groups() {
        let mut csv = String::from("id,amount,zip,code,note\n");
        for i in 0..300_000u32 {
            csv.push_str(&format!("{i},{}.{:02},{:05},{},\"n, {i}\"\n", i / 7, i % 100, i % 99_999, i % 3));
        }
        csv.push_str("300000,12.5,00001,007,\"late\"\n");
        let s = Scratch::new();
        let summary = s.convert(csv.as_bytes(), Format::Csv, r#"{"maxRowGroupRows":50000}"#).unwrap();
        assert_eq!(summary.rows, 300_001);
        assert!(summary.row_groups >= 7);
        let types: Vec<_> = summary.columns.iter().map(|(_, t)| t.as_str()).collect();
        assert_eq!(types, ["BIGINT", "DECIMAL(18,2)", "VARCHAR", "VARCHAR", "VARCHAR"]);
        let t = s.table();
        let amount = t.column(1).as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(amount.value(300_000), 1250);
        assert_eq!(amount.value(12_345), (12_345 / 7) as i128 * 100 + 45);
        let zip = t.column(2).as_string::<i32>();
        assert_eq!(zip.value(300_000), "00001");
        assert_eq!(zip.value(42), "00042");
        let id = t.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert!((0..300_001).all(|i| id.value(i) == i as i64), "row order preserved");
        assert_eq!(t.column(4).as_string::<i32>().value(299_999), "n, 299999");
    }

    #[test]
    fn nulls_and_empty_strings() {
        let s = Scratch::new();
        s.convert(b"a,b\n1,\"\"\n,x\n\"\",y\n", Format::Csv, "{}").unwrap();
        let t = s.table();
        let a = t.column(0).as_primitive::<Int64Type>();
        assert!(a.is_null(1) && a.is_null(2) && a.value(0) == 1);
        let b = t.column(1).as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!((b.is_null(0), b.value(0)), (false, ""));
    }

    #[test]
    fn explicit_schema_projects_and_never_rounds() {
        let s = Scratch::new();
        s.convert(b"id,amount,extra\n1,1.20,x\n", Format::Csv, r#"{"schema":{"amount":"DECIMAL(10,2)","id":"INTEGER"}}"#)
            .unwrap();
        let t = s.table();
        assert_eq!(t.schema().field(0).name(), "amount");
        assert_eq!(t.num_columns(), 2);
        let e = s
            .convert(b"id,amount\n1,1.234\n", Format::Csv, r#"{"schema":{"amount":"DECIMAL(10,2)"}}"#)
            .unwrap_err();
        assert!(e.message.contains("line 2") && e.message.contains("1.234"), "{}", e.message);
        let e = s.convert(b"id\n1\n", Format::Csv, r#"{"schema":{"missing":"INTEGER"}}"#).unwrap_err();
        assert!(e.message.contains("missing"));
    }

    #[test]
    fn reports_errors_with_lines() {
        let s = Scratch::new();
        let e = s.convert(b"a,b\n1,2\n3\n", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("line 3"), "{}", e.message);
        let e = s.convert(b"a,b\n1,\"x\n", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("never closed"), "{}", e.message);
        let e = s.convert(b"a,b\n1,\xff\n", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("UTF-8") && e.message.contains("line 2"), "{}", e.message);
        let e = s.convert(b"a,A\n1,2\n", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("repeats"), "{}", e.message);
        s.convert("\u{c4},\u{e4}\n1,2\n".as_bytes(), Format::Csv, "{}").unwrap();
        let e = s.convert(b"a,b\0c\n1,2\n", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("NUL"), "{}", e.message);
        assert!(s.convert(b"\n \n", Format::Csv, "{}").is_err());
        let e = s.convert(b"id,name\r1,a\r2,b\r", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("CR alone"), "{}", e.message);
        let e = s.convert(b"\xff\xfei\x00d\x00", Format::Csv, "{}").unwrap_err();
        assert!(e.message.contains("UTF-16"), "{}", e.message);
    }

    #[test]
    fn invalid_utf8_outranks_earlier_errors_however_the_file_is_chunked() {
        // About 50 chunks of 64 KiB: the earlier error and the invalid byte land in different chunks.
        let s = Scratch::new();
        let mut csv = b"a,b\n1,\"x\"y\n".to_vec();
        for i in 0..300_000 {
            csv.extend_from_slice(format!("{i},{i}\n").as_bytes());
        }
        csv.extend_from_slice(b"9,\xff\n");
        let e = s.convert(&csv, Format::Csv, r#"{"maxRowGroupRows":1000}"#).unwrap_err();
        assert!(e.message.contains("UTF-8") && e.message.contains("line 300003"), "{}", e.message);
        csv[6..9].copy_from_slice(b"1,x");
        let e = s
            .convert(&csv, Format::Csv, r#"{"maxRowGroupRows":1000,"schema":{"b":"INTEGER"}}"#)
            .unwrap_err();
        assert!(e.message.contains("UTF-8") && e.message.contains("line 300003"), "{}", e.message);
    }

    #[test]
    fn header_only_and_bom_and_delimiter() {
        let s = Scratch::new();
        let summary = s.convert(b"\xef\xbb\xbfid;name\n", Format::Csv, r#"{"delimiter":";"}"#).unwrap();
        assert_eq!(summary.rows, 0);
        assert_eq!(summary.columns[0].0, "id");
        let summary = s.convert(b"id;name\r\n1;\"a;b\"\r\n", Format::Csv, r#"{"delimiter":";"}"#).unwrap();
        assert_eq!(summary.rows, 1);
        assert_eq!(s.table().column(1).as_string::<i32>().value(0), "a;b");
    }
}
