//! JSON records (a top-level array of objects, or objects separated by whitespace such as NDJSON)
//! converted in parallel with lossless type inference.
//!
//! A small strict parser (RFC 8259: no trailing commas, comments, `NaN` or unescaped control
//! characters) reads values without building a document tree and keeps every number's original text,
//! so decimals are converted exactly. Field types follow [`crate::scalar`]; additionally:
//!
//! * JSON strings are never turned into numbers or booleans, only into ISO dates and timestamps.
//! * A field holding different kinds of values (say a number in one record and a string in another)
//!   becomes VARCHAR with every value's exact JSON text.
//! * Objects become STRUCTs and arrays become LISTs; a field that is an object in one record and a
//!   scalar in another becomes VARCHAR holding the JSON text.
//! * Duplicate keys within one object, and keys that differ only in case, are rejected rather than
//!   silently dropping a value (DuckDB column names are case-insensitive).

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use arrow_array::{ArrayRef, ListArray, RecordBatch, StructArray};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema};

use crate::{
    Cancel, Error, Summary,
    columns::{Builder, preview},
    host::Output,
    pipeline::{self, Stop, WriterConfig},
    scalar::{Infer, NumberShape, duckdb_name},
};

struct JsonError {
    offset: usize,
    message: String,
}

type JResult<T> = Result<T, JsonError>;

fn err<T>(offset: usize, message: impl Into<String>) -> JResult<T> {
    Err(JsonError { offset, message: message.into() })
}

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

#[inline]
fn is_ws(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r')
}

impl<'a> Reader<'a> {
    #[inline]
    fn ws(&mut self) {
        while self.pos < self.data.len() && is_ws(self.data[self.pos]) {
            self.pos += 1;
        }
    }

    #[inline]
    fn peek(&mut self) -> Option<u8> {
        self.ws();
        self.data.get(self.pos).copied()
    }

    fn expect(&mut self, c: u8, what: &str) -> JResult<()> {
        if self.peek() == Some(c) {
            self.pos += 1;
            Ok(())
        } else {
            err(self.pos, format!("expected {what}"))
        }
    }

    fn literal(&mut self, word: &[u8]) -> JResult<()> {
        if self.data[self.pos..].starts_with(word) {
            self.pos += word.len();
            Ok(())
        } else {
            err(self.pos, "invalid literal (expected true, false or null)")
        }
    }

    fn number(&mut self) -> JResult<&'a [u8]> {
        let start = self.pos;
        while self.pos < self.data.len() && matches!(self.data[self.pos], b'0'..=b'9' | b'-' | b'+' | b'.' | b'e' | b'E') {
            self.pos += 1;
        }
        let raw = &self.data[start..self.pos];
        if NumberShape::parse(raw).is_none() {
            return err(start, format!("invalid JSON number {}", preview(raw)));
        }
        Ok(raw)
    }

    /// Reads a string at `pos` (which holds the opening quote). The input was validated as UTF-8.
    fn string<'s>(&mut self, scratch: &'s mut String) -> JResult<&'s str>
    where
        'a: 's,
    {
        let start = self.pos + 1;
        let mut i = start;
        let data = self.data;
        loop {
            let Some(k) = memchr::memchr2(b'"', b'\\', &data[i..]) else {
                return err(self.pos, "a string is never closed");
            };
            let at = i + k;
            if data[i..at].iter().any(|&b| b < 0x20) {
                return err(i, "a control character inside a string must be escaped");
            }
            if data[at] == b'"' {
                self.pos = at + 1;
                return Ok(unsafe { std::str::from_utf8_unchecked(&data[start..at]) });
            }
            // An escape: decode the whole string into scratch.
            scratch.clear();
            scratch.push_str(unsafe { std::str::from_utf8_unchecked(&data[start..at]) });
            i = at;
            loop {
                match data.get(i) {
                    None => return err(self.pos, "a string is never closed"),
                    Some(b'"') => {
                        self.pos = i + 1;
                        return Ok(scratch.as_str());
                    }
                    Some(b'\\') => {
                        let escape = *data.get(i + 1).ok_or(JsonError { offset: i, message: "bad escape".into() })?;
                        i += 2;
                        let c = match escape {
                            b'"' => '"',
                            b'\\' => '\\',
                            b'/' => '/',
                            b'b' => '\u{8}',
                            b'f' => '\u{c}',
                            b'n' => '\n',
                            b'r' => '\r',
                            b't' => '\t',
                            b'u' => {
                                let hi = self.hex4(i)?;
                                i += 4;
                                let code = if (0xD800..0xDC00).contains(&hi) {
                                    if data.get(i) != Some(&b'\\') || data.get(i + 1) != Some(&b'u') {
                                        return err(i, "an unpaired UTF-16 surrogate escape");
                                    }
                                    let lo = self.hex4(i + 2)?;
                                    if !(0xDC00..0xE000).contains(&lo) {
                                        return err(i, "an unpaired UTF-16 surrogate escape");
                                    }
                                    i += 6;
                                    0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00)
                                } else if (0xDC00..0xE000).contains(&hi) {
                                    return err(i - 6, "an unpaired UTF-16 surrogate escape");
                                } else {
                                    hi
                                };
                                char::from_u32(code).ok_or(JsonError { offset: i, message: "bad \\u escape".into() })?
                            }
                            _ => return err(i - 2, "an invalid escape sequence"),
                        };
                        scratch.push(c);
                    }
                    Some(_) => {
                        let end = memchr::memchr2(b'"', b'\\', &data[i..]).map_or(data.len(), |k| i + k);
                        if data[i..end].iter().any(|&b| b < 0x20) {
                            return err(i, "a control character inside a string must be escaped");
                        }
                        scratch.push_str(unsafe { std::str::from_utf8_unchecked(&data[i..end]) });
                        i = end;
                    }
                }
            }
        }
    }

    fn hex4(&self, at: usize) -> JResult<u32> {
        let digits = self.data.get(at..at + 4).ok_or(JsonError { offset: at, message: "bad \\u escape".into() })?;
        let text = std::str::from_utf8(digits).ok();
        text.and_then(|t| u32::from_str_radix(t, 16).ok())
            .filter(|_| digits.iter().all(u8::is_ascii_hexdigit))
            .ok_or(JsonError { offset: at, message: "bad \\u escape".into() })
    }

    /// Validates and skips one value, returning its exact text.
    fn skip_value(&mut self, scratch: &mut String, depth: usize) -> JResult<&'a [u8]> {
        if depth > 512 {
            return err(self.pos, "JSON nesting is deeper than 512 levels");
        }
        let c = self.peek().ok_or(JsonError { offset: self.pos, message: "expected a value".into() })?;
        let start = self.pos;
        match c {
            b'{' => {
                self.pos += 1;
                if self.peek() == Some(b'}') {
                    self.pos += 1;
                } else {
                    loop {
                        if self.peek() != Some(b'"') {
                            return err(self.pos, "expected a property name");
                        }
                        self.string(scratch)?;
                        self.expect(b':', "':'")?;
                        self.skip_value(scratch, depth + 1)?;
                        match self.peek() {
                            Some(b',') => self.pos += 1,
                            Some(b'}') => {
                                self.pos += 1;
                                break;
                            }
                            _ => return err(self.pos, "expected ',' or '}'"),
                        }
                    }
                }
            }
            b'[' => {
                self.pos += 1;
                if self.peek() == Some(b']') {
                    self.pos += 1;
                } else {
                    loop {
                        self.skip_value(scratch, depth + 1)?;
                        match self.peek() {
                            Some(b',') => self.pos += 1,
                            Some(b']') => {
                                self.pos += 1;
                                break;
                            }
                            _ => return err(self.pos, "expected ',' or ']'"),
                        }
                    }
                }
            }
            b'"' => {
                self.string(scratch)?;
            }
            b't' => self.literal(b"true")?,
            b'f' => self.literal(b"false")?,
            b'n' => self.literal(b"null")?,
            _ => {
                self.number()?;
            }
        }
        Ok(&self.data[start..self.pos])
    }
}

const OBJECT: u8 = 1;
const ARRAY: u8 = 2;
const SCALAR: u8 = 4;

/// The inferred shape of every value seen at one position (a column, a struct field or list items).
#[derive(Default, Clone)]
struct Node {
    kinds: u8,
    scalar: Infer,
    fields: Vec<(String, Node)>,
    index: HashMap<String, usize>,
    item: Option<Box<Node>>,
    stamp: u64,
}

struct Ctx {
    stamp: u64,
    scratch: String,
}

impl Node {
    fn observe(&mut self, r: &mut Reader<'_>, ctx: &mut Ctx, depth: usize) -> JResult<()> {
        if depth > 512 {
            return err(r.pos, "JSON nesting is deeper than 512 levels");
        }
        match r.peek() {
            Some(b'{') => {
                self.kinds |= OBJECT;
                r.pos += 1;
                ctx.stamp += 1;
                let stamp = ctx.stamp;
                if r.peek() == Some(b'}') {
                    r.pos += 1;
                    return Ok(());
                }
                loop {
                    if r.peek() != Some(b'"') {
                        return err(r.pos, "expected a property name");
                    }
                    let key_at = r.pos;
                    let key = r.string(&mut ctx.scratch)?;
                    let i = match self.index.get(key) {
                        Some(&i) => i,
                        None => {
                            let key = key.to_string();
                            self.index.insert(key.clone(), self.fields.len());
                            self.fields.push((key, Node::default()));
                            self.fields.len() - 1
                        }
                    };
                    let child = &mut self.fields[i].1;
                    if child.stamp == stamp {
                        return err(key_at, format!("duplicate key {:?} in one object", self.fields[i].0));
                    }
                    child.stamp = stamp;
                    r.expect(b':', "':'")?;
                    self.fields[i].1.observe(r, ctx, depth + 1)?;
                    match r.peek() {
                        Some(b',') => r.pos += 1,
                        Some(b'}') => {
                            r.pos += 1;
                            return Ok(());
                        }
                        _ => return err(r.pos, "expected ',' or '}'"),
                    }
                }
            }
            Some(b'[') => {
                self.kinds |= ARRAY;
                r.pos += 1;
                let item = self.item.get_or_insert_with(Default::default);
                if r.peek() == Some(b']') {
                    r.pos += 1;
                    return Ok(());
                }
                loop {
                    item.observe(r, ctx, depth + 1)?;
                    match r.peek() {
                        Some(b',') => r.pos += 1,
                        Some(b']') => {
                            r.pos += 1;
                            return Ok(());
                        }
                        _ => return err(r.pos, "expected ',' or ']'"),
                    }
                }
            }
            Some(b'"') => {
                self.kinds |= SCALAR;
                let s = r.string(&mut ctx.scratch)?;
                self.scalar.observe_json_string(s.as_bytes());
                Ok(())
            }
            Some(b't') => {
                r.literal(b"true")?;
                self.kinds |= SCALAR;
                self.scalar.observe_json_bool();
                Ok(())
            }
            Some(b'f') => {
                r.literal(b"false")?;
                self.kinds |= SCALAR;
                self.scalar.observe_json_bool();
                Ok(())
            }
            Some(b'n') => r.literal(b"null"),
            Some(_) => {
                let raw = r.number()?;
                self.kinds |= SCALAR;
                self.scalar.observe_json_number(raw);
                Ok(())
            }
            None => err(r.pos, "expected a value"),
        }
    }

    fn merge(&mut self, other: &Node) {
        self.kinds |= other.kinds;
        self.scalar.merge(&other.scalar);
        for (name, node) in &other.fields {
            match self.index.get(name) {
                Some(&i) => self.fields[i].1.merge(node),
                None => {
                    self.index.insert(name.clone(), self.fields.len());
                    self.fields.push((name.clone(), node.clone()));
                }
            }
        }
        if let Some(item) = &other.item {
            self.item.get_or_insert_with(Default::default).merge(item);
        }
    }

    fn data_type(&self, path: &str) -> Result<DataType, Error> {
        Ok(match self.kinds {
            0 => DataType::Utf8,
            OBJECT if !self.fields.is_empty() => DataType::Struct(struct_fields(&self.fields, path)?),
            ARRAY => {
                let item = match &self.item {
                    Some(item) => item.data_type(&format!("{path}[]"))?,
                    None => DataType::Utf8,
                };
                DataType::List(Arc::new(Field::new("item", item, true)))
            }
            SCALAR => self.scalar.finish(),
            _ => DataType::Utf8,
        })
    }
}

fn struct_fields(fields: &[(String, Node)], path: &str) -> Result<Fields, Error> {
    let mut lower = HashSet::new();
    fields
        .iter()
        .map(|(name, node)| {
            let full = if path.is_empty() { name.clone() } else { format!("{path}.{name}") };
            if name.is_empty() {
                return Err(Error::invalid(format!("a JSON key under {path:?} is empty")));
            }
            if !lower.insert(name.to_ascii_lowercase()) {
                return Err(Error::invalid(format!(
                    "JSON keys {full:?} and another differ only in case; DuckDB column names are case-insensitive"
                )));
            }
            Ok(Field::new(name, node.data_type(&full)?, true))
        })
        .collect()
}

/// The deepest Parquet definition level a column may have: DuckDB reads levels as bytes, and fails (invalidating the
/// whole database) on a file with deeper ones.
const MAX_LEVEL: usize = 255;

/// The largest definition level of a nullable column of this type: one per optional level, two per list.
fn max_definition(data_type: &DataType) -> usize {
    match data_type {
        DataType::Struct(fields) => 1 + fields.iter().map(|f| max_definition(f.data_type())).max().unwrap_or(0),
        DataType::List(item) => 2 + max_definition(item.data_type()),
        _ => 1,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum ScalarKind {
    Text,
    Bool,
    Number,
    Temporal,
}

enum JBuilder {
    Scalar(Builder, ScalarKind),
    Struct {
        fields: Fields,
        index: HashMap<String, usize>,
        children: Vec<JBuilder>,
        stamps: Vec<u64>,
        nulls: NullBufferBuilder,
    },
    List {
        field: Arc<Field>,
        item: Box<JBuilder>,
        offsets: Vec<i32>,
        nulls: NullBufferBuilder,
    },
}

impl JBuilder {
    fn new(data_type: &DataType, capacity: usize) -> Result<Self, Error> {
        Ok(match data_type {
            DataType::Struct(fields) => Self::Struct {
                index: fields.iter().enumerate().map(|(i, f)| (f.name().clone(), i)).collect(),
                children: fields.iter().map(|f| JBuilder::new(f.data_type(), capacity)).collect::<Result<_, _>>()?,
                stamps: vec![0; fields.len()],
                nulls: NullBufferBuilder::new(capacity),
                fields: fields.clone(),
            },
            DataType::List(field) => {
                let mut offsets = Vec::with_capacity(capacity + 1);
                offsets.push(0);
                Self::List {
                    item: Box::new(JBuilder::new(field.data_type(), capacity)?),
                    field: Arc::clone(field),
                    offsets,
                    nulls: NullBufferBuilder::new(capacity),
                }
            }
            other => {
                let kind = match other {
                    DataType::Utf8 => ScalarKind::Text,
                    DataType::Boolean => ScalarKind::Bool,
                    DataType::Date32 | DataType::Timestamp(..) | DataType::Time64(_) => ScalarKind::Temporal,
                    _ => ScalarKind::Number,
                };
                Self::Scalar(Builder::new(other, capacity)?, kind)
            }
        })
    }

    fn append_null(&mut self) {
        match self {
            Self::Scalar(b, _) => b.append_null(),
            Self::Struct { children, nulls, .. } => {
                nulls.append_null();
                children.iter_mut().for_each(JBuilder::append_null);
            }
            Self::List { offsets, nulls, .. } => {
                offsets.push(*offsets.last().unwrap());
                nulls.append_null();
            }
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Scalar(..) => 0,
            Self::Struct { nulls, .. } | Self::List { nulls, .. } => nulls.len(),
        }
    }

    fn append(&mut self, r: &mut Reader<'_>, ctx: &mut Ctx, depth: usize) -> JResult<()> {
        let next = r.peek();
        let at = r.pos;
        if next == Some(b'n') {
            r.literal(b"null")?;
            self.append_null();
            return Ok(());
        }
        match self {
            Self::Scalar(b, kind) => {
                let kind = *kind;
                let result = match next {
                    Some(b'"') => {
                        let s = r.string(&mut ctx.scratch)?;
                        if kind == ScalarKind::Text {
                            b.append_str(s);
                            Ok(())
                        } else {
                            b.append_parsed(s.as_bytes())
                        }
                    }
                    Some(b't' | b'f') => {
                        let v = next == Some(b't');
                        r.literal(if v { b"true" } else { b"false" })?;
                        match kind {
                            ScalarKind::Text => {
                                b.append_str(if v { "true" } else { "false" });
                                Ok(())
                            }
                            ScalarKind::Bool => b.append_parsed(if v { b"true" } else { b"false" }),
                            _ => Err("is a boolean".into()),
                        }
                    }
                    Some(b'{' | b'[') => {
                        let raw = r.skip_value(&mut ctx.scratch, depth)?;
                        if kind == ScalarKind::Text {
                            b.append_str(unsafe { std::str::from_utf8_unchecked(raw) });
                            Ok(())
                        } else {
                            Err("is an object or array".into())
                        }
                    }
                    Some(_) => {
                        let raw = r.number()?;
                        match kind {
                            ScalarKind::Text => {
                                b.append_str(unsafe { std::str::from_utf8_unchecked(raw) });
                                Ok(())
                            }
                            ScalarKind::Number => b.append_parsed(raw),
                            _ => Err("is a number".into()),
                        }
                    }
                    None => return err(at, "expected a value"),
                };
                result.map_err(|m| JsonError { offset: at, message: format!("value {} {m}", preview(&r.data[at..r.pos])) })
            }
            Self::Struct { fields, index, children, stamps, nulls } => {
                if next != Some(b'{') {
                    return err(at, "expected an object");
                }
                r.pos += 1;
                ctx.stamp += 1;
                let stamp = ctx.stamp;
                if r.peek() == Some(b'}') {
                    r.pos += 1;
                } else {
                    loop {
                        if r.peek() != Some(b'"') {
                            return err(r.pos, "expected a property name");
                        }
                        let key_at = r.pos;
                        let key = r.string(&mut ctx.scratch)?;
                        let slot = index.get(key).copied();
                        r.expect(b':', "':'")?;
                        match slot {
                            Some(i) => {
                                if stamps[i] == stamp {
                                    return err(key_at, "duplicate key in one object");
                                }
                                stamps[i] = stamp;
                                children[i].append(r, ctx, depth + 1).map_err(|mut e| {
                                    e.message = format!("field {:?}: {}", fields[i].name(), e.message);
                                    e
                                })?;
                            }
                            None => {
                                r.skip_value(&mut ctx.scratch, depth + 1)?;
                            }
                        }
                        match r.peek() {
                            Some(b',') => r.pos += 1,
                            Some(b'}') => {
                                r.pos += 1;
                                break;
                            }
                            _ => return err(r.pos, "expected ',' or '}'"),
                        }
                    }
                }
                for (child, s) in children.iter_mut().zip(stamps.iter()) {
                    if *s != stamp {
                        child.append_null();
                    }
                }
                nulls.append_non_null();
                Ok(())
            }
            Self::List { item, offsets, nulls, .. } => {
                if next != Some(b'[') {
                    return err(at, "expected an array");
                }
                r.pos += 1;
                let mut count = 0i64;
                if r.peek() == Some(b']') {
                    r.pos += 1;
                } else {
                    loop {
                        item.append(r, ctx, depth + 1)?;
                        count += 1;
                        match r.peek() {
                            Some(b',') => r.pos += 1,
                            Some(b']') => {
                                r.pos += 1;
                                break;
                            }
                            _ => return err(r.pos, "expected ',' or ']'"),
                        }
                    }
                }
                let last = *offsets.last().unwrap() as i64;
                let end = i32::try_from(last + count).map_err(|_| JsonError { offset: at, message: "list too long".into() })?;
                offsets.push(end);
                nulls.append_non_null();
                Ok(())
            }
        }
    }

    fn finish(&mut self) -> Result<ArrayRef, Error> {
        Ok(match self {
            Self::Scalar(b, _) => b.finish(),
            Self::Struct { fields, children, nulls, .. } => {
                let arrays = children.iter_mut().map(JBuilder::finish).collect::<Result<Vec<_>, _>>()?;
                Arc::new(StructArray::try_new(fields.clone(), arrays, nulls.finish())?)
            }
            Self::List { field, item, offsets, nulls } => {
                let offsets = OffsetBuffer::new(ScalarBuffer::from(std::mem::replace(offsets, vec![0])));
                Arc::new(ListArray::try_new(Arc::clone(field), offsets, item.finish()?, nulls.finish())?)
            }
        })
    }
}

/// Where the records are and how they are separated.
struct Layout {
    start: usize,
    end: usize,
    array: bool,
}

fn layout(bytes: &[u8]) -> Result<Layout, Error> {
    let start = bytes.iter().position(|&b| !is_ws(b)).ok_or_else(|| Error::invalid("the upload is empty"))?;
    match bytes[start] {
        b'[' => {
            let end = bytes.iter().rposition(|&b| !is_ws(b)).unwrap();
            if bytes[end] != b']' || end == start {
                return Err(Error::invalid("a JSON array upload must end with ']'"));
            }
            Ok(Layout { start: start + 1, end, array: true })
        }
        b'{' => Ok(Layout { start, end: bytes.len(), array: false }),
        _ => Err(Error::invalid("expected a JSON array of objects or one object per line")),
    }
}

/// Chunk boundaries right after a top-level record's closing brace, roughly `target` bytes apart.
///
/// The scan only looks for record ends and never reports an error: where the input stops making sense (a string that
/// never closes, a closing bracket too many) it stops splitting, and the parser reports the first error, which is
/// therefore the same whatever the input's size or the number of threads.
fn chunk_bounds(bytes: &[u8], layout: &Layout, target: usize) -> Vec<usize> {
    let mut bounds = vec![layout.start];
    if layout.end - layout.start > target {
        let mut depth: i64 = 0;
        let mut i = layout.start;
        let mut next = layout.start + target;
        'scan: while i < layout.end {
            match bytes[i] {
                b'"' => {
                    let mut j = i + 1;
                    loop {
                        match memchr::memchr2(b'"', b'\\', &bytes[j..layout.end]) {
                            None => break 'scan,
                            Some(k) if bytes[j + k] == b'\\' => {
                                j += k + 2;
                                if j > layout.end {
                                    break 'scan;
                                }
                            }
                            Some(k) => {
                                i = j + k;
                                break;
                            }
                        }
                    }
                }
                b'{' | b'[' => depth += 1,
                b'}' | b']' => {
                    depth -= 1;
                    if depth < 0 {
                        break;
                    }
                    if depth == 0 && i + 1 >= next && i + 1 < layout.end {
                        bounds.push(i + 1);
                        next = i + 1 + target;
                    }
                }
                _ => {}
            }
            i += 1;
        }
    }
    bounds.push(layout.end);
    bounds
}

/// Visits each record in one chunk. `first` is true for the first chunk of an array upload.
fn for_each_record(
    r: &mut Reader<'_>,
    end: usize,
    array: bool,
    first_chunk: bool,
    stop: &Stop<'_>,
    mut visit: impl FnMut(&mut Reader<'_>) -> JResult<()>,
) -> Result<Result<usize, JsonError>, Error> {
    let mut count = 0usize;
    let mut first = first_chunk;
    loop {
        r.ws();
        if r.pos >= end {
            return Ok(Ok(count));
        }
        if array && !first {
            if r.data[r.pos] != b',' {
                return Ok(err(r.pos, "expected ',' between records"));
            }
            r.pos += 1;
            r.ws();
        }
        first = false;
        if r.pos >= end || r.data[r.pos] != b'{' {
            return Ok(err(r.pos, if array { "each array element must be an object" } else { "expected an object" }));
        }
        if let Err(e) = visit(r) {
            return Ok(Err(e));
        }
        count += 1;
        if count % 8192 == 0 {
            stop.check()?;
        }
    }
}

pub(crate) fn convert(
    bytes: &[u8],
    explicit: Option<Vec<Field>>,
    output: &Arc<Output>,
    writer: &WriterConfig,
    cancel: &Cancel,
) -> Result<Summary, Error> {
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let line_of = |offset: usize| 1 + bytes[..offset.min(bytes.len())].iter().filter(|&&b| b == b'\n').count();
    let fail = |e: JsonError| {
        Error::invalid(format!("JSON error on line {} (byte {}): {}", line_of(e.offset), e.offset, e.message))
    };
    if let Err(e) = simdutf8::basic::from_utf8(bytes) {
        let _ = e;
        let valid = simdutf8::compat::from_utf8(bytes).map_or_else(|e| e.valid_up_to(), |_| bytes.len());
        return Err(Error::invalid(format!("the JSON is not valid UTF-8 at line {} (byte {valid})", line_of(valid))));
    }
    let layout = layout(bytes)?;
    let target = (bytes.len() / (pipeline::threads() * 2).max(1)).clamp(1 << 20, 16 << 20);
    let bounds = chunk_bounds(bytes, &layout, target);
    let chunks = bounds.len() - 1;
    let reader = |i: usize| Reader { data: &bytes[..bounds[i + 1]], pos: bounds[i] };

    let (fields, counts): (Vec<Field>, Option<Vec<usize>>) = match explicit {
        Some(fields) => (fields, None),
        None => {
            let mut root = Node::default();
            let mut counts = Vec::with_capacity(chunks);
            let infer = |i: usize, stop: &Stop<'_>| -> Result<(Node, usize), Error> {
                let mut r = reader(i);
                let mut node = Node::default();
                let mut ctx = Ctx { stamp: 0, scratch: String::new() };
                let rows = for_each_record(&mut r, bounds[i + 1], layout.array, i == 0, stop, |r| node.observe(r, &mut ctx, 0))?
                    .map_err(fail)?;
                Ok((node, rows))
            };
            pipeline::run_ordered(
                chunks,
                &infer,
                |_, (node, rows)| {
                    root.merge(&node);
                    counts.push(rows);
                    Ok(())
                },
                cancel,
            )?;
            if root.fields.is_empty() {
                return Err(Error::invalid(
                    "the JSON has no fields to infer columns from (an empty array or only empty objects); send X-Parquet-Schema",
                ));
            }
            let fields = struct_fields(&root.fields, "")?;
            if fields.iter().any(|f| max_definition(f.data_type()) > MAX_LEVEL) {
                return Err(Error::invalid(format!(
                    "the JSON nests lists and objects too deeply for Parquet readers (more than {MAX_LEVEL} levels)"
                )));
            }
            (fields.iter().map(|f| f.as_ref().clone()).collect(), Some(counts))
        }
    };

    let schema = Arc::new(Schema::new(fields));
    let record_type = DataType::Struct(schema.fields().clone());
    let build = |i: usize, stop: &Stop<'_>| -> Result<Vec<Vec<RecordBatch>>, Error> {
        let capacity = counts.as_ref().map_or(1024, |c| c[i]);
        let mut builder = JBuilder::new(&record_type, capacity)?;
        let mut r = reader(i);
        let mut ctx = Ctx { stamp: 0, scratch: String::new() };
        for_each_record(&mut r, bounds[i + 1], layout.array, i == 0, stop, |r| builder.append(r, &mut ctx, 0))?
            .map_err(fail)?;
        let rows = builder.len();
        let JBuilder::Struct { children, .. } = &mut builder else { unreachable!() };
        let arrays = children.iter_mut().map(JBuilder::finish).collect::<Result<Vec<_>, _>>()?;
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&schema),
            arrays,
            &arrow_array::RecordBatchOptions::new().with_row_count(Some(rows)),
        )?;
        Ok(pipeline::split_groups(vec![batch], writer.max_row_group_rows))
    };
    // With inferred types every record already parsed and every value fits, so the output streams from the start.
    let rows_known = counts.as_ref().map(|c| c.iter().sum::<usize>() as u64);
    let (rows, row_groups) =
        pipeline::write_parquet(output, Arc::clone(&schema), writer, chunks, &build, cancel, rows_known)?;
    Ok(Summary {
        rows,
        row_groups,
        columns: schema.fields().iter().map(|f| (f.name().clone(), duckdb_name(f.data_type()))).collect(),
    })
}

#[cfg(test)]
mod tests {
    use crate::{Format, test_support::Scratch};
    use arrow_array::{Array, Decimal128Array, cast::AsArray, types::*};

    #[test]
    fn exact_decimals_and_text_kept() {
        let s = Scratch::new();
        let summary = s
            .convert(
                br#"[{"v":123456789123456789.123456,"zip":"00501","n":1,"when":"2025-01-31T10:00:00Z","flag":true},
                    {"v":null,"zip":"02134","n":2.5,"when":"2025-01-31T11:00:00+01:00","flag":false}]"#,
                Format::Json,
                "{}",
            )
            .unwrap();
        let types: Vec<_> = summary.columns.iter().map(|(n, t)| format!("{n}:{t}")).collect();
        assert_eq!(types, ["v:DECIMAL(38,6)", "zip:VARCHAR", "n:DECIMAL(18,1)", "when:TIMESTAMPTZ", "flag:BOOLEAN"]);
        let t = s.table();
        let v = t.column(0).as_any().downcast_ref::<Decimal128Array>().unwrap();
        assert_eq!(v.value(0), 123456789123456789123456);
        assert!(v.is_null(1));
        assert_eq!(t.column(1).as_string::<i32>().value(0), "00501");
        let when = t.column(3).as_primitive::<TimestampMicrosecondType>();
        assert_eq!(when.value(0), when.value(1));
    }

    #[test]
    fn mixed_kinds_become_exact_text_and_nesting_is_kept() {
        let s = Scratch::new();
        let summary = s
            .convert(
                b"{\"id\":1,\"m\":5,\"o\":{\"a\":1.50,\"tags\":[\"x\"]},\"x\":{\"k\":1}}\n{\"id\":2,\"m\":\"five\",\"o\":null,\"x\":7}\n\n{\"id\":3}",
                Format::Json,
                "{}",
            )
            .unwrap();
        assert_eq!(summary.rows, 3);
        let types: Vec<_> = summary.columns.iter().map(|(_, t)| t.as_str()).collect();
        assert_eq!(types, ["BIGINT", "VARCHAR", "STRUCT(\"a\" DECIMAL(18,2), \"tags\" VARCHAR[])", "VARCHAR"]);
        let t = s.table();
        let m = t.column(1).as_string::<i32>();
        assert_eq!((m.value(0), m.value(1)), ("5", "five"));
        assert!(m.is_null(2));
        let x = t.column(3).as_string::<i32>();
        assert_eq!((x.value(0), x.value(1)), ("{\"k\":1}", "7"));
        let o = t.column(2).as_struct();
        assert!(o.is_null(1) && o.is_null(2) && !o.is_null(0));
        assert_eq!(o.column(0).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), 150);
    }

    #[test]
    fn rejects_malformed_json() {
        let s = Scratch::new();
        for bad in [
            &b"[{\"a\":1},]"[..],
            b"[{\"a\":1}",
            b"[1]",
            b"{\"a\":1,}",
            b"{\"a\":NaN}",
            b"{\"a\":01}",
            b"{\"a\":1,\"a\":2}",
            b"{\"a\":1}\n{\"A\":2}",
            b"{\"a\":\"x\ny\"}",
            b"{\"a\":\"\\ud800\"}",
            b"[]",
            b"  ",
        ] {
            assert!(s.convert(bad, Format::Json, "{}").is_err(), "{:?}", String::from_utf8_lossy(bad));
        }
        let e = s.convert(b"{\"a\":1}\n{\"a\":2,}", Format::Json, "{}").unwrap_err();
        assert!(e.message.contains("line 2"), "{}", e.message);
    }

    #[test]
    fn explicit_schema_and_empty_array() {
        let s = Scratch::new();
        let summary = s.convert(b"[]", Format::Json, r#"{"schema":{"id":"INTEGER"}}"#).unwrap();
        assert_eq!(summary.rows, 0);
        s.convert(br#"[{"amount":"12.50","id":1,"skip":{"x":1}}]"#, Format::Json, r#"{"schema":{"id":"BIGINT","amount":"DECIMAL(10,2)"}}"#)
            .unwrap();
        let t = s.table();
        assert_eq!(t.num_columns(), 2);
        assert_eq!(t.column(1).as_any().downcast_ref::<Decimal128Array>().unwrap().value(0), 1250);
        let e = s
            .convert(br#"[{"amount":1.234}]"#, Format::Json, r#"{"schema":{"amount":"DECIMAL(10,2)"}}"#)
            .unwrap_err();
        assert!(e.message.contains("1.234"), "{}", e.message);
    }

    #[test]
    fn errors_do_not_depend_on_the_input_size() {
        // A missing colon early on, and a closing brace too many far later: whether the input is one chunk or many,
        // the error is the first one, as a serial parse meets it.
        let s = Scratch::new();
        let line = br#"{"id":1,"name":"x"}"#;
        let mut small = Vec::new();
        for _ in 0..100 {
            small.extend_from_slice(line);
            small.push(b'\n');
        }
        small.extend_from_slice(b"{\"id\" 2}\n");
        let mut large = small.clone();
        for _ in 0..200_000 {
            large.extend_from_slice(line);
            large.push(b'\n');
        }
        small.extend_from_slice(b"}}\n");
        large.extend_from_slice(b"}}\n");
        let a = s.convert(&small, Format::Json, "{}").unwrap_err();
        let b = s.convert(&large, Format::Json, "{}").unwrap_err();
        assert_eq!(a.message, b.message);
        assert!(a.message.contains("line 101 (byte 2006): expected ':'"), "{}", a.message);
        let c = s.convert(&large[..large.len() - 3], Format::Json, "{}").unwrap_err();
        assert_eq!(c.message, a.message);
    }

    #[test]
    fn nesting_is_limited_to_what_parquet_readers_take() {
        let s = Scratch::new();
        let nested = |lists: usize| format!("{{\"a\":{}1{}}}", "[".repeat(lists), "]".repeat(lists));
        // 127 lists: definition level 255, the most DuckDB reads
        let summary = s.convert(nested(127).as_bytes(), Format::Json, "{}").unwrap();
        assert!(summary.columns[0].1.starts_with("BIGINT[]"));
        for lists in [128, 300, 511] {
            let e = s.convert(nested(lists).as_bytes(), Format::Json, "{}").unwrap_err();
            assert!(e.message.contains("too deeply for Parquet readers (more than 255 levels)"), "{}", e.message);
        }
        let objects = format!("{}1{}", "{\"o\":".repeat(255), "}".repeat(255));
        s.convert(objects.as_bytes(), Format::Json, "{}").unwrap();
        let objects = format!("{}1{}", "{\"o\":".repeat(256), "}".repeat(256));
        assert!(s.convert(objects.as_bytes(), Format::Json, "{}").is_err());
    }

    #[test]
    fn unicode_escapes() {
        let s = Scratch::new();
        s.convert(br#"[{"s":"caf\u00e9 \ud83d\ude00 \"q\" \\ \/"}]"#, Format::Json, "{}").unwrap();
        assert_eq!(s.table().column(0).as_string::<i32>().value(0), "café 😀 \"q\" \\ /");
    }

    #[test]
    fn many_chunks_keep_order() {
        let mut json = String::from("[");
        for i in 0..200_000 {
            if i > 0 {
                json.push(',');
            }
            json.push_str(&format!("{{\"i\":{i},\"s\":\"v{{}}[]{i}\",\"d\":{}.{:02}}}", i / 3, i % 100));
        }
        json.push(']');
        let s = Scratch::new();
        let summary = s.convert(json.as_bytes(), Format::Json, r#"{"maxRowGroupRows":30000}"#).unwrap();
        assert_eq!(summary.rows, 200_000);
        let t = s.table();
        let ids = t.column(0).as_primitive::<Int64Type>();
        assert!((0..200_000).all(|i| ids.value(i) == i as i64));
        assert_eq!(t.column(1).as_string::<i32>().value(1234), "v{}[]1234");
    }
}
