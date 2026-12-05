//! JSON conversion sessions: the input is fed while it is still arriving, and a whole-input JSON conversion is a
//! session fed once. Chunking, types, values and messages match the C library's (`csv-parquet-c/src/json.c`).
//!
//! Records are cut into chunks at top-level record ends at least `target` bytes apart, found by a structural scan of
//! the bytes as they arrive: quote parity (runs of backslashes escape in pairs, as in simdjson) and bracket depth
//! outside strings. A cut is made only once it is certain to lie before the records' end, so the chunks never depend
//! on how the input arrived. Each chunk's shape is inferred on the pool and merged in order. With an exact schema, or
//! expected types (remembered from an earlier upload), chunks are built and written while the input arrives too;
//! expected types are kept only when inference over every record gives the same ones, otherwise what was written is
//! dropped and the chunks are built again with the inferred types. The error reported is the one a serial parse of the
//! whole input meets first: invalid UTF-8 anywhere, then the layout, then the earliest chunk's error.

use std::{
    collections::VecDeque,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::{
    arrow::{ArrowWriter, arrow_writer::ArrowRowGroupWriterFactory},
    file::writer::SerializedFileWriter,
};

use crate::{
    Error, Kind, Summary,
    host::{Host, Output, Sink},
    json::{Ctx, JBuilder, JsonError, MAX_LEVEL, Node, Reader, for_each_record, is_ws, max_definition, struct_fields},
    pipeline::{self, Encoded, Stop},
    scalar::duckdb_name,
    session::{Mode, Span, lock},
};

#[cfg(test)]
thread_local! {
    /// Tests force tiny chunks; per thread, as tests run in parallel.
    pub(crate) static TEST_TARGET: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) struct Options {
    pub(crate) level: i32,
    pub(crate) max_rows: usize,
    pub(crate) mode: Mode,
    /// Exact: the columns to write; expected: every key's guessed type, in order of first appearance.
    pub(crate) schema: Option<Vec<Field>>,
    pub(crate) expected_length: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Build {
    None,
    /// While the input arrives: with an exact schema, or expected types not yet disproved.
    Feed,
    /// After inference.
    After,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Layout {
    Unknown,
    Array,
    Lines,
    Bad,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Until {
    Idle,
    Inferred,
    Written,
}

enum Fail {
    Json(JsonError),
    /// Stopped early: cancelled, an internal failure (recorded), an earlier chunk's failure or a misfit.
    Stopped,
}

/// A record-aligned piece of the records.
struct Chunk {
    index: usize,
    start: usize,
    end: usize,
    /// The input after any byte-order mark, as passed in the call that found the chunk: readable up to `end`.
    span: Span,
    state: Mutex<ChunkState>,
}

#[derive(Default)]
struct ChunkState {
    infer_done: bool,
    infer: Option<Result<(Node, usize), Fail>>,
    build_done: bool,
    speculative: bool,
    build: Option<Result<Vec<Encoded>, Fail>>,
}

/// What builds use: the types, and the writer factory of the file being written.
struct Plan {
    schema: SchemaRef,
    record: DataType,
    factory: ArrowRowGroupWriterFactory,
    max_rows: usize,
    array: bool,
}

/// What the session's tasks share with it.
struct Shared {
    abort: AtomicBool,
    /// Speculative builds stop: aborted, a misfit, or what was built is being dropped.
    spec_stop: AtomicBool,
    misfit: AtomicBool,
    fail_index: AtomicUsize,
    internal: Mutex<Option<Error>>,
    events: Mutex<u64>,
    changed: Condvar,
    outstanding: AtomicUsize,
    builds: AtomicUsize,
}

impl Shared {
    fn spawn(self: &Arc<Self>, task: impl FnOnce(&Shared) + Send + 'static) {
        self.outstanding.fetch_add(1, Ordering::AcqRel);
        let sh = Arc::clone(self);
        pipeline::pool().spawn(move || {
            if let Err(panic) = catch_unwind(AssertUnwindSafe(|| task(&sh))) {
                sh.record_panic(panic);
            }
            sh.outstanding.fetch_sub(1, Ordering::AcqRel);
            *lock(&sh.events) += 1;
            sh.changed.notify_all();
        });
    }

    fn record_internal(&self, e: Error) {
        let mut slot = lock(&self.internal);
        if slot.is_none() {
            *slot = Some(if e.kind == Kind::Internal { e } else { Error::internal(e.message) });
        }
        self.abort.store(true, Ordering::Release);
        self.spec_stop.store(true, Ordering::Release);
    }

    fn record_panic(&self, panic: Box<dyn std::any::Any + Send>) {
        let detail = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or("unknown panic");
        self.record_internal(Error::internal(format!("native conversion failed: {detail}")));
    }
}

/// A task's result: a JSON error, or stopped (an internal failure is recorded on the way).
fn settle<T>(sh: &Shared, result: Result<Result<T, JsonError>, Error>) -> Result<T, Fail> {
    match result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(e)) => Err(Fail::Json(e)),
        Err(e) => {
            if e.kind != Kind::Cancelled {
                sh.record_internal(e);
            }
            Err(Fail::Stopped)
        }
    }
}

fn infer_chunk(sh: &Shared, chunk: &Chunk, array: bool) -> Result<(Node, usize), Fail> {
    let stop = Stop::new(chunk.index, &sh.fail_index, &sh.abort);
    let mut r = Reader { data: &chunk.span.bytes()[..chunk.end], pos: chunk.start };
    let mut node = Node::default();
    let mut ctx = Ctx::new(false);
    let result = for_each_record(&mut r, chunk.end, array, chunk.index == 0, &stop, |r| node.observe(r, &mut ctx, 0));
    settle(sh, result).map(|rows| (node, rows))
}

fn build_chunk(sh: &Shared, chunk: &Chunk, plan: &Plan, speculative: bool, capacity: usize) -> Result<Vec<Encoded>, Fail> {
    let cancelled = if speculative { &sh.spec_stop } else { &sh.abort };
    let stop = Stop::new(chunk.index, &sh.fail_index, cancelled);
    let run = || -> Result<Result<Vec<Encoded>, JsonError>, Error> {
        let mut builder = JBuilder::new(&plan.record, capacity)?;
        let mut r = Reader { data: &chunk.span.bytes()[..chunk.end], pos: chunk.start };
        let mut ctx = Ctx::new(speculative);
        let parsed = for_each_record(&mut r, chunk.end, plan.array, chunk.index == 0, &stop, |r| {
            builder.append(r, &mut ctx, 0)
        })?;
        if let Err(e) = parsed {
            return Ok(Err(e));
        }
        let rows = builder.len();
        let JBuilder::Struct { children, .. } = &mut builder else { unreachable!("records are structs") };
        let arrays = children.iter_mut().map(JBuilder::finish).collect::<Result<Vec<_>, _>>()?;
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&plan.schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?;
        let groups = pipeline::split_groups(vec![batch], plan.max_rows);
        Ok(Ok(pipeline::encode_groups(&plan.factory, &plan.schema, groups, chunk.index, &stop)?))
    };
    settle(sh, run())
}

// ---- the structural scan ----

struct Marks {
    quote: u64,
    backslash: u64,
    open: u64,
    close: u64,
}

/// Quotes, backslashes and brackets ('[' | 0x20 == '{', ']' | 0x20 == '}') in 64 bytes, one bit each.
#[inline]
fn classify(p: &[u8; 64]) -> Marks {
    #[cfg(target_arch = "x86_64")]
    {
        use std::arch::x86_64::*;
        // SAFETY: SSE2 is part of x86_64; the loads read the 64 bytes of `p`.
        unsafe {
            let (quote, backslash, lower) = (_mm_set1_epi8(b'"' as i8), _mm_set1_epi8(b'\\' as i8), _mm_set1_epi8(0x20));
            let (open, close) = (_mm_set1_epi8(b'{' as i8), _mm_set1_epi8(b'}' as i8));
            let mut m = Marks { quote: 0, backslash: 0, open: 0, close: 0 };
            for k in 0..4 {
                let v = _mm_loadu_si128(p.as_ptr().add(16 * k).cast());
                let folded = _mm_or_si128(v, lower);
                let bits = |x: __m128i| (_mm_movemask_epi8(x) as u32 as u64) << (16 * k);
                m.quote |= bits(_mm_cmpeq_epi8(v, quote));
                m.backslash |= bits(_mm_cmpeq_epi8(v, backslash));
                m.open |= bits(_mm_cmpeq_epi8(folded, open));
                m.close |= bits(_mm_cmpeq_epi8(folded, close));
            }
            m
        }
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        let mut m = Marks { quote: 0, backslash: 0, open: 0, close: 0 };
        for (k, &v) in p.iter().enumerate() {
            let folded = v | 0x20;
            m.quote |= ((v == b'"') as u64) << k;
            m.backslash |= ((v == b'\\') as u64) << k;
            m.open |= ((folded == b'{') as u64) << k;
            m.close |= ((folded == b'}') as u64) << k;
        }
        m
    }
}

/// The 64 bytes at `at` (spaces past `end`).
fn load_word(d: &[u8], at: usize, end: usize) -> Marks {
    if end - at >= 64 {
        classify(d[at..at + 64].try_into().expect("64 bytes"))
    } else {
        let mut word = [b' '; 64];
        word[..end - at].copy_from_slice(&d[at..end]);
        classify(&word)
    }
}

/// The bytes escaped by a backslash; `carry`: the first byte of the next word is escaped.
fn escaped_of(backslash: u64, carry: &mut u64) -> u64 {
    const EVEN: u64 = 0x5555_5555_5555_5555;
    let backslash = backslash & !*carry;
    let follows = (backslash << 1) | *carry;
    let odd_starts = backslash & !EVEN & !follows;
    let (sum, overflow) = odd_starts.overflowing_add(backslash);
    *carry = overflow as u64;
    (EVEN ^ (sum << 1)) & follows
}

fn prefix_xor(mut x: u64) -> u64 {
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    x
}

fn line_of(bytes: &[u8], offset: usize) -> usize {
    1 + memchr::memchr_iter(b'\n', &bytes[..offset.min(bytes.len())]).count()
}

/// A JSON conversion fed piece by piece. Used by one thread at a time.
pub(crate) struct JsonSession {
    sh: Arc<Shared>,
    output: Arc<Output>,
    level: i32,
    max_rows: usize,
    mode: Mode,
    /// The types built with: an exact schema, expected types, or (once known) the inferred ones.
    types: Option<SchemaRef>,
    hint: u64,
    target: usize,
    window: usize,
    // the input as of the latest call
    data: Span,
    final_input: bool,
    bom_known: bool,
    skip: usize,
    utf8_valid: usize,
    // the layout
    layout: Layout,
    layout_error: Option<Error>,
    lead: usize,
    start: usize,
    end: usize,
    end_known: bool,
    // the structural scan: whole words from the records' start, resumed where the bytes ran out
    scan_at: usize,
    depth: i64,
    in_string: u64,
    carry: u64,
    from: usize, // a record end at or after this position ends a chunk
    candidates: VecDeque<usize>,
    confirm_scan: usize,
    bounds: Vec<usize>,
    bounds_done: bool,
    // chunks
    chunks: Vec<Arc<Chunk>>,
    chunks_done: bool,
    next_infer: usize,
    next_merge: usize,
    next_build: usize,
    next_write: usize,
    building: Build,
    guessing: bool,
    failed: Option<(usize, JsonError)>,
    root: Node,
    infer_rows: Vec<usize>,
    // the file being written
    plan: Option<Arc<Plan>>,
    file: Option<SerializedFileWriter<Sink>>,
    rows_written: u64,
    row_groups: usize,
    last_poll: Instant,
    failure: Option<Error>,
    finished: bool,
}

impl JsonSession {
    pub(crate) fn open(options: Options, hint: u64) -> JsonSession {
        let mode = if options.schema.is_none() { Mode::Infer } else { options.mode };
        JsonSession {
            sh: Arc::new(Shared {
                abort: AtomicBool::new(false),
                spec_stop: AtomicBool::new(false),
                misfit: AtomicBool::new(false),
                fail_index: AtomicUsize::new(usize::MAX),
                internal: Mutex::new(None),
                events: Mutex::new(0),
                changed: Condvar::new(),
                outstanding: AtomicUsize::new(0),
                builds: AtomicUsize::new(0),
            }),
            output: Output::new(),
            level: options.level,
            max_rows: options.max_rows.max(1),
            mode,
            types: options.schema.map(|fields| Arc::new(Schema::new(fields))),
            hint: if options.expected_length > 0 { options.expected_length } else { hint },
            target: 4 << 20,
            window: pipeline::threads().max(1) + 2,
            data: unsafe { Span::new(std::ptr::null(), 0) },
            final_input: false,
            bom_known: false,
            skip: 0,
            utf8_valid: 0,
            layout: Layout::Unknown,
            layout_error: None,
            lead: 0,
            start: 0,
            end: 0,
            end_known: false,
            scan_at: 0,
            depth: 0,
            in_string: 0,
            carry: 0,
            from: 0,
            candidates: VecDeque::new(),
            confirm_scan: 0,
            bounds: Vec::new(),
            bounds_done: false,
            chunks: Vec::new(),
            chunks_done: false,
            next_infer: 0,
            next_merge: 0,
            next_build: 0,
            next_write: 0,
            building: if mode == Mode::Infer { Build::None } else { Build::Feed },
            guessing: mode == Mode::Expected,
            failed: None,
            root: Node::default(),
            infer_rows: Vec::new(),
            plan: None,
            file: None,
            rows_written: 0,
            row_groups: 0,
            last_poll: Instant::now(),
            failure: None,
            finished: false,
        }
    }

    /// Takes the bytes received so far.
    pub(crate) fn feed(&mut self, data: Span, host: Host) -> Result<(), Error> {
        self.call(data, host, false).map(|_| ())
    }

    /// Takes the complete input and finishes the conversion.
    pub(crate) fn finish(&mut self, data: Span, host: Host) -> Result<Summary, Error> {
        self.call(data, host, true).map(|s| s.expect("a summary at the end"))
    }

    fn call(&mut self, data: Span, host: Host, last: bool) -> Result<Option<Summary>, Error> {
        if let Some(e) = &self.failure {
            return Err(e.clone());
        }
        if self.finished {
            return Err(Error::options("the session is finished"));
        }
        if data.len() < self.data.len() {
            return self.fail(Error::options("the input must keep every byte passed before"));
        }
        self.data = data;
        self.output.set_host(Some(host));
        if last {
            self.final_input = true;
        }
        let result = catch_unwind(AssertUnwindSafe(|| -> Result<Option<Summary>, Error> {
            if self.output.cancelled() {
                return Err(Error::cancelled());
            }
            self.advance()?;
            if last {
                self.complete().map(Some)
            } else {
                self.drive(Until::Idle)?;
                Ok(None)
            }
        }))
        .unwrap_or_else(|panic| {
            let detail = panic
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| panic.downcast_ref::<&str>().copied())
                .unwrap_or("unknown panic");
            Err(Error::internal(format!("native conversion failed: {detail}")))
        });
        self.output.set_host(None);
        if last {
            self.finished = true;
        }
        match result {
            Ok(summary) => Ok(summary),
            Err(e) => self.fail(e),
        }
    }

    fn fail<T>(&mut self, e: Error) -> Result<T, Error> {
        self.sh.abort.store(true, Ordering::Release);
        self.sh.spec_stop.store(true, Ordering::Release);
        self.failure = Some(e.clone());
        Err(e)
    }

    fn poll_cancel(&mut self) {
        if self.last_poll.elapsed() >= Duration::from_millis(50) {
            self.last_poll = Instant::now();
            if self.output.cancelled() {
                self.sh.abort.store(true, Ordering::Release);
                self.sh.spec_stop.store(true, Ordering::Release);
            }
        }
    }

    /// Sleeps until a task finishes (one finished since `seen` was read) or 50 ms pass.
    fn wait_some(&mut self, seen: u64) {
        {
            let events = lock(&self.sh.events);
            if *events == seen {
                let _ = self.sh.changed.wait_timeout(events, Duration::from_millis(50));
            }
        }
        self.poll_cancel();
    }

    fn events(&self) -> u64 {
        *lock(&self.sh.events)
    }

    /// Why the tasks stopped: an internal failure, or cancellation.
    fn aborted(&self) -> Error {
        lock(&self.sh.internal).clone().unwrap_or_else(Error::cancelled)
    }

    /// The input after any byte-order mark: every offset is into it.
    fn bytes(&self) -> &'static [u8] {
        &self.data.bytes()[self.skip..]
    }

    fn json_error(&self, e: &JsonError) -> Error {
        Error::invalid(format!("JSON error on line {} (byte {}): {}", line_of(self.bytes(), e.offset), e.offset, e.message))
    }

    fn target_size(&self) -> usize {
        #[cfg(test)]
        {
            let forced = TEST_TARGET.with(|t| t.get());
            if forced > 0 {
                return forced;
            }
        }
        if self.hint == 0 {
            return 4 << 20;
        }
        let len = self.hint.saturating_sub(self.skip as u64);
        ((len / (pipeline::threads() as u64 * 2).max(1)) as usize).clamp(1 << 20, 16 << 20)
    }

    // ---- the input ----

    /// Does what the bytes so far allow. Invalid UTF-8 is returned as soon as it is certain; every other error waits
    /// for the complete input, since invalid UTF-8 later on would outrank it.
    fn advance(&mut self) -> Result<(), Error> {
        if !self.bom_known {
            let all = self.data.bytes();
            if !self.final_input && all.len() < 3 {
                return Ok(());
            }
            self.skip = if all.starts_with(b"\xef\xbb\xbf") { 3 } else { 0 };
            self.bom_known = true;
            self.target = self.target_size();
        }
        let bytes = self.bytes();
        if self.layout == Layout::Unknown {
            self.find_layout(bytes);
        }
        if self.final_input && !self.end_known && self.layout != Layout::Bad {
            self.finish_layout(bytes);
        }
        self.check_utf8(bytes)?;
        if matches!(self.layout, Layout::Array | Layout::Lines) && self.failed.is_none() {
            self.scan(bytes);
            self.make_chunks();
        }
        Ok(())
    }

    fn check_utf8(&mut self, bytes: &[u8]) -> Result<(), Error> {
        let from = self.utf8_valid;
        if from >= bytes.len() {
            return Ok(());
        }
        match simdutf8::compat::from_utf8(&bytes[from..]) {
            Ok(_) => self.utf8_valid = bytes.len(),
            Err(e) => {
                let at = from + e.valid_up_to();
                if e.error_len().is_none() && !self.final_input {
                    self.utf8_valid = at; // a character the next bytes may complete
                } else {
                    return Err(Error::invalid(format!(
                        "the JSON is not valid UTF-8 at line {} (byte {at})",
                        line_of(bytes, at)
                    )));
                }
            }
        }
        Ok(())
    }

    /// Where the records start: inside a top-level array, or at the first object.
    fn find_layout(&mut self, bytes: &[u8]) {
        while self.lead < bytes.len() && is_ws(bytes[self.lead]) {
            self.lead += 1;
        }
        if self.lead == bytes.len() {
            return;
        }
        match bytes[self.lead] {
            b'[' => {
                self.layout = Layout::Array;
                self.start = self.lead + 1;
            }
            b'{' => {
                self.layout = Layout::Lines;
                self.start = self.lead;
            }
            _ => {
                self.layout = Layout::Bad;
                self.layout_error = Some(Error::invalid("expected a JSON array of objects or one object per line"));
                return;
            }
        }
        self.scan_at = self.start;
        self.from = self.start + self.target - 1;
        self.bounds.push(self.start);
    }

    /// Where the records end, once the input is complete: at an array's closing bracket, or at the end.
    fn finish_layout(&mut self, bytes: &[u8]) {
        match self.layout {
            Layout::Unknown => {
                self.layout = Layout::Bad;
                self.layout_error = Some(Error::invalid("the upload is empty"));
            }
            Layout::Array => {
                let last = bytes.iter().rposition(|&b| !is_ws(b)).expect("the opening bracket");
                if bytes[last] != b']' || last == self.lead {
                    self.layout = Layout::Bad;
                    self.layout_error = Some(Error::invalid("a JSON array upload must end with ']'"));
                } else {
                    self.end = last;
                    self.end_known = true;
                }
            }
            Layout::Lines => {
                self.end = bytes.len();
                self.end_known = true;
            }
            Layout::Bad => {}
        }
    }

    /// Scans the whole words that arrived (to the records' end once the input is complete) for record ends: the first
    /// closing bracket at depth 0 at or after `from` ends a chunk one past it, and the next one counts from `target`
    /// bytes further. A record end is a boundary once it is known to lie before the records' end: when a byte follows
    /// it (lines), or something other than whitespace does (an array, whose end is its closing bracket).
    fn scan(&mut self, bytes: &[u8]) {
        let limit = if self.final_input { self.end } else { bytes.len() };
        while self.scan_at < limit {
            let w = self.scan_at;
            if !self.final_input && limit - w < 64 {
                break; // a word is read whole: its last bytes may change its first
            }
            let m = load_word(bytes, w, limit);
            let quotes = m.quote & !escaped_of(m.backslash, &mut self.carry);
            let inside = prefix_xor(quotes) ^ self.in_string;
            self.in_string = ((inside as i64) >> 63) as u64;
            let (open, close) = (m.open & !inside, m.close & !inside);
            if w + 64 <= self.from {
                self.depth += open.count_ones() as i64 - close.count_ones() as i64;
            } else {
                let mut brackets = open | close;
                while brackets != 0 {
                    let k = brackets.trailing_zeros();
                    brackets &= brackets - 1;
                    if open >> k & 1 == 1 {
                        self.depth += 1;
                        continue;
                    }
                    self.depth -= 1;
                    let at = w + k as usize;
                    if self.depth == 0 && at >= self.from {
                        self.candidates.push_back(at + 1);
                        self.from = at + self.target;
                    }
                }
            }
            self.scan_at = w + 64;
        }
        while let Some(&b) = self.candidates.front() {
            let before_end = if self.final_input {
                b < self.end
            } else if self.layout == Layout::Lines {
                b < bytes.len()
            } else {
                self.confirm_scan = self.confirm_scan.max(b + 1);
                while self.confirm_scan < bytes.len() && is_ws(bytes[self.confirm_scan]) {
                    self.confirm_scan += 1;
                }
                self.confirm_scan < bytes.len()
            };
            if !before_end {
                if self.final_input {
                    self.candidates.clear(); // every later one lies further on
                }
                break;
            }
            self.bounds.push(b);
            self.candidates.pop_front();
        }
        if self.final_input {
            self.bounds_done = true;
        }
    }

    /// A chunk for every pair of boundaries whose bytes are known to be valid UTF-8, and the last one at the end.
    fn make_chunks(&mut self) {
        while self.chunks.len() + 1 < self.bounds.len() && self.bounds[self.chunks.len() + 1] <= self.utf8_valid {
            let i = self.chunks.len();
            self.add_chunk(self.bounds[i], self.bounds[i + 1]);
        }
        if self.final_input && self.bounds_done && !self.chunks_done && self.chunks.len() + 1 == self.bounds.len() {
            self.add_chunk(*self.bounds.last().expect("the records' start"), self.end);
            self.chunks_done = true;
        }
    }

    fn add_chunk(&mut self, start: usize, end: usize) {
        self.chunks.push(Arc::new(Chunk {
            index: self.chunks.len(),
            start,
            end,
            span: self.data.sub(self.skip, self.data.len()),
            state: Mutex::new(ChunkState::default()),
        }));
    }

    // ---- the work on chunks ----

    /// Queues the inference of every chunk found so far, and merges the shapes in order.
    fn pump_infer(&mut self, progress: &mut bool) {
        if self.mode == Mode::Exact {
            return;
        }
        let array = self.layout == Layout::Array;
        while self.next_infer < self.chunks.len() && self.failed.is_none() {
            let chunk = Arc::clone(&self.chunks[self.next_infer]);
            self.next_infer += 1;
            *progress = true;
            self.sh.spawn(move |sh| {
                let result = infer_chunk(sh, &chunk, array);
                if let Err(Fail::Json(_)) = &result {
                    sh.fail_index.fetch_min(chunk.index, Ordering::AcqRel);
                }
                let mut state = lock(&chunk.state);
                state.infer = Some(result);
                state.infer_done = true;
            });
        }
        while self.next_merge < self.next_infer && self.failed.is_none() {
            let chunk = Arc::clone(&self.chunks[self.next_merge]);
            let mut state = lock(&chunk.state);
            if !state.infer_done {
                break;
            }
            match state.infer.take() {
                Some(Ok((node, rows))) => {
                    drop(state);
                    self.root.merge(&node);
                    self.infer_rows.push(rows);
                    self.next_merge += 1;
                    *progress = true;
                }
                Some(Err(Fail::Json(e))) => {
                    self.failed = Some((chunk.index, e));
                    *progress = true;
                    break;
                }
                other => {
                    state.infer = other; // stopped: the abort says why
                    break;
                }
            }
        }
    }

    /// The file being written, with the types builds use.
    fn start_file(&mut self) -> Result<(), Error> {
        let schema = Arc::clone(self.types.as_ref().expect("types to build with"));
        let props = pipeline::writer_properties(self.level)?;
        let writer = ArrowWriter::try_new(Sink::new(Arc::clone(&self.output)), Arc::clone(&schema), Some(props))
            .map_err(|e| self.output.writer_error(e))?;
        let (file, factory) = writer.into_serialized_writer().map_err(|e| self.output.writer_error(e))?;
        self.file = Some(file);
        self.plan = Some(Arc::new(Plan {
            record: DataType::Struct(schema.fields().clone()),
            schema,
            factory,
            max_rows: self.max_rows,
            array: self.layout == Layout::Array,
        }));
        Ok(())
    }

    /// Builds chunks with the types, at most `window` past the next one to write, and writes what is built in order.
    fn pump_build(&mut self, progress: &mut bool) -> Result<(), Error> {
        if self.plan.is_none() {
            if self.next_build >= self.chunks.len() {
                return Ok(());
            }
            self.start_file()?;
        }
        let plan = Arc::clone(self.plan.as_ref().expect("a plan"));
        while self.failed.is_none() && self.next_build < self.chunks.len() && self.next_build < self.next_write + self.window {
            let chunk = Arc::clone(&self.chunks[self.next_build]);
            let speculative = self.guessing;
            let capacity = self.infer_rows.get(chunk.index).copied().unwrap_or(1024);
            {
                let mut state = lock(&chunk.state);
                state.build_done = false;
                state.speculative = speculative;
            }
            self.sh.builds.fetch_add(1, Ordering::AcqRel);
            let plan = Arc::clone(&plan);
            self.sh.spawn(move |sh| {
                let result = build_chunk(sh, &chunk, &plan, speculative, capacity);
                if let Err(Fail::Json(_)) = &result {
                    if speculative {
                        // a value does not fit the expected types: they are disproved, nothing is reported
                        sh.misfit.store(true, Ordering::Release);
                        sh.spec_stop.store(true, Ordering::Release);
                    } else {
                        sh.fail_index.fetch_min(chunk.index, Ordering::AcqRel);
                    }
                }
                {
                    let mut state = lock(&chunk.state);
                    state.build = Some(result);
                    state.build_done = true;
                }
                sh.builds.fetch_sub(1, Ordering::AcqRel);
            });
            self.next_build += 1;
            *progress = true;
        }
        while self.next_write < self.next_build {
            let chunk = Arc::clone(&self.chunks[self.next_write]);
            let mut state = lock(&chunk.state);
            if !state.build_done {
                break;
            }
            match state.build.take() {
                Some(Ok(encoded)) => {
                    drop(state);
                    let file = self.file.as_mut().expect("an open file");
                    let (rows, groups) = pipeline::append_groups(file, encoded, &self.output)?;
                    self.rows_written += rows;
                    self.row_groups += groups;
                    self.next_write += 1;
                    *progress = true;
                }
                Some(Err(Fail::Json(e))) if !state.speculative => {
                    self.failed = Some((chunk.index, e));
                    *progress = true;
                    break;
                }
                other => {
                    // a misfit, or stopped: the misfit or the abort says what happens next
                    state.build = other;
                    break;
                }
            }
        }
        Ok(())
    }

    /// Drops what was built with expected types that turned out wrong; the host drops what was written.
    fn stop_building(&mut self) -> Result<(), Error> {
        self.sh.spec_stop.store(true, Ordering::Release);
        loop {
            let seen = self.events();
            if self.sh.builds.load(Ordering::Acquire) == 0 {
                break;
            }
            self.wait_some(seen);
        }
        for chunk in &self.chunks[..self.next_build] {
            let mut state = lock(&chunk.state);
            state.build = None;
            state.build_done = false;
        }
        self.next_build = 0;
        self.next_write = 0;
        self.building = Build::None;
        self.guessing = false;
        self.plan = None;
        self.file = None; // its unsent buffer goes with it
        self.output.restart()?;
        self.rows_written = 0;
        self.row_groups = 0;
        Ok(())
    }

    /// Queues, merges, builds and writes until nothing more can happen without waiting (Idle), until every chunk's
    /// shape is merged (Inferred) or every chunk is written (Written); or until a chunk fails.
    fn drive(&mut self, until: Until) -> Result<(), Error> {
        loop {
            let seen = self.events();
            // tasks publish their results before they stop counting as outstanding: with none outstanding now,
            // whatever they left is seen below
            let busy = self.sh.outstanding.load(Ordering::Acquire);
            let mut progress = false;
            self.poll_cancel();
            if self.sh.abort.load(Ordering::Acquire) {
                return Err(self.aborted());
            }
            self.pump_infer(&mut progress);
            if self.building != Build::None && self.failed.is_none() {
                self.pump_build(&mut progress)?;
            }
            if self.guessing && self.building == Build::Feed && self.sh.misfit.load(Ordering::Acquire) {
                self.stop_building()?;
                progress = true;
            }
            if self.sh.abort.load(Ordering::Acquire) {
                return Err(self.aborted());
            }
            let finished = match until {
                Until::Idle => !progress,
                _ if self.failed.is_some() => true,
                Until::Inferred => self.mode == Mode::Exact || self.next_merge == self.chunks.len(),
                Until::Written => self.next_write == self.chunks.len(),
            };
            if finished {
                return Ok(());
            }
            if !progress {
                if busy == 0 && self.sh.outstanding.load(Ordering::Acquire) == 0 {
                    return Err(Error::internal("internal error: the conversion stalled"));
                }
                self.wait_some(seen);
            }
        }
    }

    /// Everything after the last byte arrived: the remaining chunks' shapes, the types, the rest of the output.
    fn complete(&mut self) -> Result<Summary, Error> {
        if self.layout == Layout::Bad {
            return Err(self.layout_error.clone().expect("a layout error"));
        }
        self.drive(Until::Inferred)?;
        if let Some((_, e)) = &self.failed {
            return Err(self.json_error(e));
        }
        let mut keep = self.mode == Mode::Exact;
        let mut rows = 0u64;
        if self.mode != Mode::Exact {
            if self.root.fields.is_empty() {
                return Err(Error::invalid(
                    "the JSON has no fields to infer columns from (an empty array or only empty objects); send X-Parquet-Schema",
                ));
            }
            let fields = struct_fields(&self.root.fields, "")?;
            if fields.iter().any(|f| max_definition(f.data_type()) > MAX_LEVEL) {
                return Err(Error::invalid(format!(
                    "the JSON nests lists and objects too deeply for Parquet readers (more than {MAX_LEVEL} levels)"
                )));
            }
            // what was built with expected types is kept only if inference over every record gives the same types
            keep = self.guessing
                && self.building == Build::Feed
                && !self.sh.misfit.load(Ordering::Acquire)
                && self.types.as_ref().is_some_and(|t| *t.fields() == fields);
            if keep {
                self.guessing = false; // builds from now on are no longer speculative
            } else {
                if self.building == Build::Feed {
                    self.stop_building()?;
                }
                self.types = Some(Arc::new(Schema::new(fields)));
            }
            rows = self.infer_rows.iter().map(|&r| r as u64).sum();
        }
        let schema = Arc::clone(self.types.as_ref().expect("types"));
        let columns: Vec<(String, String)> =
            schema.fields().iter().map(|f| (f.name().clone(), duckdb_name(f.data_type()))).collect();
        if self.mode != Mode::Exact {
            // with inferred types every record parsed and every value fits, so the output streams from here on
            self.output.begin(&columns, rows)?;
            if !keep {
                self.building = Build::After;
                self.next_build = 0;
                self.next_write = 0;
            }
        }
        self.drive(Until::Written)?;
        if let Some((_, e)) = &self.failed {
            return Err(self.json_error(e));
        }
        if self.output.cancelled() {
            return Err(Error::cancelled());
        }
        if self.file.is_none() {
            self.start_file()?;
        }
        if self.mode == Mode::Exact {
            self.output.begin(&columns, self.rows_written)?;
        }
        let file = self.file.take().expect("an open file");
        let mut sink = file.into_inner().map_err(|e| self.output.writer_error(e))?;
        std::io::Write::flush(&mut sink).map_err(|e| self.output.writer_error(e))?;
        Ok(Summary { rows: self.rows_written, row_groups: self.row_groups, columns })
    }
}

impl Drop for JsonSession {
    /// Stops the tasks and waits until none is queued or running: they read the input.
    fn drop(&mut self) {
        self.sh.abort.store(true, Ordering::Release);
        self.sh.spec_stop.store(true, Ordering::Release);
        self.output.set_host(None);
        loop {
            let seen = self.events();
            if self.sh.outstanding.load(Ordering::Acquire) == 0 {
                break;
            }
            let events = lock(&self.sh.events);
            if *events == seen {
                let _ = self.sh.changed.wait_timeout(events, Duration::from_millis(50));
            }
        }
    }
}

/// The chunk boundaries of `bytes` when its records are `bytes[start..end]` (first `start`, last `end`), for tests.
#[cfg(test)]
pub(crate) fn chunk_bounds(bytes: &[u8], start: usize, end: usize, target: usize) -> Vec<usize> {
    TEST_TARGET.with(|t| t.set(target));
    let mut s = JsonSession::open(Options { level: 1, max_rows: 1, mode: Mode::Infer, schema: None, expected_length: 0 }, 0);
    TEST_TARGET.with(|t| t.set(0));
    s.data = unsafe { Span::new(bytes.as_ptr(), end) };
    s.final_input = true;
    s.bom_known = true;
    s.target = target;
    s.layout = Layout::Lines;
    s.start = start;
    s.end = end;
    s.end_known = true;
    s.scan_at = start;
    s.from = start + target - 1;
    s.bounds.push(start);
    s.scan(&bytes[..end]);
    let mut bounds = s.bounds.clone();
    bounds.push(end);
    bounds
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Format, convert_bytes, json_options,
        test_support::{Received, host_for},
    };

    /// Status and message (or summary) of a conversion, comparable across runs.
    fn outcome(result: &Result<Summary, Error>) -> String {
        match result {
            Ok(s) => format!("ok {}", s.to_json(1 << 20)),
            Err(e) => format!("{:?} {}", e.kind, e.message),
        }
    }

    fn whole(data: &[u8], options: &str) -> (String, Received) {
        let options: crate::Options = serde_json::from_str(options).unwrap();
        let mut r = Received::default();
        let host = host_for(&mut r);
        let result = convert_bytes(unsafe { Span::new(data.as_ptr(), data.len()) }, Format::Json, &options, host);
        check_begin(&result, &r);
        (outcome(&result), r)
    }

    /// Feeds the prefixes ending at `cuts`, each from its own copy (a new address, kept until the session is
    /// dropped), then finishes with the whole input. A failure reported by a feed must be the final one.
    fn fed(data: &[u8], options: &str, cuts: &[usize]) -> (String, Received) {
        let options: crate::Options = serde_json::from_str(options).unwrap();
        let mut r = Received::default();
        let host = host_for(&mut r);
        let mut session = JsonSession::open(json_options(&options).unwrap(), 0);
        let mut copies: Vec<Vec<u8>> = Vec::new();
        let mut early = None;
        for &cut in cuts {
            copies.push(data[..cut].to_vec());
            let copy = copies.last().unwrap();
            if let Err(e) = session.feed(unsafe { Span::new(copy.as_ptr(), copy.len()) }, host) {
                early = Some(e);
                break;
            }
        }
        let result = session.finish(unsafe { Span::new(data.as_ptr(), data.len()) }, host);
        if let Some(e) = early {
            let again = result.as_ref().unwrap_err();
            assert_eq!((again.kind, &again.message), (e.kind, &e.message), "a feed's failure is final");
        }
        assert!(session.finish(unsafe { Span::new(data.as_ptr(), data.len()) }, host).is_err());
        drop(session);
        drop(copies);
        check_begin(&result, &r);
        (outcome(&result), r)
    }

    /// A successful conversion calls begin once with its rows and columns; data errors never come after begin;
    /// nothing written after begin is dropped.
    fn check_begin(result: &Result<Summary, Error>, r: &Received) {
        assert_eq!(r.drops_after_begin, 0);
        match result {
            Ok(s) => {
                assert_eq!(r.begins, 1);
                assert_eq!(r.begin_rows as u64, s.rows);
                let columns: Vec<serde_json::Value> =
                    s.columns.iter().map(|(n, t)| serde_json::json!({"name": n, "type": t})).collect();
                assert_eq!(r.begin_columns, serde_json::Value::Array(columns).to_string());
            }
            Err(e) if matches!(e.kind, Kind::Invalid | Kind::BadOptions) => assert_eq!(r.begins, 0),
            Err(_) => {}
        }
    }

    fn same(what: &str, a: &(String, Received), b: &(String, Received)) {
        assert_eq!(a.0, b.0, "{what}");
        if a.0.starts_with("ok") {
            assert!(a.1.bytes == b.1.bytes, "{what}: Parquet bytes differ ({} vs {})", a.1.bytes.len(), b.1.bytes.len());
        }
    }

    /// The summary's columns as expected types, optionally with one changed.
    fn expected_schema(summary: &str, rows: usize, spoil: Option<(usize, &str)>) -> Option<String> {
        let json: serde_json::Value = serde_json::from_str(summary.strip_prefix("ok ")?).ok()?;
        let mut map = serde_json::Map::new();
        for (i, c) in json["columns"].as_array()?.iter().enumerate() {
            let mut ty = c["type"].as_str()?.to_string();
            if let Some((at, to)) = spoil {
                if at == i {
                    ty = to.to_string();
                }
            }
            map.insert(c["name"].as_str()?.to_string(), serde_json::Value::String(ty));
        }
        Some(serde_json::json!({"maxRowGroupRows": rows, "schema": map, "schemaMode": "expected"}).to_string())
    }

    /// The chunking rule one byte at a time: backslash runs escape in pairs, an escaped quote opens or closes nothing,
    /// brackets count outside strings, and a boundary follows the first top-level close at least `target` bytes on.
    fn reference_bounds(d: &[u8], start: usize, end: usize, target: usize) -> Vec<usize> {
        let mut out = vec![start];
        if end - start > target {
            let (mut inside, mut escaped, mut depth, mut next) = (false, false, 0i64, start + target);
            for (i, &b) in d.iter().enumerate().take(end).skip(start) {
                let was = escaped;
                escaped = b == b'\\' && !was;
                if b == b'"' && !was {
                    inside = !inside;
                    continue;
                }
                if inside {
                    continue;
                }
                match b {
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth -= 1;
                        if depth == 0 && i + 1 >= next && i + 1 < end {
                            out.push(i + 1);
                            next = i + 1 + target;
                        }
                    }
                    _ => {}
                }
            }
        }
        out.push(end);
        out
    }

    #[test]
    fn the_scan_finds_the_reference_boundaries() {
        let alphabet = b"{}[]\"\\\\\\,: ax1";
        let mut seed = 0x2545_F491_4F6C_DD1Du64;
        let mut next = |bound: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % bound as u64) as usize
        };
        for round in 0..4000 {
            let len = 1 + next(3000);
            let mut d: Vec<u8> = (0..len).map(|_| alphabet[next(alphabet.len())]).collect();
            if round % 2 == 1 {
                let mut i = 0;
                while i + 8 < len {
                    d[i..i + 8].copy_from_slice(b"{\"k\":[]}");
                    i += 8 + next(40);
                }
            }
            let start = next(3).min(len - 1);
            let target = 1 + next(200);
            assert_eq!(chunk_bounds(&d, start, len, target), reference_bounds(&d, start, len, target), "round {round}");
        }
    }

    #[test]
    fn feeding_in_pieces_gives_the_whole_result() {
        // Its VARCHAR summary cannot express that m and x need each value's raw JSON token.
        const MIXED: &[u8] = b"{\"id\":1,\"m\":5,\"o\":{\"a\":1.50,\"tags\":[\"x\"]},\"x\":{\"k\":1}}\n{\"id\":2,\"m\":\"five\",\"o\":null,\"x\":7}\n\n{\"id\":3}\n";
        let inputs: &[&[u8]] = &[
            br#"[{"v":123456789123456789.123456,"zip":"00501","n":1},{"v":null,"zip":"02134","n":2.5}]"#,
            MIXED,
            br#"{"e":[],"o":{},"n":null,"l":[[1],[]]}"#,
            b"{\"s\":{\"a\\\"b\":1,\"c\":[{\"d\":true}]}}\n{\"s\":{\"c\":[]}}",
            b"\xef\xbb\xbf[{\"a\":1} , {\"a\":2}\n,{\"a\":3}]  \n",
            br#"[{"a":1},]"#,
            br#"[{"a":1}"#,
            br#"[{"a":1}] {}"#,
            br#"[{"a":1}] ]"#,
            b"{\"a\":1}\n{\"a\":2,}",
            br#"{"a":1},{"a":2}"#,
            br#"[{"a":1} {"a":2}]"#,
            b"{\"a\":\"\\\\\\\\\\\"}\"}\n{\"a\":\"\\\\\"}\n{\"a\":\"]}\"}",
            b"{\"a\":\"\xff\"}\n[",
            b"\xef\xbb\xbf{\"a\":1}\n{\"b\":\"\xc3\x28\"}",
            b"{\"a\":1}\n{\"A\":2}",
            b"  \n",
            b"\xef\xbb\xbf",
            b"\xef\xbb",
            b"",
            br#""x""#,
            b"[]",
            b"[ ]",
            b"{}\n{}",
            br#"{"a":1}{"a":2}{"a":3}"#,
            br#"[{"a":1,"b":"x"},{"a":2,"b":"y"},{"a":3,"b":"2025-01-31"},{"a":4.5,"b":null}]"#,
        ];
        for (i, &data) in inputs.iter().enumerate() {
            for target in [1usize, 8, 0] {
                TEST_TARGET.with(|t| t.set(target));
                let infer = r#"{"maxRowGroupRows":2}"#;
                let base = whole(data, infer);
                let mut modes = vec![(infer.to_string(), None)];
                let exact = r#"{"maxRowGroupRows":2,"schema":{"a":"VARCHAR","b":"BIGINT"}}"#.to_string();
                modes.push((exact.clone(), Some(whole(data, &exact))));
                if let Some(right) = expected_schema(&base.0, 2, None) {
                    modes.push((right, None));
                    modes.push((expected_schema(&base.0, 2, Some((0, "BOOLEAN"))).unwrap(), None));
                    modes.push((expected_schema(&base.0, 2, Some((0, "VARCHAR"))).unwrap(), None));
                }
                for (options, own) in &modes {
                    let reference = own.as_ref().unwrap_or(&base);
                    for cut in 0..=data.len() {
                        let what = format!("input {i}, target {target}, {options}, cut at {cut}");
                        let got = fed(data, options, &[cut]);
                        same(&what, &got, reference);
                        if own.is_none() && !options.contains("schema") && got.0.starts_with("ok") {
                            assert_eq!(got.1.before_begin, 0, "{what}: inference writes after begin");
                        }
                        if data != MIXED && options.contains("expected") && *options == expected_schema(&base.0, 2, None).unwrap() {
                            assert_eq!(got.1.drops, 0, "{what}: right expected types are kept");
                        }
                    }
                    let every: Vec<usize> = (0..data.len()).collect();
                    same(&format!("input {i}, target {target}, {options}, byte by byte"), &fed(data, options, &every), reference);
                }
            }
            TEST_TARGET.with(|t| t.set(0));
        }
    }

    fn big() -> Vec<u8> {
        let mut json = String::from("[");
        for r in 0..40_000u32 {
            json.push_str(&format!(
                "{}\n {{\"id\":{r},\"tags\":[\"t{}\",\"\\\"q\\\\\"],\"o\":{{\"v\":{r}.{:02},\"w\":[{{\"z\":\"{}\"}}]}},\"when\":\"2025-01-{:02}\"}}",
                if r > 0 { "," } else { "" },
                r % 7,
                r % 100,
                if r % 3 > 0 { "a]}" } else { "b\\\\" },
                r % 28 + 1
            ));
        }
        json.push_str(",{\"id\":40000,\"o\":{\"v\":0.125}}]\n");
        json.into_bytes()
    }

    #[test]
    fn megabytes_in_random_pieces() {
        let data = big();
        let n = data.len();
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = |bound: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % bound as u64) as usize
        };
        TEST_TARGET.with(|t| t.set(150_000));
        let infer = r#"{"maxRowGroupRows":4000}"#;
        let base = whole(&data, infer);
        assert!(base.0.contains("\"rows\":40001"), "{}", base.0);
        assert!(base.0.contains(r#""type":"STRUCT(\"v\" DECIMAL(18,3), \"w\" STRUCT(\"z\" VARCHAR)[])""#), "{}", base.0);
        let exact = r#"{"maxRowGroupRows":4000,"schema":{"id":"BIGINT","when":"DATE"}}"#;
        let exact_base = whole(&data, exact);
        assert!(exact_base.0.starts_with("ok"), "{}", exact_base.0);
        let modes = [
            (infer.to_string(), "infer"),
            (exact.to_string(), "exact"),
            (expected_schema(&base.0, 4000, None).unwrap(), "right"),
            (expected_schema(&base.0, 4000, Some((1, "BIGINT[]"))).unwrap(), "misfit"),
            (
                expected_schema(&base.0, 4000, Some((2, r#"STRUCT("v" DECIMAL(18,2), "w" STRUCT("z" VARCHAR)[])"#))).unwrap(),
                "late",
            ),
        ];
        for (options, name) in &modes {
            let reference = if *name == "exact" { &exact_base } else { &base };
            for _ in 0..3 {
                let mut cuts: Vec<usize> = (0..2 + next(14)).map(|_| next(n + 1)).collect();
                cuts.sort_unstable();
                let got = fed(&data, options, &cuts);
                same(&format!("{name}, cuts {cuts:?}"), &got, reference);
                match *name {
                    "infer" => assert_eq!((got.1.before_begin, got.1.drops), (0, 0)),
                    "right" | "exact" => assert_eq!(got.1.drops, 0),
                    _ => assert!(got.1.drops <= 1),
                }
            }
            let tenths: Vec<usize> = (0..10).map(|k| n * k / 10).collect();
            let got = fed(&data, options, &tenths);
            same(&format!("{name}, ten pieces"), &got, reference);
            if *name == "exact" {
                assert!(got.1.before_begin > got.1.bytes.len() / 2, "begins once every value is known to fit");
            }
            if *name == "late" && n / 150_000 > pipeline::threads() + 3 {
                // the last chunk is built only once the window has moved past the first ones: they were written
                assert_eq!(got.1.drops, 1, "dropped once");
            }
        }
        TEST_TARGET.with(|t| t.set(0));
    }

    #[test]
    fn certain_errors_end_a_feed() {
        let options: crate::Options = serde_json::from_str("{}").unwrap();
        let mut r = Received::default();
        let host = host_for(&mut r);
        let mut data = big();
        let bad = 1_500_000;
        data[bad] = 0xC3;
        let mut s = JsonSession::open(json_options(&options).unwrap(), 0);
        s.feed(unsafe { Span::new(data.as_ptr(), bad) }, host).unwrap();
        let e = s.feed(unsafe { Span::new(data.as_ptr(), bad + 2) }, host).unwrap_err();
        assert!(e.message.contains(&format!("not valid UTF-8 at line")) && e.message.contains(&format!("(byte {bad})")), "{}", e.message);
        drop(s);
        data[bad] = b' ';
        data[1] = b'x'; // a syntax error at the start: certain only once the whole input is valid UTF-8
        let mut s = JsonSession::open(json_options(&options).unwrap(), 0);
        s.feed(unsafe { Span::new(data.as_ptr(), data.len() / 2) }, host).unwrap();
        let e = s.finish(unsafe { Span::new(data.as_ptr(), data.len()) }, host).unwrap_err();
        assert!(e.message.contains("JSON error on line 1 (byte 1)"), "{}", e.message);
        // a session dropped with work queued stops its tasks first
        let mut s = JsonSession::open(json_options(&options).unwrap(), 0);
        let rest = &data[2..];
        s.feed(unsafe { Span::new(rest.as_ptr(), rest.len()) }, host).unwrap();
        drop(s);
        let mut s = JsonSession::open(json_options(&options).unwrap(), 0);
        s.feed(unsafe { Span::new(data.as_ptr(), 8) }, host).unwrap();
        let shorter = s.feed(unsafe { Span::new(data.as_ptr(), 4) }, host).unwrap_err();
        assert_eq!(shorter.kind, Kind::BadOptions);
    }
}
