//! CSV conversion sessions: the input is fed while it is still arriving, and a whole-input conversion is a session fed
//! once. Behaviour, messages and chunking match the C library's (`csv-parquet-c/src/csv.c`).
//!
//! The body is cut into chunks on a fixed grid: for every multiple of the block size, the first line feed at or after
//! it that is preceded by an even number of quotes ends a chunk (in strict CSV the parity tells whether a position is
//! inside quotes). The cuts depend only on the bytes, so a session cuts exactly where a whole-input conversion does.
//!
//! One task per chunk validates its UTF-8 and then, depending on what is known, observes every value for inference;
//! parses it with an exact schema; does both with an expected schema (a guess, such as the types of an earlier upload
//! with the same header), where a value that does not fit ends the guess; or, after inference, parses it with the
//! inferred types. Errors are those of the earliest failing chunk, invalid UTF-8 anywhere first, so the result is that
//! of a serial parse. Built chunks are grouped greedily into row groups of up to max_rows rows; one task per column
//! encodes a closed group, and the calling thread writes encoded groups in order, with a bounded window in flight.
//!
//! Tasks run on the shared rayon pool through a per-session priority queue: a closed group's encoding goes before the
//! parsing of later chunks, which bounds memory.

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashSet, VecDeque},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr::NonNull,
    sync::{
        Arc, Condvar, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use parquet::{
    arrow::{
        ArrowWriter,
        arrow_writer::{ArrowColumnChunk, ArrowColumnWriter, ArrowRowGroupWriterFactory, compute_leaves},
    },
    file::writer::SerializedFileWriter,
};

use crate::{
    Error, Kind, Summary,
    columns::{Builder, preview},
    csv::{Parser, RawField, Syntax},
    guarded,
    host::{Host, Output, Sink},
    line_of, panic_error, pipeline,
    scalar::{Infer, duckdb_name},
};

const BLOCK: usize = 1 << 20;
const KEY_COUNT: u64 = 0;

fn key_chunk(index: usize) -> u64 {
    ((index as u64) << 1) | 1
}

fn key_encode(first: usize) -> u64 {
    (first as u64) << 1
}

pub(crate) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Input bytes the host keeps readable and unchanged at this address until the session closes (the ABI contract),
/// so tasks may read them after the call that passed them returned.
#[derive(Clone, Copy)]
pub(crate) struct Span {
    ptr: *const u8,
    len: usize,
}

unsafe impl Send for Span {}
unsafe impl Sync for Span {}

impl Span {
    /// # Safety
    /// `ptr` must be null only when `len` is 0, and the bytes must stay readable and unchanged until the session
    /// that receives them is dropped.
    pub(crate) unsafe fn new(ptr: *const u8, len: usize) -> Self {
        if ptr.is_null() || len == 0 { Self { ptr: NonNull::<u8>::dangling().as_ptr(), len: 0 } } else { Self { ptr, len } }
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn bytes<'a>(&self) -> &'a [u8] {
        // SAFETY: see `new`; every reader is a task of the session or the session itself.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    pub(crate) fn sub(&self, start: usize, end: usize) -> Span {
        Span { ptr: self.bytes()[start..end].as_ptr(), len: end - start }
    }
}

/// How a session's driver waits for its tasks: a count of finished tasks, and a signal each time it grows.
#[derive(Default)]
pub(crate) struct Events {
    count: Mutex<u64>,
    changed: Condvar,
}

impl Events {
    pub(crate) fn seen(&self) -> u64 {
        *lock(&self.count)
    }

    pub(crate) fn finished_one(&self) {
        *lock(&self.count) += 1;
        self.changed.notify_all();
    }

    /// Sleeps until a task finishes (one finished since `seen` was read) or 50 ms pass.
    pub(crate) fn wait(&self, seen: u64) {
        let count = lock(&self.count);
        if *count == seen {
            let _ = self.changed.wait_timeout(count, Duration::from_millis(50));
        }
    }
}

/// The bookkeeping of a session's calls (CSV here, JSON in json_session.rs).
pub(crate) struct Calls {
    /// The input as of the latest call.
    pub(crate) data: Span,
    /// The latest call is finish: the input is complete.
    pub(crate) final_input: bool,
    last_poll: Instant,
    failure: Option<Error>,
    finished: bool,
}

impl Calls {
    pub(crate) fn new() -> Self {
        Calls {
            data: unsafe { Span::new(std::ptr::null(), 0) },
            final_input: false,
            last_poll: Instant::now(),
            failure: None,
            finished: false,
        }
    }
}

/// What every session's calls share; a session provides its state, its host and how to stop its tasks.
pub(crate) trait Driver: Sized {
    fn calls(&mut self) -> &mut Calls;
    fn output(&self) -> &Output;
    fn events(&self) -> &Events;
    /// Stops the tasks: a failure, cancellation or the end of the session.
    fn stop_tasks(&self);
    /// Tasks queued or running.
    fn outstanding(&self) -> usize;

    /// One call: refuses a failed or finished session and a shorter input, makes `data` and `host` current while
    /// `work` runs (a panic becomes an internal error), and keeps the first failure, which stops the tasks.
    fn call<T>(
        &mut self,
        data: Span,
        host: Host,
        last: bool,
        work: impl FnOnce(&mut Self) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let calls = self.calls();
        if let Some(e) = &calls.failure {
            return Err(e.clone());
        }
        if calls.finished {
            return Err(Error::options("the session is finished"));
        }
        if data.len() < calls.data.len() {
            return self.fail(Error::options("the input must keep every byte passed before"));
        }
        calls.data = data;
        calls.final_input |= last;
        self.output().set_host(Some(host));
        let result = guarded(|| work(self));
        self.output().set_host(None);
        if last {
            self.calls().finished = true;
        }
        result.or_else(|e| self.fail(e))
    }

    fn fail<T>(&mut self, e: Error) -> Result<T, Error> {
        self.stop_tasks();
        self.calls().failure = Some(e.clone());
        Err(e)
    }

    /// Asks the host whether the conversion is cancelled, at most every 50 ms.
    fn poll_cancel(&mut self) {
        let calls = self.calls();
        if calls.last_poll.elapsed() >= Duration::from_millis(50) {
            calls.last_poll = Instant::now();
            if self.output().cancelled() {
                self.stop_tasks();
            }
        }
    }

    /// Sleeps until a task finishes (one finished since `seen` was read) or 50 ms pass, then polls for cancellation.
    fn wait_some(&mut self, seen: u64) {
        self.events().wait(seen);
        self.poll_cancel();
    }

    /// Stops the tasks and waits until none is queued or running (for Drop: tasks read the input).
    fn stop_and_wait(&mut self) {
        self.stop_tasks();
        self.output().set_host(None);
        loop {
            let seen = self.events().seen();
            if self.outstanding() == 0 {
                break;
            }
            self.events().wait(seen);
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    Infer,
    Exact,
    Expected,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Build {
    /// Inference only.
    None,
    /// Building while the input arrives, with an exact schema or a live guess.
    Feed,
    /// Building after inference.
    After,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TaskKind {
    Infer,
    Exact,
    Guess,
    Build,
}

/// What chunk tasks build: the output columns, their types and where they come from.
struct Plan {
    schema: SchemaRef,
    target: Vec<Option<usize>>, // input column -> output column
    width: usize,
}

/// A record-aligned piece of the body, about one block long.
struct Chunk {
    index: usize,
    span: Span,
    line: usize,     // line number of its first byte
    absolute: usize, // offset of its first byte in the input after any byte-order mark
    state: Mutex<ChunkState>,
}

#[derive(Default)]
struct ChunkState {
    done: bool,
    rows: usize,
    batch: Option<RecordBatch>,
    infer: Option<Vec<Infer>>,
}

/// The group taking chunks.
struct OpenGroup {
    first: usize,
    last: usize,
    rows: usize,
    bytes: usize,
}

/// A closed group: its columns are encoded by one task each.
struct GroupWork {
    first: usize,
    bytes: usize,
    schema: SchemaRef,
    subgroups: Vec<Vec<RecordBatch>>,
    columns: Vec<Mutex<ColumnSlot>>,
    left: AtomicUsize,
}

#[derive(Default)]
struct ColumnSlot {
    writers: Vec<ArrowColumnWriter>, // one per sub-group, taken by the column's task
    chunks: Vec<ArrowColumnChunk>,   // its result
}

/// Per-block quote and line feed counts, filled by counting tasks.
struct CountBatch {
    quotes: Vec<AtomicUsize>,
    lines: Vec<AtomicUsize>,
}

enum Task {
    Count { batch: Arc<CountBatch>, slot: usize, span: Span },
    Chunk { chunk: Arc<Chunk>, kind: TaskKind, plan: Arc<Plan> },
    Encode { work: Arc<GroupWork>, column: usize },
}

struct Queued {
    key: u64,
    seq: u64,
    task: Task,
}

impl PartialEq for Queued {
    fn eq(&self, other: &Self) -> bool {
        (self.key, self.seq) == (other.key, other.seq)
    }
}
impl Eq for Queued {}
impl PartialOrd for Queued {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Queued {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.key, self.seq).cmp(&(other.key, other.seq))
    }
}

#[derive(Default)]
struct Queue {
    heap: BinaryHeap<Reverse<Queued>>,
    seq: u64,
    runners: usize,
    limit: usize,
    outstanding: usize,
}

#[derive(Default)]
struct Errors {
    utf8: Option<Error>,
    data: Option<Error>,
    internal: Option<Error>,
}

/// What the session's tasks share with it.
struct Shared {
    delimiter: u8,
    abort: AtomicBool,
    utf8_index: AtomicUsize,
    data_index: AtomicUsize,
    guess_dead: AtomicBool,
    drop_build: AtomicBool,
    /// Guess and exact tasks drop what they build. Never goes back to false.
    buried: AtomicBool,
    errors: Mutex<Errors>,
    queue: Mutex<Queue>,
    events: Events,
    chunks_done: AtomicUsize,
    count_left: AtomicUsize,
}

impl Shared {
    fn submit(self: &Arc<Self>, key: u64, task: Task) {
        let spawn = {
            let mut q = lock(&self.queue);
            let seq = q.seq;
            q.seq += 1;
            q.heap.push(Reverse(Queued { key, seq, task }));
            q.outstanding += 1;
            if q.runners < q.limit {
                q.runners += 1;
                true
            } else {
                false
            }
        };
        if spawn {
            let shared = Arc::clone(self);
            pipeline::pool().spawn(move || run(shared));
        }
    }

    fn stopping(&self, index: usize) -> bool {
        self.abort.load(Ordering::Relaxed) || self.data_index.load(Ordering::Relaxed) < index
    }

    /// Keeps the error of the earliest chunk: what a serial parse would have hit first.
    fn record(&self, utf8: bool, index: usize, e: Error) {
        let mut errors = lock(&self.errors);
        let (slot, at) =
            if utf8 { (&mut errors.utf8, &self.utf8_index) } else { (&mut errors.data, &self.data_index) };
        if index < at.load(Ordering::Acquire) {
            *slot = Some(e);
            at.store(index, Ordering::Release);
        }
    }

    fn record_internal(&self, e: Error) {
        let mut errors = lock(&self.errors);
        if errors.internal.is_none() {
            errors.internal = Some(if e.kind == Kind::Internal { e } else { Error::internal(e.message) });
        }
        self.abort.store(true, Ordering::Release);
    }

    fn record_panic(&self, panic: Box<dyn std::any::Any + Send>) {
        self.record_internal(panic_error(panic));
    }
}

/// A pool thread serving the session's queue until it is empty.
fn run(shared: Arc<Shared>) {
    loop {
        let task = {
            let mut q = lock(&shared.queue);
            match q.heap.pop() {
                Some(Reverse(t)) => t.task,
                None => {
                    q.runners -= 1;
                    return;
                }
            }
        };
        execute(&shared, task);
        lock(&shared.queue).outstanding -= 1;
        shared.events.finished_one();
    }
}

fn execute(sh: &Shared, task: Task) {
    match task {
        Task::Count { batch, slot, span } => {
            match catch_unwind(AssertUnwindSafe(|| count_marks(span.bytes()))) {
                Ok((q, l)) => {
                    batch.quotes[slot].store(q, Ordering::Relaxed);
                    batch.lines[slot].store(l, Ordering::Relaxed);
                }
                Err(p) => sh.record_panic(p),
            }
            sh.count_left.fetch_sub(1, Ordering::AcqRel);
        }
        Task::Chunk { chunk, kind, plan } => {
            let outcome = catch_unwind(AssertUnwindSafe(|| chunk_work(sh, &chunk, kind, &plan))).unwrap_or_else(|p| {
                sh.record_panic(p);
                Outcome::default()
            });
            publish(sh, &chunk, kind, outcome);
        }
        Task::Encode { work, column } => {
            match catch_unwind(AssertUnwindSafe(|| encode_column(sh, &work, column))) {
                Ok(Ok(())) => {}
                Ok(Err(e)) if e.kind == Kind::Cancelled => {}
                Ok(Err(e)) => sh.record_internal(e),
                Err(p) => sh.record_panic(p),
            }
            work.left.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Quote characters and line feeds; the compiler vectorises the loop.
fn count_marks(s: &[u8]) -> (usize, usize) {
    let (mut q, mut l) = (0usize, 0usize);
    for chunk in s.chunks(1 << 16) {
        let (mut cq, mut cl) = (0u32, 0u32);
        for &b in chunk {
            cq += (b == b'"') as u32;
            cl += (b == b'\n') as u32;
        }
        q += cq as usize;
        l += cl as usize;
    }
    (q, l)
}

#[derive(Default)]
struct Outcome {
    rows: usize,
    batch: Option<RecordBatch>,
    infer: Option<Vec<Infer>>,
}

fn line_in(chunk: &Chunk, local: usize) -> usize {
    chunk.line + chunk.span.bytes()[..local].iter().filter(|&&b| b == b'\n').count()
}

fn syntax_error(chunk: &Chunk, e: Syntax) -> Error {
    Error::invalid(format!(
        "CSV syntax error on line {} (byte {}): {}",
        line_in(chunk, e.offset),
        chunk.absolute + e.offset,
        e.message
    ))
}

fn field_count_error(chunk: &Chunk, local: usize, found: usize, width: usize) -> Error {
    Error::invalid(format!("CSV line {} has {found} fields but the header has {width}", line_in(chunk, local)))
}

/// UTF-8 first (invalid UTF-8 anywhere outranks every other error), then the chunk's kind of work.
fn chunk_work(sh: &Shared, chunk: &Chunk, kind: TaskKind, plan: &Plan) -> Outcome {
    if sh.abort.load(Ordering::Relaxed) || sh.utf8_index.load(Ordering::Acquire) <= chunk.index {
        return Outcome::default();
    }
    let data = chunk.span.bytes();
    if kind != TaskKind::Build && simdutf8::basic::from_utf8(data).is_err() {
        let valid = simdutf8::compat::from_utf8(data).map_or_else(|e| e.valid_up_to(), |_| data.len());
        sh.record(
            true,
            chunk.index,
            Error::invalid(format!(
                "the CSV is not valid UTF-8 at line {} (byte {}); re-save it as UTF-8",
                line_in(chunk, valid),
                chunk.absolute + valid
            )),
        );
        return Outcome::default();
    }
    if sh.data_index.load(Ordering::Acquire) <= chunk.index {
        return Outcome::default();
    }
    let kind = if kind == TaskKind::Guess && sh.guess_dead.load(Ordering::Acquire) { TaskKind::Infer } else { kind };
    let result = match kind {
        TaskKind::Infer => infer_chunk(sh, chunk, plan.width),
        _ => match parse_chunk(sh, chunk, plan, kind == TaskKind::Guess) {
            Ok(Some(outcome)) => Ok(outcome),
            Ok(None) => {
                // a value does not fit the guess: the guess is over, the chunk is only observed
                sh.guess_dead.store(true, Ordering::Release);
                infer_chunk(sh, chunk, plan.width)
            }
            Err(e) => Err(e),
        },
    };
    match result {
        Ok(outcome) => outcome,
        Err(e) => {
            match e.kind {
                Kind::Invalid => sh.record(false, chunk.index, e),
                Kind::Cancelled => {}
                _ => sh.record_internal(e),
            }
            Outcome::default()
        }
    }
}

/// Once done is published the chunk may be queued again (a rebuild), so the task touches nothing of it afterwards;
/// what a dropped build made is let go before.
fn publish(sh: &Shared, chunk: &Chunk, kind: TaskKind, mut outcome: Outcome) {
    let mut state = lock(&chunk.state);
    if outcome.batch.is_some() && kind != TaskKind::Build && sh.buried.load(Ordering::Acquire) {
        outcome.batch = None;
    }
    state.rows = outcome.rows;
    state.batch = outcome.batch;
    state.infer = outcome.infer;
    state.done = true;
    sh.chunks_done.fetch_add(1, Ordering::AcqRel);
}

fn infer_chunk(sh: &Shared, chunk: &Chunk, width: usize) -> Result<Outcome, Error> {
    let data = chunk.span.bytes();
    let mut parser = Parser::indexed(data, sh.delimiter);
    let mut fields: Vec<RawField<'_>> = Vec::with_capacity(width);
    let mut scratch = Vec::new();
    let mut state = vec![Infer::default(); width];
    let mut rows = 0usize;
    while parser.next_record(&mut fields).map_err(|e| syntax_error(chunk, e))? {
        if fields.len() != width {
            return Err(field_count_error(chunk, parser.offset_of(&fields[0]), fields.len(), width));
        }
        for (f, s) in fields.iter().zip(state.iter_mut()) {
            if !f.raw.is_empty() {
                s.observe_text(f.value(&mut scratch));
            }
        }
        rows += 1;
        if rows.is_multiple_of(16_384) && sh.abort.load(Ordering::Relaxed) {
            return Err(Error::cancelled());
        }
    }
    Ok(Outcome { rows, batch: None, infer: Some(state) })
}

/// Parses a chunk into a batch. With `observe` (a guess), every value is also observed, and a value that does not
/// fit its column ends the parse with `None`, which is no error.
fn parse_chunk(sh: &Shared, chunk: &Chunk, plan: &Plan, observe: bool) -> Result<Option<Outcome>, Error> {
    let data = chunk.span.bytes();
    let width = plan.width;
    let capacity = match lock(&chunk.state).rows {
        0 => data.len() / 32 + 64,
        n => n,
    };
    let fields_of = plan.schema.fields();
    let mut builders = fields_of.iter().map(|f| Builder::new(f.data_type(), capacity)).collect::<Result<Vec<_>, _>>()?;
    let mut state = observe.then(|| vec![Infer::default(); width]);
    let mut parser = Parser::indexed(data, sh.delimiter);
    let mut fields: Vec<RawField<'_>> = Vec::with_capacity(width);
    let mut scratch = Vec::new();
    let mut rows = 0usize;
    while parser.next_record(&mut fields).map_err(|e| syntax_error(chunk, e))? {
        if fields.len() != width {
            return Err(field_count_error(chunk, parser.offset_of(&fields[0]), fields.len(), width));
        }
        for (input, f) in fields.iter().enumerate() {
            if let Some(s) = state.as_mut()
                && !f.raw.is_empty()
            {
                s[input].observe_text(f.value(&mut scratch));
            }
            let Some(out) = plan.target[input] else { continue };
            let builder = &mut builders[out];
            if f.is_null() {
                builder.append_null();
            } else if builder.is_text() {
                // The chunk's UTF-8 was validated, and fields end on ASCII bytes.
                builder.append_str(unsafe { std::str::from_utf8_unchecked(f.value(&mut scratch)) });
            } else if f.raw.is_empty() {
                builder.append_null();
            } else {
                let value = f.value(&mut scratch);
                if let Err(message) = builder.append_parsed(value) {
                    if observe {
                        return Ok(None);
                    }
                    let local = parser.offset_of(f);
                    let field = &fields_of[out];
                    return Err(Error::invalid(format!(
                        "CSV line {}, column {:?} ({}): value {} {message}",
                        line_in(chunk, local),
                        field.name(),
                        duckdb_name(field.data_type()),
                        preview(value)
                    )));
                }
            }
        }
        rows += 1;
        // a guess that died elsewhere does not stop the chunk: its values must all be observed
        if rows.is_multiple_of(16_384) && sh.stopping(chunk.index) {
            return Err(Error::cancelled());
        }
    }
    let arrays = builders.iter_mut().map(Builder::finish).collect();
    let batch = RecordBatch::try_new(Arc::clone(&plan.schema), arrays)?;
    Ok(Some(Outcome { rows, batch: Some(batch), infer: state }))
}

fn encode_column(sh: &Shared, work: &GroupWork, j: usize) -> Result<(), Error> {
    let writers = std::mem::take(&mut lock(&work.columns[j]).writers);
    let field = work.schema.field(j);
    let mut chunks = Vec::with_capacity(writers.len());
    for (s, mut writer) in writers.into_iter().enumerate() {
        if sh.abort.load(Ordering::Relaxed) || sh.drop_build.load(Ordering::Relaxed) {
            return Err(Error::cancelled());
        }
        for batch in &work.subgroups[s] {
            for leaf in compute_leaves(field, batch.column(j))? {
                writer.write(&leaf)?;
            }
        }
        chunks.push(writer.close()?);
    }
    lock(&work.columns[j]).chunks = chunks;
    Ok(())
}

/// The Parquet file being written, created with the first row group (or after `begin`, for inferred types).
struct FileOut {
    writer: SerializedFileWriter<Sink>,
    factory: ArrowRowGroupWriterFactory,
}

pub(crate) struct Options {
    pub(crate) delimiter: u8,
    pub(crate) level: i32,
    pub(crate) max_rows: usize,
    pub(crate) mode: Mode,
    pub(crate) schema: Option<Vec<Field>>,
    pub(crate) expected_length: u64,
}

#[derive(PartialEq, Eq)]
enum Until {
    Queued,
    Done,
    Written,
}

/// A CSV conversion fed piece by piece. Used by one thread at a time.
pub(crate) struct CsvSession {
    sh: Arc<Shared>,
    output: Arc<Output>,
    level: i32,
    max_rows: usize,
    mode: Mode,
    specs: Option<Vec<Field>>,
    block: usize,
    window: usize,
    calls: Calls,
    // the header
    header_done: bool,
    skip: usize,
    blank_scan: usize,
    nonblank: bool,
    head_scan: usize,
    head_started: bool,
    head_odd: bool,
    head_end: Option<usize>,
    body_start: usize,
    body_line: usize,
    names: Vec<String>,
    width: usize,
    plan: Option<Arc<Plan>>,
    // chunking
    cum_quotes: Vec<usize>,
    cum_lines: Vec<usize>,
    counted: usize,
    next_block: usize,
    seeking: bool,
    seek_at: usize,
    seek_odd: bool,
    seek_lines: usize,
    cut: usize,
    cut_line: usize,
    cut_done: bool,
    chunks: Vec<Arc<Chunk>>,
    next_queue: usize,
    done_prefix: usize,
    merge_next: usize,
    merged: Vec<Infer>,
    // building
    building: Build,
    next_assign: usize,
    open: Option<OpenGroup>,
    closed: VecDeque<Arc<GroupWork>>,
    pending_bytes: usize,
    closed_bytes: usize,
    file: Option<FileOut>,
    rows_written: u64,
    row_groups: usize,
}

/// A power of two from 64 KiB to 1 MiB: at least eight chunks per worker when the input is small.
fn block_size(workers: usize, hint: u64) -> usize {
    #[cfg(test)]
    {
        let forced = TEST_BLOCK.with(|b| b.get());
        if forced > 0 {
            return forced;
        }
    }
    if hint == 0 {
        return BLOCK;
    }
    let per = hint / (workers as u64 * 8 + 1);
    let mut block = 64usize << 10;
    while (block as u64) < per && block < BLOCK {
        block <<= 1;
    }
    block
}

#[cfg(test)]
thread_local! {
    /// Tests force tiny chunks and windows; per thread, as tests run in parallel.
    pub(crate) static TEST_BLOCK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static TEST_WINDOW: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl CsvSession {
    pub(crate) fn open(options: Options, hint: u64) -> CsvSession {
        let workers = pipeline::threads().max(1);
        let groups = (4 + workers / 4).min(16);
        #[allow(unused_mut)]
        let mut window = groups * (16 << 20);
        #[cfg(test)]
        {
            let forced = TEST_WINDOW.with(|w| w.get());
            if forced > 0 {
                window = forced;
            }
        }
        let hint = if options.expected_length > 0 { options.expected_length } else { hint };
        let sh = Arc::new(Shared {
            delimiter: options.delimiter,
            abort: AtomicBool::new(false),
            utf8_index: AtomicUsize::new(usize::MAX),
            data_index: AtomicUsize::new(usize::MAX),
            guess_dead: AtomicBool::new(false),
            drop_build: AtomicBool::new(false),
            buried: AtomicBool::new(false),
            errors: Mutex::new(Errors::default()),
            queue: Mutex::new(Queue { limit: workers, ..Queue::default() }),
            events: Events::default(),
            chunks_done: AtomicUsize::new(0),
            count_left: AtomicUsize::new(0),
        });
        CsvSession {
            sh,
            output: Output::new(),
            level: options.level,
            max_rows: options.max_rows.max(1),
            mode: if options.schema.is_none() { Mode::Infer } else { options.mode },
            specs: options.schema,
            block: block_size(workers, hint),
            window,
            calls: Calls::new(),
            header_done: false,
            skip: 0,
            blank_scan: 0,
            nonblank: false,
            head_scan: 0,
            head_started: false,
            head_odd: false,
            head_end: None,
            body_start: 0,
            body_line: 1,
            names: Vec::new(),
            width: 0,
            plan: None,
            cum_quotes: Vec::new(),
            cum_lines: Vec::new(),
            counted: 0,
            next_block: 1,
            seeking: false,
            seek_at: 0,
            seek_odd: false,
            seek_lines: 0,
            cut: 0,
            cut_line: 1,
            cut_done: false,
            chunks: Vec::new(),
            next_queue: 0,
            done_prefix: 0,
            merge_next: 0,
            merged: Vec::new(),
            building: Build::None,
            next_assign: 0,
            open: None,
            closed: VecDeque::new(),
            pending_bytes: 0,
            closed_bytes: 0,
            file: None,
            rows_written: 0,
            row_groups: 0,
        }
    }

    /// Takes the bytes received so far.
    pub(crate) fn feed(&mut self, data: Span, host: Host) -> Result<(), Error> {
        self.call(data, host, false, |s| {
            s.take_bytes()?;
            if s.header_done {
                s.drive(Until::Queued)?;
            }
            Ok(())
        })
    }

    /// Takes the complete input and finishes the conversion.
    pub(crate) fn finish(&mut self, data: Span, host: Host) -> Result<Summary, Error> {
        self.call(data, host, true, |s| {
            s.take_bytes()?;
            s.complete()
        })
    }

    /// The outcome once tasks have settled: an internal failure, cancellation, invalid UTF-8, then data errors.
    fn task_failure(&self) -> Result<(), Error> {
        let errors = lock(&self.sh.errors);
        if let Some(e) = &errors.internal {
            return Err(e.clone());
        }
        if self.sh.abort.load(Ordering::Acquire) {
            return Err(Error::cancelled());
        }
        if self.sh.utf8_index.load(Ordering::Acquire) != usize::MAX {
            return Err(errors.utf8.clone().unwrap_or_else(|| Error::internal("missing UTF-8 error")));
        }
        if self.sh.data_index.load(Ordering::Acquire) != usize::MAX {
            return Err(errors.data.clone().unwrap_or_else(|| Error::internal("missing data error")));
        }
        Ok(())
    }

    // ---- the header ----

    fn take_bytes(&mut self) -> Result<(), Error> {
        if !self.header_done {
            self.read_header()?;
            if !self.header_done {
                return Ok(());
            }
        }
        self.count_blocks()?;
        self.cut_chunks();
        Ok(())
    }

    fn read_header(&mut self) -> Result<(), Error> {
        let all = self.calls.data.bytes();
        if !self.calls.final_input && all.len() < 3 {
            return Ok(());
        }
        if all.starts_with(b"\xff\xfe") || all.starts_with(b"\xfe\xff") {
            return Err(Error::invalid("the CSV is UTF-16 (\"Unicode Text\"); save it as CSV UTF-8"));
        }
        self.skip = if all.starts_with(b"\xef\xbb\xbf") { 3 } else { 0 };
        let t = &all[self.skip..];
        while !self.nonblank && self.blank_scan < t.len() {
            if t[self.blank_scan].is_ascii_whitespace() {
                self.blank_scan += 1;
            } else {
                self.nonblank = true;
            }
        }
        if !self.nonblank {
            if !self.calls.final_input {
                return Ok(());
            }
            return Err(Error::invalid("the upload is empty"));
        }
        // The record starts after any blank lines (the parser skips them) and ends at the first line feed outside
        // quotes; a malformed record fails within those bytes exactly as it would in the whole input.
        let n = t.len();
        let mut i = self.head_scan;
        while !self.head_started && i < n {
            if t[i] == b'\n' {
                i += 1;
            } else if t[i] == b'\r' && i + 1 < n && t[i + 1] == b'\n' {
                i += 2;
            } else if t[i] == b'\r' && i + 1 == n && !self.calls.final_input {
                break; // a CR LF may be arriving
            } else {
                self.head_started = true;
            }
        }
        if self.head_started {
            while i < n {
                if t[i] == b'"' {
                    self.head_odd = !self.head_odd;
                } else if t[i] == b'\n' && !self.head_odd {
                    self.head_end = Some(i + 1);
                    break;
                }
                i += 1;
            }
        }
        self.head_scan = i;
        if self.head_end.is_none() && !self.calls.final_input {
            return Ok(());
        }
        let end = self.head_end.unwrap_or(n);
        let mut parser = Parser::new(&t[..end], self.sh.delimiter);
        let mut fields = Vec::new();
        parser.next_record(&mut fields).map_err(|e| {
            Error::invalid(format!(
                "CSV syntax error on line {} (byte {}): {}",
                line_of(t, e.offset),
                e.offset,
                e.message
            ))
        })?;
        let mut scratch = Vec::new();
        let mut names = Vec::with_capacity(fields.len());
        let mut seen = HashSet::new();
        for (i, f) in fields.iter().enumerate() {
            let name = std::str::from_utf8(f.value(&mut scratch))
                .map_err(|_| Error::invalid("the CSV header is not valid UTF-8"))?
                .to_string();
            if name.contains('\r') {
                // A header holding a carriage return means the file ends lines with CR alone (classic Mac). Parsed
                // as is, every row would land in the header and the output would silently hold no rows.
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
        let body = parser.pos;
        self.body_start = self.skip + body;
        self.body_line = line_of(t, body);
        self.cut_line = self.body_line;
        self.width = names.len();
        self.names = names;
        self.setup_columns()?;
        self.header_done = true;
        Ok(())
    }

    fn setup_columns(&mut self) -> Result<(), Error> {
        let width = self.width;
        if self.mode == Mode::Expected {
            // a guess is usable only if it names the whole header, in order
            let fits = self.specs.as_ref().is_some_and(|s| {
                s.len() == width && s.iter().zip(&self.names).all(|(f, n)| f.name() == n)
            });
            if !fits {
                self.mode = Mode::Infer;
            }
        }
        let fields: Vec<(usize, Field)> = match self.mode {
            Mode::Exact => {
                let specs = self.specs.clone().unwrap_or_default();
                let mut columns = Vec::with_capacity(specs.len());
                for field in specs {
                    let index = self.names.iter().position(|n| n == field.name()).ok_or_else(|| {
                        Error::invalid(format!(
                            "the schema names column {:?} but the CSV header has: {}",
                            field.name(),
                            self.names.iter().map(|n| format!("{n:?}")).collect::<Vec<_>>().join(", ")
                        ))
                    })?;
                    columns.push((index, field));
                }
                columns
            }
            Mode::Expected => self.specs.clone().unwrap_or_default().into_iter().enumerate().collect(),
            Mode::Infer => {
                self.names.iter().enumerate().map(|(i, n)| (i, Field::new(n, DataType::Utf8, true))).collect()
            }
        };
        self.plan = Some(Arc::new(make_plan(width, fields)));
        self.merged = vec![Infer::default(); width];
        self.building = if self.mode == Mode::Infer { Build::None } else { Build::Feed };
        Ok(())
    }

    // ---- chunking ----

    fn body(&self) -> &'static [u8] {
        &self.calls.data.bytes()[self.body_start..]
    }

    /// Counts the quotes and line feeds of the blocks whose bytes have all arrived (every block once the input is
    /// complete), in parallel when there are many.
    fn count_blocks(&mut self) -> Result<(), Error> {
        let body = self.body();
        let (len, b) = (body.len(), self.block);
        let ready = if self.calls.final_input { len.div_ceil(b) } else { len / b };
        let first = self.counted;
        if ready <= first {
            return Ok(());
        }
        if first == 0 {
            self.cum_quotes = vec![0];
            self.cum_lines = vec![0];
        }
        let span = |k: usize| {
            let start = k * b;
            (start, (start + b).min(len))
        };
        let counts: Vec<(usize, usize)> = if ready - first >= 16 && pipeline::threads() > 1 {
            let n = ready - first;
            let batch = Arc::new(CountBatch {
                quotes: (0..n).map(|_| AtomicUsize::new(0)).collect(),
                lines: (0..n).map(|_| AtomicUsize::new(0)).collect(),
            });
            self.sh.count_left.store(n, Ordering::Release);
            let base = self.calls.data.sub(self.body_start, self.calls.data.len);
            for slot in 0..n {
                let (s, e) = span(first + slot);
                self.sh.submit(KEY_COUNT, Task::Count { batch: Arc::clone(&batch), slot, span: base.sub(s, e) });
            }
            loop {
                let seen = self.sh.events.seen();
                if self.sh.count_left.load(Ordering::Acquire) == 0 {
                    break;
                }
                self.wait_some(seen);
            }
            self.task_failure_internal()?;
            (0..n).map(|k| (batch.quotes[k].load(Ordering::Relaxed), batch.lines[k].load(Ordering::Relaxed))).collect()
        } else {
            (first..ready).map(|k| {
                let (s, e) = span(k);
                count_marks(&body[s..e])
            }).collect()
        };
        for (q, l) in counts {
            let (pq, pl) = (*self.cum_quotes.last().unwrap(), *self.cum_lines.last().unwrap());
            self.cum_quotes.push(pq + q);
            self.cum_lines.push(pl + l);
        }
        self.counted = ready;
        Ok(())
    }

    /// Only an internal failure (a panic) matters while counting.
    fn task_failure_internal(&self) -> Result<(), Error> {
        match &lock(&self.sh.errors).internal {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }

    /// Cuts chunks as far as the bytes so far allow. Block b > 0 contributes the first line feed at or after
    /// b * block preceded by an even number of quotes, unless an earlier chunk already reaches past it.
    fn cut_chunks(&mut self) {
        let body = self.body();
        let (len, b) = (body.len(), self.block);
        while !self.cut_done {
            let k = self.next_block;
            let pos = k * b;
            if k > self.counted || pos >= len {
                break;
            }
            if pos < self.cut {
                self.next_block += 1;
                continue;
            }
            if !self.seeking {
                self.seeking = true;
                self.seek_at = pos;
                self.seek_odd = self.cum_quotes[k] & 1 == 1;
                self.seek_lines = self.cum_lines[k];
            }
            let (mut i, mut odd, mut lines) = (self.seek_at, self.seek_odd, self.seek_lines);
            let mut boundary = None;
            while let Some(at) = memchr::memchr2(b'"', b'\n', &body[i..]).map(|x| i + x) {
                if body[at] == b'"' {
                    odd = !odd;
                } else {
                    lines += 1;
                    if !odd {
                        boundary = Some(at + 1);
                        break;
                    }
                }
                i = at + 1;
            }
            let Some(boundary) = boundary else {
                // the record goes on past the bytes so far
                self.seek_at = len;
                self.seek_odd = odd;
                self.seek_lines = lines;
                break;
            };
            self.add_chunk(self.cut, boundary, self.cut_line);
            self.cut = boundary;
            self.cut_line = self.body_line + lines;
            self.next_block = k + 1;
            self.seeking = false;
        }
        if self.calls.final_input && !self.cut_done {
            if self.cut < len || self.chunks.is_empty() {
                // the rest; a body without records gets one empty chunk
                self.add_chunk(self.cut, len, self.cut_line);
                self.cut = len;
            }
            self.cut_done = true;
        }
    }

    fn add_chunk(&mut self, start: usize, end: usize, line: usize) {
        let span = self.calls.data.sub(self.body_start + start, self.body_start + end);
        self.chunks.push(Arc::new(Chunk {
            index: self.chunks.len(),
            span,
            line,
            absolute: self.body_start - self.skip + start,
            state: Mutex::new(ChunkState::default()),
        }));
    }

    // ---- building and writing ----

    fn queue_chunks(&mut self, progress: &mut bool) {
        let plan = Arc::clone(self.plan.as_ref().expect("a plan once the header is read"));
        while self.next_queue < self.chunks.len() {
            let chunk = Arc::clone(&self.chunks[self.next_queue]);
            let len = chunk.span.len;
            if self.building != Build::None {
                let inflight = self.pending_bytes + self.closed_bytes;
                if inflight > 0 && inflight + len > self.window {
                    break;
                }
                self.pending_bytes += len;
            }
            let kind = match self.building {
                Build::After => TaskKind::Build,
                Build::Feed if self.mode == Mode::Exact => TaskKind::Exact,
                Build::Feed => TaskKind::Guess,
                Build::None => TaskKind::Infer,
            };
            self.next_queue += 1;
            *progress = true;
            self.sh.submit(key_chunk(chunk.index), Task::Chunk { chunk, kind, plan: Arc::clone(&plan) });
        }
    }

    /// Places finished chunks in row groups, in order: a group takes chunks while it stays within max_rows rows.
    fn assign_chunks(&mut self, progress: &mut bool) -> Result<(), Error> {
        while self.next_assign < self.next_queue {
            let chunk = Arc::clone(&self.chunks[self.next_assign]);
            let (done, built, rows) = {
                let s = lock(&chunk.state);
                (s.done, s.batch.is_some(), s.rows)
            };
            if !done || !built {
                break;
            }
            if let Some(g) = &self.open
                && g.last > g.first
                && g.rows + rows > self.max_rows
            {
                self.close_group()?;
            }
            let g = self.open.get_or_insert(OpenGroup { first: chunk.index, last: chunk.index, rows: 0, bytes: 0 });
            g.last = chunk.index + 1;
            g.rows += rows;
            g.bytes += chunk.span.len;
            self.pending_bytes -= chunk.span.len;
            self.next_assign += 1;
            *progress = true;
        }
        if self.cut_done && self.next_assign == self.chunks.len() && self.open.is_some() {
            self.close_group()?;
            *progress = true;
        }
        Ok(())
    }

    fn open_file(&mut self, schema: &SchemaRef) -> Result<(), Error> {
        if self.file.is_some() {
            return Ok(());
        }
        let props = pipeline::writer_properties(self.level)?;
        let writer = ArrowWriter::try_new(Sink::new(Arc::clone(&self.output)), Arc::clone(schema), Some(props))
            .map_err(|e| self.output.writer_error(e))?;
        let (writer, factory) = writer.into_serialized_writer().map_err(|e| self.output.writer_error(e))?;
        self.file = Some(FileOut { writer, factory });
        Ok(())
    }

    /// Closes the open group: its batches are split into row groups and one task per column encodes them.
    fn close_group(&mut self) -> Result<(), Error> {
        let g = self.open.take().expect("an open group");
        let schema = Arc::clone(&self.plan.as_ref().expect("a plan").schema);
        self.open_file(&schema)?;
        let mut batches = Vec::with_capacity(g.last - g.first);
        for chunk in &self.chunks[g.first..g.last] {
            if let Some(b) = lock(&chunk.state).batch.take() {
                batches.push(b);
            }
        }
        let subgroups: Vec<Vec<RecordBatch>> = pipeline::split_groups(batches, self.max_rows)
            .into_iter()
            .filter(|s| s.iter().any(|b| b.num_rows() > 0))
            .collect();
        let ncols = schema.fields().len();
        let mut slots: Vec<ColumnSlot> = (0..ncols).map(|_| ColumnSlot::default()).collect();
        let file = self.file.as_ref().expect("an open file");
        for _ in &subgroups {
            let writers = file.factory.create_column_writers(self.row_groups).map_err(|e| self.output.writer_error(e))?;
            if writers.len() != ncols {
                return Err(Error::internal("column writer count mismatch"));
            }
            for (slot, w) in slots.iter_mut().zip(writers) {
                slot.writers.push(w);
            }
        }
        let empty = subgroups.is_empty();
        let work = Arc::new(GroupWork {
            first: g.first,
            bytes: g.bytes,
            schema,
            subgroups,
            columns: slots.into_iter().map(Mutex::new).collect(),
            left: AtomicUsize::new(if empty { 0 } else { ncols }),
        });
        self.closed_bytes += g.bytes;
        self.closed.push_back(Arc::clone(&work));
        if !empty {
            for column in 0..ncols {
                self.sh.submit(key_encode(work.first), Task::Encode { work: Arc::clone(&work), column });
            }
        }
        Ok(())
    }

    /// Writes the closed groups whose columns are all encoded, in order.
    fn write_groups(&mut self, progress: &mut bool) -> Result<(), Error> {
        while let Some(work) = self.closed.front() {
            if work.left.load(Ordering::Acquire) > 0 || self.sh.abort.load(Ordering::Acquire) {
                break;
            }
            let work = self.closed.pop_front().expect("a closed group");
            self.closed_bytes -= work.bytes;
            *progress = true;
            let mut columns: Vec<std::vec::IntoIter<ArrowColumnChunk>> =
                work.columns.iter().map(|m| std::mem::take(&mut lock(m).chunks).into_iter()).collect();
            let file = self.file.as_mut().expect("an open file");
            for subgroup in &work.subgroups {
                let mut row_group = file.writer.next_row_group().map_err(|e| self.output.writer_error(e))?;
                for column in columns.iter_mut() {
                    let chunk = column.next().ok_or_else(|| Error::internal("missing column chunk"))?;
                    chunk.append_to_row_group(&mut row_group).map_err(|e| self.output.writer_error(e))?;
                }
                row_group.close().map_err(|e| self.output.writer_error(e))?;
                self.rows_written += subgroup.iter().map(|b| b.num_rows() as u64).sum::<u64>();
                self.row_groups += 1;
            }
            // the host gets each row group as soon as it is written
            file.writer.flush().map_err(|e| self.output.writer_error(e))?;
        }
        Ok(())
    }

    /// Drops what was built while the input arrived: the expected schema turned out wrong, or the conversion fails
    /// anyway. With `discard`, the host is told to drop what was written.
    fn stop_building(&mut self, discard: bool) -> Result<(), Error> {
        self.sh.drop_build.store(true, Ordering::Release);
        self.sh.buried.store(true, Ordering::Release);
        loop {
            let seen = self.sh.events.seen();
            if self.closed.iter().all(|w| w.left.load(Ordering::Acquire) == 0) {
                break;
            }
            self.wait_some(seen);
        }
        self.sh.drop_build.store(false, Ordering::Release);
        self.closed.clear();
        self.open = None;
        for chunk in &self.chunks[..self.next_queue] {
            // a task still running drops its own batch: it reads `buried` under the same lock
            lock(&chunk.state).batch = None;
        }
        self.building = Build::None;
        self.pending_bytes = 0;
        self.closed_bytes = 0;
        if discard {
            self.file = None; // its unsent buffer goes with it
            self.output.restart()?;
            self.rows_written = 0;
            self.row_groups = 0;
        }
        Ok(())
    }

    /// Invalid UTF-8 is the final error once every chunk before it is done: nothing can outrank it any more.
    fn utf8_certain(&mut self) -> bool {
        let u = self.sh.utf8_index.load(Ordering::Acquire);
        if u == usize::MAX {
            return false;
        }
        while self.done_prefix < self.next_queue && lock(&self.chunks[self.done_prefix].state).done {
            self.done_prefix += 1;
        }
        self.done_prefix >= u
    }

    fn merge_done(&mut self) {
        while self.merge_next < self.next_queue {
            let mut state = lock(&self.chunks[self.merge_next].state);
            if !state.done {
                break;
            }
            if let Some(s) = state.infer.take() {
                for (m, x) in self.merged.iter_mut().zip(&s) {
                    m.merge(x);
                }
            }
            drop(state);
            self.merge_next += 1;
        }
    }

    /// Queues chunk tasks, places built chunks in row groups and writes them, until every chunk found so far is
    /// queued, every chunk is done, or (with the input complete) every row group is written.
    fn drive(&mut self, until: Until) -> Result<(), Error> {
        loop {
            let seen = self.sh.events.seen();
            // tasks publish their results before they stop counting as outstanding: with none outstanding now,
            // whatever they left is seen below
            let busy = self.outstanding();
            let mut progress = false;
            self.poll_cancel();
            if self.sh.abort.load(Ordering::Acquire) {
                self.task_failure()?;
                return Err(Error::cancelled());
            }
            if self.building == Build::Feed {
                if self.sh.guess_dead.load(Ordering::Acquire) {
                    self.stop_building(true)?;
                } else if self.sh.utf8_index.load(Ordering::Acquire) != usize::MAX
                    || self.sh.data_index.load(Ordering::Acquire) != usize::MAX
                {
                    self.stop_building(false)?; // the conversion fails: only the earliest error matters now
                }
            }
            self.queue_chunks(&mut progress);
            if self.building != Build::None {
                self.assign_chunks(&mut progress)?;
                self.write_groups(&mut progress)?;
            }
            self.merge_done();
            if self.utf8_certain() {
                self.task_failure()?;
            }
            if self.next_queue == self.chunks.len() {
                match until {
                    Until::Queued => return Ok(()),
                    Until::Done if self.sh.chunks_done.load(Ordering::Acquire) == self.chunks.len() => return Ok(()),
                    Until::Written
                        if self.next_assign == self.chunks.len() && self.open.is_none() && self.closed.is_empty() =>
                    {
                        return Ok(());
                    }
                    _ => {}
                }
            }
            if !progress {
                if busy == 0 && self.outstanding() == 0 {
                    return Err(Error::internal("internal error: the conversion stalled"));
                }
                self.wait_some(seen);
            }
        }
    }

    /// Everything after the last byte arrived: waits for every chunk, settles the types, writes the rest.
    fn complete(&mut self) -> Result<Summary, Error> {
        if !self.header_done {
            return Err(Error::internal("the header was not read"));
        }
        self.drive(Until::Done)?;
        self.merge_done();
        self.task_failure()?;
        // What was built while the input arrived is kept with an exact schema, or with an expected one that
        // inference over every value confirms; otherwise the chunks are parsed again with the inferred types.
        let mut keep = self.building == Build::Feed;
        if self.mode != Mode::Exact {
            let inferred: Vec<DataType> = self.merged.iter().map(Infer::finish).collect();
            let plan = self.plan.as_ref().expect("a plan");
            if plan.schema.fields().iter().zip(&inferred).any(|(f, t)| f.data_type() != t) {
                keep = false;
            }
            if !keep {
                if self.building == Build::Feed {
                    self.stop_building(true)?;
                }
                let fields = self.names.iter().zip(inferred).enumerate().map(|(i, (n, t))| (i, Field::new(n, t, true)));
                self.plan = Some(Arc::new(make_plan(self.width, fields.collect())));
            }
        }
        let schema = Arc::clone(&self.plan.as_ref().expect("a plan").schema);
        let columns: Vec<(String, String)> =
            schema.fields().iter().map(|f| (f.name().clone(), duckdb_name(f.data_type()))).collect();
        let rows: u64 = self.chunks.iter().map(|c| lock(&c.state).rows as u64).sum();
        self.output.begin(&columns, rows)?;
        if !keep {
            self.building = Build::After;
            self.next_queue = 0;
            self.next_assign = 0;
            self.done_prefix = 0;
            self.pending_bytes = 0;
            self.closed_bytes = 0;
            self.sh.chunks_done.store(0, Ordering::Release);
            for chunk in &self.chunks {
                let mut s = lock(&chunk.state);
                s.done = false;
                s.batch = None;
            }
        }
        self.drive(Until::Written)?;
        self.task_failure()?;
        if self.output.cancelled() {
            return Err(Error::cancelled());
        }
        self.open_file(&schema)?;
        let file = self.file.take().expect("an open file");
        let mut sink = file.writer.into_inner().map_err(|e| self.output.writer_error(e))?;
        std::io::Write::flush(&mut sink).map_err(|e| self.output.writer_error(e))?;
        Ok(Summary { rows: self.rows_written, row_groups: self.row_groups, columns })
    }
}

fn make_plan(width: usize, fields: Vec<(usize, Field)>) -> Plan {
    let mut target = vec![None; width];
    for (out, (input, _)) in fields.iter().enumerate() {
        target[*input] = Some(out);
    }
    Plan { schema: Arc::new(Schema::new(fields.into_iter().map(|(_, f)| f).collect::<Vec<_>>())), target, width }
}

impl Drop for CsvSession {
    /// Stops the tasks and waits until none is queued or running: they read the input and the session's state.
    fn drop(&mut self) {
        self.stop_and_wait();
    }
}

impl Driver for CsvSession {
    fn calls(&mut self) -> &mut Calls {
        &mut self.calls
    }

    fn output(&self) -> &Output {
        &self.output
    }

    fn events(&self) -> &Events {
        &self.sh.events
    }

    fn stop_tasks(&self) {
        self.sh.abort.store(true, Ordering::Release);
    }

    fn outstanding(&self) -> usize {
        lock(&self.sh.queue).outstanding
    }
}

/// The chunk boundaries a session cuts for `body` (offsets into it, first 0, last its length), for tests.
#[cfg(test)]
pub(crate) fn chunk_bounds(body: &[u8], block: usize) -> Vec<usize> {
    TEST_BLOCK.with(|b| b.set(block));
    let mut s = CsvSession::open(
        Options { delimiter: b',', level: 1, max_rows: 1, mode: Mode::Infer, schema: None, expected_length: 0 },
        0,
    );
    TEST_BLOCK.with(|b| b.set(0));
    s.calls.data = unsafe { Span::new(body.as_ptr(), body.len()) };
    s.calls.final_input = true;
    s.header_done = true;
    s.count_blocks().unwrap();
    s.cut_chunks();
    let mut bounds: Vec<usize> = s.chunks.iter().map(|c| c.absolute).collect();
    bounds.push(body.len());
    bounds
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Format, convert_bytes, session_options,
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
        let result = convert_bytes(unsafe { Span::new(data.as_ptr(), data.len()) }, Format::Csv, &options, host);
        check_begin(&result, &r);
        (outcome(&result), r)
    }

    /// Feeds the prefixes ending at `cuts`, each from its own copy (a new address, kept until the session is
    /// dropped), then finishes with the whole input. A failure reported by a feed must be the final one.
    fn fed(data: &[u8], options: &str, cuts: &[usize]) -> (String, Received) {
        let options: crate::Options = serde_json::from_str(options).unwrap();
        let mut r = Received::default();
        let host = host_for(&mut r);
        let mut session = CsvSession::open(session_options(&options).unwrap(), 0);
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

    /// The summary's columns as an expected schema object, optionally with one type changed.
    fn expected_schema(summary: &str, spoil: Option<usize>) -> Option<String> {
        let json: serde_json::Value = serde_json::from_str(summary.strip_prefix("ok ")?).ok()?;
        let mut map = serde_json::Map::new();
        for (i, c) in json["columns"].as_array()?.iter().enumerate() {
            let mut ty = c["type"].as_str()?.to_string();
            if spoil == Some(i) {
                ty = if ty == "VARCHAR" { "DATE".into() } else { "VARCHAR".into() };
            }
            map.insert(c["name"].as_str()?.to_string(), serde_json::Value::String(ty));
        }
        Some(serde_json::json!({"maxRowGroupRows": 2, "schema": map, "schemaMode": "expected"}).to_string())
    }

    #[test]
    fn feeding_in_pieces_gives_the_whole_result() {
        let inputs: &[&[u8]] = &[
            b"id,text\n1,\"a\nb\"\n2,\"\"\"\"\n\n3,\"x,\ny\"\n4,plain\n",
            b"a,b\r\n1,2\r\n\r\n3,4\r\n5,6",
            b"a,b\n1,2\n3,\"never closed\n4,5\n",
            b"a,b\n1,2\n3,4\n5\n6,7\n8\n",
            b"a,b\n1,2\n3,x\"y\n5,6\n",
            b"v\n1\n2\n3\n4\n5\n6\n7\n8\n12.5\n007\n",
            b"v\n1\n2\n3\n\xff\n5\n",
            b"a\n1\r2\n3\n",
            b"t,u\n2025-01-31,1e5\n2025-02-29,2\n2024-02-29,3\n",
            b"q\n\"\"\n\"a\"\"\"\n\"\"\"\"\n\n\n\"\n\"\n",
            b"a,b\n1,\"x\"y\n3,4\n5,\xff\n",
            b"\xef\xbb\xbfd,n\n2024-01-01,1\n2024-01-02,\n,3\n",
            b"\n\nb,a\n\n1,2\n",
            b"a,b\n",
            b"a,b",
            b"x\n1",
            b"\xef\xbb",
            b"",
            b" \n\t\n",
            b"a,a\n1,2\n",
            b"\xff\xfea\x00",
        ];
        for (i, &data) in inputs.iter().enumerate() {
            for block in [1usize, 3, data.len() + 1] {
                TEST_BLOCK.with(|b| b.set(block));
                let infer = r#"{"maxRowGroupRows":2}"#;
                let base = whole(data, infer);
                let mut modes = vec![(infer.to_string(), None)];
                let exact = r#"{"maxRowGroupRows":2,"schema":{"b":"INTEGER"}}"#.to_string();
                modes.push((exact.clone(), Some(whole(data, &exact))));
                if let Some(right) = expected_schema(&base.0, None) {
                    modes.push((right, None));
                    modes.push((expected_schema(&base.0, Some(0)).unwrap(), None));
                }
                for (options, own) in &modes {
                    let reference = own.as_ref().unwrap_or(&base);
                    for cut in 0..=data.len() {
                        let what = format!("input {i}, block {block}, {options}, cut at {cut}");
                        let got = fed(data, options, &[cut]);
                        same(&what, &got, reference);
                        if own.is_none() && !options.contains("schema") && got.0.starts_with("ok") {
                            assert_eq!(got.1.before_begin, 0, "{what}: inference writes after begin");
                        }
                    }
                    let every: Vec<usize> = (0..data.len()).collect();
                    same(&format!("input {i}, block {block}, {options}, byte by byte"), &fed(data, options, &every), reference);
                }
            }
            TEST_BLOCK.with(|b| b.set(0));
        }
    }

    fn big() -> Vec<u8> {
        let mut csv = String::from("id,amount,text,zip,day\n");
        for r in 0..60_000u32 {
            csv.push_str(&format!(
                "{r},{}.{:02},\"multi\nline \"\"{r}\"\"\",{:05},2024-{:02}-{:02}\n",
                r / 7,
                r % 100,
                r % 99_999,
                r % 12 + 1,
                r % 28 + 1
            ));
        }
        csv.push_str("60000,12.5,late,007,2024-12-31\n");
        csv.into_bytes()
    }

    #[test]
    fn random_pieces_with_a_small_window() {
        let data = big();
        let n = data.len();
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = |bound: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % bound as u64) as usize
        };
        for window in [0usize, 300_000] {
            TEST_WINDOW.with(|w| w.set(window));
            let infer = format!(r#"{{"maxRowGroupRows":5000,"expectedLength":{n}}}"#);
            let base = whole(&data, &infer);
            assert!(base.0.contains("\"rows\":60001") && base.0.contains(r#""name":"day","type":"DATE""#), "{}", base.0);
            let types = r#""id":"BIGINT","amount":"DECIMAL(18,2)","text":"VARCHAR","zip":"VARCHAR","day":"DATE""#;
            let exact = format!(r#"{{"maxRowGroupRows":5000,"expectedLength":{n},"schema":{{{types}}}}}"#);
            let exact_base = whole(&data, &exact);
            same("exact equals inferred", &exact_base, &base);
            let guess = |t: &str| {
                format!(r#"{{"maxRowGroupRows":5000,"expectedLength":{n},"schemaMode":"expected","schema":{{{t}}}}}"#)
            };
            let modes = [
                (infer.clone(), "infer"),
                (exact.clone(), "exact"),
                (guess(types), "right"),
                (guess(&types.replace(r#""text":"VARCHAR""#, r#""text":"DATE""#)), "misfit"),
                (guess(&types.replace(r#""id":"BIGINT""#, r#""id":"DECIMAL(38,0)""#)), "wider"),
            ];
            for (options, name) in &modes {
                for _ in 0..3 {
                    let mut cuts: Vec<usize> = (0..1 + next(15)).map(|_| next(n + 1)).collect();
                    cuts.sort_unstable();
                    let got = fed(&data, options, &cuts);
                    same(&format!("{name}, window {window}, cuts {cuts:?}"), &got, &base);
                    match *name {
                        "infer" => assert_eq!((got.1.before_begin, got.1.drops), (0, 0)),
                        "right" => assert_eq!(got.1.drops, 0),
                        "misfit" | "wider" => assert!(got.1.drops <= 1),
                        _ => {}
                    }
                    if window > 0 && (*name == "exact" || *name == "right") {
                        assert!(got.1.before_begin > 0, "{name}: written while the input arrived");
                    }
                }
            }
        }
        TEST_WINDOW.with(|w| w.set(0));
    }

    #[test]
    fn a_guess_dying_mid_file_drops_what_was_built() {
        let mut csv = String::from("a,b,c\n");
        for r in 0..3000 {
            if r == 1500 {
                csv.push_str(&format!("mid,x{r},{r}.5\n"));
            } else {
                csv.push_str(&format!("{r},x{r},{r}.5\n"));
            }
        }
        let data = csv.into_bytes();
        for round in 0..40 {
            TEST_BLOCK.with(|b| b.set(64 + (round % 5) * 200));
            let rows = 100 + round % 7 * 50;
            let base = whole(&data, &format!(r#"{{"maxRowGroupRows":{rows}}}"#));
            let guess = format!(
                r#"{{"maxRowGroupRows":{rows},"schemaMode":"expected","schema":{{"a":"BIGINT","b":"VARCHAR","c":"DECIMAL(18,1)"}}}}"#
            );
            let got = whole(&data, &guess);
            same(&format!("round {round}"), &got, &base);
            assert!(got.0.contains(r#""name":"a","type":"VARCHAR""#));
        }
        TEST_BLOCK.with(|b| b.set(0));
    }

    #[test]
    fn certain_errors_end_a_feed() {
        let options: crate::Options = serde_json::from_str("{}").unwrap();
        let mut r = Received::default();
        let host = host_for(&mut r);
        let feed_once = |data: &[u8]| {
            let mut s = CsvSession::open(session_options(&options).unwrap(), 0);
            s.feed(unsafe { Span::new(data.as_ptr(), data.len()) }, host).map_err(|e| e.message)
        };
        assert!(feed_once(b"\xff\xfea").unwrap_err().contains("UTF-16"));
        assert!(feed_once(b"a,A\n1").unwrap_err().contains("repeats"));
        assert!(feed_once(b"a,b\n1,2\n").is_ok());

        TEST_BLOCK.with(|b| b.set(64));
        let mut bad = b"a,b\n1,\xff\n".to_vec();
        for _ in 0..2000 {
            bad.extend_from_slice(b"2,3\n");
        }
        let mut s = CsvSession::open(session_options(&options).unwrap(), 0);
        let mut result = Ok(());
        for _ in 0..2000 {
            result = s.feed(unsafe { Span::new(bad.as_ptr(), bad.len()) }, host);
            if result.is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let e = result.unwrap_err();
        assert!(e.message.contains("not valid UTF-8 at line 2"), "{}", e.message);
        TEST_BLOCK.with(|b| b.set(0));
        // a session dropped with work queued stops its tasks first
        let mut s = CsvSession::open(session_options(&options).unwrap(), 0);
        let half = &bad[..bad.len() / 2];
        s.feed(unsafe { Span::new(half.as_ptr(), half.len()) }, host).unwrap();
        drop(s);
        let mut s = CsvSession::open(session_options(&options).unwrap(), 0);
        s.feed(unsafe { Span::new(bad.as_ptr(), 8) }, host).unwrap();
        let shorter = s.feed(unsafe { Span::new(bad.as_ptr(), 4) }, host).unwrap_err();
        assert_eq!(shorter.kind, Kind::BadOptions);
    }
}
