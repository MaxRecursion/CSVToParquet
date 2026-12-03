//! The process-wide thread pool and the Parquet writer's pieces shared by the sessions.
//!
//! Work runs on one thread pool shared by every conversion, so concurrent requests share the CPU instead of each
//! oversubscribing it. Sessions keep a bounded window of chunks in flight; inside each, columns are encoded in parallel
//! (rayon's nested parallelism), and finished row groups are written strictly in input order on the calling thread,
//! which is also the only thread that polls the host for cancellation. On Windows the workers are spread over every
//! processor group, so machines with more than 64 logical processors use all of them.

use std::{
    io::Write,
    sync::{
        OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use parquet::{
    arrow::arrow_writer::{ArrowColumnChunk, ArrowLeafColumn, ArrowRowGroupWriterFactory, compute_leaves},
    basic::{Compression, ZstdLevel},
    file::properties::{EnabledStatistics, WriterProperties, WriterVersion},
};
use rayon::{ThreadPool, ThreadPoolBuilder, prelude::*};

use crate::{Error, host::Output};

/// Upper bound on rows per row group, matching DuckDB's default.
pub(crate) const DEFAULT_ROW_GROUP_ROWS: usize = 122_880;

static POOL: OnceLock<ThreadPool> = OnceLock::new();
static REQUESTED_THREADS: AtomicUsize = AtomicUsize::new(0);

pub(crate) fn configure(threads: usize) -> usize {
    REQUESTED_THREADS.store(threads, Ordering::Relaxed);
    pool().current_num_threads()
}

pub(crate) fn pool() -> &'static ThreadPool {
    POOL.get_or_init(|| {
        let requested = REQUESTED_THREADS.load(Ordering::Relaxed);
        let threads = if requested > 0 { requested } else { logical_processors() };
        // 8 MiB of stack (reserved, not committed): nested JSON recurses once per level in parsing and in the Parquet
        // writer, whose frames are large.
        let builder = ThreadPoolBuilder::new()
            .num_threads(threads)
            .stack_size(8 << 20)
            .thread_name(|i| format!("parquet-worker-{i}"));
        #[cfg(windows)]
        let builder = builder.start_handler(processor_groups::spread);
        builder.build().expect("create the conversion thread pool")
    })
}

/// Logical processors available to the process; on Windows, across every processor group.
fn logical_processors() -> usize {
    #[cfg(windows)]
    {
        let n = processor_groups::logical_processors();
        if n > 0 {
            return n;
        }
    }
    std::thread::available_parallelism().map_or(4, |n| n.get())
}

/// Windows confines a process to one group of at most 64 logical processors unless its threads are
/// placed in other groups (Windows 11 and Server 2022 spread them by default; earlier versions do
/// not). Worker k goes to the group holding the k-th logical processor, so the pool covers them all.
#[cfg(windows)]
mod processor_groups {
    use std::ffi::c_void;

    #[repr(C)]
    struct GroupAffinity {
        mask: usize,
        group: u16,
        reserved: [u16; 3],
    }

    const ALL_PROCESSOR_GROUPS: u16 = 0xFFFF;

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetActiveProcessorGroupCount() -> u16;
        fn GetActiveProcessorCount(group: u16) -> u32;
        fn GetCurrentThread() -> *mut c_void;
        fn SetThreadGroupAffinity(thread: *mut c_void, affinity: *const GroupAffinity, previous: *mut GroupAffinity) -> i32;
    }

    pub(super) fn logical_processors() -> usize {
        // SAFETY: plain query of the processor topology.
        unsafe { GetActiveProcessorCount(ALL_PROCESSOR_GROUPS) as usize }
    }

    pub(super) fn spread(index: usize) {
        // SAFETY: affinity of the calling (new pool) thread; on failure it keeps its default group.
        unsafe {
            let groups = GetActiveProcessorGroupCount();
            let total = GetActiveProcessorCount(ALL_PROCESSOR_GROUPS) as usize;
            if groups <= 1 || total == 0 {
                return;
            }
            let mut position = index % total;
            for group in 0..groups {
                let count = GetActiveProcessorCount(group) as usize;
                if position < count {
                    let mask = if count >= usize::BITS as usize { usize::MAX } else { (1usize << count) - 1 };
                    let affinity = GroupAffinity { mask, group, reserved: [0; 3] };
                    SetThreadGroupAffinity(GetCurrentThread(), &affinity, std::ptr::null_mut());
                    return;
                }
                position -= count;
            }
        }
    }
}

pub(crate) fn threads() -> usize {
    pool().current_num_threads()
}

/// What a running chunk task checks to stop early.
pub(crate) struct Stop<'a> {
    index: usize,
    first_error: &'a AtomicUsize,
    cancelled: &'a AtomicBool,
}

impl<'a> Stop<'a> {
    /// Chunk `index` stops once `cancelled` is set or a chunk before it failed (`first_error`).
    pub(crate) fn new(index: usize, first_error: &'a AtomicUsize, cancelled: &'a AtomicBool) -> Self {
        Self { index, first_error, cancelled }
    }

    /// True once this chunk's result can no longer matter: the request was cancelled or an
    /// earlier chunk already failed.
    pub(crate) fn requested(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed) || self.first_error.load(Ordering::Relaxed) < self.index
    }

    pub(crate) fn check(&self) -> Result<(), Error> {
        if self.requested() { Err(Error::cancelled()) } else { Ok(()) }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct WriterConfig {
    pub(crate) level: i32,
    pub(crate) max_row_group_rows: usize,
}

pub(crate) fn writer_properties(level: i32) -> Result<WriterProperties, Error> {
    let level = ZstdLevel::try_new(level).map_err(|e| Error::options(format!("ZSTD level: {e}")))?;
    Ok(WriterProperties::builder()
        // Version 2 data pages and encodings: smaller files; DuckDB (and DuckDB-WASM) read them.
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::ZSTD(level))
        // A modest dictionary budget keeps dictionary encoding for repeating values (currencies,
        // accounts, regions) and falls back early for unique ones, where a dictionary only costs time.
        .set_dictionary_page_size_limit(256 * 1024)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_created_by(format!("finance-parquet {} (parquet-rs 60.2.0)", env!("CARGO_PKG_VERSION")))
        .build())
}

/// One row group, its columns encoded.
pub(crate) struct Encoded {
    chunks: Vec<ArrowColumnChunk>,
    rows: usize,
}

/// Encodes row groups (each a list of batches written one after the other into the same column chunks), every column
/// by its own task; empty groups are left out.
pub(crate) fn encode_groups(
    factory: &ArrowRowGroupWriterFactory,
    schema: &SchemaRef,
    groups: Vec<Vec<RecordBatch>>,
    index: usize,
    stop: &Stop<'_>,
) -> Result<Vec<Encoded>, Error> {
    let mut encoded = Vec::with_capacity(groups.len());
    for batches in groups {
        stop.check()?;
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if rows == 0 {
            continue;
        }
        let writers = factory.create_column_writers(index)?;
        // leaves[l]: leaf column l of every batch, in row order.
        let mut leaves: Vec<Vec<ArrowLeafColumn>> = (0..writers.len()).map(|_| Vec::with_capacity(batches.len())).collect();
        for batch in &batches {
            let mut slots = leaves.iter_mut();
            for (array, field) in batch.columns().iter().zip(schema.fields()) {
                for leaf in compute_leaves(field, array)? {
                    slots.next().ok_or_else(|| Error::internal("column writer count mismatch"))?.push(leaf);
                }
            }
        }
        let chunks = writers
            .into_par_iter()
            .zip(leaves.into_par_iter())
            .map(|(mut writer, leaves)| -> Result<ArrowColumnChunk, Error> {
                for leaf in &leaves {
                    writer.write(leaf)?;
                }
                Ok(writer.close()?)
            })
            .collect::<Result<Vec<_>, Error>>()?;
        encoded.push(Encoded { chunks, rows });
    }
    Ok(encoded)
}

/// Appends encoded row groups to the file and flushes them to the host. Returns the rows and row groups written.
pub(crate) fn append_groups<W: Write + Send>(
    file: &mut parquet::file::writer::SerializedFileWriter<W>,
    groups: Vec<Encoded>,
    output: &Output,
) -> Result<(u64, usize), Error> {
    let (mut rows, mut count) = (0u64, 0usize);
    for group in groups {
        let mut row_group = file.next_row_group().map_err(|e| output.writer_error(e))?;
        for chunk in group.chunks {
            chunk.append_to_row_group(&mut row_group).map_err(|e| output.writer_error(e))?;
        }
        row_group.close().map_err(|e| output.writer_error(e))?;
        rows += group.rows as u64;
        count += 1;
    }
    file.flush().map_err(|e| output.writer_error(e))?;
    Ok((rows, count))
}

/// Splits consecutive batches into row groups of at most `max_rows` rows, slicing where needed.
pub(crate) fn split_groups(batches: Vec<RecordBatch>, max_rows: usize) -> Vec<Vec<RecordBatch>> {
    let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
    if total <= max_rows {
        return vec![batches];
    }
    let mut groups = Vec::with_capacity(total.div_ceil(max_rows));
    let mut current = Vec::new();
    let mut room = max_rows;
    for batch in batches {
        let mut offset = 0;
        while offset < batch.num_rows() {
            let take = room.min(batch.num_rows() - offset);
            current.push(batch.slice(offset, take));
            offset += take;
            room -= take;
            if room == 0 {
                groups.push(std::mem::take(&mut current));
                room = max_rows;
            }
        }
    }
    if !current.is_empty() {
        groups.push(current);
    }
    groups
}
