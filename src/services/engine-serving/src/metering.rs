//! Per-statement counters. Only metered sessions install these wrappers.
use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed},
};

use async_trait::async_trait;
use bytes::Bytes;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result, path::Path,
};
use serde::Serialize;

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct IoMetrics {
    pub get_ops: u64,
    pub get_range_ops: u64,
    pub get_ranges_ops: u64,
    pub head_ops: u64,
    pub list_ops: u64,
    pub bytes_read: u64,
}

#[derive(Default, Debug)]
struct Counters {
    get_ops: AtomicU64,
    get_range_ops: AtomicU64,
    get_ranges_ops: AtomicU64,
    head_ops: AtomicU64,
    list_ops: AtomicU64,
    bytes_read: AtomicU64,
}

/// Counts requests at the ObjectStore boundary. Ranged and whole GETs are
/// disjoint. Bytes are logical successful response sizes (before coalescing).
#[derive(Debug)]
pub struct MeteredObjectStore {
    inner: Arc<dyn ObjectStore>,
    counters: Arc<Counters>,
}

impl MeteredObjectStore {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            counters: Arc::default(),
        }
    }

    pub(crate) fn sharing_counters(&self, inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            counters: self.counters.clone(),
        }
    }

    pub fn snapshot(&self) -> IoMetrics {
        let c = &self.counters;
        IoMetrics {
            get_ops: c.get_ops.load(Relaxed),
            get_range_ops: c.get_range_ops.load(Relaxed),
            get_ranges_ops: c.get_ranges_ops.load(Relaxed),
            head_ops: c.head_ops.load(Relaxed),
            list_ops: c.list_ops.load(Relaxed),
            bytes_read: c.bytes_read.load(Relaxed),
        }
    }

    /// Call between queries, after all pending requests have completed.
    pub fn reset(&self) {
        let c = &self.counters;
        for counter in [
            &c.get_ops,
            &c.get_range_ops,
            &c.get_ranges_ops,
            &c.head_ops,
            &c.list_ops,
            &c.bytes_read,
        ] {
            counter.store(0, Relaxed);
        }
    }
}

impl fmt::Display for MeteredObjectStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.inner, f)
    }
}

#[async_trait]
impl ObjectStore for MeteredObjectStore {
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        let head = opts.head;
        let op = if head {
            &self.counters.head_ops
        } else if opts.range.is_some() {
            &self.counters.get_range_ops
        } else {
            &self.counters.get_ops
        };
        op.fetch_add(1, Relaxed);
        let result = self.inner.get_opts(path, opts).await?;
        if !head {
            self.counters
                .bytes_read
                .fetch_add(result.range.end - result.range.start, Relaxed);
        }
        Ok(result)
    }

    async fn get_ranges(&self, path: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.counters.get_ranges_ops.fetch_add(1, Relaxed);
        let parts = self.inner.get_ranges(path, ranges).await?;
        let bytes = parts.iter().map(|part| part.len() as u64).sum();
        self.counters.bytes_read.fetch_add(bytes, Relaxed);
        Ok(parts)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.counters.list_ops.fetch_add(1, Relaxed);
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.counters.list_ops.fetch_add(1, Relaxed);
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.counters.list_ops.fetch_add(1, Relaxed);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn put_opts(&self, path: &Path, data: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(path, data, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(paths)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, opts: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, opts).await
    }
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq, PartialOrd, Ord)]
pub struct ConsumerPeak {
    pub name: String,
    pub peak_bytes: usize,
}

#[derive(Debug)]
struct ReservationStats {
    name: String,
    current: usize,
    peak: usize,
}

/// Serialize accounting with pool mutations so a concurrent shrink cannot
/// hide a peak. Split reservations continue to belong to the same consumer.
#[derive(Debug)]
pub struct PeakMemoryPool {
    inner: Arc<dyn MemoryPool>,
    peak: AtomicUsize,
    consumers: Mutex<BTreeMap<usize, ReservationStats>>,
}

impl PeakMemoryPool {
    pub fn new(inner: Arc<dyn MemoryPool>) -> Self {
        Self {
            peak: AtomicUsize::new(inner.reserved()),
            inner,
            consumers: Mutex::default(),
        }
    }

    pub fn peak_bytes(&self) -> usize {
        self.peak.load(Relaxed)
    }

    /// Preserve distinct consumers even when their operator names coincide.
    /// Omit process-global consumer IDs from the serialized results.
    pub fn consumer_peaks(&self) -> Vec<ConsumerPeak> {
        let mut peaks: Vec<_> = self
            .consumers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .map(|stats| ConsumerPeak {
                name: stats.name.clone(),
                peak_bytes: stats.peak,
            })
            .collect();
        peaks.sort_unstable();
        peaks
    }

    fn update<T>(
        &self,
        r: &MemoryReservation,
        change: impl FnOnce(&mut ReservationStats) -> T,
    ) -> T {
        let mut consumers = self
            .consumers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let stats = consumers
            .entry(r.consumer().id())
            .or_insert_with(|| ReservationStats {
                name: r.consumer().name().to_owned(),
                current: 0,
                peak: 0,
            });
        let result = change(stats);
        stats.peak = stats.peak.max(stats.current);
        self.peak.fetch_max(self.inner.reserved(), Relaxed);
        result
    }
}

impl fmt::Display for PeakMemoryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.inner, f)
    }
}

impl MemoryPool for PeakMemoryPool {
    fn name(&self) -> &str {
        self.inner.name()
    }
    fn register(&self, c: &MemoryConsumer) {
        self.inner.register(c);
    }
    fn unregister(&self, c: &MemoryConsumer) {
        self.inner.unregister(c);
    }
    fn reserved(&self) -> usize {
        self.inner.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }

    fn grow(&self, r: &MemoryReservation, n: usize) {
        self.update(r, |s| {
            self.inner.grow(r, n);
            s.current += n;
        });
    }

    fn try_grow(&self, r: &MemoryReservation, n: usize) -> datafusion::error::Result<()> {
        self.update(r, |s| {
            self.inner.try_grow(r, n)?;
            s.current += n;
            Ok(())
        })
    }

    fn shrink(&self, r: &MemoryReservation, n: usize) {
        self.update(r, |s| {
            self.inner.shrink(r, n);
            s.current -= n;
        });
    }
}

#[derive(Debug, Default)]
pub struct PgScanMetrics {
    queries: AtomicUsize,
    rows: AtomicUsize,
}

#[derive(Debug, Default, PartialEq, Eq, Serialize)]
pub struct PgMetrics {
    pub pg_queries: usize,
    pub pg_rows_read: usize,
}

impl PgScanMetrics {
    pub(crate) fn query(&self) {
        self.queries.fetch_add(1, Relaxed);
    }
    pub(crate) fn read(&self, rows: usize) {
        self.rows.fetch_add(rows, Relaxed);
    }
    pub fn snapshot(&self) -> PgMetrics {
        PgMetrics {
            pg_queries: self.queries.load(Relaxed),
            pg_rows_read: self.rows.load(Relaxed),
        }
    }
}
