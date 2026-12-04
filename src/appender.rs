//! Recording without ever waiting on storage.
//!
//! An [`Appender`] owns one writer thread and a bounded queue in front of
//! it. Producers call [`try_append`](Appender::try_append), which either
//! takes ownership of the message at once or hands it straight back with a
//! reason. No producer ever blocks on the disk, however slow it is.
//!
//! A message passes three milestones, and the appender never claims a later
//! one early:
//!
//! * **Admitted**: it is in the queue, in memory. This is all `try_append`
//!   promises. It returns a sequence number.
//! * **Readable**: the chunk holding it is completely written, so a reader
//!   opening the file can see it. [`Status::readable_seq`] reports the
//!   highest sequence number for which this is true.
//! * **Synced**: a durability barrier has covered it. That happens only in
//!   [`finish`](Appender::finish) when asked for, never on its own.
//!
//! A message can stay admitted but not readable indefinitely: a chunk is
//! written when it fills, not because time has passed. That keeps a trickle
//! of small messages from turning into a trickle of small writes.
//!
//! Output is a sequence of *segments*, each a complete MCAP file once
//! sealed. [`Segments`] decides where they go; [`DirSegments`] puts them in
//! a directory.

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    fs::File,
    io,
    path::{Path, PathBuf},
    sync::{
        Arc, Condvar, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering::Relaxed},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

use crate::{
    Attachment, IndexedReader, McapError, MessageHeader, ReadOptions, Result, Summary,
    WriteOptions, Writer,
    io::{FileSink, Sink, Source, sync_dir},
    records::{Channel, ChunkIndex, Schema},
    recover::{Repair, repair_file},
};

/// Memory charged for a queued message on top of its payload.
const ENTRY_OVERHEAD: usize = 64;

/// The schemas and channels an [`Appender`] writes. The set is fixed when
/// the appender starts, so checking a message's channel costs one comparison
/// and every segment defines the same ids.
#[derive(Debug, Clone, Default)]
pub struct Channels {
    schemas: Vec<Schema>,
    channels: Vec<Channel>,
}

impl Channels {
    /// An empty set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a schema and returns its id. Adding the same schema again
    /// returns the id it already has.
    pub fn schema(&mut self, name: &str, encoding: &str, data: &[u8]) -> Result<u16> {
        if let Some(s) = self
            .schemas
            .iter()
            .find(|s| s.name == name && s.encoding == encoding && s.data == data)
        {
            return Ok(s.id);
        }
        let id =
            u16::try_from(self.schemas.len() + 1).map_err(|_| McapError::IdsExhausted("schema"))?;
        self.schemas.push(Schema {
            id,
            name: name.into(),
            encoding: encoding.into(),
            data: data.into(),
        });
        Ok(id)
    }

    /// Adds a channel and returns its id. `schema_id` comes from
    /// [`schema`](Self::schema), or is 0 for a channel without a schema.
    pub fn channel(
        &mut self,
        schema_id: u16,
        topic: &str,
        message_encoding: &str,
        metadata: &BTreeMap<String, String>,
    ) -> Result<u16> {
        if schema_id != 0 && usize::from(schema_id) > self.schemas.len() {
            return Err(McapError::UnknownSchema(schema_id));
        }
        if let Some(c) = self.channels.iter().find(|c| {
            c.schema_id == schema_id
                && c.topic == topic
                && c.message_encoding == message_encoding
                && c.metadata == *metadata
        }) {
            return Ok(c.id);
        }
        let id =
            u16::try_from(self.channels.len()).map_err(|_| McapError::IdsExhausted("channel"))?;
        self.channels.push(Channel {
            id,
            schema_id,
            topic: topic.into(),
            message_encoding: message_encoding.into(),
            metadata: metadata.clone(),
        });
        Ok(id)
    }

    /// Defines everything in a fresh writer, checking the ids come out the same.
    fn define<S: Sink>(&self, writer: &mut Writer<S>) -> Result<()> {
        for s in &self.schemas {
            if writer.add_schema(&s.name, &s.encoding, &s.data)? != s.id {
                return Err(McapError::IdsExhausted("schema"));
            }
        }
        for c in &self.channels {
            if writer.add_channel(c.schema_id, &c.topic, &c.message_encoding, &c.metadata)? != c.id
            {
                return Err(McapError::IdsExhausted("channel"));
            }
        }
        Ok(())
    }
}

/// Where an [`Appender`]'s segments are stored.
///
/// All methods run on the writer thread, so they may block.
pub trait Segments: Send + 'static {
    /// What a segment is written to.
    type Sink: Sink;

    /// Opens the storage for segment number `segment`.
    fn open(&mut self, segment: u64) -> io::Result<Self::Sink>;

    /// Sees each message as it is written to `segment`, in file order.
    ///
    /// This is where to collect whatever [`sealing`](Self::sealing) will
    /// store, such as one short row per message for a browser, or to keep
    /// the same rows in memory for the segment still being written. The
    /// message is in the writer's buffer at this point, not yet readable
    /// from the file. Does nothing unless overridden.
    fn wrote(&mut self, segment: u64, header: &MessageHeader, data: &[u8]) {
        let _ = (segment, header, data);
    }

    /// Supplies attachments to store in `segment` after its last chunk,
    /// just before it is sealed.
    ///
    /// An attachment is listed in the segment's summary, so a reader fetches
    /// it with [`IndexedReader::attachment`] without reading or
    /// decompressing any message. A segment that was never sealed has none:
    /// [`repair_file`] seals what it finds and does not call this. Returns
    /// nothing unless overridden.
    fn sealing(&mut self, segment: u64) -> Vec<Attachment<'static>> {
        let _ = segment;
        Vec::new()
    }

    /// Takes back the sink of a segment that has been sealed: its summary
    /// and footer are written, and nothing more will be. The segment has
    /// not been synced unless the appender is finishing with a barrier, in
    /// which case its sink was synced just before this call.
    fn sealed(&mut self, segment: u64, sink: Self::Sink) -> io::Result<()> {
        let _ = segment;
        drop(sink);
        Ok(())
    }

    /// Durability barrier for everything outside the last segment's own
    /// sink: segments sealed earlier by rotation, and the directory entries
    /// of all of them. Called once, by a finish that asked for a sync.
    fn barrier(&mut self) -> io::Result<()>;
}

/// Stores segments as `<prefix>-<number>.mcap` files in one directory,
/// written with blocking calls on the writer thread.
#[derive(Debug)]
pub struct DirSegments {
    dir: PathBuf,
    prefix: String,
    /// Segments written since the last barrier.
    unsynced: Vec<PathBuf>,
}

/// What [`DirSegments::attach`] found in the directory and did about it.
#[derive(Debug)]
pub struct Attach {
    /// The segments present, ascending.
    pub segments: Vec<u64>,
    /// The number for the next segment: one past the highest present, so
    /// that no existing file is ever written to again.
    pub next_segment: u64,
    /// Unfinished segments that were sealed in place, newest first.
    pub repaired: Vec<(u64, Repair)>,
    /// Segments that do not start like an MCAP file, newest first. They
    /// were not touched and stay where they are.
    pub unreadable: Vec<(u64, McapError)>,
}

impl DirSegments {
    /// Segments go in `dir`, which must exist. For a directory that may
    /// already hold segments, use [`attach`](Self::attach).
    pub fn new(dir: impl Into<PathBuf>, prefix: impl Into<String>) -> Self {
        Self {
            dir: dir.into(),
            prefix: prefix.into(),
            unsynced: Vec::new(),
        }
    }

    /// Takes over a directory that earlier runs may have written to.
    ///
    /// Lists the segments, then makes the unfinished ones valid: working
    /// back from the newest, each segment that was not sealed is repaired
    /// with [`repair_file`], until one is found that was. More than the
    /// newest can be unfinished, because a repair is not synced and a power
    /// cut can undo it after a later segment was started. Repaired files
    /// are remembered, so the next [`barrier`](Segments::barrier) syncs
    /// them along with the segments written from now on.
    ///
    /// Start the appender at [`Attach::next_segment`]. A segment that
    /// cannot be recognized is reported and left alone; it does not stop
    /// the attach. Only failing to read the directory or a file does.
    pub fn attach(dir: impl Into<PathBuf>, prefix: impl Into<String>) -> Result<(Self, Attach)> {
        let mut this = Self::new(dir, prefix);
        let segments = Self::list(&this.dir, &this.prefix)?;
        let next_segment = match segments.last() {
            Some(last) => last
                .checked_add(1)
                .ok_or(McapError::IdsExhausted("segment"))?,
            None => 0,
        };
        let (mut repaired, mut unreadable) = (Vec::new(), Vec::new());
        for &segment in segments.iter().rev() {
            let path = this.path(segment);
            // A sealed file answers from its last few bytes; only an
            // unfinished one is worth reading from the front.
            match Summary::read(&mut File::open(&path)?, true) {
                Ok(_) => break,
                Err(McapError::Io(e)) => return Err(e.into()),
                Err(_) => {}
            }
            match repair_file(&path) {
                Ok(repair) if repair.was_sealed => break,
                Ok(repair) => {
                    this.unsynced.push(path);
                    repaired.push((segment, repair));
                }
                Err(McapError::Io(e)) => return Err(e.into()),
                Err(e) => unreadable.push((segment, e)),
            }
        }
        let found = Attach {
            segments,
            next_segment,
            repaired,
            unreadable,
        };
        Ok((this, found))
    }

    /// The numbers of the segments in `dir` named with `prefix`, ascending.
    /// Files with other names are ignored.
    ///
    /// Fails if the directory cannot be listed completely. A caller that
    /// took a partial listing for the whole would number its next segment
    /// over one that exists.
    pub fn list(dir: impl AsRef<Path>, prefix: &str) -> io::Result<Vec<u64>> {
        let dir = dir.as_ref();
        let mut found = Vec::new();
        for entry in std::fs::read_dir(dir)? {
            let name = entry?.file_name();
            let number = name
                .to_str()
                .and_then(|name| name.strip_prefix(prefix)?.strip_prefix('-'))
                .and_then(|rest| rest.strip_suffix(".mcap")?.parse::<u64>().ok());
            // Only names this type would itself give a segment.
            found.extend(number.filter(|&number| {
                Self::path_in(dir, prefix, number).file_name() == Some(name.as_os_str())
            }));
        }
        found.sort_unstable();
        Ok(found)
    }

    /// The path of segment number `segment`.
    pub fn path(&self, segment: u64) -> PathBuf {
        Self::path_in(&self.dir, &self.prefix, segment)
    }

    /// The path [`DirSegments`] gives a segment, without needing an instance.
    pub fn path_in(dir: &Path, prefix: &str, segment: u64) -> PathBuf {
        dir.join(format!("{prefix}-{segment:08}.mcap"))
    }
}

impl Segments for DirSegments {
    type Sink = FileSink;

    /// Fails if the file exists. A numbering mistake must cost the new
    /// segment, never one already written.
    fn open(&mut self, segment: u64) -> io::Result<FileSink> {
        let path = self.path(segment);
        let sink = FileSink::create_new_std(&path)?;
        self.unsynced.push(path);
        Ok(sink)
    }

    fn barrier(&mut self) -> io::Result<()> {
        for path in self.unsynced.drain(..) {
            match File::open(&path) {
                Ok(file) => file.sync_all()?,
                // Removed since it was written; nothing left to make durable.
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        sync_dir(&self.dir)
    }
}

/// Writes a single segment to a sink the caller already has.
#[derive(Debug)]
pub struct OneSegment<S>(Option<S>);

impl<S> OneSegment<S> {
    /// Wraps `sink`.
    pub fn new(sink: S) -> Self {
        Self(Some(sink))
    }
}

impl<S: Sink + Send + 'static> Segments for OneSegment<S> {
    type Sink = S;

    fn open(&mut self, _segment: u64) -> io::Result<S> {
        self.0
            .take()
            .ok_or_else(|| io::Error::other("this appender writes a single segment"))
    }

    fn barrier(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Limits and settings for an [`Appender`].
#[derive(Debug, Clone)]
pub struct AppenderOptions {
    max_jobs: usize,
    max_bytes: usize,
    max_job_bytes: usize,
    segment_bytes: u64,
    first_segment: u64,
    write: WriteOptions,
}

impl Default for AppenderOptions {
    fn default() -> Self {
        Self {
            max_jobs: 1024,
            max_bytes: 4 << 20,
            max_job_bytes: 2 << 20,
            segment_bytes: u64::MAX,
            first_segment: 0,
            write: WriteOptions::new().chunk_size(256 << 10),
        }
    }
}

impl AppenderOptions {
    /// The defaults: a queue of 1024 jobs and 4 MiB, jobs up to 2 MiB,
    /// 256 KiB chunks, no rotation.
    pub fn new() -> Self {
        Self::default()
    }

    /// How many jobs may wait in the queue. A job is one message or one unit.
    pub fn max_jobs(mut self, jobs: usize) -> Self {
        self.max_jobs = jobs.max(1);
        self
    }

    /// How many bytes may wait in the queue, counting each message's payload
    /// plus a fixed overhead.
    pub fn max_bytes(mut self, bytes: usize) -> Self {
        self.max_bytes = bytes;
        self
    }

    /// The largest single job accepted.
    pub fn max_job_bytes(mut self, bytes: usize) -> Self {
        self.max_job_bytes = bytes;
        self
    }

    /// Size at which a segment is sealed and the next one started. A segment
    /// ends only where a chunk would have ended anyway, so rotation never
    /// cuts a chunk short, and a segment can run past this size by up to
    /// one chunk.
    pub fn segment_bytes(mut self, bytes: u64) -> Self {
        self.segment_bytes = bytes.max(1);
        self
    }

    /// Number of the first segment to write. After a restart, pass one more
    /// than the last segment already on disk.
    pub fn first_segment(mut self, segment: u64) -> Self {
        self.first_segment = segment;
        self
    }

    /// Chunk size, compression and checksums for every segment.
    pub fn write_options(mut self, write: WriteOptions) -> Self {
        self.write = write;
        self
    }
}

/// One message to append.
#[derive(Debug, Clone)]
pub struct Entry<B> {
    /// Channel, sequence and timestamps.
    pub header: MessageHeader,
    /// The payload.
    pub data: B,
}

/// Why a message or unit was not admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectReason {
    /// The queue is at its job or byte limit. Trying again later can succeed.
    Full,
    /// The job is larger than the limit for one job, so it never fits.
    TooLarge,
    /// A message names a channel that was not registered.
    UnknownChannel,
    /// [`finish`](Appender::finish) has been called.
    Closing,
    /// The writer thread stopped after a storage error.
    Failed,
}

/// A rejected input, returned to the caller untouched.
#[derive(Debug)]
pub struct Rejected<T> {
    /// Why it was not admitted.
    pub reason: RejectReason,
    /// What the caller passed in.
    pub input: T,
}

/// Proof of admission: the position of the job in admission order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Admitted {
    /// Compare with [`Status::readable_seq`] to learn when the job has
    /// reached the file. Starts at 1.
    pub seq: u64,
}

/// What a completed [`finish`](Appender::finish) did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinishReport {
    /// Number of the last segment written.
    pub last_segment: u64,
    /// Messages written across all segments.
    pub messages: u64,
    /// Whether a durability barrier covered everything.
    pub synced: bool,
}

/// The storage error that stopped the writer thread. Every caller of
/// [`finish`](Appender::finish) receives the same one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinishError(String);

impl fmt::Display for FinishError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "archive writer failed: {}", self.0)
    }
}

impl std::error::Error for FinishError {}

/// Counters, read from memory without touching storage.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Status {
    /// Jobs admitted so far; also the sequence number of the latest one.
    pub admitted_seq: u64,
    /// Highest sequence number whose chunk is completely written.
    pub readable_seq: u64,
    /// Messages admitted.
    pub admitted_messages: u64,
    /// Payload bytes admitted.
    pub admitted_bytes: u64,
    /// Messages moved from the queue into a chunk.
    pub written_messages: u64,
    /// Jobs rejected because the queue was full.
    pub rejected_full: u64,
    /// Jobs rejected for exceeding the size limit for one job.
    pub rejected_too_large: u64,
    /// Jobs rejected for naming an unregistered channel.
    pub rejected_unknown_channel: u64,
    /// Jobs rejected after finish was requested.
    pub rejected_closing: u64,
    /// Jobs rejected after the writer failed.
    pub rejected_failed: u64,
    /// Payload bytes in rejected jobs.
    pub rejected_bytes: u64,
    /// Jobs that were admitted but lost when the writer failed.
    pub lost_jobs: u64,
    /// Most jobs ever waiting at once.
    pub queue_high_jobs: u64,
    /// Most bytes ever waiting at once.
    pub queue_high_bytes: u64,
    /// File bytes handed to storage across all segments.
    pub file_bytes: u64,
    /// Chunks completely written.
    pub chunks: u64,
    /// Segments sealed by rotation.
    pub rotations: u64,
    /// Segment currently being written.
    pub segment: u64,
    /// Explicit durability barriers issued. Stays 0 until a finish asks for one.
    pub syncs: u64,
    /// Time the writer thread has spent writing, compressing and rotating.
    pub busy: Duration,
    /// Time the writer thread has spent inside durability barriers.
    pub sync_time: Duration,
    /// Whether a finish has been requested, so nothing more is admitted.
    pub closing: bool,
    /// Whether the writer thread has stopped, successfully or not.
    pub finished: bool,
    /// Whether the writer thread stopped because of a storage error.
    pub failed: bool,
}

/// What a reader may read of the segment being written.
#[derive(Debug, Clone)]
pub struct Live {
    /// Number of the segment. Lower-numbered segments are sealed files.
    pub segment: u64,
    /// The chunks completely written so far, with the channel and schema
    /// definitions. [`open`](Self::open) reads through it.
    pub summary: Summary,
    /// Length of the segment's readable part.
    pub readable_len: u64,
}

impl Live {
    /// Opens a reader on segment number `segment`, given a source for it.
    ///
    /// The segment being written is read through this index, which lists
    /// only chunks already on disk; its file has no summary yet. An earlier
    /// segment is sealed and is read through its own summary. A later one
    /// was started after this snapshot was taken, so it is not part of this
    /// view and the result is `None`.
    ///
    /// Reading every segment through one `Live` gives a consistent view:
    /// what it shows does not change if the writer rotates meanwhile.
    pub fn open<S: Source>(
        &self,
        segment: u64,
        src: S,
        opts: ReadOptions,
    ) -> Result<Option<IndexedReader<S>>> {
        match segment.cmp(&self.segment) {
            std::cmp::Ordering::Less => IndexedReader::with_options(src, opts).map(Some),
            std::cmp::Ordering::Equal => Ok(Some(IndexedReader::with_summary(
                src,
                self.summary.clone(),
                opts,
            ))),
            std::cmp::Ordering::Greater => Ok(None),
        }
    }
}

#[derive(Default)]
struct Counters {
    admitted_messages: AtomicU64,
    admitted_bytes: AtomicU64,
    written_messages: AtomicU64,
    readable_seq: AtomicU64,
    rejected: [AtomicU64; 5],
    rejected_bytes: AtomicU64,
    lost_jobs: AtomicU64,
    queue_high_jobs: AtomicU64,
    queue_high_bytes: AtomicU64,
    file_bytes: AtomicU64,
    chunks: AtomicU64,
    rotations: AtomicU64,
    segment: AtomicU64,
    syncs: AtomicU64,
    busy_nanos: AtomicU64,
    sync_nanos: AtomicU64,
}

enum Job<B> {
    One(Entry<B>),
    Unit(Vec<Entry<B>>),
}

struct Queue<B> {
    jobs: VecDeque<(u64, usize, Job<B>)>,
    bytes: usize,
    next_seq: u64,
    /// Set once finish is requested; the flag says whether to sync.
    closing: Option<bool>,
    failed: bool,
    finished: Option<std::result::Result<FinishReport, FinishError>>,
}

struct Shared<B> {
    queue: Mutex<Queue<B>>,
    /// Wakes the writer thread.
    work: Condvar,
    /// Wakes callers waiting for the finish result or for readable progress.
    progress: Condvar,
    live: Mutex<Live>,
    counters: Counters,
    channels: usize,
    max_jobs: usize,
    max_bytes: usize,
    max_job_bytes: usize,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<B> Shared<B> {
    fn request_finish(&self, sync: bool) {
        let mut q = lock(&self.queue);
        q.closing = Some(q.closing.unwrap_or(false) || sync);
        self.work.notify_one();
    }
}

/// Requests a finish when the last [`Appender`] clone goes away, so the
/// writer thread seals the file instead of waiting forever.
struct LastHandle<B>(Arc<Shared<B>>);

impl<B> Drop for LastHandle<B> {
    fn drop(&mut self) {
        self.0.request_finish(false);
    }
}

/// A cheap, cloneable handle for appending messages from any thread without
/// waiting on storage. See the [module documentation](self).
pub struct Appender<B = Vec<u8>> {
    shared: Arc<Shared<B>>,
    _last: Arc<LastHandle<B>>,
}

impl<B> Clone for Appender<B> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            _last: self._last.clone(),
        }
    }
}

impl<B> fmt::Debug for Appender<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Appender").finish_non_exhaustive()
    }
}

impl<B: AsRef<[u8]> + Send + 'static> Appender<B> {
    /// Starts the writer thread and opens the first segment. Returns once
    /// that segment is open, so this call can wait on storage; nothing
    /// after it does except [`finish`](Self::finish).
    ///
    /// `B` is the payload type. Anything that derefs to bytes and can cross
    /// threads works, including shared buffers, so a payload that is also
    /// being published elsewhere need not be copied to be queued here.
    pub fn spawn<G: Segments>(
        segments: G,
        channels: Channels,
        opts: AppenderOptions,
    ) -> Result<Self> {
        let summary = Summary {
            schemas: channels.schemas.iter().map(|s| (s.id, s.clone())).collect(),
            channels: channels
                .channels
                .iter()
                .map(|c| (c.id, c.clone()))
                .collect(),
            ..Summary::default()
        };
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue {
                jobs: VecDeque::new(),
                bytes: 0,
                next_seq: 0,
                closing: None,
                failed: false,
                finished: None,
            }),
            work: Condvar::new(),
            progress: Condvar::new(),
            live: Mutex::new(Live {
                segment: opts.first_segment,
                summary,
                readable_len: 0,
            }),
            counters: Counters::default(),
            channels: channels.channels.len(),
            max_jobs: opts.max_jobs,
            max_bytes: opts.max_bytes,
            max_job_bytes: opts.max_job_bytes.min(opts.max_bytes),
        });
        shared.counters.segment.store(opts.first_segment, Relaxed);

        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let thread_shared = shared.clone();
        thread::Builder::new()
            .name("mcap-writer".into())
            .spawn(move || writer_thread(thread_shared, segments, channels, opts, ready_tx))?;
        match ready_rx.recv() {
            Ok(Ok(())) => {}
            Ok(Err(e)) => return Err(e),
            Err(_) => return Err(McapError::WriterClosed),
        }
        Ok(Self {
            _last: Arc::new(LastHandle(shared.clone())),
            shared,
        })
    }

    fn admit<T>(
        &self,
        input: T,
        messages: u64,
        bytes: usize,
        channels_ok: bool,
        into_job: impl FnOnce(T) -> Job<B>,
    ) -> std::result::Result<Admitted, Rejected<T>> {
        let c = &self.shared.counters;
        let reject = |reason: RejectReason, input: T| {
            c.rejected[reason as usize].fetch_add(1, Relaxed);
            c.rejected_bytes.fetch_add(bytes as u64, Relaxed);
            Err(Rejected { reason, input })
        };
        if !channels_ok {
            return reject(RejectReason::UnknownChannel, input);
        }
        let cost = bytes + messages as usize * ENTRY_OVERHEAD;
        if cost > self.shared.max_job_bytes {
            return reject(RejectReason::TooLarge, input);
        }
        let mut q = lock(&self.shared.queue);
        if q.failed {
            drop(q);
            return reject(RejectReason::Failed, input);
        }
        if q.closing.is_some() {
            drop(q);
            return reject(RejectReason::Closing, input);
        }
        if q.jobs.len() >= self.shared.max_jobs || q.bytes + cost > self.shared.max_bytes {
            drop(q);
            return reject(RejectReason::Full, input);
        }
        q.next_seq += 1;
        let seq = q.next_seq;
        q.bytes += cost;
        q.jobs.push_back((seq, cost, into_job(input)));
        c.queue_high_jobs.fetch_max(q.jobs.len() as u64, Relaxed);
        c.queue_high_bytes.fetch_max(q.bytes as u64, Relaxed);
        drop(q);
        c.admitted_messages.fetch_add(messages, Relaxed);
        c.admitted_bytes.fetch_add(bytes as u64, Relaxed);
        self.shared.work.notify_one();
        Ok(Admitted { seq })
    }

    /// Offers one message. Returns at once: either the message is admitted
    /// to memory, or it comes back with the reason.
    pub fn try_append(
        &self,
        header: MessageHeader,
        data: B,
    ) -> std::result::Result<Admitted, Rejected<Entry<B>>> {
        let bytes = data.as_ref().len();
        let known = usize::from(header.channel_id) < self.shared.channels;
        self.admit(Entry { header, data }, 1, bytes, known, Job::One)
    }

    /// Offers several messages as one unit: they are admitted together or
    /// not at all, and they are written to the same chunk, so after a crash
    /// the file holds either all of them or none.
    ///
    /// Use this to keep records and the bookkeeping that describes them,
    /// such as a replication cursor written to its own channel, from ever
    /// disagreeing. A rejected unit comes back whole for the caller to retry.
    pub fn try_append_unit(
        &self,
        entries: Vec<Entry<B>>,
    ) -> std::result::Result<Admitted, Rejected<Vec<Entry<B>>>> {
        let bytes = entries.iter().map(|e| e.data.as_ref().len()).sum();
        let known = entries
            .iter()
            .all(|e| usize::from(e.header.channel_id) < self.shared.channels);
        let messages = entries.len() as u64;
        self.admit(entries, messages, bytes, known, Job::Unit)
    }

    /// A snapshot of the counters.
    pub fn status(&self) -> Status {
        let c = &self.shared.counters;
        let (admitted_seq, closing, finished, failed) = {
            let q = lock(&self.shared.queue);
            (
                q.next_seq,
                q.closing.is_some(),
                q.finished.is_some(),
                q.failed,
            )
        };
        let rejected = |r: RejectReason| c.rejected[r as usize].load(Relaxed);
        Status {
            admitted_seq,
            readable_seq: c.readable_seq.load(Relaxed),
            admitted_messages: c.admitted_messages.load(Relaxed),
            admitted_bytes: c.admitted_bytes.load(Relaxed),
            written_messages: c.written_messages.load(Relaxed),
            rejected_full: rejected(RejectReason::Full),
            rejected_too_large: rejected(RejectReason::TooLarge),
            rejected_unknown_channel: rejected(RejectReason::UnknownChannel),
            rejected_closing: rejected(RejectReason::Closing),
            rejected_failed: rejected(RejectReason::Failed),
            rejected_bytes: c.rejected_bytes.load(Relaxed),
            lost_jobs: c.lost_jobs.load(Relaxed),
            queue_high_jobs: c.queue_high_jobs.load(Relaxed),
            queue_high_bytes: c.queue_high_bytes.load(Relaxed),
            file_bytes: c.file_bytes.load(Relaxed),
            chunks: c.chunks.load(Relaxed),
            rotations: c.rotations.load(Relaxed),
            segment: c.segment.load(Relaxed),
            syncs: c.syncs.load(Relaxed),
            busy: Duration::from_nanos(c.busy_nanos.load(Relaxed)),
            sync_time: Duration::from_nanos(c.sync_nanos.load(Relaxed)),
            closing,
            finished,
            failed,
        }
    }

    /// The readable part of the segment being written, for a reader.
    pub fn live(&self) -> Live {
        lock(&self.shared.live).clone()
    }

    /// Waits until job `seq` is readable, the writer stops, or `timeout`
    /// passes. Returns whether it is readable.
    pub fn wait_readable(&self, seq: u64, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut q = lock(&self.shared.queue);
        loop {
            if self.shared.counters.readable_seq.load(Relaxed) >= seq {
                return true;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if q.finished.is_some() || left.is_zero() {
                return false;
            }
            q = self
                .shared
                .progress
                .wait_timeout(q, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Stops admission and asks the writer thread to finish, without
    /// waiting. With `sync`, the finish ends with a durability barrier.
    /// Uses no queue space, so it works when the queue is full.
    pub fn request_finish(&self, sync: bool) {
        self.shared.request_finish(sync);
    }

    /// Waits for the finish result, for up to `timeout` if one is given.
    /// Returns `None` on timeout; the finish carries on regardless, and any
    /// later call returns the same result as every other caller gets.
    pub fn wait_finished(
        &self,
        timeout: Option<Duration>,
    ) -> Option<std::result::Result<FinishReport, FinishError>> {
        let deadline = timeout.map(|t| Instant::now() + t);
        let mut q = lock(&self.shared.queue);
        loop {
            if let Some(result) = &q.finished {
                return Some(result.clone());
            }
            q = match deadline {
                None => self
                    .shared
                    .progress
                    .wait(q)
                    .unwrap_or_else(PoisonError::into_inner),
                Some(deadline) => {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        return None;
                    }
                    self.shared
                        .progress
                        .wait_timeout(q, left)
                        .unwrap_or_else(PoisonError::into_inner)
                        .0
                }
            };
        }
    }

    /// Stops admission, writes every job already admitted, including the
    /// last partly filled chunk, seals the segment, and waits for the
    /// result. With `sync`, a durability barrier then covers every segment
    /// written and their directory entries.
    ///
    /// Every caller, on any clone, gets the same result.
    pub fn finish(&self, sync: bool) -> std::result::Result<FinishReport, FinishError> {
        self.request_finish(sync);
        loop {
            if let Some(result) = self.wait_finished(None) {
                return result;
            }
        }
    }
}

/// The writer thread's view of the segment being written.
struct Active<S: Sink> {
    writer: Writer<S>,
    /// Chunks of this segment already accounted for.
    noted: usize,
    /// Closed chunks not yet confirmed written: where each ends in the file
    /// and the last job it holds.
    unconfirmed: VecDeque<(u64, u64)>,
    /// Chunks of this segment confirmed written.
    confirmed: usize,
    /// Last job moved into this segment.
    last_seq: u64,
}

fn open_segment<G: Segments>(
    segments: &mut G,
    channels: &Channels,
    segment: u64,
    opts: &AppenderOptions,
) -> Result<Active<G::Sink>> {
    // Closed chunks go straight to the sink: holding them back would delay
    // the moment they become readable.
    let write = opts.write.clone().write_buffer(0);
    let mut writer = Writer::new(segments.open(segment)?, write)?;
    channels.define(&mut writer)?;
    Ok(Active {
        writer,
        noted: 0,
        unconfirmed: VecDeque::new(),
        confirmed: 0,
        last_seq: 0,
    })
}

impl<S: Sink> Active<S> {
    /// Records which jobs the chunks closed since the last call hold.
    /// `job` is the job just written, if one was.
    fn note_closed(&mut self, job: Option<u64>) {
        let previous = self.last_seq;
        if let Some(seq) = job {
            self.last_seq = seq;
        }
        let indexes = self.writer.chunk_indexes();
        // Writing a job can close a chunk after taking it, when the job
        // fills the chunk. Then the open chunk is empty and the job went out
        // with the last chunk closed. Chunks closed otherwise hold only
        // earlier jobs.
        let job_went_out = self.writer.open_chunk_len() == 0;
        while self.noted < indexes.len() {
            let ci = &indexes[self.noted];
            self.noted += 1;
            let is_last = self.noted == indexes.len();
            let through = if is_last && job_went_out {
                self.last_seq
            } else {
                previous
            };
            let end = ci.chunk_start_offset + ci.chunk_length + ci.message_index_length;
            self.unconfirmed.push_back((end, through));
        }
    }

    /// Publishes every chunk the sink has confirmed as written.
    fn publish<B>(&mut self, shared: &Shared<B>) -> Result<()> {
        if self.unconfirmed.is_empty() {
            return Ok(());
        }
        let written = self.writer.written_len()?;
        let mut through = None;
        let before = self.confirmed;
        while let Some(&(end, seq)) = self.unconfirmed.front() {
            if end > written {
                break;
            }
            self.unconfirmed.pop_front();
            self.confirmed += 1;
            through = Some(seq);
        }
        let Some(through) = through else {
            return Ok(());
        };
        let fresh: Vec<ChunkIndex> = self.writer.chunk_indexes()[before..self.confirmed].to_vec();
        let readable_len = fresh.last().map_or(0, |ci| {
            ci.chunk_start_offset + ci.chunk_length + ci.message_index_length
        });
        shared
            .counters
            .chunks
            .fetch_add(fresh.len() as u64, Relaxed);
        {
            let mut live = lock(&shared.live);
            live.summary.chunk_indexes.extend(fresh);
            live.readable_len = readable_len;
        }
        // Taking the queue lock orders this against waiters checking the value.
        let _q = lock(&shared.queue);
        shared.counters.readable_seq.fetch_max(through, Relaxed);
        shared.progress.notify_all();
        Ok(())
    }
}

enum Next<B> {
    Job(u64, Job<B>),
    Idle,
    Finish(bool),
}

fn writer_thread<B, G>(
    shared: Arc<Shared<B>>,
    mut segments: G,
    channels: Channels,
    opts: AppenderOptions,
    ready: mpsc::SyncSender<Result<()>>,
) where
    B: AsRef<[u8]> + Send + 'static,
    G: Segments,
{
    let active = match open_segment(&mut segments, &channels, opts.first_segment, &opts) {
        Ok(active) => {
            let _ = ready.send(Ok(()));
            active
        }
        Err(e) => {
            let _ = ready.send(Err(e));
            return;
        }
    };
    let result = run(&shared, &mut segments, &channels, &opts, active);

    let mut q = lock(&shared.queue);
    if result.is_err() {
        q.failed = true;
        shared
            .counters
            .lost_jobs
            .fetch_add(q.jobs.len() as u64, Relaxed);
        q.jobs.clear();
        q.bytes = 0;
    }
    q.finished = Some(result.map_err(|e| FinishError(e.to_string())));
    shared.progress.notify_all();
}

fn run<B, G>(
    shared: &Shared<B>,
    segments: &mut G,
    channels: &Channels,
    opts: &AppenderOptions,
    mut active: Active<G::Sink>,
) -> Result<FinishReport>
where
    B: AsRef<[u8]>,
    G: Segments,
{
    let c = &shared.counters;
    let mut segment = opts.first_segment;
    let mut messages = 0u64;

    loop {
        let next = {
            let mut q = lock(&shared.queue);
            match q.jobs.pop_front() {
                Some((seq, cost, job)) => {
                    q.bytes -= cost;
                    Next::Job(seq, job)
                }
                None => match q.closing {
                    Some(sync) => Next::Finish(sync),
                    None => Next::Idle,
                },
            }
        };
        match next {
            Next::Job(seq, job) => {
                let started = Instant::now();
                let (bytes, count) = match &job {
                    Job::One(entry) => (entry.data.as_ref().len(), 1),
                    Job::Unit(entries) => (
                        entries.iter().map(|e| e.data.as_ref().len()).sum(),
                        entries.len(),
                    ),
                };
                // If this job will not fit, close the chunk here instead of
                // letting the write do it, because a chunk boundary is the
                // one place a segment can end without cutting a chunk short.
                if !active.writer.chunk_has_room(bytes, count) {
                    active.writer.close_chunk()?;
                    active.note_closed(None);
                    active.publish(shared)?;
                }
                if active.writer.open_chunk_len() == 0
                    && active.writer.position() >= opts.segment_bytes
                {
                    seal(shared, segments, &mut active, segment, false)?;
                    segment += 1;
                    active = open_segment(segments, channels, segment, opts)?;
                    c.rotations.fetch_add(1, Relaxed);
                    c.segment.store(segment, Relaxed);
                    let mut live = lock(&shared.live);
                    live.segment = segment;
                    live.summary.chunk_indexes.clear();
                    live.readable_len = 0;
                }
                match &job {
                    Job::One(entry) => {
                        active
                            .writer
                            .write_message(&entry.header, entry.data.as_ref())?;
                        segments.wrote(segment, &entry.header, entry.data.as_ref());
                    }
                    Job::Unit(entries) => {
                        let batch: Vec<(MessageHeader, &[u8])> = entries
                            .iter()
                            .map(|e| (e.header, e.data.as_ref()))
                            .collect();
                        active.writer.write_unit(&batch)?;
                        for (header, data) in &batch {
                            segments.wrote(segment, header, data);
                        }
                    }
                }
                drop(job);
                messages += count as u64;
                c.written_messages.fetch_add(count as u64, Relaxed);
                active.note_closed(Some(seq));
                active.publish(shared)?;
                c.busy_nanos
                    .fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
            }
            Next::Idle => {
                // With a sink that writes in the background, closed chunks
                // may still be in flight. Wait for those, but never close
                // the open chunk just because the queue ran dry.
                if !active.unconfirmed.is_empty() {
                    active.writer.wait_written()?;
                    active.publish(shared)?;
                }
                let mut q = lock(&shared.queue);
                while q.jobs.is_empty() && q.closing.is_none() {
                    q = shared.work.wait(q).unwrap_or_else(PoisonError::into_inner);
                }
            }
            Next::Finish(sync) => {
                let started = Instant::now();
                seal(shared, segments, &mut active, segment, sync)?;
                if sync {
                    let barrier = Instant::now();
                    segments.barrier()?;
                    c.syncs.fetch_add(1, Relaxed);
                    c.sync_nanos
                        .fetch_add(barrier.elapsed().as_nanos() as u64, Relaxed);
                }
                c.busy_nanos
                    .fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
                return Ok(FinishReport {
                    last_segment: segment,
                    messages,
                    synced: sync,
                });
            }
        }
    }
}

/// Writes the open chunk, summary and footer of the active segment, makes
/// all of it readable, and hands the sink back.
fn seal<B, G: Segments>(
    shared: &Shared<B>,
    segments: &mut G,
    active: &mut Active<G::Sink>,
    segment: u64,
    sync: bool,
) -> Result<()> {
    let c = &shared.counters;
    active.writer.close_chunk()?;
    for attachment in segments.sealing(segment) {
        active.writer.attach(&attachment)?;
    }
    active.writer.finish()?;
    active.note_closed(None);
    active.publish(shared)?;
    c.file_bytes.fetch_add(active.writer.position(), Relaxed);
    if sync {
        let started = Instant::now();
        active.writer.sync()?;
        c.syncs.fetch_add(1, Relaxed);
        c.sync_nanos
            .fetch_add(started.elapsed().as_nanos() as u64, Relaxed);
    }
    let sink = active.writer.take_sink()?;
    segments.sealed(segment, sink)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg_attr(miri, ignore = "uses the file system")]
    fn a_barrier_covers_the_segments_attach_repaired() {
        let dir = std::env::temp_dir().join(format!("safe-mcap-unsynced-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        // One segment whose creation was interrupted.
        let torn = DirSegments::path_in(&dir, "log", 0);
        std::fs::write(&torn, &crate::records::MAGIC[..5]).unwrap();

        let (mut segments, found) = DirSegments::attach(&dir, "log").unwrap();
        assert_eq!(found.repaired.len(), 1);
        assert_eq!(segments.unsynced, std::slice::from_ref(&torn));
        // A segment written from here on joins it.
        drop(segments.open(found.next_segment).unwrap());
        assert_eq!(segments.unsynced.len(), 2);
        segments.barrier().unwrap();
        assert!(segments.unsynced.is_empty());

        // The first is sealed now and is left alone. The second was opened
        // and never written, which is one more interrupted creation.
        let (_, found) = DirSegments::attach(&dir, "log").unwrap();
        let repaired: Vec<u64> = found.repaired.iter().map(|(n, _)| *n).collect();
        assert_eq!(repaired, [1]);
        let (segments, found) = DirSegments::attach(&dir, "log").unwrap();
        assert!(found.repaired.is_empty() && segments.unsynced.is_empty());
        assert_eq!(found.next_segment, 2);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
