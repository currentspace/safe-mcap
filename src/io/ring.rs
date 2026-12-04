//! Completion-based file I/O on a dedicated thread.
//!
//! Each [`RingSource`] or [`RingSink`] owns one I/O thread running a
//! single-threaded [compio] runtime. On Linux that runtime drives an
//! io_uring; where a ring cannot be created (old kernel, seccomp filter,
//! container policy) or on other systems, compio falls back to a readiness
//! poller with a thread pool for file operations. [`RingSource::backend`]
//! reports which one is in use.
//!
//! The caller's thread never blocks on a system call for the file: it hands
//! owned buffers to the I/O thread and gets them back when the kernel is
//! done. A reader keeps many reads in flight at once, and a writer keeps
//! compressing the next chunk while earlier ones are being written.
//!
//! This crate contains no `unsafe`; mapping the ring and sharing buffers
//! with the kernel is compio's job.

use std::{
    cell::Cell,
    collections::BTreeSet,
    fmt, io,
    path::{Path, PathBuf},
    rc::Rc,
    sync::mpsc,
    thread,
    time::Duration,
};

use compio::{
    BufResult,
    buf::{IntoInner, IoBuf},
    driver::{DriverType, ProactorBuilder},
    fs::{File, OpenOptions},
    io::{AsyncReadAt, AsyncWriteAtExt},
    runtime::Runtime,
};

use super::{Backend, PendingRead, Sink, Source};

/// Tuning for the ring backend.
#[derive(Debug, Clone)]
pub struct RingOptions {
    entries: u32,
    sqpoll_idle: Option<Duration>,
    max_inflight_writes: usize,
}

impl Default for RingOptions {
    fn default() -> Self {
        Self {
            entries: 256,
            sqpoll_idle: None,
            max_inflight_writes: 8,
        }
    }
}

impl RingOptions {
    /// The defaults: 256 submission entries, no kernel polling thread, up to
    /// eight writes in flight.
    pub fn new() -> Self {
        Self::default()
    }

    /// Size of the submission queue.
    pub fn entries(mut self, entries: u32) -> Self {
        self.entries = entries.max(1);
        self
    }

    /// Has a kernel thread poll the submission queue, so submitting costs no
    /// system call while the queue stays busy. The thread sleeps after being
    /// idle this long. It spins a CPU core while awake, so this pays off only
    /// under sustained load. Ignored by the poll fallback.
    pub fn sqpoll(mut self, idle: Duration) -> Self {
        self.sqpoll_idle = Some(idle);
        self
    }

    /// How many writes a [`RingSink`] lets run at once before
    /// [`Sink::write`] waits for one to complete. This bounds the memory
    /// held in queued buffers.
    pub fn max_inflight_writes(mut self, n: usize) -> Self {
        self.max_inflight_writes = n.max(1);
        self
    }
}

/// Why opening a ring-backed file failed.
pub(crate) enum OpenError {
    /// No runtime could be started; another backend may still work.
    Runtime(io::Error),
    /// The runtime works but the file could not be opened.
    File(io::Error),
}

impl From<OpenError> for io::Error {
    fn from(e: OpenError) -> Self {
        match e {
            OpenError::Runtime(e) | OpenError::File(e) => e,
        }
    }
}

/// Result of one write: its starting offset, outcome, and buffer.
type WriteDone = (u64, io::Result<()>, Vec<u8>);

enum Cmd {
    Read {
        offset: u64,
        len: usize,
        buf: Vec<u8>,
        reply: mpsc::SyncSender<io::Result<Vec<u8>>>,
    },
    Write {
        offset: u64,
        buf: Vec<u8>,
    },
    Sync {
        reply: mpsc::SyncSender<io::Result<()>>,
    },
}

#[derive(Clone, Copy)]
enum Mode {
    Read,
    Create,
    /// Continue an existing file after cutting it back to this length.
    Append(u64),
}

/// Handle to the I/O thread. Dropping it lets queued work finish, then joins.
struct IoThread {
    tx: Option<flume::Sender<Cmd>>,
    join: Option<thread::JoinHandle<()>>,
    backend: Backend,
    size: u64,
}

impl IoThread {
    fn start(
        path: &Path,
        mode: Mode,
        opts: &RingOptions,
        done: Option<mpsc::Sender<WriteDone>>,
    ) -> Result<Self, OpenError> {
        let (tx, rx) = flume::unbounded();
        let (ready_tx, ready_rx) = mpsc::sync_channel(1);
        let (path, opts) = (path.to_owned(), opts.clone());
        let join = thread::Builder::new()
            .name("mcap-io".into())
            .spawn(move || io_main(path, mode, opts, rx, ready_tx, done))
            .map_err(OpenError::Runtime)?;
        let started = ready_rx.recv().unwrap_or_else(|_| {
            Err(OpenError::Runtime(io::Error::other(
                "I/O thread died while starting",
            )))
        });
        match started {
            Ok((backend, size)) => Ok(Self {
                tx: Some(tx),
                join: Some(join),
                backend,
                size,
            }),
            Err(e) => {
                let _ = join.join();
                Err(e)
            }
        }
    }

    fn send(&self, cmd: Cmd) -> io::Result<()> {
        self.tx
            .as_ref()
            .and_then(|tx| tx.send(cmd).ok())
            .ok_or_else(stopped)
    }
}

impl Drop for IoThread {
    fn drop(&mut self) {
        self.tx = None;
        if let Some(join) = self.join.take() {
            let _ = join.join();
        }
    }
}

fn stopped() -> io::Error {
    io::Error::other("I/O thread has stopped")
}

fn build_runtime(opts: &RingOptions) -> io::Result<Runtime> {
    // First choice: a ring with cooperative task running, which stops the
    // kernel from interrupting this thread to deliver completions it is
    // about to collect anyway. These flags need Linux 6.0.
    let mut tuned = ProactorBuilder::new();
    tuned
        .capacity(opts.entries)
        .driver_type(DriverType::IoUring)
        .single_issuer(true);
    match opts.sqpoll_idle {
        Some(idle) => tuned.sqpoll_idle(idle),
        None => tuned.coop_taskrun(true).taskrun_flag(true),
    };
    if let Ok(rt) = Runtime::builder().with_proactor(tuned).build() {
        return Ok(rt);
    }
    // Otherwise let compio choose: a plain ring if the kernel has one, the
    // poller if not.
    let mut plain = ProactorBuilder::new();
    plain.capacity(opts.entries);
    Runtime::builder().with_proactor(plain).build()
}

fn io_main(
    path: PathBuf,
    mode: Mode,
    opts: RingOptions,
    rx: flume::Receiver<Cmd>,
    ready: mpsc::SyncSender<Result<(Backend, u64), OpenError>>,
    done: Option<mpsc::Sender<WriteDone>>,
) {
    let rt = match build_runtime(&opts) {
        Ok(rt) => rt,
        Err(e) => {
            let _ = ready.send(Err(OpenError::Runtime(e)));
            return;
        }
    };
    let backend = if rt.driver_type().is_iouring() {
        Backend::IoUring
    } else {
        Backend::Poll
    };

    rt.block_on(async move {
        let opened = async {
            let file = match mode {
                Mode::Read => OpenOptions::new().read(true).open(&path).await?,
                Mode::Create => {
                    OpenOptions::new()
                        .write(true)
                        .create(true)
                        .truncate(true)
                        .open(&path)
                        .await?
                }
                Mode::Append(len) => {
                    let file = OpenOptions::new().write(true).open(&path).await?;
                    file.set_len(len).await?;
                    file
                }
            };
            let size = file.metadata().await?.len();
            io::Result::Ok((file, size))
        }
        .await;
        let file = match opened {
            Ok((file, size)) => {
                let _ = ready.send(Ok((backend, size)));
                file
            }
            Err(e) => {
                let _ = ready.send(Err(OpenError::File(e)));
                return;
            }
        };

        // Every command runs as its own task so that operations overlap.
        // The loop ends when the handle is dropped; tasks still running are
        // then waited for, so queued writes are never abandoned.
        let inflight = Rc::new(Cell::new(0usize));
        let (idle_tx, idle_rx) = flume::unbounded::<()>();
        while let Ok(cmd) = rx.recv_async().await {
            while idle_rx.try_recv().is_ok() {}
            inflight.set(inflight.get() + 1);
            let (file, inflight, idle_tx, done) = (
                file.clone(),
                inflight.clone(),
                idle_tx.clone(),
                done.clone(),
            );
            compio::runtime::spawn(async move {
                match cmd {
                    Cmd::Read {
                        offset,
                        len,
                        buf,
                        reply,
                    } => {
                        let _ = reply.send(read_full(&file, offset, len, buf).await);
                    }
                    Cmd::Write { offset, buf } => {
                        let BufResult(res, buf) = (&file).write_all_at(buf, offset).await;
                        if let Some(done) = done {
                            let _ = done.send((offset, res, buf));
                        }
                    }
                    Cmd::Sync { reply } => {
                        let _ = reply.send(file.sync_all().await);
                    }
                }
                inflight.set(inflight.get() - 1);
                let _ = idle_tx.send(());
            })
            .detach();
        }
        while inflight.get() > 0 {
            let _ = idle_rx.recv_async().await;
        }
    });
}

/// Reads up to `len` bytes at `offset`, stopping early only at end of file.
async fn read_full(file: &File, offset: u64, len: usize, mut buf: Vec<u8>) -> io::Result<Vec<u8>> {
    buf.clear();
    buf.try_reserve_exact(len).map_err(io::Error::other)?;
    let mut filled = 0;
    while filled < len {
        let BufResult(res, slice) = file
            .read_at(buf.slice(filled..len), offset + filled as u64)
            .await;
        buf = slice.into_inner();
        match res {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(buf)
}

/// A file read through the ring backend.
pub struct RingSource {
    io: IoThread,
}

impl RingSource {
    /// Opens `path` for reading with default options.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::open_with(path, &RingOptions::default())
    }

    /// Opens `path` for reading.
    pub fn open_with(path: impl AsRef<Path>, opts: &RingOptions) -> io::Result<Self> {
        Ok(Self::try_open(path.as_ref(), opts)?)
    }

    pub(crate) fn try_open(path: &Path, opts: &RingOptions) -> Result<Self, OpenError> {
        Ok(Self {
            io: IoThread::start(path, Mode::Read, opts, None)?,
        })
    }

    /// Whether reads go through io_uring or the poll fallback.
    pub fn backend(&self) -> Backend {
        self.io.backend
    }
}

impl fmt::Debug for RingSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RingSource")
            .field("backend", &self.io.backend)
            .finish_non_exhaustive()
    }
}

impl Source for RingSource {
    fn size(&mut self) -> io::Result<u64> {
        Ok(self.io.size)
    }

    fn start_read(&mut self, offset: u64, len: usize, buf: Vec<u8>) -> PendingRead {
        let (reply, rx) = mpsc::sync_channel(1);
        match self.io.send(Cmd::Read {
            offset,
            len,
            buf,
            reply,
        }) {
            Ok(()) => PendingRead::channel(rx),
            Err(e) => PendingRead::ready(Err(e)),
        }
    }
}

/// A file written through the ring backend.
///
/// Writes are queued and complete in the background. A failed write is
/// reported by a later call, after which the sink refuses further work.
pub struct RingSink {
    io: IoThread,
    done: mpsc::Receiver<WriteDone>,
    offset: u64,
    /// Starting offsets of the writes not yet completed.
    inflight: BTreeSet<u64>,
    max_inflight: usize,
    spare: Vec<Vec<u8>>,
    failed: Option<(io::ErrorKind, String)>,
}

impl RingSink {
    /// Creates or truncates `path` with default options.
    pub fn create(path: impl AsRef<Path>) -> io::Result<Self> {
        Self::create_with(path, &RingOptions::default())
    }

    /// Creates or truncates `path`.
    pub fn create_with(path: impl AsRef<Path>, opts: &RingOptions) -> io::Result<Self> {
        Ok(Self::try_create(path.as_ref(), opts)?)
    }

    pub(crate) fn try_create(path: &Path, opts: &RingOptions) -> Result<Self, OpenError> {
        Self::start(path, Mode::Create, opts)
    }

    /// Opens the existing file at `path` to continue it, first cutting it
    /// back to `len` bytes.
    pub fn append_with(path: impl AsRef<Path>, len: u64, opts: &RingOptions) -> io::Result<Self> {
        Ok(Self::try_append(path.as_ref(), len, opts)?)
    }

    pub(crate) fn try_append(path: &Path, len: u64, opts: &RingOptions) -> Result<Self, OpenError> {
        Self::start(path, Mode::Append(len), opts)
    }

    fn start(path: &Path, mode: Mode, opts: &RingOptions) -> Result<Self, OpenError> {
        let (done_tx, done) = mpsc::channel();
        let io = IoThread::start(path, mode, opts, Some(done_tx))?;
        Ok(Self {
            offset: io.size,
            io,
            done,
            inflight: BTreeSet::new(),
            max_inflight: opts.max_inflight_writes,
            spare: Vec::new(),
            failed: None,
        })
    }

    /// Whether writes go through io_uring or the poll fallback.
    pub fn backend(&self) -> Backend {
        self.io.backend
    }

    fn check(&self) -> io::Result<()> {
        match &self.failed {
            Some((kind, msg)) => Err(io::Error::new(*kind, msg.clone())),
            None => Ok(()),
        }
    }

    fn fail(&mut self, e: io::Error) -> io::Error {
        self.failed = Some((e.kind(), e.to_string()));
        e
    }

    fn complete(&mut self, (offset, res, buf): WriteDone) -> io::Result<()> {
        self.inflight.remove(&offset);
        res.map_err(|e| self.fail(e))?;
        if self.spare.len() < self.max_inflight {
            self.spare.push(buf);
        }
        Ok(())
    }
}

impl fmt::Debug for RingSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RingSink")
            .field("backend", &self.io.backend)
            .field("offset", &self.offset)
            .field("inflight", &self.inflight.len())
            .finish_non_exhaustive()
    }
}

impl RingSink {
    /// Collects completed writes; waits for one while `must_wait` says so.
    fn reap(&mut self, must_wait: impl Fn(&Self) -> bool) -> io::Result<()> {
        while !self.inflight.is_empty() {
            let done = if must_wait(self) {
                self.done.recv().map_err(|_| self.fail(stopped()))?
            } else {
                match self.done.try_recv() {
                    Ok(done) => done,
                    Err(mpsc::TryRecvError::Empty) => break,
                    Err(mpsc::TryRecvError::Disconnected) => return Err(self.fail(stopped())),
                }
            };
            self.complete(done)?;
        }
        Ok(())
    }
}

impl Sink for RingSink {
    fn write(&mut self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        self.check()?;
        if buf.is_empty() {
            return Ok(buf);
        }
        let len = buf.len() as u64;
        self.io
            .send(Cmd::Write {
                offset: self.offset,
                buf,
            })
            .map_err(|e| self.fail(e))?;
        self.inflight.insert(self.offset);
        self.offset += len;
        self.reap(|s| s.inflight.len() >= s.max_inflight)?;
        Ok(self.spare.pop().unwrap_or_default())
    }

    fn pending(&mut self) -> io::Result<u64> {
        self.check()?;
        self.reap(|_| false)?;
        // Writes complete in any order, so only the bytes before the oldest
        // write still in flight are known to be in the file.
        Ok(self.inflight.first().map_or(0, |first| self.offset - first))
    }

    fn flush(&mut self) -> io::Result<()> {
        self.check()?;
        self.reap(|_| true)
    }

    fn sync(&mut self) -> io::Result<()> {
        self.flush()?;
        let (reply, rx) = mpsc::sync_channel(1);
        self.io
            .send(Cmd::Sync { reply })
            .map_err(|e| self.fail(e))?;
        rx.recv()
            .map_err(|_| self.fail(stopped()))?
            .map_err(|e| self.fail(e))
    }
}
