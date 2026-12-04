//! Storage backends.
//!
//! Readers pull bytes through [`Source`] and writers push them through
//! [`Sink`]. Both traits move owned buffers, which is what lets a backend
//! hand a buffer to the kernel and keep working: a read is *started* and
//! collected later, and a write returns as soon as it is queued.
//!
//! [`FileSource`] and [`FileSink`] pick the best backend available: the
//! ring backend when the `io-uring` feature is enabled and a ring can be
//! created, plain positional file calls otherwise.

use std::{
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    path::Path,
    sync::mpsc::Receiver,
};

#[cfg(feature = "io-uring")]
pub mod ring;

/// Which mechanism a file backend ended up using.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    /// Blocking calls on the caller's thread.
    Std,
    /// io_uring on a dedicated I/O thread.
    IoUring,
    /// A readiness poller (epoll or kqueue) plus a thread pool on a dedicated
    /// I/O thread. Used where io_uring is missing or blocked.
    Poll,
}

/// A read that has been started and may still be in flight.
#[derive(Debug)]
pub struct PendingRead(Pending);

#[derive(Debug)]
enum Pending {
    Ready(io::Result<Vec<u8>>),
    Channel(Receiver<io::Result<Vec<u8>>>),
}

impl PendingRead {
    /// A read that has already completed.
    pub fn ready(result: io::Result<Vec<u8>>) -> Self {
        Self(Pending::Ready(result))
    }

    /// A read whose result will arrive on `rx`.
    pub fn channel(rx: Receiver<io::Result<Vec<u8>>>) -> Self {
        Self(Pending::Channel(rx))
    }

    /// Blocks until the read completes and returns its buffer.
    pub fn wait(self) -> io::Result<Vec<u8>> {
        match self.0 {
            Pending::Ready(r) => r,
            Pending::Channel(rx) => rx.recv().unwrap_or_else(|_| {
                Err(io::Error::other(
                    "I/O thread stopped before completing a read",
                ))
            }),
        }
    }
}

/// Random-access byte storage to read an MCAP file from.
pub trait Source {
    /// Total size in bytes.
    fn size(&mut self) -> io::Result<u64>;

    /// Starts reading up to `len` bytes at `offset` into `buf`, whose old
    /// contents are discarded and whose allocation is reused.
    ///
    /// The completed buffer holds fewer than `len` bytes only if the source
    /// ends first. Several reads may be in flight at once.
    fn start_read(&mut self, offset: u64, len: usize, buf: Vec<u8>) -> PendingRead;
}

impl<S: Source + ?Sized> Source for &mut S {
    fn size(&mut self) -> io::Result<u64> {
        (**self).size()
    }
    fn start_read(&mut self, offset: u64, len: usize, buf: Vec<u8>) -> PendingRead {
        (**self).start_read(offset, len, buf)
    }
}

/// Append-only byte storage to write an MCAP file to.
///
/// Three things can be true of a byte given to a sink, in order: it has been
/// *accepted* ([`write`](Self::write) returned), it has been *written*
/// (the operating system has it, so another reader of the file can see it),
/// and it has been *synced* (it survives power loss). Nothing in this crate
/// calls [`sync`](Self::sync) unless the caller asks for a durability barrier.
pub trait Sink {
    /// Appends `buf`. Returns a buffer whose allocation the caller may reuse;
    /// its contents are unspecified.
    ///
    /// A backend may return before the bytes are written, and may report a
    /// failed write from a later call.
    fn write(&mut self, buf: Vec<u8>) -> io::Result<Vec<u8>>;

    /// How many of the accepted bytes are not yet known to be written,
    /// counting from the first unwritten byte to the end. Never waits.
    fn pending(&mut self) -> io::Result<u64> {
        Ok(0)
    }

    /// Waits until every accepted byte has been written, and reports any
    /// failure not yet reported. Does not sync.
    fn flush(&mut self) -> io::Result<()>;

    /// Durability barrier: waits until every accepted byte is on stable storage.
    fn sync(&mut self) -> io::Result<()>;
}

impl<S: Sink + ?Sized> Sink for &mut S {
    fn write(&mut self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        (**self).write(buf)
    }
    fn pending(&mut self) -> io::Result<u64> {
        (**self).pending()
    }
    fn flush(&mut self) -> io::Result<()> {
        (**self).flush()
    }
    fn sync(&mut self) -> io::Result<()> {
        (**self).sync()
    }
}

/// Reads up to `len` bytes at `offset` without zero-filling the buffer first.
fn read_file_at(file: &mut File, offset: u64, len: usize, mut buf: Vec<u8>) -> io::Result<Vec<u8>> {
    buf.clear();
    buf.try_reserve_exact(len).map_err(io::Error::other)?;
    file.seek(SeekFrom::Start(offset))?;
    file.take(len as u64).read_to_end(&mut buf)?;
    Ok(buf)
}

impl Source for File {
    fn size(&mut self) -> io::Result<u64> {
        Ok(self.metadata()?.len())
    }
    fn start_read(&mut self, offset: u64, len: usize, buf: Vec<u8>) -> PendingRead {
        PendingRead::ready(read_file_at(self, offset, len, buf))
    }
}

impl Sink for File {
    fn write(&mut self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        self.write_all(&buf)?;
        Ok(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
    fn sync(&mut self) -> io::Result<()> {
        self.sync_all()
    }
}

impl Sink for Vec<u8> {
    fn write(&mut self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        self.extend_from_slice(&buf);
        Ok(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
    fn sync(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Opens an existing file for appending after cutting it back to `len` bytes.
fn open_for_append(path: &Path, len: u64) -> io::Result<File> {
    let mut file = std::fs::OpenOptions::new().write(true).open(path)?;
    file.set_len(len)?;
    file.seek(SeekFrom::End(0))?;
    Ok(file)
}

/// Syncs a directory, making the creation, renaming and removal of files in
/// it durable. Syncing a file does not do this on Linux.
pub fn sync_dir(dir: impl AsRef<Path>) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

/// An MCAP file held in memory.
#[derive(Debug, Clone)]
pub struct MemSource<T>(pub T);

impl<T: AsRef<[u8]>> Source for MemSource<T> {
    fn size(&mut self) -> io::Result<u64> {
        Ok(self.0.as_ref().len() as u64)
    }
    fn start_read(&mut self, offset: u64, len: usize, mut buf: Vec<u8>) -> PendingRead {
        let data = self.0.as_ref();
        let start = usize::try_from(offset).map_or(data.len(), |o| o.min(data.len()));
        let end = start.saturating_add(len).min(data.len());
        buf.clear();
        buf.extend_from_slice(&data[start..end]);
        PendingRead::ready(Ok(buf))
    }
}

/// Adapts a forward-only byte stream, such as a pipe or socket, for
/// [`LinearReader`](crate::LinearReader).
///
/// Reads must be requested in order with no gaps, which is what the linear
/// reader does. [`Source::size`] is unsupported, so this cannot back an
/// [`IndexedReader`](crate::IndexedReader).
#[derive(Debug)]
pub struct StreamSource<R> {
    inner: R,
    pos: u64,
}

impl<R: Read> StreamSource<R> {
    /// Wraps `inner`, treating its current position as offset 0.
    pub fn new(inner: R) -> Self {
        Self { inner, pos: 0 }
    }
}

impl<R: Read> Source for StreamSource<R> {
    fn size(&mut self) -> io::Result<u64> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "a stream has no known size",
        ))
    }
    fn start_read(&mut self, offset: u64, len: usize, mut buf: Vec<u8>) -> PendingRead {
        if offset != self.pos {
            return PendingRead::ready(Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "a stream can only be read in order",
            )));
        }
        buf.clear();
        let res = (&mut self.inner).take(len as u64).read_to_end(&mut buf);
        PendingRead::ready(res.map(|n| {
            self.pos += n as u64;
            buf
        }))
    }
}

/// Adapts any [`Write`] as a [`Sink`]. A plain writer has no durability
/// barrier, so [`Sink::sync`] only flushes it.
#[derive(Debug)]
pub struct WriteSink<W>(pub W);

impl<W: Write> Sink for WriteSink<W> {
    fn write(&mut self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        self.0.write_all(&buf)?;
        Ok(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
    fn sync(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

/// A file opened for reading with the best available backend.
#[derive(Debug)]
pub enum FileSource {
    /// Blocking positional reads.
    Std(File),
    /// The ring backend.
    #[cfg(feature = "io-uring")]
    Ring(ring::RingSource),
}

impl FileSource {
    /// Opens `path`, preferring the ring backend.
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        #[cfg(feature = "io-uring")]
        match ring::RingSource::try_open(path.as_ref(), &ring::RingOptions::default()) {
            Ok(src) => return Ok(Self::Ring(src)),
            Err(ring::OpenError::File(e)) => return Err(e),
            Err(ring::OpenError::Runtime(_)) => {}
        }
        File::open(path).map(Self::Std)
    }

    /// Which mechanism reads go through.
    pub fn backend(&self) -> Backend {
        match self {
            Self::Std(_) => Backend::Std,
            #[cfg(feature = "io-uring")]
            Self::Ring(r) => r.backend(),
        }
    }
}

impl Source for FileSource {
    fn size(&mut self) -> io::Result<u64> {
        match self {
            Self::Std(f) => f.size(),
            #[cfg(feature = "io-uring")]
            Self::Ring(r) => r.size(),
        }
    }
    fn start_read(&mut self, offset: u64, len: usize, buf: Vec<u8>) -> PendingRead {
        match self {
            Self::Std(f) => f.start_read(offset, len, buf),
            #[cfg(feature = "io-uring")]
            Self::Ring(r) => r.start_read(offset, len, buf),
        }
    }
}

/// A file opened for writing with the best available backend.
#[derive(Debug)]
pub enum FileSink {
    /// Blocking writes.
    Std(File),
    /// The ring backend.
    #[cfg(feature = "io-uring")]
    Ring(ring::RingSink),
}

impl FileSink {
    /// Creates or truncates `path`, preferring the ring backend.
    pub fn create(path: impl AsRef<Path>) -> io::Result<Self> {
        #[cfg(feature = "io-uring")]
        match ring::RingSink::try_create(path.as_ref(), &ring::RingOptions::default()) {
            Ok(sink) => return Ok(Self::Ring(sink)),
            Err(ring::OpenError::File(e)) => return Err(e),
            Err(ring::OpenError::Runtime(_)) => {}
        }
        File::create(path).map(Self::Std)
    }

    /// Opens the existing file at `path` to continue it, first cutting it
    /// back to `len` bytes. Used with [`Writer::resume`](crate::Writer::resume).
    pub fn append(path: impl AsRef<Path>, len: u64) -> io::Result<Self> {
        #[cfg(feature = "io-uring")]
        match ring::RingSink::try_append(path.as_ref(), len, &ring::RingOptions::default()) {
            Ok(sink) => return Ok(Self::Ring(sink)),
            Err(ring::OpenError::File(e)) => return Err(e),
            Err(ring::OpenError::Runtime(_)) => {}
        }
        open_for_append(path.as_ref(), len).map(Self::Std)
    }

    /// Creates or truncates `path` using blocking writes on the caller's
    /// thread, whatever features are enabled. This is the right choice when
    /// the caller is already a dedicated writer thread.
    pub fn create_std(path: impl AsRef<Path>) -> io::Result<Self> {
        File::create(path).map(Self::Std)
    }

    /// Creates `path` for blocking writes, failing with
    /// [`AlreadyExists`](io::ErrorKind::AlreadyExists) if anything is there.
    /// Unlike the other constructors this can never truncate a file.
    pub fn create_new_std(path: impl AsRef<Path>) -> io::Result<Self> {
        File::create_new(path).map(Self::Std)
    }

    /// Like [`append`](Self::append), using blocking writes.
    pub fn append_std(path: impl AsRef<Path>, len: u64) -> io::Result<Self> {
        open_for_append(path.as_ref(), len).map(Self::Std)
    }

    /// Which mechanism writes go through.
    pub fn backend(&self) -> Backend {
        match self {
            Self::Std(_) => Backend::Std,
            #[cfg(feature = "io-uring")]
            Self::Ring(r) => r.backend(),
        }
    }
}

impl Sink for FileSink {
    fn write(&mut self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        match self {
            Self::Std(f) => Sink::write(f, buf),
            #[cfg(feature = "io-uring")]
            Self::Ring(r) => r.write(buf),
        }
    }
    fn pending(&mut self) -> io::Result<u64> {
        match self {
            Self::Std(f) => f.pending(),
            #[cfg(feature = "io-uring")]
            Self::Ring(r) => r.pending(),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Std(f) => Sink::flush(f),
            #[cfg(feature = "io-uring")]
            Self::Ring(r) => r.flush(),
        }
    }
    fn sync(&mut self) -> io::Result<()> {
        match self {
            Self::Std(f) => f.sync(),
            #[cfg(feature = "io-uring")]
            Self::Ring(r) => r.sync(),
        }
    }
}
