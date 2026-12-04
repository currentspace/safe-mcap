//! An [MCAP](https://mcap.dev) reader and writer with no `unsafe` code.
//!
//! * [`Writer`] produces chunked, indexed, compressed files.
//! * [`IndexedReader`] reads messages by time range and topic, in either
//!   direction, touching only the chunks it needs.
//! * [`LinearReader`] reads a file or a stream front to back.
//! * [`Appender`] puts a writer on its own thread behind a bounded queue, for
//!   callers that must never wait on storage.
//! * [`recover()`] examines, reads, continues or seals files that were cut
//!   short by a crash or by storage being removed.
//!
//! Compression (LZ4 and Zstandard) and CRC-32 are implemented in Rust, with
//! no C libraries. Storage is reached through the [`io::Source`] and
//! [`io::Sink`] traits; with the `io-uring` feature, files go through
//! io_uring on Linux, falling back to epoll and a thread pool where the
//! kernel has no ring.
//!
//! ```
//! use safe_mcap::{IndexedReader, MessageHeader, Query, WriteOptions, Writer, io::MemSource};
//!
//! # fn main() -> safe_mcap::Result<()> {
//! let mut writer = Writer::new(Vec::new(), WriteOptions::new())?;
//! let schema = writer.add_schema("Reading", "jsonschema", br#"{"type":"object"}"#)?;
//! let channel = writer.add_channel(schema, "/temperature", "json", &Default::default())?;
//! for i in 0..3u64 {
//!     let header = MessageHeader { channel_id: channel, sequence: i as u32, log_time: i, publish_time: i };
//!     writer.write_message(&header, br#"{"celsius":21.5}"#)?;
//! }
//! let file = writer.into_inner()?;
//!
//! let mut reader = IndexedReader::new(MemSource(file))?;
//! let mut messages = reader.messages(&Query::new().topics(["/temperature"]).time_range(1..))?;
//! let mut seen = 0;
//! while let Some(message) = messages.next()? {
//!     assert_eq!(message.channel.topic, "/temperature");
//!     seen += 1;
//! }
//! assert_eq!(seen, 2);
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]

pub mod appender;
mod compression;
pub mod crc32;
mod error;
mod indexed;
pub mod io;
mod reader;
pub mod records;
pub mod recover;
mod scan;
mod summary;
mod writer;

pub use appender::Appender;
pub use compression::Compression;
pub use error::{McapError, Result};
pub use indexed::{IndexedReader, Messages, Order, Query};
pub use reader::{LinearReader, ReadOptions};
pub use records::{
    Attachment, AttachmentIndex, Channel, ChunkIndex, Header, Message, MessageHeader, Metadata,
    MetadataIndex, Record, Schema, Statistics,
};
pub use recover::recover;
pub use summary::Summary;
pub use writer::{WriteOptions, Writer};

impl Default for Compression {
    /// Zstandard if compiled in, otherwise LZ4, otherwise none.
    fn default() -> Self {
        #[cfg(feature = "zstd")]
        return Self::Zstd;
        #[cfg(all(feature = "lz4", not(feature = "zstd")))]
        return Self::Lz4;
        #[cfg(not(any(feature = "lz4", feature = "zstd")))]
        return Self::None;
    }
}
