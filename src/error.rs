use std::{fmt, io};

/// Everything that can go wrong reading or writing an MCAP file.
#[derive(Debug)]
#[non_exhaustive]
pub enum McapError {
    /// The underlying storage failed.
    Io(io::Error),
    /// The file does not start or end with the MCAP magic bytes.
    BadMagic,
    /// The file or a chunk ends in the middle of a record.
    UnexpectedEof,
    /// A record's contents do not match the layout its opcode requires.
    InvalidRecord {
        /// Opcode of the offending record.
        opcode: u8,
        /// What was wrong with it.
        reason: &'static str,
    },
    /// Stored and computed CRC-32 values differ.
    CrcMismatch {
        /// Which checksum failed: `"chunk"`, `"data section"`, `"summary"` or `"attachment"`.
        what: &'static str,
        /// The value stored in the file.
        expected: u32,
        /// The value computed from the bytes read.
        actual: u32,
    },
    /// A chunk uses a compression scheme this build cannot decode.
    UnsupportedCompression(String),
    /// Compressed chunk data is corrupt, or does not expand to the declared size.
    Decompression(String),
    /// A message refers to a channel id that has not been defined.
    UnknownChannel(u16),
    /// A channel refers to a schema id that has not been defined.
    UnknownSchema(u16),
    /// All 65535 schema ids or all 65536 channel ids are in use.
    IdsExhausted(&'static str),
    /// A value does not fit the width of its length prefix or of `usize`.
    TooLarge(&'static str),
    /// Indexed reading needs a summary section with chunk indexes, and the file has none.
    NoSummary,
    /// The writer was already finished, or an earlier write failed.
    WriterClosed,
}

/// Result alias used throughout the crate.
pub type Result<T> = std::result::Result<T, McapError>;

impl fmt::Display for McapError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::BadMagic => f.write_str("missing MCAP magic bytes"),
            Self::UnexpectedEof => f.write_str("data ends in the middle of a record"),
            Self::InvalidRecord { opcode, reason } => {
                write!(f, "invalid record (opcode {opcode:#04x}): {reason}")
            }
            Self::CrcMismatch {
                what,
                expected,
                actual,
            } => write!(
                f,
                "{what} CRC mismatch: file says {expected:#010x}, computed {actual:#010x}"
            ),
            Self::UnsupportedCompression(name) => write!(f, "unsupported compression {name:?}"),
            Self::Decompression(why) => write!(f, "decompression failed: {why}"),
            Self::UnknownChannel(id) => write!(f, "message refers to unknown channel {id}"),
            Self::UnknownSchema(id) => write!(f, "channel refers to unknown schema {id}"),
            Self::IdsExhausted(what) => write!(f, "no {what} ids left"),
            Self::TooLarge(what) => write!(f, "{what} is too large to encode"),
            Self::NoSummary => f.write_str("file has no summary section with chunk indexes"),
            Self::WriterClosed => f.write_str("writer is finished or failed earlier"),
        }
    }
}

impl std::error::Error for McapError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for McapError {
    fn from(e: io::Error) -> Self {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            Self::UnexpectedEof
        } else {
            Self::Io(e)
        }
    }
}
