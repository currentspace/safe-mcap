//! The summary section: everything needed to find data without scanning.

use std::collections::BTreeMap;

use crate::{
    McapError, Result,
    crc32::Crc32,
    io::Source,
    records::{
        AttachmentIndex, Channel, ChunkIndex, FRAME, MAGIC, MetadataIndex, Record, RecordIter,
        Schema, Statistics, TAIL, op, wire::*,
    },
};

/// The indexes and definitions of one file.
///
/// Usually read from the end of a finished file. For a file still being
/// written, or one whose summary is missing or damaged, an equivalent value
/// comes from [`Writer`](crate::Writer) state or from
/// [`recover`](crate::recover::recover), and
/// [`IndexedReader::with_summary`](crate::IndexedReader::with_summary)
/// accepts either.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Summary {
    /// Counts and time bounds, if the writer recorded them.
    pub statistics: Option<Statistics>,
    /// Schemas by id.
    pub schemas: BTreeMap<u16, Schema>,
    /// Channels by id.
    pub channels: BTreeMap<u16, Channel>,
    /// One entry per chunk.
    pub chunk_indexes: Vec<ChunkIndex>,
    /// One entry per attachment.
    pub attachment_indexes: Vec<AttachmentIndex>,
    /// One entry per metadata record.
    pub metadata_indexes: Vec<MetadataIndex>,
}

impl Summary {
    /// Reads the summary of a finished file. Returns `None` if the file is
    /// complete but was written without a summary section.
    pub fn read<S: Source>(src: &mut S, validate_crc: bool) -> Result<Option<Self>> {
        let size = src.size()?;
        if size < (MAGIC.len() + TAIL) as u64 {
            return Err(McapError::UnexpectedEof);
        }
        let head = src.start_read(0, MAGIC.len(), Vec::new());
        let tail = src.start_read(size - TAIL as u64, TAIL, Vec::new());
        let (head, tail) = (head.wait()?, tail.wait()?);
        if head != MAGIC {
            return Err(McapError::BadMagic);
        }
        if tail.len() != TAIL {
            return Err(McapError::UnexpectedEof);
        }
        if tail[TAIL - MAGIC.len()..] != MAGIC {
            return Err(McapError::BadMagic);
        }
        if tail[0] != op::FOOTER || u64_at(&tail, 1) != 20 {
            return Err(McapError::InvalidRecord {
                opcode: tail[0],
                reason: "file does not end with a footer record",
            });
        }
        let summary_start = u64_at(&tail, FRAME);
        let summary_crc = u32_at(&tail, FRAME + 16);
        if summary_start == 0 {
            return Ok(None);
        }
        let footer_at = size - TAIL as u64;
        if summary_start > footer_at {
            return Err(McapError::InvalidRecord {
                opcode: op::FOOTER,
                reason: "summary offset is past the footer",
            });
        }
        let len = usize::try_from(footer_at - summary_start)
            .map_err(|_| McapError::TooLarge("summary"))?;
        let bytes = src.start_read(summary_start, len, Vec::new()).wait()?;
        if bytes.len() != len {
            return Err(McapError::UnexpectedEof);
        }
        if validate_crc && summary_crc != 0 {
            let mut crc = Crc32::new();
            crc.update(&bytes);
            crc.update(&tail[..FRAME + 16]);
            let actual = crc.finalize();
            if actual != summary_crc {
                return Err(McapError::CrcMismatch {
                    what: "summary",
                    expected: summary_crc,
                    actual,
                });
            }
        }

        let mut summary = Self::default();
        for record in RecordIter::new(&bytes) {
            let (opcode, body) = record?;
            match Record::parse(opcode, body)? {
                Record::Schema(s) => {
                    summary.schemas.insert(s.id, s);
                }
                Record::Channel(c) => {
                    summary.channels.insert(c.id, c);
                }
                Record::Statistics(s) => summary.statistics = Some(s),
                Record::ChunkIndex(c) => summary.chunk_indexes.push(c),
                Record::AttachmentIndex(a) => summary.attachment_indexes.push(a),
                Record::MetadataIndex(m) => summary.metadata_indexes.push(m),
                _ => {}
            }
        }
        Ok(Some(summary))
    }

    /// The schema a channel's messages follow, if it has one.
    pub fn schema_of(&self, channel: &Channel) -> Option<&Schema> {
        self.schemas.get(&channel.schema_id)
    }
}
