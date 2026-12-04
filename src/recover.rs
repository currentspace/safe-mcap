//! Recovering files that were not finished cleanly.
//!
//! A writer that loses power, or whose storage is pulled out, leaves a file
//! with no summary and possibly half a record at the end. [`recover`] reads
//! such a file from the front, checks every chunk, and reports how much of it
//! is whole, along with a summary rebuilt from what it found. From there the
//! caller can read the file ([`IndexedReader::with_summary`]), continue it
//! ([`Writer::resume`]), or just seal it ([`repair_file`]).
//!
//! [`IndexedReader::with_summary`]: crate::IndexedReader::with_summary
//! [`Writer::resume`]: crate::Writer::resume

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    path::Path,
};

use crate::{
    McapError, Result, WriteOptions, Writer,
    compression::decompress,
    crc32::{Crc32, crc32},
    io::{FileSink, Source},
    reader::ReadOptions,
    records::{
        AttachmentIndex, Channel, Chunk, ChunkIndex, FRAME, Header, MAGIC, MESSAGE_FIXED,
        MessageHeader, MessageIndex, MetadataIndex, Record, RecordIter, Schema, Statistics, frame,
        op,
        wire::{u32_at, u64_at},
    },
    scan::Scanner,
    summary::Summary,
};

/// A stretch of the file that is framed correctly but whose contents are
/// damaged. Recovery skips it and leaves the bytes in place.
#[derive(Debug)]
pub struct Gap {
    /// File offset of the damaged record.
    pub offset: u64,
    /// Length of the damaged record, framing included.
    pub length: u64,
    /// What was wrong with it.
    pub error: McapError,
}

/// What [`recover`] found.
#[derive(Debug)]
pub struct Recovery {
    pub(crate) valid_len: u64,
    pub(crate) data_crc: Crc32,
    pub(crate) summary: Summary,
    /// Message indexes rebuilt for the last chunk when the ones on disk are
    /// missing or incomplete.
    pub(crate) pending_index: Vec<MessageIndex>,
    file_len: u64,
    sealed: bool,
    header: Header,
    gaps: Vec<Gap>,
}

impl Recovery {
    /// Length of the leading part of the file that is whole: the offset just
    /// past the last complete record of the data section. A writer resuming
    /// the file continues from here, and anything after it is discarded.
    ///
    /// For a sealed file this is where its summary begins.
    pub fn valid_len(&self) -> u64 {
        self.valid_len
    }

    /// Length of the file as found.
    pub fn file_len(&self) -> u64 {
        self.file_len
    }

    /// Whether the file already ends with a valid summary and footer.
    pub fn is_sealed(&self) -> bool {
        self.sealed
    }

    /// Bytes at the end of an unsealed file that belong to no complete
    /// record. Always 0 for a sealed file.
    pub fn torn_bytes(&self) -> u64 {
        if self.sealed {
            0
        } else {
            self.file_len - self.valid_len
        }
    }

    /// The file header.
    pub fn header(&self) -> &Header {
        &self.header
    }

    /// Damaged records inside the whole part of the file. Their chunks are
    /// left out of [`summary`](Self::summary), so readers pass over them.
    pub fn gaps(&self) -> &[Gap] {
        &self.gaps
    }

    /// A summary rebuilt from the records themselves, independent of any
    /// summary stored in the file.
    pub fn summary(&self) -> &Summary {
        &self.summary
    }

    /// Takes the rebuilt summary.
    pub fn into_summary(self) -> Summary {
        self.summary
    }
}

/// The last valid chunk seen, while its message indexes may still follow.
struct OpenChunk {
    /// Offset just past the chunk record.
    end: u64,
    crc_at_end: Crc32,
    /// Message index rebuilt from the chunk's contents.
    rebuilt: BTreeMap<u16, Vec<(u64, u64)>>,
    /// Channels whose index records were found on disk after the chunk.
    on_disk: BTreeSet<u16>,
}

#[derive(Default)]
struct ChunkFacts {
    schemas: Vec<Schema>,
    channels: Vec<Channel>,
    index: BTreeMap<u16, Vec<(u64, u64)>>,
    messages: u64,
    start: u64,
    end: u64,
}

/// Decompresses and checks one chunk, and gathers what its records say.
fn examine_chunk<'a>(body: &'a [u8], scratch: &mut Vec<u8>) -> Result<(ChunkFacts, Chunk<'a>)> {
    let chunk = Chunk::from_body(body)?;
    decompress(
        chunk.compression,
        chunk.records,
        chunk.uncompressed_size,
        scratch,
    )?;
    if chunk.uncompressed_crc != 0 {
        let actual = crc32(scratch);
        if actual != chunk.uncompressed_crc {
            return Err(McapError::CrcMismatch {
                what: "chunk",
                expected: chunk.uncompressed_crc,
                actual,
            });
        }
    }
    let mut facts = ChunkFacts {
        start: u64::MAX,
        ..ChunkFacts::default()
    };
    let mut at = 0u64;
    for record in RecordIter::new(scratch) {
        let (opcode, content) = record?;
        match opcode {
            op::MESSAGE => {
                if content.len() < MESSAGE_FIXED {
                    return Err(McapError::InvalidRecord {
                        opcode,
                        reason: "content shorter than its fields",
                    });
                }
                let h = MessageHeader::read(content);
                facts
                    .index
                    .entry(h.channel_id)
                    .or_default()
                    .push((h.log_time, at));
                facts.messages += 1;
                facts.start = facts.start.min(h.log_time);
                facts.end = facts.end.max(h.log_time);
            }
            op::SCHEMA | op::CHANNEL => match Record::parse(opcode, content)? {
                Record::Schema(s) => facts.schemas.push(s),
                Record::Channel(c) => facts.channels.push(c),
                _ => {}
            },
            _ => {}
        }
        at += (FRAME + content.len()) as u64;
    }
    if facts.messages == 0 {
        facts.start = 0;
    }
    Ok((facts, chunk))
}

/// Examines a file that may not have been finished cleanly.
///
/// Reads the whole file once, decompressing and checking every chunk. Fails
/// only if the file cannot be read or does not begin with an MCAP magic and
/// header; damage further in is reported through the returned [`Recovery`].
pub fn recover<S: Source>(src: S) -> Result<Recovery> {
    let opts = ReadOptions::default();
    let mut scan = Scanner::new(src, opts.block_size, opts.read_ahead);
    let file_len = match scan.size() {
        Some(len) => len,
        None => scan.source_mut().size()?,
    };
    let mut crc = Crc32::new();

    if !scan.fill(MAGIC.len())? {
        return Err(McapError::UnexpectedEof);
    }
    if scan.buffered()[..MAGIC.len()] != MAGIC {
        return Err(McapError::BadMagic);
    }
    let magic = scan.take(MAGIC.len());
    crc.update(scan.slice(magic));

    if !scan.fill(FRAME)? {
        return Err(McapError::UnexpectedEof);
    }
    let (opcode, len) = frame(scan.buffered())?;
    let total = FRAME
        .checked_add(len)
        .ok_or(McapError::TooLarge("record"))?;
    if opcode != op::HEADER {
        return Err(McapError::InvalidRecord {
            opcode,
            reason: "file does not start with a header record",
        });
    }
    if !scan.fill(total)? {
        return Err(McapError::UnexpectedEof);
    }
    let Record::Header(header) = Record::parse(opcode, &scan.buffered()[FRAME..total])? else {
        return Err(McapError::InvalidRecord {
            opcode,
            reason: "file does not start with a header record",
        });
    };
    let record = scan.take(total);
    crc.update(scan.slice(record));

    let mut summary = Summary::default();
    let mut stats = Statistics {
        message_start_time: u64::MAX,
        ..Statistics::default()
    };
    let mut gaps = Vec::new();
    let mut scratch = Vec::new();
    let mut open: Option<OpenChunk> = None;
    let mut sealed = false;
    let mut valid_len = scan.offset();

    loop {
        let offset = scan.offset();
        if !scan.fill(FRAME)? {
            break;
        }
        let Ok((opcode, len)) = frame(scan.buffered()) else {
            break;
        };
        let Some(total) = FRAME.checked_add(len) else {
            break;
        };
        if !scan.fill(total)? {
            break;
        }

        if matches!(opcode, op::DATA_END | op::FOOTER) {
            // The data section ends here. Whatever follows is a summary,
            // which is either intact or gets written again.
            sealed = opcode == op::DATA_END
                && Summary::read(scan.source_mut(), true).is_ok_and(|s| s.is_some());
            break;
        }

        let body = &scan.buffered()[FRAME..total];
        let mut note_gap = |error: McapError| {
            gaps.push(Gap {
                offset,
                length: total as u64,
                error,
            })
        };
        if opcode != op::MESSAGE_INDEX {
            open = None;
        }
        match opcode {
            op::CHUNK => match examine_chunk(body, &mut scratch) {
                Ok((facts, chunk)) => {
                    for s in facts.schemas {
                        summary.schemas.entry(s.id).or_insert(s);
                    }
                    for c in facts.channels {
                        summary.channels.entry(c.id).or_insert(c);
                    }
                    for (&id, entries) in &facts.index {
                        *stats.channel_message_counts.entry(id).or_default() +=
                            entries.len() as u64;
                    }
                    if facts.messages > 0 {
                        stats.message_count += facts.messages;
                        stats.message_start_time = stats.message_start_time.min(facts.start);
                        stats.message_end_time = stats.message_end_time.max(facts.end);
                    }
                    stats.chunk_count += 1;
                    summary.chunk_indexes.push(ChunkIndex {
                        message_start_time: facts.start,
                        message_end_time: facts.end,
                        chunk_start_offset: offset,
                        chunk_length: total as u64,
                        message_index_offsets: BTreeMap::new(),
                        message_index_length: 0,
                        compression: chunk.compression.to_owned(),
                        compressed_size: chunk.records.len() as u64,
                        uncompressed_size: chunk.uncompressed_size,
                    });
                    let mut crc_at_end = crc.clone();
                    crc_at_end.update(&scan.buffered()[..total]);
                    open = Some(OpenChunk {
                        end: offset + total as u64,
                        crc_at_end,
                        rebuilt: facts.index,
                        on_disk: BTreeSet::new(),
                    });
                }
                Err(McapError::Io(e)) => return Err(McapError::Io(e)),
                Err(e) => note_gap(e),
            },
            op::MESSAGE_INDEX => {
                // Counts only when it directly follows a chunk that was kept.
                if let (Some(open), Some(index)) = (&mut open, summary.chunk_indexes.last_mut()) {
                    match Record::parse(opcode, body) {
                        Ok(Record::MessageIndex(mi)) => {
                            open.on_disk.insert(mi.channel_id);
                            index.message_index_offsets.insert(mi.channel_id, offset);
                            index.message_index_length += total as u64;
                        }
                        Ok(_) => {}
                        Err(e) => note_gap(e),
                    }
                }
            }
            op::MESSAGE if body.len() >= MESSAGE_FIXED => {
                let h = MessageHeader::read(body);
                *stats
                    .channel_message_counts
                    .entry(h.channel_id)
                    .or_default() += 1;
                stats.message_count += 1;
                stats.message_start_time = stats.message_start_time.min(h.log_time);
                stats.message_end_time = stats.message_end_time.max(h.log_time);
            }
            op::SCHEMA | op::CHANNEL | op::ATTACHMENT | op::METADATA | op::MESSAGE => {
                match Record::parse(opcode, body) {
                    Ok(Record::Schema(s)) => {
                        summary.schemas.entry(s.id).or_insert(s);
                    }
                    Ok(Record::Channel(c)) => {
                        summary.channels.entry(c.id).or_insert(c);
                    }
                    Ok(Record::Attachment(a)) => {
                        stats.attachment_count += 1;
                        summary.attachment_indexes.push(AttachmentIndex {
                            offset,
                            length: total as u64,
                            log_time: a.log_time,
                            create_time: a.create_time,
                            data_size: a.data.len() as u64,
                            name: a.name.into_owned(),
                            media_type: a.media_type.into_owned(),
                        });
                    }
                    Ok(Record::Metadata(m)) => {
                        stats.metadata_count += 1;
                        summary.metadata_indexes.push(MetadataIndex {
                            offset,
                            length: total as u64,
                            name: m.name,
                        });
                    }
                    Ok(_) => {}
                    Err(e) => note_gap(e),
                }
            }
            _ => {}
        }

        let record = scan.take(total);
        crc.update(scan.slice(record));
        valid_len = scan.offset();
    }

    // If the file ends with a chunk whose message indexes did not all make
    // it to disk, keep the chunk, drop the partial indexes, and remember the
    // rebuilt ones so a resumed writer can put them back.
    let mut pending_index = Vec::new();
    if let Some(open) = open {
        let complete = open.rebuilt.keys().eq(open.on_disk.iter());
        if !complete {
            valid_len = open.end;
            crc = open.crc_at_end;
            if let Some(index) = summary.chunk_indexes.last_mut() {
                index.message_index_offsets.clear();
                index.message_index_length = 0;
            }
            pending_index = open
                .rebuilt
                .into_iter()
                .map(|(channel_id, records)| MessageIndex {
                    channel_id,
                    records,
                })
                .collect();
        }
    }

    if stats.message_count == 0 {
        stats.message_start_time = 0;
    }
    stats.schema_count = summary.schemas.len() as u16;
    stats.channel_count = summary.channels.len() as u32;
    for &id in summary.channels.keys() {
        stats.channel_message_counts.entry(id).or_default();
    }
    summary.statistics = Some(stats);

    Ok(Recovery {
        valid_len,
        data_crc: crc,
        summary,
        pending_index,
        file_len,
        sealed,
        header,
        gaps,
    })
}

/// What [`repair_file`] did.
#[derive(Debug)]
pub struct Repair {
    /// Whether the file was already sealed, in which case it was not touched.
    pub was_sealed: bool,
    /// Bytes cut from the end because they belonged to no complete record.
    pub torn_bytes: u64,
    /// Messages in the file after repair.
    pub messages: u64,
    /// Damaged records found inside the file and left in place.
    pub gaps: Vec<Gap>,
}

/// Makes an unfinished file a valid, finished MCAP file in place: cuts off
/// the torn end, if any, then writes the summary and footer it never got.
///
/// A file that is already sealed is left alone. Nothing is synced; the
/// caller decides when durability is needed.
///
/// A file whose creation was interrupted, so that it is empty or ends
/// inside its magic or header, holds no records. It is rewritten as a valid
/// file with no messages, and all of its bytes count as torn. Anything else
/// that does not start like an MCAP file is an error and is not touched.
pub fn repair_file(path: impl AsRef<Path>) -> Result<Repair> {
    let path = path.as_ref();
    let mut recovery = match recover(File::open(path)?) {
        Ok(recovery) => recovery,
        Err(McapError::UnexpectedEof) => {
            return restart(path)?.ok_or(McapError::UnexpectedEof);
        }
        Err(e) => return Err(e),
    };
    let was_sealed = recovery.is_sealed();
    let torn_bytes = recovery.torn_bytes();
    let messages = recovery
        .summary
        .statistics
        .as_ref()
        .map_or(0, |s| s.message_count);
    let gaps = std::mem::take(&mut recovery.gaps);
    if was_sealed {
        return Ok(Repair {
            was_sealed,
            torn_bytes,
            messages,
            gaps,
        });
    }
    let opts = WriteOptions::new()
        .profile(recovery.header.profile.clone())
        .library(recovery.header.library.clone());
    let sink = FileSink::append_std(path, recovery.valid_len)?;
    Writer::resume(sink, recovery, opts)?.finish()?;
    Ok(Repair {
        was_sealed,
        torn_bytes,
        messages,
        gaps,
    })
}

/// Rewrites a file that never got past its header as a valid file with no
/// messages. Returns `None`, touching nothing, if that is not what it is.
fn restart(path: &Path) -> Result<Option<Repair>> {
    // A header is two short strings. A file longer than this that still has
    // no complete header was not cut short while being created.
    const LIMIT: u64 = 64 << 10;
    if std::fs::metadata(path)?.len() > LIMIT {
        return Ok(None);
    }
    let bytes = std::fs::read(path)?;
    if !torn_start(&bytes) {
        return Ok(None);
    }
    let sink = FileSink::append_std(path, 0)?;
    Writer::new(sink, WriteOptions::new())?.finish()?;
    Ok(Some(Repair {
        was_sealed: false,
        torn_bytes: bytes.len() as u64,
        messages: 0,
        gaps: Vec::new(),
    }))
}

/// Whether `bytes` is exactly what an interrupted creation leaves: a prefix
/// of the magic, or the magic and a header record cut short. A header whose
/// length field disagrees with the strings inside it is damage of another
/// kind, and whatever follows it might be data.
fn torn_start(bytes: &[u8]) -> bool {
    let magic = bytes.len().min(MAGIC.len());
    if bytes[..magic] != MAGIC[..magic] {
        return false;
    }
    let record = &bytes[magic..];
    if record.len() < FRAME {
        return record.first().is_none_or(|&opcode| opcode == op::HEADER);
    }
    if record[0] != op::HEADER {
        return false;
    }
    let len = u64_at(record, 1);
    let content = &record[FRAME..];
    if content.len() as u64 >= len {
        // The header is all there, so the file failed for another reason.
        return false;
    }
    // The content is two strings, each with a four-byte length in front.
    let mut at = 0u64;
    for lengths_after in [4u64, 0] {
        if at + 4 + lengths_after > len {
            return false;
        }
        if content.len() as u64 - at < 4 {
            return true;
        }
        let string = u64::from(u32_at(content, at as usize));
        if at + 4 + string + lengths_after > len {
            return false;
        }
        at += 4 + string;
        if at > content.len() as u64 {
            return true;
        }
    }
    // Both strings are complete, yet the record claims to be longer.
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn start(profile: &str, library: &str) -> Vec<u8> {
        let mut out = Vec::new();
        Writer::new(
            &mut out,
            WriteOptions::new().profile(profile).library(library),
        )
        .unwrap();
        // Magic and header only.
        let len = MAGIC.len() + FRAME + u64_at(&out, MAGIC.len() + 1) as usize;
        out.truncate(len);
        out
    }

    #[test]
    fn every_cut_of_a_file_start_is_a_torn_start() {
        for (profile, library) in [("", ""), ("ros2", "safe-mcap test"), ("", "x"), ("p", "")] {
            let whole = start(profile, library);
            for cut in 0..whole.len() {
                assert!(
                    torn_start(&whole[..cut]),
                    "{profile:?} {library:?} cut {cut}"
                );
            }
            assert!(!torn_start(&whole), "a complete header is not torn");
        }
    }

    #[test]
    fn other_damage_is_not_a_torn_start() {
        let whole = start("ros2", "lib");
        assert!(!torn_start(b"test-seg"));
        assert!(!torn_start(b"\x89MCAQ"));
        // Something other than a header after the magic.
        let mut other = whole.clone();
        other[MAGIC.len()] = op::CHUNK;
        assert!(!torn_start(&other[..MAGIC.len() + 1]));
        assert!(!torn_start(&other[..whole.len() - 1]));
        // A length field that claims more than the strings add up to, as a
        // flipped bit in a file full of data would.
        let mut long = whole.clone();
        long[MAGIC.len() + 4] = 1;
        long.extend_from_slice(&[0u8; 100]);
        assert!(!torn_start(&long));
        // A string longer than the record that holds it.
        let mut wide = whole.clone();
        wide[MAGIC.len() + FRAME + 2] = 1;
        assert!(!torn_start(&wide[..whole.len() - 1]));
    }
}
