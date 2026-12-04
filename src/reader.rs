//! Reading a file front to back.

use std::{collections::BTreeMap, ops::Range, path::Path};

use crate::{
    McapError, Result,
    compression::decompress,
    crc32::{Crc32, crc32},
    io::{FileSource, Source},
    records::{
        Channel, Chunk, FRAME, Header, MAGIC, MESSAGE_FIXED, Message, MessageHeader, Record,
        Schema, frame, op, wire::u32_at,
    },
    scan::Scanner,
};

/// Settings shared by the readers.
#[derive(Debug, Clone)]
pub struct ReadOptions {
    pub(crate) chunk_crc: bool,
    pub(crate) data_crc: bool,
    pub(crate) summary_crc: bool,
    pub(crate) block_size: usize,
    pub(crate) read_ahead: usize,
}

impl Default for ReadOptions {
    fn default() -> Self {
        Self {
            chunk_crc: true,
            data_crc: false,
            summary_crc: true,
            block_size: 1 << 20,
            read_ahead: 4,
        }
    }
}

impl ReadOptions {
    /// The defaults: chunk and summary checksums verified, 1 MiB blocks,
    /// four reads kept in flight.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether to verify each chunk's CRC after decompressing it.
    pub fn chunk_crc(mut self, yes: bool) -> Self {
        self.chunk_crc = yes;
        self
    }

    /// Whether a linear read verifies the CRC of the whole data section.
    /// Off by default because it costs a pass over every byte of the file.
    pub fn data_crc(mut self, yes: bool) -> Self {
        self.data_crc = yes;
        self
    }

    /// Whether to verify the summary section's CRC.
    pub fn summary_crc(mut self, yes: bool) -> Self {
        self.summary_crc = yes;
        self
    }

    /// Size of each read a linear scan issues.
    pub fn block_size(mut self, bytes: usize) -> Self {
        self.block_size = bytes;
        self
    }

    /// How many reads to keep in flight ahead of the consumer: blocks for a
    /// linear scan, chunks for an indexed one. With a backend that performs
    /// reads concurrently this is the I/O queue depth.
    pub fn read_ahead(mut self, count: usize) -> Self {
        self.read_ahead = count.max(1);
        self
    }
}

#[derive(PartialEq, Eq)]
enum Stage {
    Start,
    Data,
    Done,
}

/// Where the most recently produced record lives.
#[derive(Clone)]
enum Place {
    Window(Range<usize>),
    Chunk(Range<usize>),
}

/// Reads every record of a file in the order it was written, expanding
/// chunks along the way. Needs no summary, so it also works on streams and
/// on files that were never finished.
pub struct LinearReader<S: Source> {
    scan: Scanner<S>,
    opts: ReadOptions,
    stage: Stage,
    chunk: Vec<u8>,
    chunk_pos: usize,
    in_chunk: bool,
    data_crc: Option<Crc32>,
    header: Option<Header>,
    schemas: BTreeMap<u16, Schema>,
    channels: BTreeMap<u16, Channel>,
}

impl LinearReader<FileSource> {
    /// Opens the file at `path`, using io_uring where available.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self::new(FileSource::open(path)?))
    }
}

impl<S: Source> LinearReader<S> {
    /// Reads from `src` with default options.
    pub fn new(src: S) -> Self {
        Self::with_options(src, ReadOptions::default())
    }

    /// Reads from `src`.
    pub fn with_options(src: S, opts: ReadOptions) -> Self {
        Self {
            scan: Scanner::new(src, opts.block_size, opts.read_ahead),
            data_crc: opts.data_crc.then(Crc32::new),
            opts,
            stage: Stage::Start,
            chunk: Vec::new(),
            chunk_pos: 0,
            in_chunk: false,
            header: None,
            schemas: BTreeMap::new(),
            channels: BTreeMap::new(),
        }
    }

    /// The file header, once it has been read.
    pub fn header(&self) -> Option<&Header> {
        self.header.as_ref()
    }

    /// Channels seen so far, by id.
    pub fn channels(&self) -> &BTreeMap<u16, Channel> {
        &self.channels
    }

    /// Schemas seen so far, by id.
    pub fn schemas(&self) -> &BTreeMap<u16, Schema> {
        &self.schemas
    }

    fn bytes(&self, place: &Place) -> &[u8] {
        match place {
            Place::Window(r) => self.scan.slice(r.clone()),
            Place::Chunk(r) => &self.chunk[r.clone()],
        }
    }

    /// Consumes `n` buffered bytes of the data section.
    fn take(&mut self, n: usize) -> Range<usize> {
        let range = self.scan.take(n);
        if let Some(crc) = &mut self.data_crc {
            crc.update(self.scan.slice(range.clone()));
        }
        range
    }

    fn register(&mut self, opcode: u8, place: &Place) -> Result<()> {
        match Record::parse(opcode, self.bytes(place))? {
            Record::Schema(s) => {
                self.schemas.entry(s.id).or_insert(s);
            }
            Record::Channel(c) => {
                self.channels.entry(c.id).or_insert(c);
            }
            Record::Header(h) => self.header = Some(h),
            _ => {}
        }
        Ok(())
    }

    /// Moves to the next record, descending into chunks, and reports its
    /// opcode and where its content is.
    fn advance(&mut self) -> Result<Option<(u8, Place)>> {
        loop {
            if self.in_chunk {
                let rest = &self.chunk[self.chunk_pos..];
                if rest.is_empty() {
                    self.in_chunk = false;
                    continue;
                }
                if rest.len() < FRAME {
                    return Err(McapError::UnexpectedEof);
                }
                let (opcode, len) = frame(rest)?;
                let start = self.chunk_pos + FRAME;
                let end = start.checked_add(len).filter(|&e| e <= self.chunk.len());
                let end = end.ok_or(McapError::UnexpectedEof)?;
                self.chunk_pos = end;
                let place = Place::Chunk(start..end);
                if matches!(opcode, op::SCHEMA | op::CHANNEL) {
                    self.register(opcode, &place)?;
                }
                return Ok(Some((opcode, place)));
            }

            match self.stage {
                Stage::Done => return Ok(None),
                Stage::Start => {
                    if !self.scan.fill(MAGIC.len())? {
                        return Err(McapError::UnexpectedEof);
                    }
                    if self.scan.buffered()[..MAGIC.len()] != MAGIC {
                        return Err(McapError::BadMagic);
                    }
                    self.take(MAGIC.len());
                    self.stage = Stage::Data;
                }
                Stage::Data => {}
            }

            if !self.scan.fill(FRAME)? {
                return Err(McapError::UnexpectedEof);
            }
            let (opcode, len) = frame(self.scan.buffered())?;
            let total = FRAME
                .checked_add(len)
                .ok_or(McapError::TooLarge("record"))?;
            if !self.scan.fill(total)? {
                return Err(McapError::UnexpectedEof);
            }

            if opcode == op::DATA_END {
                // The data section CRC covers everything before this record.
                if let Some(crc) = self.data_crc.take() {
                    let body = &self.scan.buffered()[FRAME..total];
                    let expected = if body.len() >= 4 { u32_at(body, 0) } else { 0 };
                    let actual = crc.finalize();
                    if expected != 0 && expected != actual {
                        return Err(McapError::CrcMismatch {
                            what: "data section",
                            expected,
                            actual,
                        });
                    }
                }
            }
            let whole = self.take(total);
            let place = Place::Window(whole.start + FRAME..whole.end);

            match opcode {
                op::CHUNK => {
                    let chunk = Chunk::from_body(self.scan.slice(whole.start + FRAME..whole.end))?;
                    decompress(
                        chunk.compression,
                        chunk.records,
                        chunk.uncompressed_size,
                        &mut self.chunk,
                    )?;
                    if self.opts.chunk_crc && chunk.uncompressed_crc != 0 {
                        let actual = crc32(&self.chunk);
                        if actual != chunk.uncompressed_crc {
                            return Err(McapError::CrcMismatch {
                                what: "chunk",
                                expected: chunk.uncompressed_crc,
                                actual,
                            });
                        }
                    }
                    self.chunk_pos = 0;
                    self.in_chunk = true;
                    continue;
                }
                op::FOOTER => {
                    if !self.scan.fill(MAGIC.len())? {
                        return Err(McapError::UnexpectedEof);
                    }
                    if self.scan.buffered()[..MAGIC.len()] != MAGIC {
                        return Err(McapError::BadMagic);
                    }
                    // The window is not refilled again, so `place` stays valid.
                    self.stage = Stage::Done;
                }
                op::HEADER | op::SCHEMA | op::CHANNEL => self.register(opcode, &place)?,
                _ => {}
            }
            return Ok(Some((opcode, place)));
        }
    }

    /// Returns the next record of any kind, or `None` after the footer.
    /// Chunks are expanded: their contents are returned, not the chunk itself.
    pub fn next_record(&mut self) -> Result<Option<Record<'_>>> {
        match self.advance()? {
            Some((opcode, place)) => Record::parse(opcode, self.bytes(&place)).map(Some),
            None => Ok(None),
        }
    }

    /// Returns the next message, skipping every other kind of record, or
    /// `None` at the end of the file.
    ///
    /// The message borrows the reader's buffer, so it must be dropped before
    /// the next call.
    pub fn next_message(&mut self) -> Result<Option<Message<'_>>> {
        let place = loop {
            match self.advance()? {
                Some((op::MESSAGE, place)) => break place,
                Some(_) => {}
                None => return Ok(None),
            }
        };
        let body = self.bytes(&place);
        if body.len() < MESSAGE_FIXED {
            return Err(McapError::InvalidRecord {
                opcode: op::MESSAGE,
                reason: "content shorter than its fields",
            });
        }
        let header = MessageHeader::read(body);
        let channel = self
            .channels
            .get(&header.channel_id)
            .ok_or(McapError::UnknownChannel(header.channel_id))?;
        Ok(Some(Message {
            channel,
            sequence: header.sequence,
            log_time: header.log_time,
            publish_time: header.publish_time,
            data: &body[MESSAGE_FIXED..],
        }))
    }
}
