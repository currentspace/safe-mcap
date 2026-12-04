//! Reading selected messages through the chunk index.

use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashSet, VecDeque, binary_heap::PeekMut},
    ops::{Bound, RangeBounds},
    path::Path,
};

use crate::{
    McapError, Result,
    compression::decompress,
    crc32::crc32,
    io::{FileSource, PendingRead, Source},
    reader::ReadOptions,
    records::{
        Attachment, AttachmentIndex, Chunk, FRAME, MESSAGE_FIXED, Message, MessageHeader, Metadata,
        MetadataIndex, Record, frame, op, wire::*,
    },
    summary::Summary,
};

/// The order in which a query returns messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Order {
    /// Ascending `log_time`. Messages with equal times come in file order.
    #[default]
    LogTime,
    /// Descending `log_time`: the exact reverse of [`Order::LogTime`].
    ReverseLogTime,
    /// The order the messages were written in. Cheapest, since chunks never
    /// need to be merged.
    File,
}

/// Selects which messages to read.
#[derive(Debug, Clone)]
pub struct Query {
    topics: Option<HashSet<String>>,
    /// Inclusive bounds on `log_time`; `start > end` selects nothing.
    start: u64,
    end: u64,
    order: Order,
}

impl Default for Query {
    fn default() -> Self {
        Self {
            topics: None,
            start: 0,
            end: u64::MAX,
            order: Order::LogTime,
        }
    }
}

impl Query {
    /// Every message, in ascending `log_time` order.
    pub fn new() -> Self {
        Self::default()
    }

    /// Only messages on these topics.
    pub fn topics<I, T>(mut self, topics: I) -> Self
    where
        I: IntoIterator<Item = T>,
        T: Into<String>,
    {
        self.topics = Some(topics.into_iter().map(Into::into).collect());
        self
    }

    /// Only messages whose `log_time` falls in `range`. Any range syntax
    /// works, so a caller paging through results can continue strictly after
    /// (or before) the last time it saw with an exclusive bound.
    pub fn time_range(mut self, range: impl RangeBounds<u64>) -> Self {
        let start = match range.start_bound() {
            Bound::Included(&t) => Some(t),
            Bound::Excluded(&t) => t.checked_add(1),
            Bound::Unbounded => Some(0),
        };
        let end = match range.end_bound() {
            Bound::Included(&t) => Some(t),
            Bound::Excluded(&t) => t.checked_sub(1),
            Bound::Unbounded => Some(u64::MAX),
        };
        (self.start, self.end) = match (start, end) {
            (Some(s), Some(e)) => (s, e),
            _ => (1, 0),
        };
        self
    }

    /// The order to return messages in.
    pub fn order(mut self, order: Order) -> Self {
        self.order = order;
        self
    }
}

/// Reads messages by time and topic without scanning the whole file.
///
/// Only the chunks a query can match are read, and their reads are kept in
/// flight ahead of the consumer.
pub struct IndexedReader<S: Source> {
    src: S,
    summary: Summary,
    opts: ReadOptions,
}

impl IndexedReader<FileSource> {
    /// Opens the finished file at `path`, using io_uring where available.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::new(FileSource::open(path)?)
    }
}

impl<S: Source> IndexedReader<S> {
    /// Reads the summary of a finished file with default options.
    pub fn new(src: S) -> Result<Self> {
        Self::with_options(src, ReadOptions::default())
    }

    /// Reads the summary of a finished file.
    pub fn with_options(mut src: S, opts: ReadOptions) -> Result<Self> {
        let summary = Summary::read(&mut src, opts.summary_crc)?.ok_or(McapError::NoSummary)?;
        let has_messages = summary
            .statistics
            .as_ref()
            .is_none_or(|s| s.message_count > 0);
        if summary.chunk_indexes.is_empty() && has_messages {
            return Err(McapError::NoSummary);
        }
        Ok(Self { src, summary, opts })
    }

    /// Reads through a summary supplied by the caller instead of one stored
    /// in the file.
    ///
    /// This is how to read a file that is still being written (pass the
    /// writer's view of the chunks already on disk) or one recovered after a
    /// crash (pass [`Recovery::into_summary`](crate::recover::Recovery::into_summary)).
    /// Every chunk the summary lists must be fully written.
    pub fn with_summary(src: S, summary: Summary, opts: ReadOptions) -> Self {
        Self { src, summary, opts }
    }

    /// The file's indexes and definitions.
    pub fn summary(&self) -> &Summary {
        &self.summary
    }

    /// Gives back the source.
    pub fn into_inner(self) -> S {
        self.src
    }

    /// Starts reading the messages `query` selects.
    pub fn messages(&mut self, query: &Query) -> Result<Messages<'_, S>> {
        let rev = query.order == Order::ReverseLogTime;
        let file_order = query.order == Order::File;
        let key = |x: u64| if rev { !x } else { x };

        // A chunk whose index lists its channels can be skipped when none of
        // them is wanted. That is only sound if every listed channel is known.
        let wanted: Option<HashSet<u16>> = query.topics.as_ref().map(|topics| {
            self.summary
                .channels
                .values()
                .filter(|c| topics.contains(&c.topic))
                .map(|c| c.id)
                .collect()
        });
        let mut plan = Vec::new();
        for ci in &self.summary.chunk_indexes {
            if ci.message_start_time > query.end || ci.message_end_time < query.start {
                continue;
            }
            if let Some(wanted) = &wanted {
                let ids = ci.message_index_offsets.keys();
                let all_known = ids.clone().all(|id| self.summary.channels.contains_key(id));
                if !ci.message_index_offsets.is_empty()
                    && all_known
                    && !ids.clone().any(|id| wanted.contains(id))
                {
                    continue;
                }
            }
            let gate = if rev {
                ci.message_end_time
            } else {
                ci.message_start_time
            };
            plan.push(Planned {
                offset: ci.chunk_start_offset,
                length: usize::try_from(ci.chunk_length)
                    .map_err(|_| McapError::TooLarge("chunk"))?,
                gate: key(gate),
            });
        }
        if file_order {
            plan.sort_by_key(|p| p.offset);
        } else {
            plan.sort_by_key(|p| (p.gate, key(p.offset)));
        }

        Ok(Messages {
            rd: self,
            plan,
            submitted: 0,
            loaded: 0,
            pending: VecDeque::new(),
            slots: Vec::new(),
            free: Vec::new(),
            heap: BinaryHeap::new(),
            release: None,
            topics: query.topics.clone(),
            allowed: Vec::new(),
            start: query.start,
            end: query.end,
            rev,
            file_order,
            spare: Vec::new(),
            spare_entries: Vec::new(),
        })
    }

    fn read_record(&mut self, offset: u64, length: u64, opcode: u8) -> Result<Vec<u8>> {
        let len = usize::try_from(length).map_err(|_| McapError::TooLarge("record"))?;
        let raw = self.src.start_read(offset, len, Vec::new()).wait()?;
        if raw.len() != len || len < FRAME {
            return Err(McapError::UnexpectedEof);
        }
        let (found, body_len) = frame(&raw)?;
        if found != opcode || body_len != len - FRAME {
            return Err(McapError::InvalidRecord {
                opcode: found,
                reason: "index entry does not point at the record it describes",
            });
        }
        Ok(raw)
    }

    /// Reads the attachment an index entry points at.
    pub fn attachment(&mut self, index: &AttachmentIndex) -> Result<Attachment<'static>> {
        let raw = self.read_record(index.offset, index.length, op::ATTACHMENT)?;
        match Record::parse(op::ATTACHMENT, &raw[FRAME..])? {
            Record::Attachment(a) => Ok(a.into_owned()),
            _ => unreachable_record(),
        }
    }

    /// Reads the metadata record an index entry points at.
    pub fn metadata(&mut self, index: &MetadataIndex) -> Result<Metadata> {
        let raw = self.read_record(index.offset, index.length, op::METADATA)?;
        match Record::parse(op::METADATA, &raw[FRAME..])? {
            Record::Metadata(m) => Ok(m),
            _ => unreachable_record(),
        }
    }
}

fn unreachable_record<T>() -> Result<T> {
    Err(McapError::InvalidRecord {
        opcode: 0,
        reason: "record parsed as a different kind",
    })
}

struct Planned {
    offset: u64,
    length: usize,
    /// Ordering key of the first message the chunk could yield. The chunk
    /// must be loaded before any message at or past this key is returned.
    gate: u64,
}

/// A loaded chunk with messages still to return.
struct Active {
    data: Vec<u8>,
    /// Where the chunk's records start within `data`.
    base: usize,
    /// `(log_time, offset of the record within the chunk)`, in return order
    /// when read front to back (or back to front for a reverse query).
    entries: Vec<(u64, u64)>,
    taken: usize,
}

/// Ordering key of a chunk's next message, and the chunk's slot.
type Head = (u64, u64, u64, usize);

/// The messages selected by a [`Query`], produced one at a time.
pub struct Messages<'r, S: Source> {
    rd: &'r mut IndexedReader<S>,
    plan: Vec<Planned>,
    submitted: usize,
    loaded: usize,
    pending: VecDeque<PendingRead>,
    slots: Vec<Option<Active>>,
    free: Vec<usize>,
    heap: BinaryHeap<Reverse<Head>>,
    /// Chunk whose last message was just returned; freed on the next call,
    /// once that message is no longer borrowed.
    release: Option<usize>,
    topics: Option<HashSet<String>>,
    /// Per channel id: 0 not yet decided, 1 wanted, 2 not wanted.
    allowed: Vec<u8>,
    start: u64,
    end: u64,
    rev: bool,
    file_order: bool,
    spare: Vec<Vec<u8>>,
    spare_entries: Vec<Vec<(u64, u64)>>,
}

impl<S: Source> Messages<'_, S> {
    fn key(&self, x: u64) -> u64 {
        if self.rev { !x } else { x }
    }

    fn top_up(&mut self) {
        while self.submitted < self.plan.len() && self.pending.len() < self.rd.opts.read_ahead {
            let p = &self.plan[self.submitted];
            let buf = self.spare.pop().unwrap_or_default();
            self.pending
                .push_back(self.rd.src.start_read(p.offset, p.length, buf));
            self.submitted += 1;
        }
    }

    fn wants(&mut self, channel_id: u16) -> bool {
        let Some(topics) = &self.topics else {
            return true;
        };
        let slot = usize::from(channel_id);
        if self.allowed.len() <= slot {
            self.allowed.resize(slot + 1, 0);
        }
        if self.allowed[slot] == 0 {
            match self.rd.summary.channels.get(&channel_id) {
                Some(c) => self.allowed[slot] = if topics.contains(&c.topic) { 1 } else { 2 },
                None => return false,
            }
        }
        self.allowed[slot] == 1
    }

    fn recycle(&mut self, buf: Vec<u8>) {
        if self.spare.len() < self.rd.opts.read_ahead + 2 {
            self.spare.push(buf);
        }
    }

    /// Reads, decompresses and scans the next planned chunk.
    fn load_next(&mut self) -> Result<()> {
        self.top_up();
        let (chunk_offset, length) = (self.plan[self.loaded].offset, self.plan[self.loaded].length);
        self.loaded += 1;
        let Some(read) = self.pending.pop_front() else {
            return Err(McapError::UnexpectedEof);
        };
        let raw = read.wait()?;
        if raw.len() != length || length < FRAME {
            return Err(McapError::UnexpectedEof);
        }
        let (opcode, body_len) = frame(&raw)?;
        if opcode != op::CHUNK || body_len != length - FRAME {
            return Err(McapError::InvalidRecord {
                opcode,
                reason: "chunk index does not point at a chunk record",
            });
        }
        let chunk = Chunk::from_body(&raw[FRAME..])?;
        let expected_crc = chunk.uncompressed_crc;
        let (data, base) = if chunk.compression.is_empty() {
            // Stored chunks are used in place: the records start right
            // after the fixed fields, the compression string and their length.
            if chunk.records.len() as u64 != chunk.uncompressed_size {
                return Err(McapError::Decompression(
                    "stored chunk size does not match its header".into(),
                ));
            }
            (raw, FRAME + 8 + 8 + 8 + 4 + 4 + 8)
        } else {
            let mut data = self.spare.pop().unwrap_or_default();
            decompress(
                chunk.compression,
                chunk.records,
                chunk.uncompressed_size,
                &mut data,
            )?;
            self.recycle(raw);
            (data, 0)
        };
        if self.rd.opts.chunk_crc && expected_crc != 0 {
            let actual = crc32(&data[base..]);
            if actual != expected_crc {
                return Err(McapError::CrcMismatch {
                    what: "chunk",
                    expected: expected_crc,
                    actual,
                });
            }
        }

        let mut entries = self.spare_entries.pop().unwrap_or_default();
        entries.clear();
        let records = &data[base..];
        let mut at = 0usize;
        let mut sorted = true;
        let mut last = 0u64;
        while at < records.len() {
            if records.len() - at < FRAME {
                return Err(McapError::UnexpectedEof);
            }
            let (opcode, len) = frame(&records[at..])?;
            let body_at = at + FRAME;
            let end = body_at.checked_add(len).filter(|&e| e <= records.len());
            let end = end.ok_or(McapError::UnexpectedEof)?;
            let body = &records[body_at..end];
            match opcode {
                op::MESSAGE => {
                    if len < MESSAGE_FIXED {
                        return Err(McapError::InvalidRecord {
                            opcode,
                            reason: "content shorter than its fields",
                        });
                    }
                    let (channel_id, log_time) = (u16_at(body, 0), u64_at(body, 6));
                    if log_time >= self.start && log_time <= self.end && self.wants(channel_id) {
                        sorted &= log_time >= last;
                        last = log_time;
                        entries.push((log_time, at as u64));
                    }
                }
                // Definitions that the summary lacks are picked up here.
                op::SCHEMA | op::CHANNEL => match Record::parse(opcode, body)? {
                    Record::Schema(s) => {
                        self.rd.summary.schemas.entry(s.id).or_insert(s);
                    }
                    Record::Channel(c) => {
                        self.rd.summary.channels.entry(c.id).or_insert(c);
                    }
                    _ => {}
                },
                _ => {}
            }
            at = end;
        }

        if entries.is_empty() {
            self.spare_entries.push(entries);
            self.recycle(data);
        } else {
            if !sorted && !self.file_order {
                entries.sort_by_key(|e| e.0);
            }
            let first = if self.rev {
                entries[entries.len() - 1]
            } else {
                entries[0]
            };
            let active = Active {
                data,
                base,
                entries,
                taken: 0,
            };
            let slot = match self.free.pop() {
                Some(slot) => {
                    self.slots[slot] = Some(active);
                    slot
                }
                None => {
                    self.slots.push(Some(active));
                    self.slots.len() - 1
                }
            };
            self.heap.push(Reverse((
                self.key(first.0),
                self.key(chunk_offset),
                self.key(first.1),
                slot,
            )));
        }
        self.top_up();
        Ok(())
    }

    /// Returns the next message, or `None` when the query is exhausted.
    ///
    /// The message borrows the reader's buffer, so it must be dropped before
    /// the next call. Stopping early is free: dropping this value abandons
    /// whatever was read ahead.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<Message<'_>>> {
        if let Some(slot) = self.release.take() {
            if let Some(done) = self.slots[slot].take() {
                self.free.push(slot);
                self.spare_entries.push(done.entries);
                self.recycle(done.data);
            }
        }

        let (slot, at) = loop {
            // Before returning the smallest loaded message, every chunk that
            // could hold a smaller one has to be loaded too.
            let must_load = self.loaded < self.plan.len()
                && match self.heap.peek() {
                    None => true,
                    Some(Reverse(top)) => !self.file_order && self.plan[self.loaded].gate <= top.0,
                };
            if must_load {
                self.load_next()?;
                continue;
            }
            let rev = self.rev;
            let Some(mut top) = self.heap.peek_mut() else {
                return Ok(None);
            };
            let slot = top.0.3;
            let Some(active) = self.slots[slot].as_mut() else {
                PeekMut::pop(top);
                continue;
            };
            let n = active.entries.len();
            let pick = |i: usize| {
                if rev {
                    active.entries[n - 1 - i]
                } else {
                    active.entries[i]
                }
            };
            let (_, at) = pick(active.taken);
            if active.taken + 1 < n {
                let (time, next_at) = pick(active.taken + 1);
                let k = |x: u64| if rev { !x } else { x };
                top.0.0 = k(time);
                top.0.2 = k(next_at);
            } else {
                PeekMut::pop(top);
                self.release = Some(slot);
            }
            active.taken += 1;
            break (slot, at as usize);
        };

        let Some(active) = self.slots[slot].as_ref() else {
            return Ok(None);
        };
        // The scan in `load_next` already checked this record's framing.
        let record = &active.data[active.base + at..];
        let (_, len) = frame(record)?;
        let body = &record[FRAME..FRAME + len];
        let header = MessageHeader::read(body);
        let channel = self
            .rd
            .summary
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

    /// Calls `f` with each remaining message.
    pub fn for_each(mut self, mut f: impl FnMut(Message<'_>) -> Result<()>) -> Result<()> {
        while let Some(message) = self.next()? {
            f(message)?;
        }
        Ok(())
    }
}
