//! Writing MCAP files.

use std::{collections::BTreeMap, mem, path::Path};

use crate::{
    Compression, McapError, Result,
    crc32::{Crc32, crc32},
    io::{FileSink, Sink},
    records::{
        Attachment, AttachmentIndex, Channel, ChunkIndex, FRAME, Header, MAGIC, MESSAGE_FIXED,
        MessageHeader, Metadata, MetadataIndex, Schema, Statistics, SummaryOffset, op, wire::*,
    },
    recover::Recovery,
};

/// Settings for a [`Writer`].
#[derive(Debug, Clone)]
pub struct WriteOptions {
    compression: Compression,
    chunk_size: u64,
    chunk_messages: u64,
    use_chunks: bool,
    profile: String,
    library: String,
    chunk_crc: bool,
    data_crc: bool,
    summary_crc: bool,
    attachment_crc: bool,
    message_indexes: bool,
    write_buffer: usize,
}

impl Default for WriteOptions {
    fn default() -> Self {
        Self {
            compression: Compression::default(),
            chunk_size: 4 << 20,
            chunk_messages: u64::MAX,
            use_chunks: true,
            profile: String::new(),
            library: concat!("safe-mcap ", env!("CARGO_PKG_VERSION")).to_owned(),
            chunk_crc: true,
            data_crc: true,
            summary_crc: true,
            attachment_crc: true,
            message_indexes: true,
            write_buffer: 1 << 20,
        }
    }
}

impl WriteOptions {
    /// The defaults: 4 MiB chunks, the best compression compiled in, every
    /// checksum and index enabled.
    pub fn new() -> Self {
        Self::default()
    }

    /// How chunks are compressed.
    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    /// Uncompressed size at which a chunk is closed. Larger chunks compress
    /// better; smaller ones let readers skip more precisely.
    ///
    /// A chunk is closed once it reaches this size, and also before a message
    /// or unit that would take it past this size. So chunks stay at or under
    /// the target, except that a single message or unit larger than the
    /// target gets a chunk to itself.
    pub fn chunk_size(mut self, bytes: u64) -> Self {
        self.chunk_size = bytes.max(1);
        self
    }

    /// Number of messages at which a chunk is closed even if it is still
    /// small. Without this, a stream of tiny records could keep one chunk
    /// open, and its index growing, for a very long time.
    pub fn chunk_messages(mut self, count: u64) -> Self {
        self.chunk_messages = count.max(1);
        self
    }

    /// Whether to group messages into chunks at all. Without chunks there is
    /// no compression, no index and no atomic units, so the file can only be
    /// read linearly.
    pub fn use_chunks(mut self, yes: bool) -> Self {
        self.use_chunks = yes;
        self
    }

    /// The profile named in the file header.
    pub fn profile(mut self, profile: impl Into<String>) -> Self {
        self.profile = profile.into();
        self
    }

    /// The library named in the file header.
    pub fn library(mut self, library: impl Into<String>) -> Self {
        self.library = library.into();
        self
    }

    /// Whether each chunk carries a CRC of its uncompressed records.
    pub fn chunk_crc(mut self, yes: bool) -> Self {
        self.chunk_crc = yes;
        self
    }

    /// Whether the file carries a CRC of its whole data section. Turning this
    /// off saves one pass over every byte written.
    pub fn data_crc(mut self, yes: bool) -> Self {
        self.data_crc = yes;
        self
    }

    /// Whether the footer carries a CRC of the summary section.
    pub fn summary_crc(mut self, yes: bool) -> Self {
        self.summary_crc = yes;
        self
    }

    /// Whether attachments carry a CRC.
    pub fn attachment_crc(mut self, yes: bool) -> Self {
        self.attachment_crc = yes;
        self
    }

    /// Whether each chunk is followed by per-channel message indexes.
    pub fn message_indexes(mut self, yes: bool) -> Self {
        self.message_indexes = yes;
        self
    }

    /// How many bytes of finished records to gather before handing them to
    /// the sink. Chunks larger than this are handed over one at a time.
    pub fn write_buffer(mut self, bytes: usize) -> Self {
        self.write_buffer = bytes;
        self
    }
}

#[derive(Default)]
struct ChannelState {
    known: bool,
    count: u64,
    /// `(log_time, offset)` of this channel's messages in the open chunk.
    index: Vec<(u64, u64)>,
}

#[derive(PartialEq, Eq)]
enum State {
    Open,
    Finished,
    Failed,
}

/// Writes an MCAP file to a [`Sink`].
///
/// Register schemas and channels, write messages, then call
/// [`finish`](Self::finish) to write the summary and footer. Dropping the
/// writer finishes it too, but cannot report an error.
///
/// The writer never syncs on its own and never closes a chunk because time
/// has passed: a chunk reaches the sink when it fills, when
/// [`flush`](Self::flush) is called, or at [`finish`](Self::finish).
pub struct Writer<S: Sink> {
    sink: Option<S>,
    opts: WriteOptions,
    state: State,
    /// Finished records not yet handed to the sink.
    out: Vec<u8>,
    /// Bytes already handed to the sink.
    flushed: u64,
    data_crc: Crc32,
    /// Uncompressed records of the open chunk.
    chunk: Vec<u8>,
    chunk_start: u64,
    chunk_end: u64,
    chunk_messages: u64,
    /// Set while a unit is being written, so the chunk is not closed inside it.
    in_unit: bool,
    /// Channels with entries in the open chunk's message index.
    touched: Vec<u16>,
    /// Indexed by channel id.
    channel_state: Vec<ChannelState>,
    schemas: Vec<Schema>,
    channels: Vec<Channel>,
    chunk_indexes: Vec<ChunkIndex>,
    attachment_indexes: Vec<AttachmentIndex>,
    metadata_indexes: Vec<MetadataIndex>,
    stats: Statistics,
}

impl Writer<FileSink> {
    /// Creates or truncates the file at `path` and starts writing to it,
    /// using io_uring where available.
    pub fn create(path: impl AsRef<Path>, opts: WriteOptions) -> Result<Self> {
        Self::new(FileSink::create(path)?, opts)
    }
}

impl<S: Sink> Writer<S> {
    /// Starts a file on `sink`.
    pub fn new(sink: S, opts: WriteOptions) -> Result<Self> {
        let mut out = Vec::with_capacity(opts.write_buffer.min(64 << 20));
        out.extend_from_slice(&MAGIC);
        Header {
            profile: opts.profile.clone(),
            library: opts.library.clone(),
        }
        .encode(&mut out)?;
        Ok(Self::with_state(sink, opts, out))
    }

    fn with_state(sink: S, opts: WriteOptions, out: Vec<u8>) -> Self {
        Self {
            sink: Some(sink),
            opts,
            state: State::Open,
            out,
            flushed: 0,
            data_crc: Crc32::new(),
            chunk: Vec::new(),
            chunk_start: u64::MAX,
            chunk_end: 0,
            chunk_messages: 0,
            in_unit: false,
            touched: Vec::new(),
            channel_state: Vec::new(),
            schemas: Vec::new(),
            channels: Vec::new(),
            chunk_indexes: Vec::new(),
            attachment_indexes: Vec::new(),
            metadata_indexes: Vec::new(),
            stats: Statistics {
                message_start_time: u64::MAX,
                ..Statistics::default()
            },
        }
    }

    /// Continues a file that [`recover`](crate::recover::recover) has
    /// examined: one cut short by a crash, or a finished one to add to.
    ///
    /// `sink` must append at [`Recovery::valid_len`], with anything after
    /// that already cut off; [`FileSink::append`] does both. Schemas and
    /// channels keep their ids, and the summary written at the end covers
    /// the old messages as well as the new ones.
    pub fn resume(sink: S, recovery: Recovery, opts: WriteOptions) -> Result<Self> {
        let mut w = Self::with_state(sink, opts, Vec::new());
        w.flushed = recovery.valid_len;
        w.data_crc = recovery.data_crc;
        for channel in recovery.summary.channels.values() {
            let slot = usize::from(channel.id);
            if w.channel_state.len() <= slot {
                w.channel_state.resize_with(slot + 1, ChannelState::default);
            }
            w.channel_state[slot].known = true;
        }
        w.schemas = recovery.summary.schemas.into_values().collect();
        w.channels = recovery.summary.channels.into_values().collect();
        w.chunk_indexes = recovery.summary.chunk_indexes;
        w.attachment_indexes = recovery.summary.attachment_indexes;
        w.metadata_indexes = recovery.summary.metadata_indexes;
        let stats = recovery.summary.statistics.unwrap_or_default();
        for (&id, &count) in &stats.channel_message_counts {
            if let Some(state) = w.channel_state.get_mut(usize::from(id)) {
                state.count = count;
            }
        }
        if stats.message_count == 0 {
            w.stats.message_start_time = u64::MAX;
        } else {
            w.stats.message_start_time = stats.message_start_time;
        }
        w.stats.message_count = stats.message_count;
        w.stats.message_end_time = stats.message_end_time;
        w.stats.attachment_count = stats.attachment_count;
        w.stats.metadata_count = stats.metadata_count;
        w.stats.chunk_count = stats.chunk_count;

        // The crash may have cut off the last chunk's message indexes. They
        // were rebuilt from the chunk itself and are written back here.
        if w.opts.message_indexes && !recovery.pending_index.is_empty() {
            if let Some(last) = w.chunk_indexes.len().checked_sub(1) {
                let start = w.position();
                let mut offsets = BTreeMap::new();
                for index in &recovery.pending_index {
                    offsets.insert(index.channel_id, w.position());
                    write_message_index(&mut w.out, index.channel_id, &index.records)?;
                }
                w.chunk_indexes[last].message_index_length = w.position() - start;
                w.chunk_indexes[last].message_index_offsets = offsets;
            }
        }
        Ok(w)
    }

    fn check_open(&self) -> Result<()> {
        if self.state == State::Open {
            Ok(())
        } else {
            Err(McapError::WriterClosed)
        }
    }

    /// File offset the next record written outside a chunk will have.
    pub fn position(&self) -> u64 {
        self.flushed + self.out.len() as u64
    }

    /// File offset up to which the sink has confirmed the bytes written.
    /// Everything before it can be read back from the file. Never waits.
    pub fn written_len(&mut self) -> Result<u64> {
        let sink = self.sink.as_mut().ok_or(McapError::WriterClosed)?;
        match sink.pending() {
            Ok(pending) => Ok(self.flushed - pending.min(self.flushed)),
            Err(e) => {
                self.state = State::Failed;
                Err(e.into())
            }
        }
    }

    /// Index entries for the chunks closed so far, in file order. A chunk
    /// can be read back once [`written_len`](Self::written_len) has passed
    /// the end of it and of its message indexes.
    pub fn chunk_indexes(&self) -> &[ChunkIndex] {
        &self.chunk_indexes
    }

    /// The schemas registered so far.
    pub fn schemas(&self) -> &[Schema] {
        &self.schemas
    }

    /// The channels registered so far.
    pub fn channels(&self) -> &[Channel] {
        &self.channels
    }

    /// Uncompressed bytes waiting in the open chunk.
    pub fn open_chunk_len(&self) -> usize {
        self.chunk.len()
    }

    /// Where schema, channel and message records go.
    fn records(&mut self) -> &mut Vec<u8> {
        if self.opts.use_chunks {
            &mut self.chunk
        } else {
            &mut self.out
        }
    }

    /// Registers a schema and returns its id. Registering the same schema
    /// again returns the id it already has.
    pub fn add_schema(&mut self, name: &str, encoding: &str, data: &[u8]) -> Result<u16> {
        self.check_open()?;
        if let Some(s) = self
            .schemas
            .iter()
            .find(|s| s.name == name && s.encoding == encoding && s.data == data)
        {
            return Ok(s.id);
        }
        let next = self
            .schemas
            .iter()
            .map(|s| u32::from(s.id))
            .max()
            .unwrap_or(0)
            + 1;
        let id = u16::try_from(next).map_err(|_| McapError::IdsExhausted("schema"))?;
        let schema = Schema {
            id,
            name: name.to_owned(),
            encoding: encoding.to_owned(),
            data: data.to_vec(),
        };
        schema.encode(self.records())?;
        self.schemas.push(schema);
        self.after_record()?;
        Ok(id)
    }

    /// Registers a channel and returns its id. `schema_id` is an id from
    /// [`add_schema`](Self::add_schema), or 0 for a channel without a schema.
    /// Registering the same channel again returns the id it already has.
    pub fn add_channel(
        &mut self,
        schema_id: u16,
        topic: &str,
        message_encoding: &str,
        metadata: &BTreeMap<String, String>,
    ) -> Result<u16> {
        self.check_open()?;
        if schema_id != 0 && !self.schemas.iter().any(|s| s.id == schema_id) {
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
        let next = self
            .channels
            .iter()
            .map(|c| u32::from(c.id) + 1)
            .max()
            .unwrap_or(0);
        let id = u16::try_from(next).map_err(|_| McapError::IdsExhausted("channel"))?;
        let channel = Channel {
            id,
            schema_id,
            topic: topic.to_owned(),
            message_encoding: message_encoding.to_owned(),
            metadata: metadata.clone(),
        };
        channel.encode(self.records())?;
        self.channels.push(channel);
        if self.channel_state.len() <= usize::from(id) {
            self.channel_state
                .resize_with(usize::from(id) + 1, ChannelState::default);
        }
        self.channel_state[usize::from(id)].known = true;
        self.after_record()?;
        Ok(id)
    }

    fn check_channel(&self, id: u16) -> Result<()> {
        match self.channel_state.get(usize::from(id)) {
            Some(state) if state.known => Ok(()),
            _ => Err(McapError::UnknownChannel(id)),
        }
    }

    /// Writes one message on a channel from [`add_channel`](Self::add_channel).
    pub fn write_message(&mut self, header: &MessageHeader, data: &[u8]) -> Result<()> {
        self.check_open()?;
        self.check_channel(header.channel_id)?;
        self.make_room(FRAME + MESSAGE_FIXED + data.len())?;
        self.push_message(header, data);
        self.after_record()
    }

    /// Writes several messages as one unit: they all land in the same chunk,
    /// so after a crash a reader finds either all of them or none.
    ///
    /// This is how to keep a group of records and the bookkeeping that
    /// describes them, such as a replication cursor, from ever disagreeing.
    /// A unit larger than the chunk size gets a chunk to itself. Nothing is
    /// written if any message names an unknown channel.
    pub fn write_unit(&mut self, messages: &[(MessageHeader, &[u8])]) -> Result<()> {
        self.check_open()?;
        let mut total = 0usize;
        for (header, data) in messages {
            self.check_channel(header.channel_id)?;
            total += FRAME + MESSAGE_FIXED + data.len();
        }
        self.make_room(total)?;
        self.in_unit = true;
        for (header, data) in messages {
            self.push_message(header, data);
        }
        self.in_unit = false;
        self.after_record()
    }

    /// Whether `messages` more messages totalling `payload_bytes` fit in
    /// the open chunk. When they do not, the next write closes the chunk
    /// first; an empty chunk always has room.
    pub fn chunk_has_room(&self, payload_bytes: usize, messages: usize) -> bool {
        let incoming = payload_bytes + messages * (FRAME + MESSAGE_FIXED);
        !(self.opts.use_chunks
            && self.chunk_messages > 0
            && (self.chunk.len() + incoming) as u64 > self.opts.chunk_size)
    }

    /// Closes the open chunk now, however small, and queues it for the sink.
    /// Unlike [`flush`](Self::flush) this neither hands over other buffered
    /// records nor waits for anything to be written.
    pub fn close_chunk(&mut self) -> Result<()> {
        self.check_open()?;
        self.end_chunk()
    }

    /// Closes the open chunk if `incoming` more bytes would take it past the
    /// target size.
    fn make_room(&mut self, incoming: usize) -> Result<()> {
        if self.opts.use_chunks
            && self.chunk_messages > 0
            && (self.chunk.len() + incoming) as u64 > self.opts.chunk_size
        {
            self.end_chunk()?;
        }
        Ok(())
    }

    /// Appends a message whose channel has been checked. Cannot fail, which
    /// is what lets a unit be all-or-nothing.
    fn push_message(&mut self, header: &MessageHeader, data: &[u8]) {
        let state = &mut self.channel_state[usize::from(header.channel_id)];
        state.count += 1;
        self.stats.message_count += 1;
        self.stats.message_start_time = self.stats.message_start_time.min(header.log_time);
        self.stats.message_end_time = self.stats.message_end_time.max(header.log_time);

        let b = if self.opts.use_chunks {
            &mut self.chunk
        } else {
            &mut self.out
        };
        let at = b.len() as u64;
        b.reserve(FRAME + MESSAGE_FIXED + data.len());
        b.push(op::MESSAGE);
        put_u64(b, (MESSAGE_FIXED + data.len()) as u64);
        put_u16(b, header.channel_id);
        put_u32(b, header.sequence);
        put_u64(b, header.log_time);
        put_u64(b, header.publish_time);
        b.extend_from_slice(data);

        if self.opts.use_chunks {
            if self.opts.message_indexes {
                if state.index.is_empty() {
                    self.touched.push(header.channel_id);
                }
                state.index.push((header.log_time, at));
            }
            self.chunk_start = self.chunk_start.min(header.log_time);
            self.chunk_end = self.chunk_end.max(header.log_time);
            self.chunk_messages += 1;
        }
    }

    /// Embeds an attachment.
    pub fn attach(&mut self, attachment: &Attachment<'_>) -> Result<()> {
        self.check_open()?;
        let offset = self.position();
        attachment.encode(&mut self.out, self.opts.attachment_crc)?;
        self.attachment_indexes.push(AttachmentIndex {
            offset,
            length: self.position() - offset,
            log_time: attachment.log_time,
            create_time: attachment.create_time,
            data_size: attachment.data.len() as u64,
            name: attachment.name.to_string(),
            media_type: attachment.media_type.to_string(),
        });
        self.stats.attachment_count += 1;
        self.flush_if_full()
    }

    /// Writes a metadata record.
    pub fn write_metadata(&mut self, metadata: &Metadata) -> Result<()> {
        self.check_open()?;
        let offset = self.position();
        metadata.encode(&mut self.out)?;
        self.metadata_indexes.push(MetadataIndex {
            offset,
            length: self.position() - offset,
            name: metadata.name.clone(),
        });
        self.stats.metadata_count += 1;
        self.flush_if_full()
    }

    /// Closes the open chunk, however small, hands everything buffered to
    /// the sink and waits for it to be written, so that a reader of the file
    /// can see every message written so far. Does not sync.
    pub fn flush(&mut self) -> Result<()> {
        self.check_open()?;
        self.end_chunk()?;
        self.hand_off()?;
        self.sink_op(|sink| sink.flush())
    }

    /// Durability barrier: waits until everything handed to the sink so far
    /// is on stable storage. Works before or after [`finish`](Self::finish).
    ///
    /// This is the only way this writer ever syncs. It does not close the
    /// open chunk; call [`flush`](Self::flush) or [`finish`](Self::finish)
    /// first if that chunk must be covered.
    pub fn sync(&mut self) -> Result<()> {
        match self.state {
            State::Failed => return Err(McapError::WriterClosed),
            State::Open => self.hand_off()?,
            State::Finished => {}
        }
        self.sink_op(|sink| sink.sync())
    }

    fn sink_op(&mut self, f: impl FnOnce(&mut S) -> std::io::Result<()>) -> Result<()> {
        let sink = self.sink.as_mut().ok_or(McapError::WriterClosed)?;
        f(sink).map_err(|e| {
            self.state = State::Failed;
            e.into()
        })
    }

    fn after_record(&mut self) -> Result<()> {
        if self.in_unit {
            Ok(())
        } else if self.opts.use_chunks {
            if self.chunk.len() as u64 >= self.opts.chunk_size
                || self.chunk_messages >= self.opts.chunk_messages
            {
                self.end_chunk()?;
            }
            Ok(())
        } else {
            self.flush_if_full()
        }
    }

    fn flush_if_full(&mut self) -> Result<()> {
        if self.out.len() >= self.opts.write_buffer {
            self.hand_off()
        } else {
            Ok(())
        }
    }

    /// Compresses the open chunk into `out`, followed by its message indexes.
    fn end_chunk(&mut self) -> Result<()> {
        if self.chunk.is_empty() {
            return Ok(());
        }
        let (first, last) = if self.chunk_messages == 0 {
            (0, 0)
        } else {
            (self.chunk_start, self.chunk_end)
        };
        let uncompressed_size = self.chunk.len() as u64;
        let crc = if self.opts.chunk_crc {
            crc32(&self.chunk)
        } else {
            0
        };
        let compression = self.opts.compression;

        let chunk_start_offset = self.position();
        let out = &mut self.out;
        let record = begin(out, op::CHUNK);
        put_u64(out, first);
        put_u64(out, last);
        put_u64(out, uncompressed_size);
        put_u32(out, crc);
        put_str(out, compression.name())?;
        let size_at = out.len();
        put_u64(out, 0);
        compression.compress(&self.chunk, out)?;
        let compressed_size = (out.len() - size_at - 8) as u64;
        out[size_at..size_at + 8].copy_from_slice(&compressed_size.to_le_bytes());
        end(out, record);
        let chunk_length = self.flushed + out.len() as u64 - chunk_start_offset;

        let index_start = self.flushed + out.len() as u64;
        let mut message_index_offsets = BTreeMap::new();
        self.touched.sort_unstable();
        for &id in &self.touched {
            let index = &mut self.channel_state[usize::from(id)].index;
            message_index_offsets.insert(id, self.flushed + out.len() as u64);
            write_message_index(out, id, index)?;
            index.clear();
        }
        self.touched.clear();
        let message_index_length = self.flushed + out.len() as u64 - index_start;

        self.chunk_indexes.push(ChunkIndex {
            message_start_time: first,
            message_end_time: last,
            chunk_start_offset,
            chunk_length,
            message_index_offsets,
            message_index_length,
            compression: compression.name().to_owned(),
            compressed_size,
            uncompressed_size,
        });
        self.stats.chunk_count += 1;
        self.chunk.clear();
        self.chunk_start = u64::MAX;
        self.chunk_end = 0;
        self.chunk_messages = 0;
        self.flush_if_full()
    }

    /// Gives `out` to the sink and takes back a buffer to refill.
    fn hand_off(&mut self) -> Result<()> {
        if self.out.is_empty() {
            return Ok(());
        }
        if self.opts.data_crc {
            self.data_crc.update(&self.out);
        }
        self.flushed += self.out.len() as u64;
        let sink = self.sink.as_mut().ok_or(McapError::WriterClosed)?;
        match sink.write(mem::take(&mut self.out)) {
            Ok(mut recycled) => {
                recycled.clear();
                self.out = recycled;
                Ok(())
            }
            Err(e) => {
                self.state = State::Failed;
                Err(e.into())
            }
        }
    }

    /// Closes the open chunk, writes the summary and footer, and waits for
    /// the sink to write everything. Does not sync; call
    /// [`sync`](Self::sync) afterwards for a durability barrier. Calling
    /// `finish` again does nothing.
    pub fn finish(&mut self) -> Result<()> {
        match self.state {
            State::Finished => return Ok(()),
            State::Failed => return Err(McapError::WriterClosed),
            State::Open => {}
        }
        let result = self.write_tail();
        self.state = if result.is_ok() {
            State::Finished
        } else {
            State::Failed
        };
        result
    }

    fn write_tail(&mut self) -> Result<()> {
        self.end_chunk()?;
        // Everything before the DataEnd record is the data section, so once
        // it is handed off the running CRC covers exactly that.
        self.hand_off()?;
        let data_crc = if self.opts.data_crc {
            self.data_crc.finalize()
        } else {
            0
        };
        let record = begin(&mut self.out, op::DATA_END);
        put_u32(&mut self.out, data_crc);
        end(&mut self.out, record);

        let summary_start = self.position();
        let summary_at = self.out.len();
        let mut groups = Vec::new();

        let mut stats = mem::take(&mut self.stats);
        stats.schema_count = self.schemas.len() as u16;
        stats.channel_count = self.channels.len() as u32;
        if stats.message_count == 0 {
            stats.message_start_time = 0;
        }
        self.schemas.sort_by_key(|s| s.id);
        self.channels.sort_by_key(|c| c.id);
        stats.channel_message_counts = self
            .channels
            .iter()
            .map(|c| (c.id, self.channel_state[usize::from(c.id)].count))
            .collect();

        let flushed = self.flushed;
        let out = &mut self.out;
        let mut group =
            |opcode: u8, out: &mut Vec<u8>, write: &mut dyn FnMut(&mut Vec<u8>) -> Result<()>| {
                let at = out.len();
                write(out)?;
                if out.len() > at {
                    groups.push(SummaryOffset {
                        group_opcode: opcode,
                        group_start: flushed + at as u64,
                        group_length: (out.len() - at) as u64,
                    });
                }
                Result::Ok(())
            };
        group(op::SCHEMA, out, &mut |o| {
            self.schemas.iter().try_for_each(|s| s.encode(o))
        })?;
        group(op::CHANNEL, out, &mut |o| {
            self.channels.iter().try_for_each(|c| c.encode(o))
        })?;
        group(op::STATISTICS, out, &mut |o| stats.encode(o))?;
        group(op::CHUNK_INDEX, out, &mut |o| {
            self.chunk_indexes.iter().try_for_each(|c| c.encode(o))
        })?;
        group(op::ATTACHMENT_INDEX, out, &mut |o| {
            self.attachment_indexes.iter().try_for_each(|a| a.encode(o))
        })?;
        group(op::METADATA_INDEX, out, &mut |o| {
            self.metadata_indexes.iter().try_for_each(|m| m.encode(o))
        })?;

        let summary_offset_start = flushed + out.len() as u64;
        for g in &groups {
            g.encode(out);
        }

        out.push(op::FOOTER);
        put_u64(out, 20);
        put_u64(out, summary_start);
        put_u64(out, summary_offset_start);
        let summary_crc = if self.opts.summary_crc {
            crc32(&out[summary_at..])
        } else {
            0
        };
        put_u32(out, summary_crc);
        out.extend_from_slice(&MAGIC);

        // The data CRC is already final; nothing past this point feeds it.
        self.opts.data_crc = false;
        self.hand_off()?;
        self.sink_op(|sink| sink.flush())
    }

    /// Waits until the sink has written everything handed to it so far,
    /// without closing the open chunk and without syncing.
    pub fn wait_written(&mut self) -> Result<()> {
        if self.state == State::Failed {
            return Err(McapError::WriterClosed);
        }
        self.sink_op(|sink| sink.flush())
    }

    /// Finishes the file and returns the sink.
    pub fn into_inner(mut self) -> Result<S> {
        self.take_sink()
    }

    /// Finishes the file and takes the sink out, leaving the writer closed.
    pub fn take_sink(&mut self) -> Result<S> {
        self.finish()?;
        self.sink.take().ok_or(McapError::WriterClosed)
    }
}

fn write_message_index(out: &mut Vec<u8>, channel_id: u16, entries: &[(u64, u64)]) -> Result<()> {
    let record = begin(out, op::MESSAGE_INDEX);
    put_u16(out, channel_id);
    let bytes =
        u32::try_from(entries.len() * 16).map_err(|_| McapError::TooLarge("message index"))?;
    put_u32(out, bytes);
    for &(log_time, offset) in entries {
        put_u64(out, log_time);
        put_u64(out, offset);
    }
    end(out, record);
    Ok(())
}

impl<S: Sink> Drop for Writer<S> {
    fn drop(&mut self) {
        if self.sink.is_some() {
            let _ = self.finish();
        }
    }
}
