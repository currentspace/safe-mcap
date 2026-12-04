//! MCAP record types and their wire encoding.
//!
//! Every record is framed as `opcode: u8`, `length: u64`, then `length` bytes
//! of content. All integers are little-endian. Strings carry a `u32` byte
//! length; maps and arrays carry a `u32` byte length for the whole collection.

use std::{borrow::Cow, collections::BTreeMap};

use crate::{McapError, Result, crc32::crc32};

/// The eight bytes that open and close every MCAP file.
pub const MAGIC: [u8; 8] = *b"\x89MCAP0\r\n";

/// Record opcodes.
pub mod op {
    #![allow(missing_docs)]
    pub const HEADER: u8 = 0x01;
    pub const FOOTER: u8 = 0x02;
    pub const SCHEMA: u8 = 0x03;
    pub const CHANNEL: u8 = 0x04;
    pub const MESSAGE: u8 = 0x05;
    pub const CHUNK: u8 = 0x06;
    pub const MESSAGE_INDEX: u8 = 0x07;
    pub const CHUNK_INDEX: u8 = 0x08;
    pub const ATTACHMENT: u8 = 0x09;
    pub const ATTACHMENT_INDEX: u8 = 0x0A;
    pub const STATISTICS: u8 = 0x0B;
    pub const METADATA: u8 = 0x0C;
    pub const METADATA_INDEX: u8 = 0x0D;
    pub const SUMMARY_OFFSET: u8 = 0x0E;
    pub const DATA_END: u8 = 0x0F;
}

/// Bytes of framing before a record's content: opcode plus length.
pub(crate) const FRAME: usize = 9;
/// Bytes of fixed fields at the start of a message record's content.
pub(crate) const MESSAGE_FIXED: usize = 22;
/// A footer record followed by the closing magic.
pub(crate) const TAIL: usize = FRAME + 20 + MAGIC.len();

pub(crate) mod wire {
    use super::*;

    pub fn put_u16(b: &mut Vec<u8>, v: u16) {
        b.extend_from_slice(&v.to_le_bytes());
    }
    pub fn put_u32(b: &mut Vec<u8>, v: u32) {
        b.extend_from_slice(&v.to_le_bytes());
    }
    pub fn put_u64(b: &mut Vec<u8>, v: u64) {
        b.extend_from_slice(&v.to_le_bytes());
    }
    pub fn put_str(b: &mut Vec<u8>, s: &str) -> Result<()> {
        let n = u32::try_from(s.len()).map_err(|_| McapError::TooLarge("string"))?;
        put_u32(b, n);
        b.extend_from_slice(s.as_bytes());
        Ok(())
    }

    /// Reserves a `u32` length prefix and returns where it is.
    pub fn begin_u32(b: &mut Vec<u8>) -> usize {
        let at = b.len();
        put_u32(b, 0);
        at
    }
    /// Fills in the prefix reserved by [`begin_u32`] with the bytes written since.
    pub fn end_u32(b: &mut [u8], at: usize, what: &'static str) -> Result<()> {
        let n = u32::try_from(b.len() - at - 4).map_err(|_| McapError::TooLarge(what))?;
        b[at..at + 4].copy_from_slice(&n.to_le_bytes());
        Ok(())
    }

    pub fn put_map(b: &mut Vec<u8>, m: &BTreeMap<String, String>) -> Result<()> {
        let at = begin_u32(b);
        for (k, v) in m {
            put_str(b, k)?;
            put_str(b, v)?;
        }
        end_u32(b, at, "map")
    }

    /// Writes an opcode and a placeholder length; returns where the length is.
    pub fn begin(b: &mut Vec<u8>, opcode: u8) -> usize {
        b.push(opcode);
        let at = b.len();
        put_u64(b, 0);
        at
    }
    /// Fills in the record length reserved by [`begin`].
    pub fn end(b: &mut [u8], at: usize) {
        let n = (b.len() - at - 8) as u64;
        b[at..at + 8].copy_from_slice(&n.to_le_bytes());
    }

    pub fn u16_at(b: &[u8], at: usize) -> u16 {
        u16::from_le_bytes([b[at], b[at + 1]])
    }
    pub fn u32_at(b: &[u8], at: usize) -> u32 {
        u32::from_le_bytes([b[at], b[at + 1], b[at + 2], b[at + 3]])
    }
    pub fn u64_at(b: &[u8], at: usize) -> u64 {
        let mut a = [0u8; 8];
        a.copy_from_slice(&b[at..at + 8]);
        u64::from_le_bytes(a)
    }
}
use wire::*;

/// Reads the framing at the front of `buf`: the opcode and the content length.
/// `buf` must hold at least nine bytes.
pub(crate) fn frame(buf: &[u8]) -> Result<(u8, usize)> {
    let len = usize::try_from(u64_at(buf, 1)).map_err(|_| McapError::TooLarge("record"))?;
    Ok((buf[0], len))
}

/// A forward-only reader over one record's content.
struct Cur<'a> {
    b: &'a [u8],
    opcode: u8,
}

impl<'a> Cur<'a> {
    fn bad(&self, reason: &'static str) -> McapError {
        McapError::InvalidRecord {
            opcode: self.opcode,
            reason,
        }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.b.len() < n {
            return Err(self.bad("content shorter than its fields"));
        }
        let (head, tail) = self.b.split_at(n);
        self.b = tail;
        Ok(head)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16_at(self.take(2)?, 0))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32_at(self.take(4)?, 0))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64_at(self.take(8)?, 0))
    }
    fn bytes32(&mut self) -> Result<&'a [u8]> {
        let n = self.u32()? as usize;
        self.take(n)
    }
    fn bytes64(&mut self) -> Result<&'a [u8]> {
        let n =
            usize::try_from(self.u64()?).map_err(|_| self.bad("length exceeds address space"))?;
        self.take(n)
    }
    fn str(&mut self) -> Result<&'a str> {
        let raw = self.bytes32()?;
        std::str::from_utf8(raw).map_err(|_| self.bad("string is not UTF-8"))
    }
    fn map(&mut self) -> Result<BTreeMap<String, String>> {
        let mut inner = Cur {
            b: self.bytes32()?,
            opcode: self.opcode,
        };
        let mut m = BTreeMap::new();
        while !inner.b.is_empty() {
            let k = inner.str()?;
            let v = inner.str()?;
            m.insert(k.to_owned(), v.to_owned());
        }
        Ok(m)
    }
    fn map_u16_u64(&mut self) -> Result<BTreeMap<u16, u64>> {
        let raw = self.bytes32()?;
        if raw.len() % 10 != 0 {
            return Err(self.bad("map length is not a multiple of its entry size"));
        }
        Ok(raw
            .chunks_exact(10)
            .map(|e| (u16_at(e, 0), u64_at(e, 2)))
            .collect())
    }
}

fn put_map_u16_u64(b: &mut Vec<u8>, m: &BTreeMap<u16, u64>) -> Result<()> {
    let at = begin_u32(b);
    for (&k, &v) in m {
        put_u16(b, k);
        put_u64(b, v);
    }
    end_u32(b, at, "map")
}

/// First record of a file.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Header {
    /// Names the conventions the file follows (for example `"ros2"`); may be empty.
    pub profile: String,
    /// Free-form name of the software that wrote the file.
    pub library: String,
}

impl Header {
    pub(crate) fn encode(&self, b: &mut Vec<u8>) -> Result<()> {
        let at = begin(b, op::HEADER);
        put_str(b, &self.profile)?;
        put_str(b, &self.library)?;
        end(b, at);
        Ok(())
    }
    fn parse(mut c: Cur<'_>) -> Result<Self> {
        Ok(Self {
            profile: c.str()?.to_owned(),
            library: c.str()?.to_owned(),
        })
    }
}

/// Last record of a file; locates the summary section.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Footer {
    /// File offset of the summary section, or 0 if there is none.
    pub summary_start: u64,
    /// File offset of the summary offset section, or 0 if there is none.
    pub summary_offset_start: u64,
    /// CRC-32 of the summary section through `summary_offset_start`; 0 if not computed.
    pub summary_crc: u32,
}

impl Footer {
    fn parse(mut c: Cur<'_>) -> Result<Self> {
        Ok(Self {
            summary_start: c.u64()?,
            summary_offset_start: c.u64()?,
            summary_crc: c.u32()?,
        })
    }
}

/// Describes how to interpret the messages of the channels that refer to it.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Schema {
    /// Nonzero id, unique within the file.
    pub id: u16,
    /// Type name, for example `"sensor_msgs/msg/Image"`.
    pub name: String,
    /// Format of `data`, for example `"ros2msg"`, `"protobuf"` or `"jsonschema"`.
    pub encoding: String,
    /// The schema definition itself.
    pub data: Vec<u8>,
}

impl Schema {
    pub(crate) fn encode(&self, b: &mut Vec<u8>) -> Result<()> {
        let at = begin(b, op::SCHEMA);
        put_u16(b, self.id);
        put_str(b, &self.name)?;
        put_str(b, &self.encoding)?;
        let n = u32::try_from(self.data.len()).map_err(|_| McapError::TooLarge("schema data"))?;
        put_u32(b, n);
        b.extend_from_slice(&self.data);
        end(b, at);
        Ok(())
    }
    fn parse(mut c: Cur<'_>) -> Result<Self> {
        Ok(Self {
            id: c.u16()?,
            name: c.str()?.to_owned(),
            encoding: c.str()?.to_owned(),
            data: c.bytes32()?.to_vec(),
        })
    }
}

/// A stream of messages on one topic.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Channel {
    /// Id unique within the file.
    pub id: u16,
    /// Id of the schema for this channel's messages, or 0 for none.
    pub schema_id: u16,
    /// Topic name.
    pub topic: String,
    /// Encoding of message payloads, for example `"cdr"` or `"json"`.
    pub message_encoding: String,
    /// Arbitrary key-value pairs.
    pub metadata: BTreeMap<String, String>,
}

impl Channel {
    pub(crate) fn encode(&self, b: &mut Vec<u8>) -> Result<()> {
        let at = begin(b, op::CHANNEL);
        put_u16(b, self.id);
        put_u16(b, self.schema_id);
        put_str(b, &self.topic)?;
        put_str(b, &self.message_encoding)?;
        put_map(b, &self.metadata)?;
        end(b, at);
        Ok(())
    }
    fn parse(mut c: Cur<'_>) -> Result<Self> {
        Ok(Self {
            id: c.u16()?,
            schema_id: c.u16()?,
            topic: c.str()?.to_owned(),
            message_encoding: c.str()?.to_owned(),
            metadata: c.map()?,
        })
    }
}

/// The fixed fields of a message record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MessageHeader {
    /// Channel the message belongs to.
    pub channel_id: u16,
    /// Publisher-assigned counter; 0 if unused.
    pub sequence: u32,
    /// When the message was recorded, in nanoseconds.
    pub log_time: u64,
    /// When the message was published, in nanoseconds.
    pub publish_time: u64,
}

impl MessageHeader {
    /// Reads the header from the front of a message record's content, which
    /// the caller has checked is at least [`MESSAGE_FIXED`] bytes.
    pub(crate) fn read(body: &[u8]) -> Self {
        Self {
            channel_id: u16_at(body, 0),
            sequence: u32_at(body, 2),
            log_time: u64_at(body, 6),
            publish_time: u64_at(body, 14),
        }
    }
}

/// A message record as stored, before its channel is resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawMessage<'a> {
    /// The fixed fields.
    pub header: MessageHeader,
    /// The payload.
    pub data: &'a [u8],
}

/// A message together with the channel it was published on.
#[derive(Debug, Clone, Copy)]
pub struct Message<'a> {
    /// The channel, including its topic and schema id.
    pub channel: &'a Channel,
    /// Publisher-assigned counter; 0 if unused.
    pub sequence: u32,
    /// When the message was recorded, in nanoseconds.
    pub log_time: u64,
    /// When the message was published, in nanoseconds.
    pub publish_time: u64,
    /// The payload, borrowed from the reader's buffer.
    pub data: &'a [u8],
}

/// A chunk record: a batch of schema, channel and message records, usually compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Chunk<'a> {
    /// Earliest message `log_time` in the chunk.
    pub message_start_time: u64,
    /// Latest message `log_time` in the chunk.
    pub message_end_time: u64,
    /// Size of the records once decompressed.
    pub uncompressed_size: u64,
    /// CRC-32 of the decompressed records; 0 if not computed.
    pub uncompressed_crc: u32,
    /// `""`, `"lz4"` or `"zstd"`.
    pub compression: &'a str,
    /// The records, compressed as `compression` says.
    pub records: &'a [u8],
}

impl<'a> Chunk<'a> {
    fn parse(mut c: Cur<'a>) -> Result<Self> {
        Ok(Self {
            message_start_time: c.u64()?,
            message_end_time: c.u64()?,
            uncompressed_size: c.u64()?,
            uncompressed_crc: c.u32()?,
            compression: c.str()?,
            records: c.bytes64()?,
        })
    }

    /// Parses the content of a chunk record.
    pub(crate) fn from_body(body: &'a [u8]) -> Result<Self> {
        Self::parse(Cur {
            b: body,
            opcode: op::CHUNK,
        })
    }
}

/// Where each message of one channel sits inside the preceding chunk.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MessageIndex {
    /// Channel the entries belong to.
    pub channel_id: u16,
    /// `(log_time, offset into the decompressed chunk)` for each message.
    pub records: Vec<(u64, u64)>,
}

impl MessageIndex {
    fn parse(mut c: Cur<'_>) -> Result<Self> {
        let channel_id = c.u16()?;
        let raw = c.bytes32()?;
        if raw.len() % 16 != 0 {
            return Err(c.bad("array length is not a multiple of its entry size"));
        }
        let records = raw
            .chunks_exact(16)
            .map(|e| (u64_at(e, 0), u64_at(e, 8)))
            .collect();
        Ok(Self {
            channel_id,
            records,
        })
    }
}

/// Locates one chunk and summarizes what it holds.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ChunkIndex {
    /// Earliest message `log_time` in the chunk.
    pub message_start_time: u64,
    /// Latest message `log_time` in the chunk.
    pub message_end_time: u64,
    /// File offset of the chunk record.
    pub chunk_start_offset: u64,
    /// Length of the chunk record, framing included.
    pub chunk_length: u64,
    /// File offset of the message index record for each channel in the chunk.
    pub message_index_offsets: BTreeMap<u16, u64>,
    /// Total length of the message index records that follow the chunk.
    pub message_index_length: u64,
    /// `""`, `"lz4"` or `"zstd"`.
    pub compression: String,
    /// Size of the chunk's records as stored.
    pub compressed_size: u64,
    /// Size of the chunk's records once decompressed.
    pub uncompressed_size: u64,
}

impl ChunkIndex {
    pub(crate) fn encode(&self, b: &mut Vec<u8>) -> Result<()> {
        let at = begin(b, op::CHUNK_INDEX);
        put_u64(b, self.message_start_time);
        put_u64(b, self.message_end_time);
        put_u64(b, self.chunk_start_offset);
        put_u64(b, self.chunk_length);
        put_map_u16_u64(b, &self.message_index_offsets)?;
        put_u64(b, self.message_index_length);
        put_str(b, &self.compression)?;
        put_u64(b, self.compressed_size);
        put_u64(b, self.uncompressed_size);
        end(b, at);
        Ok(())
    }
    fn parse(mut c: Cur<'_>) -> Result<Self> {
        Ok(Self {
            message_start_time: c.u64()?,
            message_end_time: c.u64()?,
            chunk_start_offset: c.u64()?,
            chunk_length: c.u64()?,
            message_index_offsets: c.map_u16_u64()?,
            message_index_length: c.u64()?,
            compression: c.str()?.to_owned(),
            compressed_size: c.u64()?,
            uncompressed_size: c.u64()?,
        })
    }
}

/// An auxiliary file embedded in the recording, such as a calibration or a map.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Attachment<'a> {
    /// When the attachment was recorded, in nanoseconds.
    pub log_time: u64,
    /// When the attachment was created, in nanoseconds; 0 if unknown.
    pub create_time: u64,
    /// File name.
    pub name: Cow<'a, str>,
    /// Media type, for example `"application/json"`.
    pub media_type: Cow<'a, str>,
    /// The contents.
    pub data: Cow<'a, [u8]>,
}

impl<'a> Attachment<'a> {
    /// Detaches the attachment from the buffer it was parsed from.
    pub fn into_owned(self) -> Attachment<'static> {
        Attachment {
            log_time: self.log_time,
            create_time: self.create_time,
            name: Cow::Owned(self.name.into_owned()),
            media_type: Cow::Owned(self.media_type.into_owned()),
            data: Cow::Owned(self.data.into_owned()),
        }
    }

    pub(crate) fn encode(&self, b: &mut Vec<u8>, with_crc: bool) -> Result<()> {
        let at = begin(b, op::ATTACHMENT);
        let body = b.len();
        put_u64(b, self.log_time);
        put_u64(b, self.create_time);
        put_str(b, &self.name)?;
        put_str(b, &self.media_type)?;
        put_u64(b, self.data.len() as u64);
        b.extend_from_slice(&self.data);
        let crc = if with_crc { crc32(&b[body..]) } else { 0 };
        put_u32(b, crc);
        end(b, at);
        Ok(())
    }

    fn parse(mut c: Cur<'a>) -> Result<Self> {
        let whole = c.b;
        let a = Self {
            log_time: c.u64()?,
            create_time: c.u64()?,
            name: Cow::Borrowed(c.str()?),
            media_type: Cow::Borrowed(c.str()?),
            data: Cow::Borrowed(c.bytes64()?),
        };
        let covered = whole.len() - c.b.len();
        let expected = c.u32()?;
        if expected != 0 {
            let actual = crc32(&whole[..covered]);
            if actual != expected {
                return Err(McapError::CrcMismatch {
                    what: "attachment",
                    expected,
                    actual,
                });
            }
        }
        Ok(a)
    }
}

/// Locates one attachment record.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AttachmentIndex {
    /// File offset of the attachment record.
    pub offset: u64,
    /// Length of the attachment record, framing included.
    pub length: u64,
    /// When the attachment was recorded, in nanoseconds.
    pub log_time: u64,
    /// When the attachment was created, in nanoseconds.
    pub create_time: u64,
    /// Size of the attachment's contents.
    pub data_size: u64,
    /// File name.
    pub name: String,
    /// Media type.
    pub media_type: String,
}

impl AttachmentIndex {
    pub(crate) fn encode(&self, b: &mut Vec<u8>) -> Result<()> {
        let at = begin(b, op::ATTACHMENT_INDEX);
        put_u64(b, self.offset);
        put_u64(b, self.length);
        put_u64(b, self.log_time);
        put_u64(b, self.create_time);
        put_u64(b, self.data_size);
        put_str(b, &self.name)?;
        put_str(b, &self.media_type)?;
        end(b, at);
        Ok(())
    }
    fn parse(mut c: Cur<'_>) -> Result<Self> {
        Ok(Self {
            offset: c.u64()?,
            length: c.u64()?,
            log_time: c.u64()?,
            create_time: c.u64()?,
            data_size: c.u64()?,
            name: c.str()?.to_owned(),
            media_type: c.str()?.to_owned(),
        })
    }
}

/// Counts and time bounds for the whole file.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Statistics {
    /// Number of messages.
    pub message_count: u64,
    /// Number of distinct schemas.
    pub schema_count: u16,
    /// Number of distinct channels.
    pub channel_count: u32,
    /// Number of attachments.
    pub attachment_count: u32,
    /// Number of metadata records.
    pub metadata_count: u32,
    /// Number of chunks.
    pub chunk_count: u32,
    /// Earliest message `log_time`; 0 if there are no messages.
    pub message_start_time: u64,
    /// Latest message `log_time`; 0 if there are no messages.
    pub message_end_time: u64,
    /// Number of messages on each channel.
    pub channel_message_counts: BTreeMap<u16, u64>,
}

impl Statistics {
    pub(crate) fn encode(&self, b: &mut Vec<u8>) -> Result<()> {
        let at = begin(b, op::STATISTICS);
        put_u64(b, self.message_count);
        put_u16(b, self.schema_count);
        put_u32(b, self.channel_count);
        put_u32(b, self.attachment_count);
        put_u32(b, self.metadata_count);
        put_u32(b, self.chunk_count);
        put_u64(b, self.message_start_time);
        put_u64(b, self.message_end_time);
        put_map_u16_u64(b, &self.channel_message_counts)?;
        end(b, at);
        Ok(())
    }
    fn parse(mut c: Cur<'_>) -> Result<Self> {
        Ok(Self {
            message_count: c.u64()?,
            schema_count: c.u16()?,
            channel_count: c.u32()?,
            attachment_count: c.u32()?,
            metadata_count: c.u32()?,
            chunk_count: c.u32()?,
            message_start_time: c.u64()?,
            message_end_time: c.u64()?,
            channel_message_counts: c.map_u16_u64()?,
        })
    }
}

/// Named key-value pairs describing the recording.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Metadata {
    /// Name of this group of pairs.
    pub name: String,
    /// The pairs.
    pub metadata: BTreeMap<String, String>,
}

impl Metadata {
    pub(crate) fn encode(&self, b: &mut Vec<u8>) -> Result<()> {
        let at = begin(b, op::METADATA);
        put_str(b, &self.name)?;
        put_map(b, &self.metadata)?;
        end(b, at);
        Ok(())
    }
    fn parse(mut c: Cur<'_>) -> Result<Self> {
        Ok(Self {
            name: c.str()?.to_owned(),
            metadata: c.map()?,
        })
    }
}

/// Locates one metadata record.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MetadataIndex {
    /// File offset of the metadata record.
    pub offset: u64,
    /// Length of the metadata record, framing included.
    pub length: u64,
    /// Name of the metadata record.
    pub name: String,
}

impl MetadataIndex {
    pub(crate) fn encode(&self, b: &mut Vec<u8>) -> Result<()> {
        let at = begin(b, op::METADATA_INDEX);
        put_u64(b, self.offset);
        put_u64(b, self.length);
        put_str(b, &self.name)?;
        end(b, at);
        Ok(())
    }
    fn parse(mut c: Cur<'_>) -> Result<Self> {
        Ok(Self {
            offset: c.u64()?,
            length: c.u64()?,
            name: c.str()?.to_owned(),
        })
    }
}

/// Locates the group of summary records that share one opcode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SummaryOffset {
    /// Opcode shared by the records in the group.
    pub group_opcode: u8,
    /// File offset of the group's first record.
    pub group_start: u64,
    /// Total length of the group's records.
    pub group_length: u64,
}

impl SummaryOffset {
    pub(crate) fn encode(&self, b: &mut Vec<u8>) {
        let at = begin(b, op::SUMMARY_OFFSET);
        b.push(self.group_opcode);
        put_u64(b, self.group_start);
        put_u64(b, self.group_length);
        end(b, at);
    }
    fn parse(mut c: Cur<'_>) -> Result<Self> {
        Ok(Self {
            group_opcode: c.u8()?,
            group_start: c.u64()?,
            group_length: c.u64()?,
        })
    }
}

/// Marks the end of the data section.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DataEnd {
    /// CRC-32 of every byte before this record; 0 if not computed.
    pub data_section_crc: u32,
}

/// Any record, parsed. Payload-carrying variants borrow from the input.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(missing_docs)]
pub enum Record<'a> {
    Header(Header),
    Footer(Footer),
    Schema(Schema),
    Channel(Channel),
    Message(RawMessage<'a>),
    Chunk(Chunk<'a>),
    MessageIndex(MessageIndex),
    ChunkIndex(ChunkIndex),
    Attachment(Attachment<'a>),
    AttachmentIndex(AttachmentIndex),
    Statistics(Statistics),
    Metadata(Metadata),
    MetadataIndex(MetadataIndex),
    SummaryOffset(SummaryOffset),
    DataEnd(DataEnd),
    /// A record with an opcode this crate does not know; readers must skip these.
    Unknown {
        opcode: u8,
        body: &'a [u8],
    },
}

impl<'a> Record<'a> {
    /// Parses the content of a record with the given opcode.
    ///
    /// Trailing bytes after the known fields are ignored, as the format
    /// allows records to grow new fields at the end.
    pub fn parse(opcode: u8, body: &'a [u8]) -> Result<Self> {
        let mut c = Cur { b: body, opcode };
        Ok(match opcode {
            op::HEADER => Self::Header(Header::parse(c)?),
            op::FOOTER => Self::Footer(Footer::parse(c)?),
            op::SCHEMA => Self::Schema(Schema::parse(c)?),
            op::CHANNEL => Self::Channel(Channel::parse(c)?),
            op::MESSAGE => {
                let fixed = c.take(MESSAGE_FIXED)?;
                Self::Message(RawMessage {
                    header: MessageHeader::read(fixed),
                    data: c.b,
                })
            }
            op::CHUNK => Self::Chunk(Chunk::parse(c)?),
            op::MESSAGE_INDEX => Self::MessageIndex(MessageIndex::parse(c)?),
            op::CHUNK_INDEX => Self::ChunkIndex(ChunkIndex::parse(c)?),
            op::ATTACHMENT => Self::Attachment(Attachment::parse(c)?),
            op::ATTACHMENT_INDEX => Self::AttachmentIndex(AttachmentIndex::parse(c)?),
            op::STATISTICS => Self::Statistics(Statistics::parse(c)?),
            op::METADATA => Self::Metadata(Metadata::parse(c)?),
            op::METADATA_INDEX => Self::MetadataIndex(MetadataIndex::parse(c)?),
            op::SUMMARY_OFFSET => Self::SummaryOffset(SummaryOffset::parse(c)?),
            op::DATA_END => Self::DataEnd(DataEnd {
                data_section_crc: c.u32()?,
            }),
            _ => Self::Unknown { opcode, body },
        })
    }
}

/// Walks the framed records packed back to back in a byte slice, such as the
/// decompressed contents of a chunk. Yields each record's opcode and content.
#[derive(Debug, Clone)]
pub struct RecordIter<'a> {
    rest: &'a [u8],
}

impl<'a> RecordIter<'a> {
    /// Starts at the front of `buf`.
    pub fn new(buf: &'a [u8]) -> Self {
        Self { rest: buf }
    }
}

impl<'a> Iterator for RecordIter<'a> {
    type Item = Result<(u8, &'a [u8])>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.rest.is_empty() {
            return None;
        }
        let step = (|| {
            if self.rest.len() < FRAME {
                return Err(McapError::UnexpectedEof);
            }
            let (opcode, len) = frame(self.rest)?;
            let body = self.rest[FRAME..]
                .get(..len)
                .ok_or(McapError::UnexpectedEof)?;
            self.rest = &self.rest[FRAME + len..];
            Ok((opcode, body))
        })();
        if step.is_err() {
            self.rest = &[];
        }
        Some(step)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(buf: &[u8]) -> Record<'_> {
        let mut it = RecordIter::new(buf);
        let (opcode, body) = it.next().unwrap().unwrap();
        assert!(it.next().is_none());
        Record::parse(opcode, body).unwrap()
    }

    fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn records_survive_encoding() {
        let mut b = Vec::new();

        let header = Header {
            profile: "ros2".into(),
            library: "lib".into(),
        };
        header.encode(&mut b).unwrap();
        assert_eq!(one(&b), Record::Header(header));

        b.clear();
        let schema = Schema {
            id: 7,
            name: "S".into(),
            encoding: "jsonschema".into(),
            data: vec![1, 2, 3],
        };
        schema.encode(&mut b).unwrap();
        assert_eq!(one(&b), Record::Schema(schema));

        b.clear();
        let channel = Channel {
            id: 3,
            schema_id: 7,
            topic: "/t".into(),
            message_encoding: "json".into(),
            metadata: map(&[("a", "b"), ("c", "")]),
        };
        channel.encode(&mut b).unwrap();
        assert_eq!(one(&b), Record::Channel(channel));

        b.clear();
        let ci = ChunkIndex {
            message_start_time: 1,
            message_end_time: 2,
            chunk_start_offset: 3,
            chunk_length: 4,
            message_index_offsets: [(1u16, 10u64), (2, 20)].into(),
            message_index_length: 5,
            compression: "zstd".into(),
            compressed_size: 6,
            uncompressed_size: 7,
        };
        ci.encode(&mut b).unwrap();
        assert_eq!(one(&b), Record::ChunkIndex(ci));

        b.clear();
        let stats = Statistics {
            message_count: 9,
            schema_count: 1,
            channel_count: 2,
            attachment_count: 3,
            metadata_count: 4,
            chunk_count: 5,
            message_start_time: 6,
            message_end_time: 7,
            channel_message_counts: [(0u16, 4u64), (1, 5)].into(),
        };
        stats.encode(&mut b).unwrap();
        assert_eq!(one(&b), Record::Statistics(stats));

        b.clear();
        let md = Metadata {
            name: "m".into(),
            metadata: map(&[("k", "v")]),
        };
        md.encode(&mut b).unwrap();
        assert_eq!(one(&b), Record::Metadata(md));

        b.clear();
        let so = SummaryOffset {
            group_opcode: op::SCHEMA,
            group_start: 100,
            group_length: 30,
        };
        so.encode(&mut b);
        assert_eq!(one(&b), Record::SummaryOffset(so));
    }

    #[test]
    fn attachment_crc_is_checked() {
        let a = Attachment {
            log_time: 1,
            create_time: 2,
            name: "cal.json".into(),
            media_type: "application/json".into(),
            data: Cow::Borrowed(b"{}"),
        };
        let mut b = Vec::new();
        a.encode(&mut b, true).unwrap();
        assert_eq!(one(&b), Record::Attachment(a.clone()));

        let data_at = b.len() - 4 - 2;
        b[data_at] ^= 0xff;
        let (opcode, body) = RecordIter::new(&b).next().unwrap().unwrap();
        assert!(matches!(
            Record::parse(opcode, body),
            Err(McapError::CrcMismatch {
                what: "attachment",
                ..
            })
        ));
    }

    #[test]
    fn truncated_and_malformed_input_is_an_error() {
        let mut b = Vec::new();
        Header::default().encode(&mut b).unwrap();
        for cut in 1..b.len() {
            let got: Result<Vec<_>> = RecordIter::new(&b[..cut]).collect();
            assert!(matches!(got, Err(McapError::UnexpectedEof)), "cut at {cut}");
        }
        assert!(matches!(
            Record::parse(op::CHANNEL, &[0, 0, 0]),
            Err(McapError::InvalidRecord {
                opcode: op::CHANNEL,
                ..
            })
        ));
        assert!(matches!(
            Record::parse(op::HEADER, &[1, 0, 0, 0, 0xff, 0, 0, 0, 0]),
            Err(McapError::InvalidRecord { .. })
        ));
        assert_eq!(
            Record::parse(0x80, &[1, 2]).unwrap(),
            Record::Unknown {
                opcode: 0x80,
                body: &[1, 2]
            }
        );
    }
}
