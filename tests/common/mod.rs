#![allow(dead_code)]

use std::collections::BTreeMap;

use safe_mcap::{Compression, MessageHeader, WriteOptions, Writer, io::Sink};

/// Small deterministic generator, so tests need no dependency for randomness.
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Every compression scheme this build has.
pub fn compressions() -> Vec<Compression> {
    vec![
        Compression::None,
        #[cfg(feature = "lz4")]
        Compression::Lz4,
        #[cfg(feature = "zstd")]
        Compression::Zstd,
    ]
}

/// One message as a test expects to read it back.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sample {
    pub topic: String,
    pub sequence: u32,
    pub log_time: u64,
    pub publish_time: u64,
    pub data: Vec<u8>,
}

pub const TOPICS: [&str; 3] = ["/imu", "/camera", "/log"];

/// Payloads that compress somewhat and vary in size, with times that mostly
/// rise but sometimes step back.
pub fn samples(count: usize, seed: u64) -> Vec<Sample> {
    let mut rng = Rng(seed);
    let mut time = 1_000u64;
    (0..count)
        .map(|i| {
            time = if rng.below(10) == 0 {
                time.saturating_sub(rng.below(50))
            } else {
                time + rng.below(20)
            };
            let len = match rng.below(20) {
                0 => 5_000 + rng.below(20_000) as usize,
                1 => 0,
                _ => rng.below(300) as usize,
            };
            let mut data = Vec::with_capacity(len);
            while data.len() < len {
                let word = rng.below(64) as u8;
                data.extend(std::iter::repeat_n(
                    word,
                    (1 + rng.below(8) as usize).min(len - data.len()),
                ));
            }
            Sample {
                topic: TOPICS[rng.below(3) as usize].to_owned(),
                sequence: i as u32,
                log_time: time,
                publish_time: time.saturating_sub(1),
                data,
            }
        })
        .collect()
}

/// Writes `samples` and returns the finished writer's sink.
pub fn write_to<S: Sink>(sink: S, opts: WriteOptions, samples: &[Sample]) -> S {
    let mut w = Writer::new(sink, opts).unwrap();
    let ids = channels(&mut w);
    for s in samples {
        let header = MessageHeader {
            channel_id: ids[&s.topic],
            sequence: s.sequence,
            log_time: s.log_time,
            publish_time: s.publish_time,
        };
        w.write_message(&header, &s.data).unwrap();
    }
    w.into_inner().unwrap()
}

pub fn channels<S: Sink>(w: &mut Writer<S>) -> BTreeMap<String, u16> {
    let schema = w
        .add_schema("Blob", "jsonschema", br#"{"type":"object"}"#)
        .unwrap();
    let mut meta = BTreeMap::new();
    meta.insert("source".to_owned(), "test".to_owned());
    TOPICS
        .iter()
        .enumerate()
        .map(|(i, topic)| {
            let schema_id = if i == 2 { 0 } else { schema };
            (
                topic.to_string(),
                w.add_channel(schema_id, topic, "json", &meta).unwrap(),
            )
        })
        .collect()
}

pub fn write(opts: WriteOptions, samples: &[Sample]) -> Vec<u8> {
    write_to(Vec::new(), opts, samples)
}

/// The order an ascending log-time query must return `samples` in: by time,
/// ties in the order written.
pub fn by_log_time(samples: &[Sample]) -> Vec<Sample> {
    let mut sorted = samples.to_vec();
    sorted.sort_by_key(|s| s.log_time);
    sorted
}

pub fn sample_of(m: &safe_mcap::Message<'_>) -> Sample {
    Sample {
        topic: m.channel.topic.clone(),
        sequence: m.sequence,
        log_time: m.log_time,
        publish_time: m.publish_time,
        data: m.data.to_vec(),
    }
}

/// A directory under the system temp dir, removed when dropped.
pub struct TempDir(pub std::path::PathBuf);

impl TempDir {
    pub fn new(tag: &str) -> Self {
        use std::sync::atomic::{AtomicU32, Ordering};
        static N: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "safe-mcap-{tag}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    pub fn path(&self, name: &str) -> std::path::PathBuf {
        self.0.join(name)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Every message the reference `mcap` crate reads from `file`.
pub fn reference_read(file: &[u8]) -> Vec<Sample> {
    mcap::MessageStream::new(file)
        .unwrap()
        .map(|m| {
            let m = m.unwrap();
            Sample {
                topic: m.channel.topic.clone(),
                sequence: m.sequence,
                log_time: m.log_time,
                publish_time: m.publish_time,
                data: m.data.into_owned(),
            }
        })
        .collect()
}
