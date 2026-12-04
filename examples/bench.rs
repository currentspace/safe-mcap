//! Throughput of each compression scheme and file backend.
//!
//! ```text
//! cargo run --release --example bench -- [DIR] [--mb N] [--payload BYTES] [--cold]
//! ```
//!
//! Writes `N` MiB of message payload to a file in `DIR` and reads it back
//! several ways. `--cold` drops the page cache before each read (Linux, as
//! root), which is the case where keeping reads in flight matters.

use std::{
    fs::File,
    path::{Path, PathBuf},
    time::Instant,
};

use safe_mcap::{
    Compression, IndexedReader, LinearReader, MessageHeader, Order, Query, ReadOptions,
    WriteOptions, Writer,
    crc32::crc32,
    io::{Backend, FileSink, FileSource, Sink, Source},
};

struct Args {
    dir: PathBuf,
    mib: usize,
    payload: usize,
    cold: bool,
}

fn args() -> Args {
    let mut a = Args {
        dir: std::env::temp_dir(),
        mib: 512,
        payload: 4096,
        cold: false,
    };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--mb" => a.mib = it.next().and_then(|v| v.parse().ok()).expect("--mb N"),
            "--payload" => {
                a.payload = it
                    .next()
                    .and_then(|v| v.parse().ok())
                    .expect("--payload BYTES")
            }
            "--cold" => a.cold = true,
            dir => a.dir = dir.into(),
        }
    }
    a
}

/// Bytes that compress roughly 2-3x, like serialized sensor messages.
fn pool() -> Vec<u8> {
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let mut out = Vec::with_capacity(8 << 20);
    while out.len() < 8 << 20 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let run = 1 + (state >> 60) as usize;
        let byte = if state & 0x300 == 0 {
            (state >> 16) as u8
        } else {
            b'a' + ((state >> 16) % 20) as u8
        };
        out.extend(std::iter::repeat_n(byte, run));
    }
    out
}

fn drop_caches() -> bool {
    // Dirty pages cannot be dropped, so write them out first.
    let _ = std::process::Command::new("sync").status();
    std::fs::write("/proc/sys/vm/drop_caches", "3").is_ok()
}

fn rate(bytes: u64, started: Instant) -> String {
    format!(
        "{:7.0} MiB/s",
        bytes as f64 / (1 << 20) as f64 / started.elapsed().as_secs_f64()
    )
}

fn write_file<S: Sink>(sink: S, compression: Compression, a: &Args, pool: &[u8]) -> (u64, u64) {
    let opts = WriteOptions::new().compression(compression);
    let mut w = Writer::new(sink, opts).unwrap();
    let schema = w.add_schema("Blob", "none", b"").unwrap();
    let channels: Vec<u16> = (0..8)
        .map(|i| {
            w.add_channel(schema, &format!("/sensor/{i}"), "raw", &Default::default())
                .unwrap()
        })
        .collect();
    let count = (a.mib << 20) / a.payload;
    let mut at = 0usize;
    for i in 0..count as u64 {
        at = (at + 7919) % (pool.len() - a.payload);
        let header = MessageHeader {
            channel_id: channels[(i % 8) as usize],
            sequence: i as u32,
            log_time: i * 1_000,
            publish_time: i * 1_000,
        };
        w.write_message(&header, &pool[at..at + a.payload]).unwrap();
    }
    w.finish().unwrap();
    (count as u64, w.position())
}

fn read_indexed<S: Source>(src: S, read_ahead: usize, order: Order) -> u64 {
    let mut r =
        IndexedReader::with_options(src, ReadOptions::new().read_ahead(read_ahead)).unwrap();
    let mut bytes = 0u64;
    let mut m = r.messages(&Query::new().order(order)).unwrap();
    while let Some(msg) = m.next().unwrap() {
        bytes += msg.data.len() as u64;
    }
    bytes
}

fn read_linear<S: Source>(src: S, read_ahead: usize) -> u64 {
    let mut r = LinearReader::with_options(src, ReadOptions::new().read_ahead(read_ahead));
    let mut bytes = 0u64;
    while let Some(msg) = r.next_message().unwrap() {
        bytes += msg.data.len() as u64;
    }
    bytes
}

fn main() {
    let a = args();
    let pool = pool();
    let payload_bytes = ((a.mib << 20) / a.payload * a.payload) as u64;
    println!(
        "{} MiB of {}-byte messages in {}",
        a.mib,
        a.payload,
        a.dir.display()
    );

    let started = Instant::now();
    let mut sum = 0u32;
    for _ in 0..8 {
        sum = sum.wrapping_add(crc32(&pool));
    }
    println!(
        "crc32 (table driven)        {}   [{sum:08x}]",
        rate(8 * pool.len() as u64, started)
    );

    let path = a.dir.join("safe-mcap-bench.mcap");
    let schemes = [
        Compression::None,
        #[cfg(feature = "lz4")]
        Compression::Lz4,
        #[cfg(feature = "zstd")]
        Compression::Zstd,
    ];
    for compression in schemes {
        println!("\n== {compression:?} ==");
        type Open = fn(&Path) -> std::io::Result<FileSink>;
        let sinks: [(&str, Open); 2] = [
            ("blocking", |p| FileSink::create_std(p)),
            ("auto", |p| FileSink::create(p)),
        ];
        for (name, open) in sinks {
            let sink = open(&path).unwrap();
            let backend = sink.backend();
            if name == "auto" && backend == Backend::Std {
                continue;
            }
            let started = Instant::now();
            let (messages, file_len) = write_file(sink, compression, &a, &pool);
            println!(
                "write  {:<22} {}   {messages} messages, file {:.0} MiB ({:.2}x)",
                format!("{backend:?}"),
                rate(payload_bytes, started),
                file_len as f64 / (1 << 20) as f64,
                payload_bytes as f64 / file_len as f64,
            );
        }

        for use_ring in [false, true] {
            for (label, read_ahead, mode) in [
                ("indexed, 1 in flight", 1, 0u8),
                ("indexed, 16 in flight", 16, 0),
                ("linear, 4 in flight", 4, 1),
            ] {
                let cold = a.cold && drop_caches();
                let (backend, bytes, started) = if use_ring {
                    let src = FileSource::open(&path).unwrap();
                    let backend = src.backend();
                    if backend == Backend::Std {
                        continue;
                    }
                    let started = Instant::now();
                    let bytes = if mode == 0 {
                        read_indexed(src, read_ahead, Order::LogTime)
                    } else {
                        read_linear(src, read_ahead)
                    };
                    (backend, bytes, started)
                } else {
                    let src = File::open(&path).unwrap();
                    let started = Instant::now();
                    let bytes = if mode == 0 {
                        read_indexed(src, read_ahead, Order::LogTime)
                    } else {
                        read_linear(src, read_ahead)
                    };
                    (Backend::Std, bytes, started)
                };
                assert_eq!(bytes, payload_bytes);
                println!(
                    "read   {:<8} {:<22} {}   {}",
                    format!("{backend:?}"),
                    label,
                    rate(bytes, started),
                    if cold { "cold cache" } else { "warm cache" }
                );
            }
        }
    }
    let _ = std::fs::remove_file(&path);
}
