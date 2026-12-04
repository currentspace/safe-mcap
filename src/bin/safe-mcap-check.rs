//! A check to run on the machine and the storage an archive will live on.
//!
//! ```text
//! cargo build --profile small --target aarch64-unknown-linux-musl --bin safe-mcap-check
//! safe-mcap-check DIR [--mb N] [--raw-mb N] [--producers N] [--compression NAME] [--cold] [--keep]
//! ```
//!
//! It works in a new directory under `DIR` and removes it afterwards unless
//! `--keep` is given. Each stage checks its own results; the last line is
//! `ok` only if all of them held.
//!
//! 1. **storage**: raw write and sync speed of the device through this
//!    crate, `--raw-mb` MiB uncompressed, with each file backend the kernel
//!    offers. Removable storage can be slow enough that this dominates the
//!    run, hence its own size.
//! 2. **append**: producers offer `N` MiB of events as fast as they are
//!    admitted while a browser pages through what is readable. Reports how
//!    long a hand-off took at worst, how often the queue was full, and that
//!    nothing was synced before the final barrier.
//! 3. **read back**: every segment, every checksum, every sequence number.
//! 4. **browse**: the newest 30 rows of one topic, then the page before.
//! 5. **recover**: a segment cut at several offsets, repaired and re-read.
//!
//! This is a binary and not an example so that building it for another
//! target needs nothing but Rust: examples also build the dev-dependencies,
//! and the reference implementation among them compiles C.
//!
//! `--compression` is `none`, `lz4` or `zstd`, as far as they are built in.
//! `--cold` drops the page cache (Linux, as root) before the stages that
//! read, so that they measure the device and not memory.

use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{Read as _, Write as _},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};

use safe_mcap::{
    Appender, Compression, IndexedReader, LinearReader, MessageHeader, Order, Query, ReadOptions,
    Result, WriteOptions, Writer,
    appender::{AppenderOptions, Channels, DirSegments, RejectReason},
    io::{Backend, FileSink},
    recover::repair_file,
};

const PREFIX: &str = "log";
const TOPIC: &str = "client";
const PAGE: usize = 30;
const CHUNK: u64 = 256 << 10;
const SEGMENT: u64 = 16 << 20;

struct Args {
    dir: PathBuf,
    mib: usize,
    raw_mib: usize,
    producers: usize,
    compression: Compression,
    cold: bool,
    keep: bool,
}

fn args() -> Args {
    let mut dir = None;
    let mut a = Args {
        dir: PathBuf::new(),
        mib: 64,
        raw_mib: 16,
        producers: 3,
        compression: Compression::default(),
        cold: false,
        keep: false,
    };
    let mut it = std::env::args().skip(1);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--mb" => a.mib = it.next().and_then(|v| v.parse().ok()).expect("--mb N"),
            "--raw-mb" => a.raw_mib = it.next().and_then(|v| v.parse().ok()).expect("--raw-mb N"),
            "--producers" => {
                a.producers = it
                    .next()
                    .and_then(|v| v.parse().ok())
                    .filter(|&n| n > 0)
                    .expect("--producers N")
            }
            "--compression" => {
                a.compression = match it.next().as_deref() {
                    Some("none") => Compression::None,
                    #[cfg(feature = "lz4")]
                    Some("lz4") => Compression::Lz4,
                    #[cfg(feature = "zstd")]
                    Some("zstd") => Compression::Zstd,
                    other => panic!("--compression {other:?} is not built in"),
                }
            }
            "--cold" => a.cold = true,
            "--keep" => a.keep = true,
            other => dir = Some(PathBuf::from(other)),
        }
    }
    a.dir = dir.expect(
        "usage: safe-mcap-check DIR [--mb N] [--raw-mb N] [--producers N] [--compression NAME] [--cold] [--keep]",
    );
    a
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        (self.next() >> 11) % n
    }
}

const KINDS: [&str; 10] = [
    "client.rssi",
    "client.rate",
    "client.roam",
    "client.join",
    "client.leave",
    "steer.request",
    "steer.result",
    "backhaul.sample",
    "channel.survey",
    "dfs.radar",
];

/// One event shaped like what a Wi-Fi controller logs: a JSON object with a
/// few repeating keys and values that vary. Every 200th is a larger snapshot.
fn event(rng: &mut Rng, node: usize, seq: u64, out: &mut Vec<u8>) {
    out.clear();
    let mac = |rng: &mut Rng| {
        let c = rng.below(48);
        format!(
            "02:00:5e:{:02x}:{:02x}:{:02x}",
            c * 5 % 256,
            c * 11 % 256,
            c
        )
    };
    if seq % 200 == 199 {
        write!(
            out,
            r#"{{"seq":{seq},"node":"node-{node}","kind":"topology","clients":["#
        )
        .unwrap();
        for i in 0..40 {
            let sep = if i == 0 { "" } else { "," };
            write!(
                out,
                r#"{sep}{{"mac":"{}","band":"{}","rssi":-{},"rx_mbps":{},"tx_mbps":{},"idle_ms":{}}}"#,
                mac(rng),
                ["2g", "5g", "6g"][rng.below(3) as usize],
                35 + rng.below(50),
                rng.below(2882),
                rng.below(2882),
                rng.below(60_000),
            )
            .unwrap();
        }
        out.extend_from_slice(b"]}");
    } else {
        write!(
            out,
            r#"{{"seq":{seq},"node":"node-{node}","kind":"{}","mac":"{}","band":"{}","rssi":-{},"rate_mbps":{},"airtime":0.{:03},"uptime_ms":{}}}"#,
            KINDS[rng.below(KINDS.len() as u64) as usize],
            mac(rng),
            ["2g", "5g", "6g"][rng.below(3) as usize],
            35 + rng.below(50),
            rng.below(2882),
            rng.below(1000),
            seq * 37 + rng.below(30),
        )
        .unwrap();
    }
}

fn mib(bytes: u64) -> f64 {
    bytes as f64 / (1 << 20) as f64
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1e3
}

fn drop_caches() -> bool {
    // Dirty pages cannot be dropped, so write them out first.
    let _ = std::process::Command::new("sync").status();
    fs::write("/proc/sys/vm/drop_caches", "1").is_ok()
}

fn cache_note(a: &Args) -> &'static str {
    if a.cold && drop_caches() {
        "cold cache"
    } else {
        "warm cache"
    }
}

/// Latencies in power-of-two buckets of nanoseconds.
#[derive(Clone)]
struct Histogram {
    buckets: [u64; 64],
    max: Duration,
    count: u64,
}

impl Histogram {
    fn new() -> Self {
        Self {
            buckets: [0; 64],
            max: Duration::ZERO,
            count: 0,
        }
    }

    fn record(&mut self, d: Duration) {
        let ns = d.as_nanos().min(u64::MAX as u128) as u64;
        self.buckets[(64 - ns.leading_zeros()).min(63) as usize] += 1;
        self.max = self.max.max(d);
        self.count += 1;
    }

    fn merge(&mut self, other: &Self) {
        for (a, b) in self.buckets.iter_mut().zip(other.buckets) {
            *a += b;
        }
        self.max = self.max.max(other.max);
        self.count += other.count;
    }

    /// An upper bound on the latency that `fraction` of calls stayed under.
    fn quantile(&self, fraction: f64) -> Duration {
        let want = (self.count as f64 * fraction).ceil() as u64;
        let mut seen = 0;
        for (i, &n) in self.buckets.iter().enumerate() {
            seen += n;
            if seen >= want {
                return Duration::from_nanos(1u64 << i).min(self.max);
            }
        }
        self.max
    }
}

/// Stage 1: how fast the device takes bytes when nothing else is in the way.
fn storage(a: &Args, dir: &Path) -> Result<()> {
    println!(
        "\nstorage: {} MiB of incompressible payload, uncompressed",
        a.raw_mib
    );
    let mut rng = Rng(0x1234_5678_9ABC_DEF1);
    let block: Vec<u8> = (0..64 << 10).map(|_| rng.next() as u8).collect();
    let path = dir.join("raw.mcap");
    type Open = fn(&Path) -> std::io::Result<FileSink>;
    let sinks: [(&str, Open); 2] = [
        ("blocking", |p| FileSink::create_std(p)),
        ("auto", |p| FileSink::create(p)),
    ];
    for (name, open) in sinks {
        let sink = open(&path)?;
        let backend = sink.backend();
        if name == "auto" && backend == Backend::Std {
            println!("  {:<9} no other backend on this kernel", "auto");
            continue;
        }
        let opts = WriteOptions::new()
            .compression(Compression::None)
            .chunk_size(CHUNK);
        let mut w = Writer::new(sink, opts)?;
        let channel = w.add_channel(0, "raw", "bytes", &BTreeMap::new())?;
        let count = (a.raw_mib << 20) / block.len();
        let started = Instant::now();
        for i in 0..count as u64 {
            let header = MessageHeader {
                channel_id: channel,
                sequence: i as u32,
                log_time: i,
                publish_time: i,
            };
            w.write_message(&header, &block)?;
        }
        w.finish()?;
        let written = started.elapsed();
        w.sync()?;
        let total = started.elapsed();
        let bytes = w.position();
        println!(
            "  {:<9} write {:6.1} MiB/s into the page cache, {:6.1} MiB/s through sync ({:.2} s write + {:.2} s sync)",
            format!("{backend:?}"),
            mib(bytes) / written.as_secs_f64(),
            mib(bytes) / total.as_secs_f64(),
            written.as_secs_f64(),
            (total - written).as_secs_f64(),
        );
    }
    fs::remove_file(&path)?;
    Ok(())
}

/// One page of the newest rows on [`TOPIC`] strictly older than `before`,
/// as `(log_time, sequence)`, across sealed segments and the live one.
fn browse(dir: &Path, app: Option<&Appender>, before: Option<u64>) -> Result<Vec<(u64, u32)>> {
    let query = Query::new().topics([TOPIC]).order(Order::ReverseLogTime);
    let query = match before {
        Some(t) => query.time_range(..t),
        None => query,
    };
    let live = app.map(Appender::live);
    let mut page = Vec::with_capacity(PAGE);
    for segment in DirSegments::list(dir, PREFIX)?.into_iter().rev() {
        let file = File::open(DirSegments::path_in(dir, PREFIX, segment))?;
        let reader = match &live {
            Some(live) => live.open(segment, file, ReadOptions::new())?,
            None => Some(IndexedReader::new(file)?),
        };
        let Some(mut reader) = reader else { continue };
        let mut messages = reader.messages(&query)?;
        while page.len() < PAGE {
            let Some(m) = messages.next()? else { break };
            page.push((m.log_time, m.sequence));
        }
        if page.len() == PAGE {
            break;
        }
    }
    assert!(
        page.windows(2).all(|w| w[0].0 >= w[1].0),
        "a page must run newest to oldest"
    );
    Ok(page)
}

struct Appended {
    messages: u64,
    payload: u64,
    per_producer: Vec<u64>,
}

/// Stage 2: the archive pattern at full pressure.
fn append(a: &Args, dir: &Path) -> Result<Appended> {
    let compression = a.compression;
    println!(
        "\nappend: {} MiB of events from {} producers, {compression:?}, {} KiB chunks, {} MiB segments",
        a.mib,
        a.producers,
        CHUNK >> 10,
        SEGMENT >> 20,
    );
    let mut channels = Channels::new();
    let schema = channels.schema("Event", "jsonschema", br#"{"type":"object"}"#)?;
    let none = BTreeMap::new();
    let client = channels.channel(schema, TOPIC, "json", &none)?;
    let topology = channels.channel(schema, "topology", "json", &none)?;
    assert_eq!((client, topology), (0, 1));

    let opts = AppenderOptions::new().segment_bytes(SEGMENT).write_options(
        WriteOptions::new()
            .compression(compression)
            .chunk_size(CHUNK),
    );
    let app: Appender = Appender::spawn(DirSegments::new(dir, PREFIX), channels, opts)?;

    let target = ((a.mib << 20) / a.producers) as u64;
    let producers_n = a.producers as u64;
    let started = Instant::now();
    let producers: Vec<_> = (0..a.producers)
        .map(|p| {
            let app = app.clone();
            thread::spawn(move || {
                let mut rng = Rng(0x9E37_79B9_7F4A_7C15 ^ (p as u64 + 1) << 32);
                let mut hist = Histogram::new();
                let (mut bytes, mut full, mut i) = (0u64, 0u64, 0u64);
                // Each producer numbers its messages per channel, so a
                // reader can tell that none is missing or out of order.
                let mut next = [0u32; 2];
                let mut body = Vec::new();
                while bytes < target {
                    event(&mut rng, p, i, &mut body);
                    let channel = u16::from(i % 200 == 199);
                    let time = i * producers_n + p as u64;
                    let header = MessageHeader {
                        channel_id: channel,
                        // The producer in the top byte, its count below.
                        sequence: (p as u32) << 24 | next[channel as usize],
                        log_time: time,
                        publish_time: time,
                    };
                    let len = body.len() as u64;
                    let mut offer = std::mem::take(&mut body);
                    loop {
                        let at = Instant::now();
                        let result = app.try_append(header, offer);
                        hist.record(at.elapsed());
                        match result {
                            Ok(_) => break,
                            Err(r) => {
                                assert_eq!(r.reason, RejectReason::Full);
                                full += 1;
                                offer = r.input.data;
                                thread::sleep(Duration::from_micros(500));
                            }
                        }
                    }
                    next[channel as usize] += 1;
                    bytes += len;
                    i += 1;
                }
                (hist, bytes, full, i)
            })
        })
        .collect();

    // A browser pages through whatever is readable while the writer works.
    let stop = Arc::new(AtomicBool::new(false));
    let browser = {
        let (app, stop, dir) = (app.clone(), stop.clone(), dir.to_path_buf());
        thread::spawn(move || -> Result<(u64, Duration, u64)> {
            let (mut pages, mut worst, mut rows) = (0u64, Duration::ZERO, 0u64);
            while !stop.load(Ordering::Relaxed) {
                let at = Instant::now();
                let page = browse(&dir, Some(&app), None)?;
                worst = worst.max(at.elapsed());
                pages += 1;
                rows += page.len() as u64;
                thread::sleep(Duration::from_millis(100));
            }
            Ok((pages, worst, rows))
        })
    };

    let mut hist = Histogram::new();
    let (mut payload, mut full, mut messages) = (0u64, 0u64, 0u64);
    let mut per_producer = Vec::new();
    for p in producers {
        let (h, bytes, f, n) = p.join().expect("producer panicked");
        hist.merge(&h);
        payload += bytes;
        full += f;
        messages += n;
        per_producer.push(n);
    }
    let admitted = started.elapsed();
    stop.store(true, Ordering::Relaxed);
    let (pages, worst_page, rows) = browser.join().expect("browser panicked")?;

    let before = app.status();
    assert_eq!(before.syncs, 0, "nothing may sync before the barrier");
    assert_eq!(before.admitted_messages, messages);
    assert_eq!(before.rejected_full, full);
    assert!(!before.failed);

    let at = Instant::now();
    let report = app.finish(true).expect("finish");
    let finish = at.elapsed();
    let after = app.status();
    assert!(report.synced);
    assert_eq!(report.messages, messages);
    assert_eq!(after.written_messages, messages);
    assert_eq!(after.readable_seq, after.admitted_seq);
    assert_eq!(after.lost_jobs, 0);

    println!(
        "  admitted  {messages} messages, {:.1} MiB in {:.2} s: {:.1} MiB/s, {:.0} messages/s",
        mib(payload),
        admitted.as_secs_f64(),
        mib(payload) / admitted.as_secs_f64(),
        messages as f64 / admitted.as_secs_f64(),
    );
    println!(
        "  hand-off  {} calls: 99.9% under {:.0} us, worst {:.2} ms",
        hist.count,
        hist.quantile(0.999).as_secs_f64() * 1e6,
        ms(hist.max),
    );
    println!(
        "  queue     full {full} times; high water {} jobs, {:.2} MiB",
        after.queue_high_jobs,
        mib(after.queue_high_bytes),
    );
    println!(
        "  files     {} segments, {} chunks, {:.1} MiB on disk ({:.2}x); writer thread busy {:.2} s compressing and writing",
        after.rotations + 1,
        after.chunks,
        mib(after.file_bytes),
        payload as f64 / after.file_bytes as f64,
        after.busy.saturating_sub(after.sync_time).as_secs_f64(),
    );
    println!(
        "  syncs     0 while appending and rotating; {} at the barrier, {:.2} s of a {:.2} s finish",
        after.syncs,
        after.sync_time.as_secs_f64(),
        finish.as_secs_f64(),
    );
    println!(
        "  browsing  {pages} pages of the newest {PAGE} rows while writing ({rows} rows), worst {:.1} ms",
        ms(worst_page),
    );
    Ok(Appended {
        messages,
        payload,
        per_producer,
    })
}

/// Reads the segments and throws the bytes away, in the same block size the
/// readers use: what the device does when nothing has to be decoded.
fn device_alone(dir: &Path) -> Result<f64> {
    let started = Instant::now();
    let mut block = vec![0u8; 1 << 20];
    let mut bytes = 0u64;
    for segment in DirSegments::list(dir, PREFIX)? {
        let mut file = File::open(DirSegments::path_in(dir, PREFIX, segment))?;
        loop {
            let n = file.read(&mut block)?;
            if n == 0 {
                break;
            }
            bytes += n as u64;
        }
    }
    Ok(mib(bytes) / started.elapsed().as_secs_f64())
}

/// Stage 3: everything that was admitted is in the files, once, in order.
fn read_back(a: &Args, dir: &Path, wrote: &Appended) -> Result<()> {
    // With a cold cache, first see how fast the same bytes come off the
    // device undecoded, so the checked read below has something to be
    // compared with.
    let device = if a.cold && drop_caches() {
        Some(device_alone(dir)?)
    } else {
        None
    };
    let cache = cache_note(a);
    let started = Instant::now();
    let mut next = vec![[0u32; 2]; a.producers];
    let (mut messages, mut payload, mut file_bytes) = (0u64, 0u64, 0u64);
    let opts = ReadOptions::new().data_crc(true);
    for segment in DirSegments::list(dir, PREFIX)? {
        let path = DirSegments::path_in(dir, PREFIX, segment);
        file_bytes += fs::metadata(&path)?.len();
        let mut reader = LinearReader::with_options(File::open(&path)?, opts.clone());
        while let Some(m) = reader.next_message()? {
            let producer = (m.sequence >> 24) as usize;
            let slot = &mut next[producer][usize::from(m.channel.topic != TOPIC)];
            assert_eq!(
                m.sequence & 0xFF_FFFF,
                *slot,
                "a message is missing or out of order"
            );
            *slot += 1;
            messages += 1;
            payload += m.data.len() as u64;
        }
    }
    assert_eq!(messages, wrote.messages);
    assert_eq!(payload, wrote.payload);
    for (p, n) in wrote.per_producer.iter().enumerate() {
        assert_eq!(u64::from(next[p][0]) + u64::from(next[p][1]), *n);
    }
    let took = started.elapsed().as_secs_f64();
    println!(
        "\nread back: {messages} messages, every checksum and sequence number: {:.1} MiB/s of payload, {:.1} MiB/s of file ({cache})",
        mib(payload) / took,
        mib(file_bytes) / took,
    );
    if let Some(rate) = device {
        println!("  the device alone, same files read and discarded: {rate:.1} MiB/s (cold cache)");
    }
    Ok(())
}

/// Stage 4: what a log view costs once the files are at rest.
fn browse_sealed(a: &Args, dir: &Path) -> Result<()> {
    let cache = cache_note(a);
    let at = Instant::now();
    let first = browse(dir, None, None)?;
    let first_took = at.elapsed();
    assert_eq!(first.len(), PAGE);
    let at = Instant::now();
    let second = browse(dir, None, first.last().map(|row| row.0))?;
    let second_took = at.elapsed();
    assert_eq!(second.len(), PAGE);
    assert!(second[0].0 < first[PAGE - 1].0, "pages must not overlap");
    println!(
        "\nbrowse: newest {PAGE} rows in {:.1} ms ({cache}), the page before in {:.1} ms",
        ms(first_took),
        ms(second_took),
    );
    Ok(())
}

/// Stage 5: a segment that lost its tail is cut back to whole chunks.
fn recover(dir: &Path) -> Result<()> {
    let segments = DirSegments::list(dir, PREFIX)?;
    // The first segment is a full one whenever there was a rotation.
    let source = DirSegments::path_in(dir, PREFIX, segments[0]);
    let bytes = fs::read(&source)?;
    let mut whole = 0u64;
    let mut reader = LinearReader::new(File::open(&source)?);
    while reader.next_message()?.is_some() {
        whole += 1;
    }

    let len = bytes.len();
    let mut rng = Rng(0xD1B5_4A32_D192_ED03);
    let mut cuts = vec![len - 1, len - 20, len / 2];
    cuts.extend((0..5).map(|_| len / 4 + rng.below(3 * len as u64 / 4) as usize));
    let torn = dir.join("torn.mcap");
    let (mut worst, mut least, mut most) = (Duration::ZERO, u64::MAX, 0u64);
    for &cut in &cuts {
        fs::write(&torn, &bytes[..cut])?;
        let at = Instant::now();
        let report = repair_file(&torn)?;
        worst = worst.max(at.elapsed());
        assert!(!report.was_sealed);
        assert!(report.gaps.is_empty());
        assert!(report.messages <= whole);

        let mut kept = 0u64;
        let mut reader =
            LinearReader::with_options(File::open(&torn)?, ReadOptions::new().data_crc(true));
        while reader.next_message()?.is_some() {
            kept += 1;
        }
        assert_eq!(kept, report.messages);
        // Sealed again, so the indexed reader takes it too.
        IndexedReader::new(File::open(&torn)?)?;
        least = least.min(kept);
        most = most.max(kept);
    }
    fs::remove_file(&torn)?;
    println!(
        "\nrecover: a {:.1} MiB segment of {whole} messages cut at {} offsets, each repaired and re-read: kept {least} to {most} messages, slowest repair {:.0} ms",
        mib(len as u64),
        cuts.len(),
        ms(worst),
    );
    Ok(())
}

fn main() -> Result<()> {
    let a = args();
    let dir = a
        .dir
        .join(format!("safe-mcap-check-{}", std::process::id()));
    fs::create_dir_all(&dir)?;

    let kernel = fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default();
    let probe = dir.join("probe.mcap");
    let backend = FileSink::create(&probe)?.backend();
    fs::remove_file(&probe)?;
    println!(
        "kernel {}, {} cores, file backend {backend:?}, working in {}",
        kernel.trim(),
        thread::available_parallelism().map_or(0, |n| n.get()),
        dir.display(),
    );

    storage(&a, &dir)?;
    let wrote = append(&a, &dir)?;
    read_back(&a, &dir, &wrote)?;
    browse_sealed(&a, &dir)?;
    recover(&dir)?;

    if a.keep {
        println!("\nkept {}", dir.display());
    } else {
        for segment in DirSegments::list(&dir, PREFIX)? {
            fs::remove_file(DirSegments::path_in(&dir, PREFIX, segment))?;
        }
        fs::remove_dir(&dir)?;
    }
    println!("\nok");
    Ok(())
}
