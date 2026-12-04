//! An append archive on removable storage, end to end.
//!
//! This is the shape of a caller that must keep serving while a slow disk
//! does whatever it does: producers offer records and move on, a peer's
//! replay batch is stored together with the cursor that describes it, a log
//! browser pages backwards through sealed segments and the one still being
//! written, and an eject seals and syncs everything.
//!
//! ```text
//! cargo run --example archive
//! ```
//!
//! It checks its own results and prints what it did.

use std::{
    collections::BTreeMap,
    fs::File,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
};

use safe_mcap::{
    Appender, MessageHeader, Order, Query, ReadOptions, Result, WriteOptions,
    appender::{AppenderOptions, Channels, DirSegments, Entry, RejectReason},
};

const PREFIX: &str = "log";

/// Payloads are shared buffers: the same bytes go to live subscribers and
/// to the archive queue without a copy.
type Body = Arc<[u8]>;

struct Topics {
    channels: Channels,
    link: u16,
    topology: u16,
    /// Where each peer's replay position is recorded, in the same unit as
    /// the records it covers.
    cursor: u16,
}

fn topics() -> Result<Topics> {
    let mut channels = Channels::new();
    let event = channels.schema("Event", "jsonschema", br#"{"type":"object"}"#)?;
    let none = BTreeMap::new();
    Ok(Topics {
        link: channels.channel(event, "link", "json", &none)?,
        topology: channels.channel(event, "topology", "json", &none)?,
        cursor: channels.channel(0, "peer-cursor", "u64le", &none)?,
        channels,
    })
}

/// A payload of `len` bytes that does not compress away to nothing.
fn body(len: usize, seed: u64) -> Body {
    let mut state = seed | 1;
    (0..len)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            b' ' + (state % 90) as u8
        })
        .collect()
}

/// Attach: seal whatever the last run left unfinished, then start a new
/// segment after everything that exists. Blocks on storage, as an attach
/// may. The files it repaired are synced by the next eject.
fn attach(dir: &Path, t: &Topics) -> Result<Appender<Body>> {
    let (segments, found) = DirSegments::attach(dir, PREFIX)?;
    for (segment, report) in &found.repaired {
        println!(
            "  recovered segment {segment}: cut {} torn bytes, kept {} messages",
            report.torn_bytes, report.messages
        );
    }
    for (segment, error) in &found.unreadable {
        println!("  left segment {segment} alone: {error}");
    }
    // Small chunks and segments so that a short run shows rotation and a
    // partly surviving tail. A chunk is what a crash keeps or loses whole,
    // so its size is also the most that can be admitted yet unreadable.
    let opts = AppenderOptions::new()
        .first_segment(found.next_segment)
        .segment_bytes(64 << 10)
        .write_options(WriteOptions::new().chunk_size(16 << 10));
    Appender::spawn(segments, t.channels.clone(), opts)
}

/// The peer's last recorded replay position: the newest message on the
/// cursor channel, looking back through segments until one has it.
fn last_cursor(dir: &Path, app: &Appender<Body>) -> Result<Option<u64>> {
    let live = app.live();
    let query = Query::new()
        .topics(["peer-cursor"])
        .order(Order::ReverseLogTime);
    for segment in DirSegments::list(dir, PREFIX)?.into_iter().rev() {
        let file = File::open(DirSegments::path_in(dir, PREFIX, segment))?;
        let Some(mut reader) = live.open(segment, file, ReadOptions::new())? else {
            continue;
        };
        if let Some(m) = reader.messages(&query)?.next()? {
            return Ok(m.data.try_into().ok().map(u64::from_le_bytes));
        }
    }
    Ok(None)
}

/// One page of the newest rows on `topic`, strictly older than `before`.
/// Covers the segment still being written as well as the sealed ones, and
/// holds nothing open once it returns.
fn browse(
    dir: &Path,
    app: &Appender<Body>,
    topic: &str,
    before: Option<u64>,
    rows: usize,
) -> Result<Vec<(u64, usize)>> {
    let mut page = Vec::new();
    let query = Query::new().topics([topic]).order(Order::ReverseLogTime);
    let query = match before {
        Some(t) => query.time_range(..t),
        None => query,
    };
    // One snapshot for the whole page, so a rotation mid-read changes nothing.
    let live = app.live();
    for segment in DirSegments::list(dir, PREFIX)?.into_iter().rev() {
        // A short-lived reader on a plain file: no I/O thread to start.
        let file = File::open(DirSegments::path_in(dir, PREFIX, segment))?;
        let Some(mut reader) = live.open(segment, file, ReadOptions::new())? else {
            continue;
        };
        let mut messages = reader.messages(&query)?;
        while page.len() < rows {
            let Some(m) = messages.next()? else { break };
            page.push((m.log_time, m.data.len()));
        }
        if page.len() == rows {
            break;
        }
    }
    Ok(page)
}

fn main() -> Result<()> {
    let dir: PathBuf =
        std::env::temp_dir().join(format!("safe-mcap-archive-{}", std::process::id()));
    std::fs::create_dir_all(&dir)?;
    let t = topics()?;

    // --- First mount -------------------------------------------------------
    println!("mount 1");
    let app = attach(&dir, &t)?;

    // 1. Local acquisition: several producers, one event per call. Each
    //    offers its record once and counts a rejection instead of retrying.
    let producers: Vec<_> = (0..4u64)
        .map(|p| {
            let (app, link, topology) = (app.clone(), t.link, t.topology);
            thread::spawn(move || {
                let mut rejected = 0u32;
                for i in 0..500u64 {
                    // The caller's own sequence is the log time, which makes
                    // "older than the last row I showed" an exact bound.
                    let seq = p * 1_000_000 + i;
                    let (channel, size) = if i % 25 == 0 {
                        (topology, 20_000)
                    } else {
                        (link, 240)
                    };
                    let header = MessageHeader {
                        channel_id: channel,
                        sequence: i as u32,
                        log_time: seq,
                        publish_time: seq,
                    };
                    match app.try_append(header, body(size, seq)) {
                        Ok(_) => {}
                        Err(r) => {
                            assert_eq!(r.reason, RejectReason::Full);
                            rejected += 1;
                        }
                    }
                }
                rejected
            })
        })
        .collect();
    let rejected: u32 = producers.into_iter().map(|p| p.join().unwrap()).sum();
    println!(
        "  local: {} admitted, {rejected} rejected because the queue was full",
        app.status().admitted_messages
    );

    // 2. Peer catch-up: each batch and the cursor it advances to go in as
    //    one unit. A rejected batch comes back whole and is retried as is.
    let mut last_admitted = 0;
    for batch in 0..40u64 {
        let through = (batch + 1) * 16;
        let mut unit: Vec<Entry<Body>> = (0..16)
            .map(|i| {
                let seq = 9_000_000 + batch * 16 + i;
                Entry {
                    header: MessageHeader {
                        channel_id: t.link,
                        sequence: i as u32,
                        log_time: seq,
                        publish_time: seq,
                    },
                    data: body(300, seq),
                }
            })
            .collect();
        let at = 9_000_000 + through;
        unit.push(Entry {
            header: MessageHeader {
                channel_id: t.cursor,
                sequence: 0,
                log_time: at,
                publish_time: at,
            },
            data: through.to_le_bytes().to_vec().into(),
        });
        last_admitted = loop {
            match app.try_append_unit(unit) {
                Ok(admitted) => break admitted.seq,
                Err(r) => {
                    unit = r.input;
                    thread::yield_now();
                }
            }
        };
    }
    // A peer is acknowledged only up to what a reader could already find.
    // Admission ran ahead of that: the newest batches are still in memory,
    // in a chunk that has not filled, and nothing will force them out.
    while app.status().written_messages < app.status().admitted_messages {
        thread::yield_now();
    }
    let status = app.status();
    let acknowledged = last_cursor(&dir, &app)?;
    println!(
        "  peer: 40 batches admitted (job {last_admitted}); readable through job {}, so the peer is acknowledged up to cursor {acknowledged:?} of 640",
        status.readable_seq
    );
    assert!(
        status.readable_seq < last_admitted,
        "the last partial chunk must still be in memory"
    );
    assert!(acknowledged.is_some_and(|c| c < 640 && c % 16 == 0));
    assert_eq!(status.syncs, 0, "nothing syncs until someone asks");
    assert!(
        status.rotations >= 2,
        "expected the archive to span several segments"
    );

    // 3. Browse while the archive is still open: newest first, 30 rows a
    //    page, each page continuing strictly before the last row shown.
    let mut before = None;
    let mut shown = Vec::new();
    for _ in 0..3 {
        let page = browse(&dir, &app, "link", before, 30)?;
        assert_eq!(page.len(), 30);
        before = page.last().map(|row| row.0);
        shown.extend(page);
    }
    assert!(
        shown.windows(2).all(|w| w[0].0 > w[1].0),
        "rows must be strictly newest first"
    );
    println!(
        "  browse: 3 pages of 30 link rows, from {} down to {}",
        shown[0].0, shown[89].0
    );

    // Eject: seal, then one barrier for every segment and the directory.
    let report = app.finish(true).expect("finish");
    println!(
        "  eject: {} messages in segments 0..={}, {} rotations, {} sync calls, all at eject",
        report.messages,
        report.last_segment,
        app.status().rotations,
        app.status().syncs
    );

    // --- Second mount, which ends badly -------------------------------------
    println!("mount 2");
    let app = attach(&dir, &t)?;
    assert_eq!(
        last_cursor(&dir, &app)?,
        Some(640),
        "eject made the whole first mount readable"
    );
    for batch in 40..60u64 {
        let through = (batch + 1) * 16;
        let at = 9_000_000 + through;
        let unit = vec![
            Entry {
                header: MessageHeader {
                    channel_id: t.link,
                    sequence: 0,
                    log_time: at - 1,
                    publish_time: 0,
                },
                data: body(3_000, at),
            },
            Entry {
                header: MessageHeader {
                    channel_id: t.cursor,
                    sequence: 0,
                    log_time: at,
                    publish_time: 0,
                },
                data: through.to_le_bytes().to_vec().into(),
            },
        ];
        app.try_append_unit(unit).expect("admitted");
    }
    let torn = app.finish(false).expect("finish").last_segment;
    // The stick is pulled mid-write: the file loses its tail.
    let path = DirSegments::path_in(&dir, PREFIX, torn);
    let len = std::fs::metadata(&path)?.len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(len * 2 / 3)?;
    println!("  segment {torn} torn from {len} to {} bytes", len * 2 / 3);

    // --- Third mount: recover, then resume the peer from what survived ------
    println!("mount 3");
    let app = attach(&dir, &t)?;
    let resume_from = last_cursor(&dir, &app)?.expect("a cursor survives");
    assert!(resume_from > 640 && resume_from < 960 && resume_from % 16 == 0);
    println!(
        "  peer replay resumes after cursor {resume_from}: every record before it is on disk, none after it is"
    );
    app.finish(true).expect("finish");

    std::fs::remove_dir_all(&dir)?;
    println!("ok");
    Ok(())
}
