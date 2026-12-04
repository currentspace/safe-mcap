# Building an append-only archive on safe-mcap

Notes for a project that records events to removable storage and must never let recording slow down whatever produces them. Such an archive can be real MCAP files in place of a bespoke format. The need that shaped the `Appender` was a service on a small Linux device logging to a USB stick, and the measurements at the end are from that kind of hardware; nothing else here is specific to it.

## Depending on it

```toml
safe-mcap = { git = "https://github.com/currentspace/safe-mcap", default-features = false, features = ["lz4"] }
```

That adds three crates to the build, `safe-mcap`, `lz4_flex` and `twox-hash`, all pure Rust, so a cross build needs no C toolchain. With only `lz4` enabled, `Compression::default()` is LZ4, so the appender's default options already use it.

LZ4 and not Zstandard on a small device: the pure-Rust Zstandard encoder took about five times the CPU for a few percent of size (see the measurements at the end).

For the smallest binary, the size settings have to be in the depending project's own manifest, because cargo ignores a dependency's profiles:

```toml
[profile.release]
opt-level = "s"      # smaller than "z" for this code, and faster
lto = "fat"
codegen-units = 1
panic = "abort"
strip = true
```

Inside this crate, `cargo small-aarch64` builds exactly that configuration for `aarch64-unknown-linux-musl` (see the README).

Leave the `io-uring` feature off for an archive like this. It brings in about fifty crates, and the appender does not use it: `DirSegments` writes with blocking calls on the appender's own writer thread, which is already the isolation such a caller needs.

The crate builds with Rust 1.87 or later, and for `aarch64-unknown-linux-musl` with and without default features.

## What an archive needs, and what provides it here

| Need | Here |
|---|---|
| Carry on in a directory that earlier runs wrote to | `DirSegments::attach(dir, prefix)`, then `Appender::spawn(segments, channels, opts.first_segment(found.next_segment))` |
| A fixed set of topics | `appender::Channels`, fixed at spawn. Nothing that arrives later can add a topic. |
| Append without waiting | `Appender::try_append(header, data) -> Result<Admitted, Rejected<Entry<B>>>` |
| Records and the cursor that covers them, atomically | `Appender::try_append_unit(entries)`, with the cursor as one more message on its own channel |
| A reason for every refusal, and the input back | `Rejected<T> { reason, input }`, where the reason is `Full`, `TooLarge`, `UnknownChannel`, `Closing` or `Failed`. There is no "unmounted": an appender exists only while its storage does. |
| Status | `Appender::status() -> Status`, read from memory |
| Knowing when a record can be read | `Admitted::seq` against `Status::readable_seq`, or `Appender::wait_readable(seq, timeout)` |
| Browse, newest first | `IndexedReader` with `Query::topics`, `time_range` and `Order::ReverseLogTime`, one reader per segment via `Live::open` |
| Replay from a cursor | The same with `Order::LogTime` and a `time_range` starting after the cursor |
| Stop, with or without a durability barrier | `Appender::finish(sync)`, or `request_finish` then `wait_finished(timeout)` |
| Payloads in shared buffers | `Appender<B>` for any `B: AsRef<[u8]> + Send + 'static`, so `Appender<bytes::Bytes>` or `Appender<Arc<[u8]>>` queues shared buffers without copying |

`examples/archive.rs` runs all of this against a temp directory: producers that count rejections, batches with cursors from a source that is catching up, paging newest-first while the archive is open, eject, a torn file, and resuming from the cursor that survived.

Everything here is synchronous and uses no async runtime. The `try_` calls and `status` never wait on storage and are safe to call from an async worker thread. Reads, `spawn`, `finish` and `wait_*` do wait; run them on threads that are allowed to block.

## Guarantees

- **Admitted, readable, synced.** Kept separate as described in the README. `readable_seq` advances only after the sink confirms a whole chunk and its message indexes are written. A failed or partial write never advances it (`tests/appender.rs`, storage-failure test).
- **Zero explicit syncs outside eject.** `Sink::sync` and `Segments::barrier` are called only from `finish(true)`: once on the last segment, once for earlier rotated segments and the directory. Tests count these calls through an instrumented sink and assert zero during appends, idle periods, rotation, handle drops and `finish(false)`.
- **Nothing forces a partial chunk out.** A chunk closes when it reaches its size, when the next message or unit would not fit, when it reaches the message-count cap (`WriteOptions::chunk_messages`), or at finish. There is no timer.
- **Oversized records.** A message or unit larger than the chunk size gets a chunk to itself.
- **Bounded memory.** The queue is bounded by jobs and by bytes; the writer holds at most one open chunk plus what the sink has not yet accepted. With the blocking sink that second part is zero.
- **Finish.** Admission closes atomically, every admitted job is written, the last partial chunk is written, the segment is sealed, then the barrier runs if asked. All callers get the same result. A caller that times out does not cancel it. The request uses no queue space.
- **Removal mid-write.** A write error stops the writer thread. Later appends return `Failed`, every `finish` caller gets the same error, and the producers are untouched because they never waited on the writer.
- **Restart.** `DirSegments::attach` lists the directory and fails if it cannot list all of it; it never takes a partial listing for the archive. It numbers the next segment one past the highest present. `DirSegments` creates segment files exclusively, so a number that is somehow taken fails the new segment and never truncates the old one. Working back from the newest, every unfinished segment is sealed in place, including one whose creation was interrupted before its header was complete, which becomes a valid empty file. A segment that is not recognizably MCAP is reported in `Attach::unreadable` and left untouched, and recording continues after it. The files attach repaired are synced by the next barrier along with the new ones.
- **Crash.** A chunk is the unit that survives or does not. `repair_file` cuts a torn tail at the last whole chunk, rebuilds any message indexes that were cut off, and seals the file. Damage in the middle is reported as a gap with its offset and length; the bytes stay where they are.

## Mapping records onto MCAP

- One channel per stable topic. Kind and origin are natural topic components, since queries filter by topic.
- `log_time` is the only thing queries order and filter by. Use your own sequence number as `log_time` if browsing "by sequence, descending" must be exact; the exclusive bound in `time_range(..last_seen)` then gives a precise continuation token. Source time can go in `publish_time`, which is stored but not indexed.
- The event's original bytes are the message payload, untouched.
- A replay position is a message on a cursor channel, in the same unit as the records it covers. The newest cursor is one `ReverseLogTime` read (`last_cursor` in the example).

## What the caller still has to build

These are outside an MCAP library, or need decisions only the caller can make:

- **A persistent sequence.** `Admitted::seq` counts jobs since this appender was spawned and starts again with the next one. It is for waiting on `readable_seq`, nothing more. A per-event sequence that survives restarts is the caller's, and belongs in `log_time`.
- **Lookup by ID and duplicate detection.** MCAP indexes hold a timestamp and an offset per message. Finding a record by an ID of its own, or noticing that an ID arrived twice with different bytes, needs an index the caller keeps, by the same means as the browse index below.
- **A browse index that avoids payload chunks.** A query reads the chunks its rows are in, and a topic shares chunks with every other topic, so listing 30 rows can decompress a megabyte. The library provides the place for an index and leaves its contents to the caller: wrap `DirSegments` in a `Segments` of your own and override two methods. `wrote(segment, header, data)` sees every message on the writer thread as it is written; build the short row there, and keep the active segment's rows in memory for the live tail. `sealing(segment)` returns attachments that are stored after the segment's last chunk and listed in its summary, so a reader fetches them with `IndexedReader::attachment` and touches no message chunk. `tests/segments.rs` has a complete example in forty lines. A segment that was repaired after a crash has no such attachment; rebuild its rows by reading it once.
- **Continuity of what is replicated in.** The library stores what it is given, in the order given. Checking that a batch continues from the recorded cursor, and handling gaps and overlaps, is the caller's job before it calls `try_append_unit`.
- **Retention.** Segments are files; deleting old ones is the caller's decision, as is copying the newest cursors forward before the last segment holding them is deleted. `DirSegments::barrier` skips files that have been removed.
- **Separate streams.** Separate channels, or a second appender on its own directory.
- **Reading across segments.** One `IndexedReader` per segment, newest or oldest first as needed; see `browse` in the example.
- **Unmount.** `finish(true)` reports once the writer's file handles are synced and closed. Readers hold their own handles; drop them first. Unmounting, and verifying it, stays with whatever manages the device.

## Not yet measured

- Compression ratio on real data is not measured by this crate's own tests, which use synthetic events. One caller's replay of 12.2 MiB of its recorded events stored them in 2.9 MiB with LZ4 (4.3x) and 2.7 MiB with Zstandard (4.6x), every payload returned exactly.
- On a device: resident memory, physical sectors written per input byte, failing storage, and a real power cut. See below for what has been run on one.

## Measured on a small aarch64 device

`safe-mcap-check` (see the README), built static for `aarch64-unknown-linux-musl` and run on a four-core router-class board (Cortex-A53-class cores, under 1 GiB of RAM, musl, a kernel built without io_uring) against a USB 3 flash stick formatted ext4 with `data=ordered`. Every stage passed. The events are synthetic JSON, about 150 bytes each with a 4 KiB snapshot every 200th, offered by three threads as fast as they were admitted.

| | Zstandard | LZ4 |
|---|---|---|
| Admitted | 5.6 MiB/s, 34,000 events/s | 26.9 MiB/s, 165,000 events/s |
| Size on disk | 2.39x smaller | 2.28x smaller |
| Hand-off (`try_append`), 99.9% of calls | under 33 us | under 33 us |
| Hand-off, worst | 2.7 ms | 3.7 ms |
| Syncs before the barrier, across a rotation | 0 | 0 |
| Barrier at finish | 33 s for 26.8 MiB | 16 s for 14.0 MiB |
| Checked read-back, cold cache | 25 MiB/s of payload | 52 MiB/s of payload |
| Newest 30 rows, cold / warm | 67-110 ms / 15-25 ms | 132 ms / 8 ms |
| Newest 30 rows while writing, worst | 28 ms | 16 ms |
| Repair of a torn 16 MiB segment | 2.0-2.7 s | 0.7 s (14 MiB) |

What these say:

- **The stick, not this crate, sets the cost of a barrier.** It takes about 1 MiB/s through a sync (0.3 to 1.6 across runs; `dd conv=fsync` gave 0.8), while it reads at 64 to 90 MiB/s. Everything above was written within seconds, so none of it had reached the stick before the barrier. At real event rates the kernel's own writeback will have moved most of it already, but an eject right after a burst waits about a second per unsynced MiB.
- **Compression is the ceiling on ingest**, on one core: the writer thread was busy for the whole run. Both ceilings are far above the event rates such a device sees. The worst hand-offs are a thread waiting for a CPU on a box with every core busy, not a wait for storage.
- **No io_uring on that kernel.** A build with the `io-uring` feature selected its epoll fallback there and passed as well; it gains nothing over blocking writes on this storage, so leave the feature off.
- **A removable mount may be `noexec`.** This one was, so the binary ran from a tmpfs and took the stick as its data directory.
- Two earlier Zstandard runs read back cold at 4.5 and 12.5 MiB/s instead of 25. The cause was not isolated; the stick was shared with the running system throughout.
- The table is from earlier builds optimized for speed, Zstandard-only (875 KB) and all features (1.1 MB). The compact build, `cargo small-aarch64` (LZ4 only, optimized for size, 690 KB), passed the same checks on the same stick across a rotation. It admitted 24.8 MiB/s where the speed-optimized LZ4 build admitted 27.9.
