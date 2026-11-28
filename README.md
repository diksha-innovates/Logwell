# Logwell

A small, single-node, high-throughput append-only log aggregator — essentially a
minimal Kafka: TCP producers append records to a durable, segmented on-disk log,
and independent TCP consumers read from it at their own pace, each tracking and
persisting its own byte offset so it can disconnect and resume later without
losing or re-reading messages it already saw.

Written in C++17, built with CMake, Linux-focused (BSD sockets, POSIX files),
no external dependencies beyond the standard library and pthreads.

## The real-world problem this solves

Services that produce events (metrics, logs, audit trails, order events) and
services that consume them rarely run at the same pace, and they fail
independently. If a producer pushes directly into a consumer's inbox:

- A slow or crashed consumer blocks or drops data from a fast producer.
- Multiple consumers (e.g. a real-time dashboard and a batch analytics job)
  can't both read the same stream independently, at different speeds, without
  either duplicating the producer's work or stepping on each other's state.
- A consumer that restarts has no way to know what it already processed.

Logwell decouples the two sides with a durable broker in the middle:

- **Durability**: every record is fsync-able, length-prefixed, and appended to
  a segment file before the producer's write is acknowledged — a broker crash
  doesn't lose acked data, and segment rotation (default 10 MB) keeps any
  single file bounded and makes retention/deletion of old data cheap (just
  delete old segment files).
- **Decoupling**: producers never talk to consumers. They just append to a
  topic; the broker owns the log.
- **Independent offsets**: each consumer persists its own next-read offset to
  a small local file keyed by `(topic, consumer_id)`. Two consumers on the
  same topic never interfere, and a consumer that disconnects for any reason
  resumes exactly where it left off — including messages produced while it
  was offline — because offsets are just byte positions into an immutable log,
  not state held in the broker's memory.

## Architecture

```
                 TCP                                         TCP
 +-----------+  PRODUCE   +----------------------------+   CONSUME   +-----------+
 | Producer  | ---------> |                            | <---------- | Consumer  |
 |    p1     |  <len><pl> |          Broker            |  <off><len> |    c1     |
 +-----------+            |                            |    <pl>     +-----------+
                           |  per-topic append + fan-   |
 +-----------+   TCP       |  out streaming reads        |   TCP       +-----------+
 | Producer  | ---------> |                            | <---------- | Consumer  |
 |    p2     |            |                            |             |    c2     |
 +-----------+            +--------------+-------------+             +-----------+
                                          |
                                          v
                        data/<topic>/seg_00000000000000000000.log
                        data/<topic>/seg_00000000000001048320.log
                        data/<topic>/seg_00000000000002096640.log   (active segment,
                                                                      still growing)
                                          ^
                                          |
                  consumer_offsets/<topic>_<consumer_id>.offset  (one small file
                                                                   per consumer;
                                                                   just an integer
                                                                   byte offset)
```

**On-disk record format** (inside each segment file):

```
[4-byte big-endian length][payload bytes]  [4-byte length][payload]  ...
```

Segment files are named by the cumulative logical byte offset of their first
record (`seg_<20-digit start offset>.log`), so a consumer's offset maps
directly to "which segment file, and where in it" without a separate index —
`offset -> largest segment start <= offset -> seek(offset - start)`.

**Wire protocol** (one TCP connection per client, simple and framed, no
external serialization library):

- Producer: sends `PRODUCE <topic>\n`, then a stream of `[4-byte len][payload]`
  records. The broker appends each one directly to the topic's current
  segment (rotating to a new segment when the size cap would be exceeded) and
  bumps the topic's message/byte counters.
- Consumer: sends `CONSUME <topic> <offset>\n`. The broker locates the segment
  containing that offset, seeks into it, and streams
  `[8-byte offset][4-byte len][payload]` records — including tailing the
  active segment as new data is appended, and rolling over to the next
  segment file once the current one is sealed by rotation.

**Concurrency model**: the broker spawns one thread per client connection.
Each topic has one `TopicLog` with its own mutex guarding appends and segment
rotation; reads are lock-free — they just open the segment file for their
offset and read forward, which is safe because sealed segments are immutable
and the active segment only ever grows.

**Stats**: a background thread snapshots each topic's message/byte counters
every 2 seconds and prints the delta as msgs/sec and KB/sec.

## Build & run

```bash
cmake -B build -S .
cmake --build build
```

Produces three binaries in `build/`: `broker`, `producer`, `consumer`.

Run the broker:

```bash
./build/broker --port 9092 --data-dir data --segment-bytes 10485760
```

Run a producer:

```bash
./build/producer --port 9092 --topic demo --id p1 --count 5000 --size 256
```

Run a consumer (persists its offset under `consumer_offsets/`, resumes
automatically on the next run):

```bash
./build/consumer --port 9092 --topic demo --id c1 --offset-dir consumer_offsets
```

### Full demo

```bash
scripts/demo.sh
```

This starts the broker with 1 MB segments (so rotation is visible without
needing gigabytes of data), runs two producers writing concurrently, runs a
consumer that reads part of the topic and disconnects, produces *more*
messages while that consumer is offline, then reconnects it and shows it
resuming from its saved offset and picking up exactly what it missed — plus a
second, fully independent consumer reading the whole topic on its own offset.
It finishes by printing the broker's measured throughput stats and the
on-disk segment files it produced.

## Real numbers from a demo run

(single MacBook dev machine, loopback TCP, `-O2` build; absolute numbers will
differ on other hardware, but the *shape* — decoupled producers/consumers,
exact resume-from-offset, segment rotation — is architectural, not tuned for
this machine)

```
[producer p1] sent 5000 messages, 1300000 bytes, in 0.052s -> 95885.2 msg/s, 24345.8 KB/s
[producer p2] sent 5000 messages, 1300000 bytes, in 0.069s -> 72788.4 msg/s, 18481.4 KB/s

[consumer c1] read 3000 messages, 804000 bytes, in 0.272s -> 11034.5 msg/s, 2887.9 KB/s
             (then disconnects; persisted offset=780000)

[consumer c2] read 10000 messages, 2680000 bytes, in 0.672s -> 14876.7 msg/s, 3893.5 KB/s
             (independent consumer, reads the whole topic on its own offset)

[producer p1] sent 2000 more messages while c1 was offline

[consumer c1] RESUMES from persisted offset=780000, reads the remaining
              9000 messages (2412000 bytes) in 1.706s -> 5276.4 msg/s, 1380.9 KB/s
              -- zero gaps, zero re-delivery, exactly the messages it missed.

[stats] topic=demo  total_msgs=10000  total_bytes=2560000   rate=4995.8 msg/s  1248.9 KB/s
[stats] topic=demo  total_msgs=12000  total_bytes=3072000   rate=995.0 msg/s   248.7 KB/s

Segment files on disk (1MB rotation size):
  seg_00000000000000000000.log: 1,048,320 bytes
  seg_00000000000001048320.log: 1,048,320 bytes
  seg_00000000000002096640.log: 1,023,360 bytes  (active)
```

## What was hard / interesting (interview talking points)

- **Mapping a logical offset to a physical (segment file, byte position)
  without a separate index file.** Naming each segment by its own cumulative
  starting offset turns offset lookup into "find the largest segment name
  <= offset" plus a seek — no index to keep in sync with the log, no
  corruption risk between index and data.
- **Streaming reads that tail a file still being written.** A consumer's read
  loop has to handle three states on every read: enough bytes are available
  (serve the record), the active segment is still short the next record
  (poll and retry — the writer just hasn't flushed yet), or the current
  segment was just sealed by rotation and the next segment has appeared on
  disk (switch files). Getting the "torn write" case right — a reader
  catching a record whose length prefix is on disk but whose payload isn't
  fully written yet — required re-seeking to the start of that record and
  retrying rather than trusting a short `fread`.
- **Keeping consumer offsets fully decoupled from broker state.** The offset
  is just an integer a consumer process writes to its own local file after
  each record. The broker holds no per-consumer session state at all, which
  is what makes "disconnect for an arbitrary amount of time, come back,
  resume" fall out for free instead of needing explicit session/heartbeat
  logic.
- **Choosing a byte-exact protocol over something like JSON-per-message.**
  Framing with raw big-endian length prefixes avoids a parsing/escaping layer
  entirely and made it straightforward to reuse the exact on-disk record
  format as the wire format for producers, cutting out a serialize/copy step.

## Resume bullets

- Designed and built a single-node, multi-topic log broker in C++17 (segmented
  append-only storage, 10 MB rotation, zero external dependencies) achieving
  over **70,000 msgs/sec** sustained ingest from two concurrent TCP producers
  on commodity hardware.
- Implemented offset-addressable segment storage (`offset -> segment file ->
  seek`) enabling consumers to disconnect and resume with **zero message loss
  and zero re-delivery**, verified end-to-end in an automated demo that
  disconnects and resumes a consumer mid-stream.
- Built independent, persisted per-consumer offset tracking supporting
  multiple consumers reading the same topic at different speeds without
  broker-side session state, demonstrated with two consumers sustaining
  **11,000–15,000 msgs/sec** reads each against a live, growing log.
- Added live broker-side throughput instrumentation (msgs/sec, bytes/sec per
  topic, 2-second rolling window) for at-a-glance operational visibility, plus
  a one-command bash demo exercising concurrent producers, rotation, and
  consumer failover.

## Project layout

```
include/protocol.h    wire-protocol framing helpers (length-prefixed I/O)
include/topic_log.h    segmented append-only log storage for one topic
src/broker.cpp          TCP server: accepts PRODUCE/CONSUME, appends/streams, stats
src/producer.cpp        TCP client: streams generated records to a topic
src/consumer.cpp        TCP client: reads from a persisted offset, saves progress
scripts/demo.sh         end-to-end demo (concurrent producers, resume, stats)
```

## Known limitations (by design, for a focused demo)

- Single broker process, single node — no replication or leader election.
- No compaction/retention policy beyond manual deletion of old segment files.
- No authentication/encryption on the TCP protocol.
- No consumer groups / partition assignment — each consumer id tracks its own
  full-topic offset.
