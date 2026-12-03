# Benchmark results

All results below were produced by the tools in this repository and can be reproduced with the commands shown.
Numbers are medians of repeated runs unless stated otherwise.

## 1. Market data server at scale (Linux)

Run on GitHub Actions ([run 37922691655](https://github.com/AltamashZahid/C-Deribit-Engine/actions/runs/37922691655)),
workflow **Load test**, script [`scripts/load_test.sh`](scripts/load_test.sh).

```
host: Linux 6.17.0-1022-azure x86_64      (GitHub-hosted Ubuntu 24.04 runner)
cpus: 4  (AMD EPYC 7763)
server threads: 2, client threads: 2, window: 10 s, runs: 3
```

The synthetic feed is sized so that every row asks the server for the same 100,000 msg/s in total
(clients × updates per second):

| Clients | Feed (upd/s) | Wanted msg/s | Delivered msg/s | MB/s | p50 | p99 | p99.9 | Conflated | Dropped |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | 10,000 | 100,000 | 98,086 | 37.9 | 110 µs | 283 µs | 397 µs | 2% | 0 |
| 100 | 1,000 | 100,000 | 99,969 | 38.5 | 438 µs | 1.10 ms | 1.92 ms | 0% | 0 |
| 500 | 200 | 100,000 | 99,999 | 38.5 | 1.95 ms | 5.05 ms | 6.49 ms | 0% | 0 |
| 1000 | 100 | 100,000 | 100,000 | 38.5 | 3.90 ms | 8.52 ms | 9.57 ms | 0% | 0 |

**What it shows**
- **Throughput holds flat from 10 to 1000 clients.** The server delivered essentially all 100k msg/s requested,
  on 2 I/O threads, with no client dropped.
- **Almost nothing was conflated** (0–2%). Clients kept up, so they received every update rather than
  merged snapshots.
- **Latency grows with the number of clients, roughly linearly.** Each update has to be written to every
  subscriber, and the last client in line waits for the writes ahead of it. At 1000 clients and 2 threads,
  p50 3.9 ms implies about 8 µs per WebSocket write per thread. This is the cost of a large fan-out from one
  process, not queueing (nothing was conflated or dropped). More I/O threads would shorten it.
- Server and load generator share the same 4 vCPUs, so these numbers are a lower bound for a dedicated server.
- The engine process used ~170% CPU, but that includes the synthetic feed generator, which spin-waits to keep
  its pacing exact. So it doesn't mean the server threads were saturated.

Latency is measured from the moment the engine received (here: generated) the update to the moment the
client process read it, using the system-wide monotonic clock on the same host.

**Reproduce:** Actions → *Load test* → *Run workflow*, or locally on Linux:
```sh
CONFIGS="10:10000 100:1000 500:200 1000:100" RUNS=3 bash scripts/load_test.sh build load-results
python3 scripts/summarize_load.py load-results/results.csv load-results/machine.txt
```

## 2. Market data server on Windows (laptop)

Intel i5-13500H (16 logical CPUs), Windows 11, 4 server threads, 4 client threads, server and clients on the
same machine. Median of 3 runs each:

| Clients | Feed (upd/s) | Delivered msg/s | p50 | p99 | Dropped |
|---:|---:|---:|---:|---:|---:|
| 10 | 10,000 | 55,000 | 186 µs | 487 µs | 0 |
| 100 | 1,000 | 54,000 | 1.5 ms | 3.2 ms | 0 |
| 250 | 400 | 50,000 | 3.9 ms | 8.2 ms | 0 |

Windows tops out at about 55k msg/s regardless of server thread count (4 → 8 made little difference). The 4-vCPU
Linux runner delivers ~100k msg/s with half the server threads. The limit on Windows is its loopback TCP
stack, not the engine. Past that point the server conflates (slow clients get fewer, current snapshots) instead
of dropping anyone.

## 3. Hot path, offline (`engine_bench 500000`)

Pure CPU time, no network. Same Windows laptop, GCC 16.2 `-O3`. `ns/op` comes from an untimed pass; the
percentiles come from a separately timed pass and include one clock read (~40 ns) at 100 ns timer resolution.

| Operation | ns/op | p50 | p99 |
|---|---:|---:|---:|
| Order book `set_level` (1000-level book, updates near top) | 39 | 100 ns | 100 ns |
| Parse Deribit book frame, arena allocator | 1,055 | 0.9 µs | 1.5 µs |
| Parse Deribit book frame, default allocator | 1,784 | 1.8 µs | 4.7 µs |
| Parse + apply book frame to the order book | 1,990 | 1.4 µs | 2.8 µs |
| Build top-10 client message | 1,403 | 1.4 µs | 3.3 µs |
| MPMC queue push + pop | 13 | — | — |
| Latency histogram `record` | 26 | — | — |
| `LOG_INFO` call (async logger, cost to the caller) | 228 | 201 ns | 299 ns |

## 4. Live Deribit Testnet (from India)

Windows laptop on Wi-Fi, authenticated Testnet account.

| Measurement | p50 | p90 |
|---|---:|---:|
| Order placement round trip (`bench orders`, 20 orders) | 229 ms | 237 ms |
| Cancel round trip | 224 ms | 233 ms |
| **Tick-to-send, engine:** book frame received → order serialised (`bench loop`, 30 iterations) | **38 µs** | 59 µs |
| Socket write: WebSocket framing + TLS + Windows `send()` | 141 µs | 182 µs |
| Tick-to-ack: book frame received → order acknowledged | 216 ms | 258 ms |

The round trips are the India ↔ London network. A raw 300-byte `send()` to Deribit takes 133 µs on this Wi-Fi
link (15 µs on loopback), which is most of the socket-write row. On the live feed the engine's own path runs on
cold caches, because Testnet updates arrive ~0.6 s apart. That's why it shows 38 µs, against ~1.5 µs warm offline.

### Re-run with 300 iterations (December 2026)

The 30-iteration run above is too short for tail percentiles, so `bench loop BTC-PERPETUAL 300` was run again.
Same laptop and Wi-Fi link, but the native Windows (MSYS2) toolchain was no longer installed, so this run is a GCC
Release build under **WSL2** (Linux 6.18, a Hyper-V VM with NAT networking). A different OS and network stack
than the row above, so the two runs are not a like-for-like comparison.

| Measurement (300 iterations, all 300 completed) | p50 | p90 | p99 | max |
|---|---:|---:|---:|---:|
| **Tick-to-send, engine:** book frame received → order serialised | **57 µs** | 91 µs | 195 µs | 246 µs |
| Socket write: WebSocket framing + TLS + Linux `send()` in WSL2 | 65 µs | 120 µs | 244 µs | 447 µs |
| Tick-to-ack: book frame received → order acknowledged | 220 ms | 224 ms | 237 ms | 407 ms |

**Order message size:** the `private/buy` request is **173 bytes** of JSON-RPC payload on average (max 174; it varies
with the request id's digits). That's before WebSocket framing (8 bytes for a masked client frame of this size) and
TLS record overhead (about 22 bytes with AES-GCM), so roughly 200 bytes on the wire. `bench loop` now prints it, from
the client's `timed_sends` / `timed_send_bytes` counters.

How to read it:
- The p50 is 57 µs here against 38 µs on native Windows. Both runs measure the same code on cold caches, one order
  every ~0.6 s. The difference is the platform: the VM, and a different allocator and scheduler. 30 samples are also
  too few for the median to be stable to a few µs. The fair summary is **tens of microseconds, cold, against ~1.5 µs
  warm offline**, with a p99 under 200 µs.
- The socket write is faster under WSL2 (65 µs vs 141 µs) because `send()` only hands the bytes to the VM's
  virtual NIC; the Windows host does the real Wi-Fi send outside what the engine can time.
- Tick-to-ack is unchanged at ~220 ms: it's the India ↔ London round trip.

## 5. Tick recorder and replay (December 2026)

Machine: i5-13500H laptop (16 logical CPUs), Linux 6.18 under **WSL2**, GCC 15.2, Release build. Files written to
the WSL2 ext4 disk.

### Offline (`engine_bench 200000`, 3 runs)

Frames are generated Deribit `book.BTC-PERPETUAL.100ms` changes, 6 levels each, mean 375 bytes, applied to a
1000-level book.

| Measurement | Run 1 | Run 2 | Run 3 |
|---|---:|---:|---:|
| parse + apply, p50 / p99 | 1.4 / 3.4 µs | 1.4 / 3.0 µs | 1.6 / 3.1 µs |
| parse + apply **+ record**, p50 / p99 | 1.5 / 2.4 µs | 1.5 / 2.1 µs | 1.5 / 2.0 µs |
| `recorder.record()` alone, p50 / p99 | 112 / 615 ns | 112 / 615 ns | 112 / 599 ns |
| Recorder sustained, producer waits for space (no drops) | 621k rec/s, 267 MB/s | 691k rec/s, 298 MB/s | 513k rec/s, 221 MB/s |
| Replay at max speed, file → books (200,001 updates, 86 MB) | 308k msg/s | 339k msg/s | 269k msg/s |

- Recording adds **about 0.1 µs at p50** to a warm parse + apply. The p99 with recording came out lower than
  without in all three runs; that is run-order noise, not a speed-up.
- When records are offered faster than the disk can take them (the untimed flood loop offers ~3M records/s), the
  ring fills and **records are dropped, never blocked**: ~22% of 800k in that loop. That's the design working;
  the sustained row is the real write capacity, about 500–700k records/s, against a live feed of tens per second.
- Replay costs ~3–4 µs per message, more than parse + apply alone, because it also reads the file, checks the
  CRC (byte-wise table, ~375 bytes) and copies the payload.

### Live Deribit Testnet

5 instruments (BTC-PERPETUAL, ETH-PERPETUAL, BTC_USDC-PERPETUAL, ETH_USDC-PERPETUAL, SOL_USDC-PERPETUAL),
`book.*.100ms` plus trades, `deribit_engine --no-cli --duration 150 --subscribe ...` with and without `--record`,
**alternating** so a change in Testnet traffic doesn't masquerade as recording cost. Metric: `md parse+apply`,
frame received → book updated (recording happens inside that window).

| Run | Updates | p50 | p90 | p99 |
|---|---:|---:|---:|---:|
| Round 1, without recording | 1,897 | 25.9 µs | 49.7 µs | 101 µs |
| Round 1, with `--record` | 1,913 | 34.3 µs | 53.8 µs | 112 µs |
| Round 2, without recording | 1,879 | 30.0 µs | 47.6 µs | 101 µs |
| Round 2, with `--record` | 1,852 | 33.3 µs | 52.7 µs | 141 µs |

- **Live, recording costs about 3–8 µs at p50**, far more than the 0.1 µs offline. Live updates arrive tens of
  milliseconds apart, so each one runs on cold caches: the frame copy, the ring's cache lines and the recorder's
  state all miss. An earlier pair of 180 s runs (before the ring was pre-faulted) showed the same gap
  (29.4 → 35.3 µs p50), so first-touch page faults were not the main cause. The recorder thread waking every
  0.5 ms to poll is another candidate. Attributing it properly needs per-stage timestamps (Phase 3).
- Each recorded session: ~2,300 records in 150 s, **0 dropped**, `ticktool verify` OK.
- Replaying a 180 s recording (2,496 records: 5 snapshots, 2,060 changes, 426 trades) at max speed took 10 ms and
  rebuilt all 5 books as valid; `--speed 1` replays it in real time (10 s of log in 10.1 s).

## Design decisions these measurements drove

| Finding | Change |
|---|---|
| A lagging client sat on a 256-message backlog (40 ms stale) | Latest-value conflation: ≤ 1 pending update per instrument per client → p50 124 µs at the same load |
| `std::format` for doubles cost 3.4 µs per message | `std::to_chars` → 1.4 µs |
| Tick-to-send of 186 µs looked like slow code | Instrumented each stage: the OS send call was 100–220 µs, so the metric was split into engine time and socket time |
| A shard-per-thread server looked better for many clients | Alternating A/B test: +15–20% throughput but ~35% higher latency, so the simpler strand design was kept |
| Low-rate synthetic feeds were bursty on Windows (sleep oversleeps ~15 ms) | Generator spin-waits for gaps < 20 ms; the 250-client result was corrected from 26k to 50k msg/s |
| Parallel builds ran out of RAM | Documented `-j 4` |
