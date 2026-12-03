# C++ Deribit Engine

[![CI](https://github.com/AltamashZahid/C-Deribit-Engine/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/AltamashZahid/C-Deribit-Engine/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

A low-latency trading engine in C++20 for the [Deribit](https://www.deribit.com) **Testnet**. It keeps one
TLS WebSocket session to Deribit for order management and live market data. It maintains local order books
from the incremental feed. It re-broadcasts those books to any number of local clients through its own
WebSocket server.

```
                        ┌──────────────────────── deribit_engine ─────────────────────────┐
 wss://test.deribit.com │  Deribit I/O thread (single-threaded, lock-free hot path)       │
 ◄────── JSON-RPC ─────►│   TLS WebSocket ─► arena JSON parse ─► OrderBook (flat vectors) │
   orders, auth,        │        ▲                                   │ book handler       │
   book.* stream        │        │ requests (dispatch)               ▼                    │
                        │   CLI / strategy                build message once (to_chars)   │
                        │                                            │ shared_ptr         │
                        │  Market data server (N threads, one strand per client)          │
                        │   per-client latest-value queue (conflation) ─► async_write ────┼──► ws://127.0.0.1:8080
                        │  Async logger: lock-free MPMC queue ─► background writer thread │      local clients
                        └─────────────────────────────────────────────────────────────────┘
```

## Features

**Trading (Deribit JSON-RPC over WebSocket)**
- Place, cancel, modify (edit) orders: limit and market, post-only, reduce-only, labels
- Cancel all / by instrument / by label; open orders, positions, account summary
- Order book snapshots, instrument lists, plus any raw JSON-RPC method (`call ...`)
- Supports all Deribit instrument kinds (futures, perpetuals, options, spot)

**Market data**
- Subscribes to `book.<instrument>.100ms` and maintains a local order book per instrument
- Sequence checking (`prev_change_id`): a gap or crossed book triggers an automatic resubscribe for a fresh snapshot
- Built-in WebSocket server: clients subscribe per instrument and get a top-10 snapshot on every update
- Demand-driven: the engine streams an instrument from Deribit only while someone is subscribed (reference-counted)

**Idempotent orders**
- An order with an idempotency key (`OrderRequest::idempotency_key`, CLI `key=NAME`) is placed on the exchange **at most once**,
  however often it is resubmitted. Deribit has no server-side idempotency key, so the engine builds one from three primitives:
  the key is sent as the order's `label`, every keyed order carries `valid_until`, and `private/get_order_state_by_label`
  shows afterwards whether an order with that label exists.
- Resubmitting a placed key returns the original order without sending anything; resubmitting while it is in flight shares
  its outcome; an exchange rejection frees the key for a retry.
- When the outcome is unknown (timeout, connection lost) a resubmit is held until `valid_until` has passed, which is the point
  from which the exchange can no longer execute the order. Then the label is looked up: found means it is replayed, not found
  means it provably never executed and only then is it sent again. The engine also does this check by itself after reconnecting.
- Limits: keys live in memory (24 h by default), and the label lookup only sees orders closed in the last 30 minutes, so an outcome
  that stays unknown longer than that is reported as unverifiable rather than guessed.

**Strategies**
- Pluggable `Strategy` interface ([strategy.hpp](src/strategy/strategy.hpp)): `on_book`, `on_order_update`, `on_trade`, `on_timer`,
  with a small context for `place_order` / `cancel` / `edit` / `cancel_by_label`
- Every callback runs on the Deribit I/O thread, before the market-data fan-out: no locks and no thread hop between a book
  update and the order it triggers. Orders are stamped with the triggering frame's receive time, so they show up in tick-to-send.
- Enable, disable or swap a strategy at runtime from the CLI. A strategy that throws is logged and disabled, and responses
  arriving after a strategy stopped are dropped instead of reaching a destroyed object.
- Example: `toplog` logs best bid/ask changes plus the account's order and trade updates. It places nothing by default;
  `probe` rests one post-only order 1% under the bid and cancels it on stop.

**Risk alerts**
- A risk monitor watches the account for conditions that can turn into a large loss and tells you when they appear,
  escalate, or clear:
  - **margin usage:** maintenance margin / equity per currency (warning 50%, critical 80%; Deribit liquidates at 100%)
  - **drawdown:** equity below this session's peak (warning 5%, critical 10%)
  - **liquidation distance:** each position's mark price vs its estimated liquidation price (warning 10%, critical 5%)
- Inputs: `user.portfolio.<currency>` notifications (equity and margin in real time) plus a `private/get_positions` poll
  every 5 s, because liquidation prices move with the market without any notification.
- Every alert goes to: a highlighted block in the terminal (with the bell), the log file, every client of the local
  WebSocket server as `{"type":"alert",...}`, and optionally `ALERT_COMMAND`, which gets the alert JSON on stdin
  (e.g. `curl ... -d @-` to a Slack webhook). Delivery runs on its own thread, so a slow webhook never delays trading.
- Levels use hysteresis (a value must move 10% back inside a threshold to clear), so a value hovering at the line
  doesn't flood you. A breach that persists is repeated every 5 minutes.
- `risk test` sends a test alert through every channel, so you can check the setup without a real loss.
  All thresholds are configurable in `.env` (`RISK_*`) and at runtime (`risk set margin_warn 0.4`).

**Tick recorder and replay**
- `--record DIR` writes every `book.*` and `trades.*` frame (raw bytes, as received) to an append-only binary log:
  56-byte header with sync marker, CRC-32, sequence number, instrument id, message type, exchange / steady /
  wall timestamps. Files rotate by size (1 GiB) and UTC day; each repeats the instrument dictionary; a `.idx`
  sidecar indexes them by second.
- The Deribit I/O thread only copies the frame into a preallocated **lock-free SPSC byte ring**; a recorder thread
  computes CRCs and writes. A full ring drops and counts rather than blocking, and the sequence gap shows it.
- `--replay DIR [--speed 0|1|10]` feeds a log back through the same parser, book code and fan-out, at max speed
  or original timing. Damaged records are detected by CRC and skipped; a truncated tail is reported.
- `ticktool info|verify|dump` inspects logs; `verify` exits non-zero on any corrupt, truncated or missing record.
- Measured: `record()` 112 ns p50; +0.1 µs to a warm parse + apply; +3–8 µs p50 on the live, cold path; sustained
  500–700k records/s to disk; replay 269k–339k msg/s. Details in [BENCHMARKS.md](BENCHMARKS.md#5-tick-recorder-and-replay-december-2026).

**Reliability**
- Reconnect with exponential backoff and jitter. Re-authenticates and resubscribes automatically.
- Requests made while disconnected are queued and sent after reconnect. Requests in flight when the link
  dropped fail with `disconnected` and are never blindly resent, because resending an order could duplicate it.
- Per-request deadlines, plus client-side token buckets for Deribit's matching-engine and non-matching limits.
  A `too_many_requests` (10028) reply is retried with backoff.
- Answers Deribit heartbeats (`test_request`) and tears down a silent connection. Refreshes OAuth tokens before they expire.
- Slow server clients get conflated (latest-value) updates. A client that floods requests without reading is dropped,
  so memory stays bounded.
- TLS certificates are verified: Windows root store, OS default paths on Linux, or a custom CA file.

**Measurement**
- Wait-free log-linear latency histograms (HdrHistogram-style, ±3%) on every stage
- `engine_bench`: offline hot-path micro-benchmarks
- `md_client_bench`: multi-client load generator for the WebSocket server
- `bench orders` / `bench loop` CLI commands: live order round-trip and tick-to-trade measurements

## Performance

Headline numbers. Full tables, test setup and analysis are in **[BENCHMARKS.md](BENCHMARKS.md)**.

**Market data server, Linux** (4-vCPU GitHub runner, 2 server threads, 100k msg/s asked of the server in every row,
median of 3 runs, [Load test run](https://github.com/AltamashZahid/C-Deribit-Engine/actions/runs/37922691655)):

| Clients | Delivered msg/s | p50 | p99 | Dropped |
|---:|---:|---:|---:|---:|
| 10 | 98,086 | 110 µs | 283 µs | 0 |
| 100 | 99,969 | 438 µs | 1.10 ms | 0 |
| 500 | 99,999 | 1.95 ms | 5.05 ms | 0 |
| 1000 | 100,000 | 3.90 ms | 8.52 ms | 0 |

**Hot path, offline** (`engine_bench`, i5-13500H laptop): order book update **39 ns**, Deribit book frame
parse + apply **1.4 µs** p50, arena JSON parse 1.7× faster than the default allocator, async log call **228 ns**.

**Live Deribit Testnet** (from India): engine tick-to-send (book update → order ready to send) **38 µs** p50 on native
Windows (30 iterations). A 300-iteration re-run under WSL2 gave 57 µs p50 and 195 µs p99. The order message is 173 bytes of JSON.
Order round trip 229 ms, nearly all of it the India ↔ London network.

Testnet's order books are thin, at about two `book.100ms` updates per second for BTC-PERPETUAL. Use the synthetic feed to load-test.

## Design

The short version of each decision is below. [GUIDE.md](GUIDE.md) explains the reasoning, with code references.

| Topic | Decision | Read more |
|---|---|---|
| Threading | One Deribit I/O thread owns the socket, books and order state, so the hot path takes no locks | [Threading model](GUIDE.md#threading-model) |
| Market data path | Arena JSON parse, sequence check, flat order book, strategy, then fan-out | [One market-data update end to end](GUIDE.md#2-following-one-market-data-update-end-to-end) |
| Order path | `asio::dispatch` (inline on the I/O thread), auth/connection/rate-limit checks, never blind resends | [Following one order](GUIDE.md#3-following-one-order) |
| Order book | Flat sorted vectors with the best price at the back, not `std::map` | [Order book](GUIDE.md#order-book-flat-sorted-vectors-best-price-at-the-back) |
| Logging | Stack-formatted records, lock-free MPMC queue, writer thread, drop instead of block | [The asynchronous logger](GUIDE.md#the-asynchronous-logger) |
| Measurement | Log-linear histograms; engine time and OS socket time reported separately | [Latency histogram](GUIDE.md#latency-histogram), [How the numbers were measured](GUIDE.md#5-how-the-numbers-were-measured-and-what-they-dont-mean) |
| Rate limits | Token bucket per Deribit limit class, plus backoff on 10028 | [Rate limiting](GUIDE.md#rate-limiting-token-bucket) |
| Recovery | Backoff with jitter, per-connection objects, heartbeats, token refresh | [Reconnect and session recovery](GUIDE.md#reconnect-and-session-recovery) |
| Fan-out | Serialise once, share by pointer, one strand per client, latest-value conflation | [WebSocket server](GUIDE.md#websocket-server-shared-payload-strands-conflation-demand) |
| Strategies | Callbacks on the I/O thread, liveness token for late responses | [Strategies](GUIDE.md#strategies-a-plug-in-on-the-io-thread) |
| Idempotency | `label` + `valid_until` + label lookup give at-most-once placement | [Idempotent orders](GUIDE.md#idempotent-orders-placing-each-order-at-most-once) |
| Risk alerts | Margin, drawdown and liquidation distance, delivered off the hot path | [Risk alerts](GUIDE.md#risk-alerts-telling-the-user-before-a-loss-gets-big) |
| Tick recorder | Raw frames into a lock-free SPSC ring, CRC-checked log, replay through the live pipeline | [Tick recorder and replay](GUIDE.md#tick-recorder-and-replay) |
| Testing | Fake Deribit server with real TLS, model-checked order book, sanitizers in CI | [Testing strategy](GUIDE.md#6-testing-strategy) |

### Decision flow: from a book update to an order on the wire

Everything here runs inline on the Deribit I/O thread. When the strategy decides to trade, the order is written
before the update is fanned out to local clients.

```mermaid
flowchart TD
    A["Book frame arrives<br/>recv_ns stamped on the I/O thread"] --> B["Parse into the frame arena"]
    B --> C{"prev_change_id matches<br/>the book's change_id?"}
    C -- no --> R["Invalidate the book and<br/>resubscribe for a fresh snapshot"]
    C -- yes --> D["Apply to the flat order book"]
    D --> E{"Book crossed?"}
    E -- yes --> R
    E -- no --> F{"Strategy::on_book:<br/>trade on this update?"}
    F -- no --> P["Fan out to local clients"]
    F -- "yes: place_order(recv_ns)" --> G{"Idempotency key already<br/>placed or in flight?"}
    G -- yes --> H["Replay or share that outcome:<br/>nothing new is sent"]
    G -- "no, or no key" --> I{"Shutting down?"}
    I -- yes --> X["Fail with shutting_down"]
    I -- no --> J{"Connected and<br/>authenticated?"}
    J -- no --> W["Park in the waiting queue:<br/>sent after reconnect and auth"]
    J -- yes --> K{"Token available in the<br/>rate-limit bucket?"}
    K -- no --> T["Queue it and arm a timer<br/>for the next token"]
    K -- yes --> S["Serialise and write<br/>tick-to-send recorded"]
    S --> P
```

### Server fan-out

One update is serialised once and shared by every subscriber. Each client has its own strand and at most one
pending update per instrument.

```mermaid
flowchart LR
    U["Book update applied<br/>on the I/O thread"] --> Q{"Anyone subscribed<br/>to this instrument?"}
    Q -- no --> Z["Skip: nothing serialised"]
    Q -- yes --> M["build_book_message once:<br/>top 10 levels via std::to_chars"]
    M --> L["publish: copy the subscriber list<br/>under the mutex, share one<br/>shared_ptr payload"]
    L --> S1["Session 1 strand"]
    L --> S2["Session 2 strand"]
    L --> SN["Session N strand"]
    S2 --> C{"Update for this instrument<br/>still queued?"}
    C -- yes --> CF["Replace it in place<br/>(conflation)"]
    C -- no --> QF{"Queue at max_queue?"}
    QF -- yes --> D["Disconnect the client<br/>that never reads"]
    QF -- no --> WR["Append and async_write;<br/>fan-out latency recorded"]
```

### Threading

Solid arrows are the paths a market-data update or an order takes; dotted arrows are logging.

```mermaid
flowchart LR
    subgraph CLI["Main / CLI thread"]
        cli["Commands from stdin;<br/>waits on futures"]
    end
    subgraph IO["Deribit I/O thread (1)"]
        ws["TLS WebSocket, JSON-RPC,<br/>pending requests, rate limits"]
        ob["Order books"]
        st["Strategy callbacks"]
        rk["Risk monitor checks"]
    end
    subgraph SRV["Server threads (N)"]
        ses["Client sessions,<br/>one strand each"]
    end
    subgraph NOT["Notifier thread"]
        nt["Alert sinks: terminal, log,<br/>clients, ALERT_COMMAND"]
    end
    subgraph LOG["Logger thread"]
        lw["Log file and console"]
    end
    subgraph REC["Recorder thread (with --record)"]
        rw["CRC + tick log files"]
    end
    cli -- "asio::dispatch / post" --> ws
    ws -- "callbacks complete futures" --> cli
    ws --> ob --> st
    st -- "orders written inline" --> ws
    ob -- "publish: shared payload" --> ses
    rk -- "alert queue" --> nt
    nt -- "broadcast" --> ses
    ws -- "raw frames: lock-free SPSC ring" --> rw
    IO -. "lock-free MPMC queue" .-> lw
    SRV -. "lock-free MPMC queue" .-> lw
```

## Building

Requirements: a C++20 compiler (GCC ≥ 13, Clang ≥ 17, MSVC 19.3x), CMake ≥ 3.20, Boost ≥ 1.83 (Asio, Beast, JSON), OpenSSL 3.

**Windows (MSYS2 UCRT64):**
```sh
pacman -S mingw-w64-ucrt-x86_64-{gcc,cmake,ninja,boost,openssl}
cmake -S . -B build -G Ninja
cmake --build build -j 4        # Beast translation units need ~1 GB RAM each; limit -j on small machines
```
On MinGW the executables are linked statically and run without MSYS2 on `PATH`.

**Linux:**
```sh
sudo apt install build-essential cmake ninja-build libboost-all-dev libssl-dev
cmake -S . -B build -G Ninja && cmake --build build
```
Sanitizers: `-DDE_ENABLE_ASAN=ON` (Address + UB) or `-DDE_ENABLE_TSAN=ON`.

## Running

1. Create Testnet API keys at <https://test.deribit.com> → Account → API, with scopes `trade:read_write` and `account:read`.
2. `cp .env.example .env` and fill in `DERIBIT_CLIENT_ID` / `DERIBIT_CLIENT_SECRET`. `.env` is gitignored.
   Without keys, everything public still works: market data, books, instruments.
3. `./build/deribit_engine`

```
> instruments BTC future
> book BTC-PERPETUAL 5
> buy BTC-PERPETUAL 10 60000 post_only label=test     # amount in USD for inverse perpetuals
> buy BTC-PERPETUAL 10 60000 post_only key=my-order-1 # idempotent: repeat after a timeout to retry safely
> keys                                                # remembered idempotency keys and their state
> orders
> modify <order_id> 20 60500
> cancel <order_id>
> positions BTC
> sub ETH-PERPETUAL          # stream into the local book
> top ETH-PERPETUAL
> bench orders BTC-PERPETUAL 20
> bench loop BTC-PERPETUAL 20
> strategy on toplog BTC-PERPETUAL   # add 'probe' to also rest one passive order
> strategy status
> strategy off
> risk                                # risk limits, watched values, where alerts go
> risk test                           # send a test alert through every channel
> risk set liquidation_warn 0.15
> recorder                            # with --record: records written/dropped, current file
> stats
```
Record a session, check it, replay it:
```sh
./build/deribit_engine --record ticks --subscribe BTC-PERPETUAL --subscribe ETH-PERPETUAL
./build/ticktool verify ticks
./build/deribit_engine --replay ticks --speed 0      # max speed; --speed 1 = original timing
```
Run `help` for the full list. Run `deribit_engine --help` for flags: headless `--no-cli`, `--subscribe`,
`--synthetic RATE`, `--port`, `--depth`.

### Market data server protocol

Connect to `ws://127.0.0.1:8080` and send JSON text frames:

```json
{"op":"subscribe","instrument":"BTC-PERPETUAL"}     → {"type":"subscribed","instrument":"BTC-PERPETUAL"}
{"op":"unsubscribe","instrument":"BTC-PERPETUAL"}   → {"type":"unsubscribed","instrument":"BTC-PERPETUAL"}
{"op":"ping"}                                       → {"type":"pong","server_ns":...}
```
Every client also receives risk alerts, subscribed or not:
```json
{"type":"alert","level":"critical","previous":"warning","rule":"liquidation","subject":"BTC-PERPETUAL",
 "value":0.042,"threshold":0.05,"repeat":false,"time_ms":1795000000000,"text":"BTC-PERPETUAL long 1000: mark 60000 is 4.2% ..."}
```
Every update of a subscribed instrument then arrives as a full top-of-book snapshot:
```json
{"type":"book","instrument":"BTC-PERPETUAL","change_id":122393390117,"exch_ts":1791497024149,
 "recv_ns":<engine receive time>,"bids":[[81651,1057520],...],"asks":[[81651.5,1020200],...]}
```

### Benchmarks

```sh
./build/engine_bench 500000                                            # offline hot path
./build/deribit_engine --no-cli --synthetic 10000 &                    # synthetic feed
./build/md_client_bench --clients 10 --instrument SYN-PERP --seconds 10
```

**Linux load test.** `scripts/load_test.sh` sweeps client counts (default 10 / 100 / 500 / 1000). Each config runs
3 times and the median is reported, with server CPU, conflation share and drop count. On GitHub:
**Actions → Load test → Run workflow** runs it on an Ubuntu runner and posts the table on the run's summary page.

## Tests

`./build/unit_tests` runs 75 tests. They cover:
- **Order book:** model-checked against `std::map` over 50k random operations. Also sequence-gap, crossed-book and malformed-message handling.
- **Deribit client:** tested against a **local fake Deribit server that speaks real TLS** with a self-signed certificate
  generated at test time. Covers auth ordering, exchange errors, rate-limit retry, request timeout, gap → resubscribe,
  reconnect + resubscribe with in-flight requests failed, heartbeat replies, and shutdown.
- **Market data server:** subscribe/fan-out/demand ref-counting, protocol errors, conflation for a slow consumer,
  dropping a client that never reads, and prompt shutdown.
- **Idempotent orders:** the fake server gets a small matching engine that records accepted orders by label. Tests check
  that each key is placed once across a resubmit, concurrent duplicates, an ack lost to a disconnect (found, not resent), an order
  lost before the exchange (resent only after `valid_until`), a timeout, a rejection (key freed), and a key reused for a
  different order (refused). Run just these with `./build/unit_tests idempoten`.
- **Strategies:** against the same fake server: book callbacks on the I/O thread, orders recorded in tick-to-send,
  `user.orders` / `user.trades` routing, the timer, a throwing strategy being disabled, late responses dropped after
  disable, and the example strategy's probe order and cancel-on-stop.
- **Risk alerts:** margin, drawdown and liquidation levels with hysteresis, reminders, closed positions clearing their
  alert, runtime limit changes. The notifier's order, drop counting and a throwing sink, the command sink receiving the JSON
  on stdin (with shell metacharacters in the text staying data), the server broadcast reaching unsubscribed clients, and
  the monitor wired to a real client against the fake server (portfolio notification + positions poll).
- **Tick recorder:** CRC check value, the SPSC ring (wrap, full, 200k records across two threads), rotation,
  corrupt and truncated records, index seek, drop accounting, and record → replay through a real client and the
  fake server rebuilding identical books.
- **Utilities:** histogram accuracy and concurrency, a 4-producer/4-consumer MPMC exactly-once check, token bucket, and `.env` parsing.

CI runs them on Linux (GCC; Clang with ASan+UBSan; Clang with TSan) and on Windows (MSYS2).

## Layout

```
src/common/   logger (async, lock-free queue), latency histogram, MPMC queue, token bucket, config/.env
src/deribit/  client (TLS WebSocket JSON-RPC), order book, book feed (snapshot/change/gap logic), TLS roots
src/server/   market data WebSocket server, book message serialisation
src/recorder/ tick recorder (SPSC byte ring, log format, writer thread) and replayer
src/risk/     risk monitor (margin, drawdown, liquidation distance) and alert notifier with its sinks
src/strategy/ Strategy interface + context, StrategyRunner (event routing, lifecycle), example toplog strategy
src/app/      deribit_engine executable: wiring, CLI, live benchmarks
bench/        engine_bench, md_client_bench
tools/        ticktool (inspect and verify tick logs)
tests/        unit + integration tests (fake TLS Deribit server in fake_deribit.hpp)
```

See [GUIDE.md](GUIDE.md) for a walkthrough of the design and the reasoning behind each decision.

## License

[MIT](LICENSE)
