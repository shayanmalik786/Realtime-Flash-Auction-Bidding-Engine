# Flash-Auction Bidding Engine - CEP 1 Report

## 1. Problem statement

A regional e-commerce company wants a flash-auction feature: **50,000 concurrent bidders** competing for
**limited-stock items** in the **final 10 seconds** of an auction. Their standard HTTP REST API shows
**race conditions, stale reads and server crashes during traffic spikes**. Task: architect and prototype the
**core bidding engine** and the **client-server communication layer**.

## 2. Root-cause analysis of the three reported failures

| Symptom | Root cause in a typical REST design | Consequence |
|---|---|---|
| Race conditions | Handler does `read price -> check -> write price` with an `await` (DB round trip) in between. Concurrent requests read the same state and overwrite each other. | Lost updates: a valid higher bid is silently dropped, or a lower one wins; stock can be oversold. |
| Stale reads | Clients poll (or cache) and decide on a price that is already outdated. | Bidders submit hopeless bids, see wrong "current price", resend; load rises exactly when the system is weakest. |
| Crashes on spikes | Unbounded work per request, one HTTP connection per poll (connection storms), no backpressure, no rate limiting, per-bid broadcast (O(bids x bidders)). | Memory/CPU exhaustion; one hot item takes everything down; state lost on restart. |

`demo/naive-race.js` reproduces the first row: 3,000 simultaneous bids on a 5-unit item through a
read-validate-write handler over an async datastore. Typical result (timing-dependent, but wrong on every run we made): **the 5 true winners are missing from the final
result and non-winners are declared winners**. The same input through the engine gives the exact correct result.

## 3. Requirements derived from the statement

* **R1 Correctness:** the winners are exactly the top-`stock` bids, ties resolved deterministically and fairly; no lost, duplicated or reordered bids.
* **R2 Freshness:** every client converges to the same, current state without polling.
* **R3 Scale:** hold 50,000 live connections; absorb a burst in the last 10 s; latency stays low for the people who matter (bid -> verdict).
* **R4 Resilience:** survive malformed/abusive clients, overload and process crashes without losing acknowledged bids.
* **R5 Operability:** observable (metrics), deterministic recovery, testable.

## 4. Architecture

```
 browsers / bots (50,000)
        |  WebSocket (JSON)                       kernel balances new connections (SO_REUSEPORT)
        v
 +--------------------------+   ...   +--------------------------+
 | Gateway worker 1         |         | Gateway worker N         |   holds sockets only:
 |  - rate limit, size cap  |         |                          |   parse, rate-limit, forward,
 |  - conflated fan-out     |         |                          |   fan out snapshots
 |  - backpressure          |         |                          |
 +-----------+--------------+         +-------------+------------+
             | bids (IPC, batched)   ^ snapshots + acks (IPC)
             v                       |
 +-----------------------------------+------------------------------------+
 | ENGINE PROCESS (single writer)                                         |
 |  AuctionEngine: validate+commit in ONE synchronous step                |
 |  WAL: group-committed, ack released after write                        |
 |  Snapshot clock: closes auctions, publishes <= 1 snapshot / interval   |
 |  Admin API (127.0.0.1)                                                 |
 +------------------------------------------------------------------------+
```

**Why this shape.** Correctness needs a single serialisation point per auction; scale needs sockets spread over
cores. Splitting *deciding* (one process, microseconds per bid) from *talking* (many processes, bulk of the CPU)
gives both: the engine needs about 1.4 us per decision (measured 700,000 decisions/s on one core), while
fan-out to 50,000 sockets is what actually costs CPU, and that part is parallelised.

## 5. Auction model

`stock` identical units; the `stock` highest bidders win one unit each; pay-as-bid; one live entry per bidder
which may only be **raised** by at least `minIncrement`; ties broken by **server arrival sequence**, never by
client clocks; amounts are integers (cents); a bid counts iff `startsAt <= now < endsAt` on the server's
**monotonic** clock (immune to wall-clock jumps). When the board is full, a newcomer must beat
`lowest winner + minIncrement` and the lowest winner is outbid and evicted.

## 6. How each failure is eliminated

### 6.1 Race conditions -> single-writer atomic commit (`src/engine.js`)
`placeBid()` validates and commits in one synchronous function; there is no `await` between reading the
price and writing it, and exactly one process owns the engine. Interleaving is impossible by construction,
so no locks, retries or distributed transactions are needed. The client's idea of the price is advisory; the
authoritative check happens at the commit point and a rejected bid returns `minRequired` so the client can
retry immediately.

*Evidence:* 300,000 randomised adversarial bids are checked against an independent model (top-`stock` of each
bidder's best accepted bid) plus structural invariants (`test/engine.test.js`); a 400-client simultaneous
race over WebSockets must equal the model, with gap-free arrival sequence numbers proving no bid was lost or
applied twice (`test/server.test.js`).

### 6.2 Idempotency (retries cannot double-apply)
Every bid carries a client-generated `id`. The engine caches the outcome per `(bidder, id)` and returns the
original answer for a retry - also after reconnecting on a different socket, after the auction closed, and
**after a server restart** (the cache is rebuilt from the WAL). This is what makes the browser client's
"reconnect and resend" behaviour safe.

### 6.3 Stale reads -> push, versioned, conflated snapshots
Clients never poll. The engine publishes a full-state snapshot with a global `seq` and per-auction `ver`
at most once per `broadcastMs` (and a heartbeat each second). Clients discard anything older than what they
hold. Because a snapshot is a *full state*, skipping one is harmless, which enables **conflation**: a client
that is slow simply receives the newest one instead of a backlog.
Cost drops from O(bids x bidders) to O(bidders / interval): at 50,000 bidders and 1 s interval that is 50,000
frames/s regardless of whether 1,000 or 100,000 bids arrive.

### 6.4 Crashes under spikes -> admission control and backpressure (`src/gateway.js`)
* connection cap (503 + `Retry-After`), 2 KB frame cap, per-connection token-bucket rate limit (12 burst, 6/s sustained), cap on bids in flight (`OVERLOADED`), invalid-message strike limit;
* fan-out in slices of 1,000 sockets per event-loop turn so bid handling is never starved by a broadcast;
* per-socket write-buffer watch: a client > 64 KB behind skips snapshots (conflation), one > 1 MB behind is dropped instead of letting memory grow;
* ping/pong heartbeat reaps dead sockets;
* a crashing gateway worker is respawned by the supervisor; the **engine state is untouched** (tested by `SIGKILL`ing the busiest worker);
* one process cannot hold 50,000 sockets on a default OS (file-descriptor limit) - sockets are spread over N workers (about 12,500 each in the 50k test).

### 6.5 Durability and recovery (`src/wal.js`, `src/host.js`)
Accepted bids are appended to a JSON-lines write-ahead log with **group commit** (many bids per `write()`);
the acknowledgement is released only after the data is written. On start the log is replayed through the same
engine code (deterministic: time is taken from the record). A torn final line from a crash is discarded and
the file stays appendable; a corrupt middle line stops replay there. Auctions that expired during downtime come
back `CLOSED`. Evidence: `kill -9` of the whole server mid-auction, restart, and *every acknowledged bid is
present*; a retry of an old bid id is answered `replayed`.

## 7. Evaluation

### 7.1 Test suite (31 tests, `npm test`, + 2 UI tests with `npm run test:ui`)
Engine rules and edge cases; deadline exactness (`endsAt - 1` accepted, `endsAt` rejected); ties; eviction;
input fuzz (NaN, Infinity, strings, 2^53, negative, fractions); idempotency; the 300k-bid randomised model
check; 400-way WebSocket race; monotonic snapshot `seq`/`ver` at every client; coalescing (1,000 accepted
bids produce < 60 snapshots); protocol hardening; rate limit; connection cap; admin API; WAL group commit,
torn line, corruption, downtime expiry; `kill -9` crash recovery; multi-worker cluster with worker kill.
UI tests run the real page in a DOM: live updates, bidding, validation, outbid state, final-10-seconds
state, close, automatic reconnect with an offline bid delivered exactly once.

### 7.2 Load test (`npm run loadtest`) - all 14 verifications pass at every size

Environment: **2 vCPU / 8 GB Linux sandbox that also runs the load generators**, Node 22. 3 auctions x 100
units, every bidder bids twice in the final 10 s, 25 % of them as snipers in the last 0.8 s.

| | 10,000 bidders | 20,000 bidders | **50,000 bidders** |
|---|---|---|---|
| Gateway workers / generator processes | 2 / 2 | 2 / 2 | 4 / 4 |
| Snapshot interval | 250 ms | 250 ms | 1,000 ms |
| Connected / failed (ramp 10 s at 50k) | 10,000 / 0 | 20,000 / 0 | **50,000 / 0** |
| Bids sent = answered exactly once | 20,000 | 40,000 | **100,000** |
| **Server-side** bid latency (gateway in -> engine + durable WAL -> ack out) p50 / p95 / p99 | <= 0.5 / <= 20 / <= 50 ms | <= 2 / <= 50 / <= 100 ms | <= 2 / <= 100 / <= 100 ms |
| Client-measured bid -> ack p50 / p99 | 2.5 / 84 ms | 55 / 399 ms | 479 / 3,109 ms |
| Server CPU during the auction | 0.46 cores | 0.73 cores | 1.02 cores |
| RSS: engine / each gateway | 67 / ~112 MB | 77 / ~140 MB | 86 / ~156 MB |
| Crashes, restarts, dropped clients | 0 | 0 | **0** |

**What the 14 verifications check:** every bid answered exactly once; no `INTERNAL_ERROR`/`OVERLOADED`; no
process crash or restart; no client disconnected; for each auction **all clients hold the identical final
board and it equals the engine's**, exactly 100 unique winners sorted by price; client and engine agree on
the number of accepted bids; **replaying the WAL reproduces the final state exactly**.

**Reading the numbers honestly.** The server-side latency and CPU columns are the system's own. The
client-measured column is dominated by the *test rig*: at 50,000 bidders the sandbox must run the server
(about 1.0 core) and four generators (26.6 CPU-seconds in total, plus connection set-up) on 2 cores, so the generators' timers fire late and their
sockets are read late - which is also why a large share of the sniper bids reached the server after the
deadline and were correctly answered `AUCTION_CLOSED` (44.9 % of bids at 50k, 12.6 % at 20k, 0.8 % at 10k). On
hardware where clients are on other machines, the client-measured figures converge on the server-side ones
(the 10,000 run, where the box is not saturated, already shows p99 of 84 ms end to end). The 1 s snapshot
interval used at 50,000 reflects this 2-core box: fan-out costs about 11-12 us of gateway CPU per frame
(measured: 16.2 CPU-s for 1.30 M frames at 50k), so `frames/s x 12 us` must fit the cores you have
(50,000 clients / 0.25 s = 200,000 frames/s would need about 2.4 cores of gateway time; the interval is the
knob that trades freshness for CPU).

### 7.3 Micro-benchmark
`npm run bench`: 2,000,000 bids from 50,000 bidders, about **700,000 decisions/s on one core** (1.4 us/bid).
The engine is not the bottleneck; socket fan-out is.

## 8. Alternatives considered

| Option | Why not (for the core path) |
|---|---|
| DB row lock / `SELECT ... FOR UPDATE` per bid | Correct but serialises through a DB round trip (ms) per bid and the lock queue becomes the spike; connection pools exhaust first. |
| Optimistic concurrency (version column, retry) | Under a 10-second hot spot almost every attempt conflicts; retries multiply load - a retry storm. |
| Redis Lua script as the single writer | Valid production alternative (same single-writer idea, adds HA); chosen not to depend on external services for a self-contained prototype. The engine's interface is the unit that would be swapped. |
| HTTP polling / long polling / SSE | Polling = stale reads + request storm. SSE is fine for push but is one-way; WebSocket gives one connection for both bids and updates. |
| Per-bid broadcast | O(bids x bidders): 100,000 bids x 50,000 clients = 5 billion frames. Conflated snapshots make it independent of the bid rate. |

## 9. Trade-offs and limitations

* **Single engine process = single point of failure and a throughput ceiling** (about 700k decisions/s). Scale-out: shard auctions by id over several engine processes (each auction still has exactly one owner, so correctness is unchanged); availability: standby that tails the WAL. Not implemented.
* **Freshness vs CPU:** snapshots are periodic (100 ms-1 s). A bidder sees a price at most one interval old, but the verdict on their own bid is always exact and immediate.
* **Durability:** acknowledged bids survive a process crash (they are in the OS cache). Surviving power loss needs `--fsync`; its throughput cost was not measured.
* **Not in scope of the prototype:** authentication (bidder identity is asserted in `hello`), TLS (use a reverse proxy), payments, multi-machine deployment, anti-sniping auto-extension (a one-line change in `engine.js`), per-item sharding.
* The slow-consumer drop path (1 MB behind) is implemented but is not covered by an automated test; conflation and backpressure counters appear in `/metrics`.
* Verified on Linux / Node 22. Cross-OS: the code is portable (cluster fallback), but the SO_REUSEPORT balancing and the multi-IP load generator are Linux-specific.

## 10. Mapping to complex-engineering-problem attributes (suggested)

Depth of knowledge (concurrency, distributed systems, OS limits, networking); conflicting requirements
(consistency vs latency vs freshness vs CPU - resolved with explicit trade-offs, section 9); depth of analysis
(root-cause table, fan-out cost model, measured CPU per frame); interdependence (engine, WAL, gateway, client
protocol and OS limits interact - e.g. descriptor limits force multi-process, which forces a single-writer split);
stakeholders (bidders: fairness and speed; operator: observability and safety; business: no oversold stock).

## 11. Reproducing the results

```bash
npm install && npm test && npm run test:ui
npm run race-demo
npm run bench
ulimit -n 65535
npm run loadtest -- --clients=50000 --procs=4 --workers=4 --broadcast-ms=1000
```
Raw outputs of the reported runs: `loadtest/results/run-{10000,20000,50000}.txt` (+ `.json`).
