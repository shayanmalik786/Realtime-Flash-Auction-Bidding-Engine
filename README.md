# Real-Time Flash-Auction Bidding Engine

[![Tests](https://github.com/shayanmalik786/Realtime-Flash-Auction-Bidding-Engine/actions/workflows/test.yml/badge.svg)](https://github.com/shayanmalik786/Realtime-Flash-Auction-Bidding-Engine/actions/workflows/test.yml)
![Node.js](https://img.shields.io/badge/node-%3E%3D20.10-339933?logo=node.js&logoColor=white)
![Load test](https://img.shields.io/badge/load%20test-50%2C000%20bidders%20passed-brightgreen)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A prototype of the core bidding engine and client-server communication layer for a flash auction:
**50,000 concurrent bidders competing for limited-stock items in the final 10 seconds**, with no race
conditions, no stale reads and no crashes under traffic spikes.

Built by **Shayan Malik** (CS-23053) and **Syed Muhammad Moiz** (CS-23065) as a Complex Engineering Problem
for the Internet Computing course, Department of Computer & Information Systems Engineering,
NED University of Engineering & Technology.

Full design write-up with measured results: **[docs/REPORT.md](docs/REPORT.md)** (submitted report: [docs/Flash_Auction_Report.docx](docs/Flash_Auction_Report.docx))

![Live auction: 300 bots bidding in the final seconds](docs/screenshots/live-auction.png)

## Results at 50,000 bidders

Measured on a 2-CPU, 8 GB machine (full output in [`loadtest/results/run-50000.txt`](loadtest/results/run-50000.txt)):

| Metric | Result |
|---|---|
| Concurrent WebSocket bidders | 50,000 connected in 10.1 s, 0 failed |
| Bids sent / answered | 100,000 / 100,000 (every bid answered exactly once) |
| Server-side bid latency | p50 ≤ 2 ms, p99 ≤ 100 ms |
| Engine event-loop delay | mean 0.5 ms, p99 5.4 ms |
| Crashes, restarts, dropped clients | 0 |
| Final board | identical on all 50,000 clients and equal to the engine's |
| Write-ahead log replay | reproduces every auction exactly |
| Verification checks | 14 / 14 passed |

## Tech stack

- **Runtime:** Node.js, engine process + gateway worker processes
- **Real-time layer:** WebSockets (`ws`) with versioned, coalesced snapshots, backpressure and admission control
- **Durability:** group-committed write-ahead log with torn-write recovery
- **Client:** single-page browser UI with live board, countdown and retry-safe reconnect
- **Testing:** `node:test` (engine, protocol, race, recovery, `kill -9` crash, cluster) and a jsdom UI test

## Quick start

Requires Node.js 20.10 or newer (developed and tested on Node 22, Linux).

```bash
git clone https://github.com/shayanmalik786/Realtime-Flash-Auction-Bidding-Engine.git
cd Realtime-Flash-Auction-Bidding-Engine
npm install
npm test                 # 31 tests: engine, protocol, race, recovery, kill -9 crash, cluster
npm run race-demo        # the company's problem reproduced, then fixed (side by side)
npm run demo             # live demo: server + 300 bot bidders, open http://localhost:8080
npm run test:ui          # (optional, needs jsdom) runs the real web page in a DOM
```

Production-style run:

```bash
node src/index.js --port=8080 --workers=2 --seed     # --seed opens 3 sample auctions
node demo/create-auction.js --id=tv --title="4K TV" --stock=3 --start-price=50000 --increment=500 --duration=60
```

Open `http://localhost:8080` in several browser tabs and bid against yourself.

## The 50,000-bidder load test

```bash
# Linux/macOS: raise the per-process file-descriptor limit first (each socket is one descriptor)
ulimit -n 65535
npm run loadtest -- --clients=50000 --procs=4 --workers=4 --broadcast-ms=1000
npm run loadtest -- --clients=10000 --procs=2 --workers=2 --broadcast-ms=250    # smaller, faster
```

It starts the server, connects the bidders, opens 3 auctions (100 units each), makes every bidder bid
during the final 10 s (25 % of them as last-0.8-second snipers) and then verifies 14 properties: every
bid answered exactly once, no crash/restart, no client dropped, **all clients hold the identical final
board and it equals the engine's**, exactly 100 unique winners per auction, and replaying the
write-ahead log reproduces the same result. Output of the runs reported in the report is in
`loadtest/results/`. Non-Linux machines: use `--clients` up to ~15,000 (OS ephemeral-port limit).

## How it works (one paragraph)

All bid decisions are made by **one single-writer engine** in one synchronous step
(`validate -> commit`), so concurrent bids can never interleave (no lost updates). Clients never decide
anything; their view is advisory. State is pushed to clients over **WebSockets as coalesced, versioned
snapshots** (one per 100 ms-1 s, not one per bid), so there are no stale polls and fan-out cost does not
grow with bid rate. Sockets are spread over several **gateway worker processes** (a single process cannot
hold 50,000 sockets), which only relay messages. Every accepted bid goes to a **group-committed
write-ahead log** and is acknowledged only after it is written, so a crash loses nothing that was
acknowledged. Bids are **idempotent** (retry-safe) and overload is answered with errors instead of crashes.

## Layout

```
src/engine.js     auction rules + atomic bid commit (the heart; pure, deterministic, unit-tested)
src/wal.js        write-ahead log with group commit and torn-write recovery
src/host.js       owns engine + WAL + snapshot clock (coalesced broadcast)
src/gateway.js    WebSocket layer: backpressure, rate limit, conflation, admission control
src/server.js     process topology: engine process + N gateway workers (supervised, auto-respawn)
src/worker.js     gateway worker process
src/admin.js      admin HTTP API (127.0.0.1)
public/index.html browser client: live board, countdown, reconnect with retry-safe bids
test/             engine, server, recovery, crash (kill -9), cluster, UI tests
loadtest/         50k load test, bot fleet, raw WebSocket client, engine micro-benchmark
demo/             naive-vs-engine race demo, live demo, create-auction CLI
docs/             design report, submitted report, screenshots
```

## Wire protocol (JSON over WebSocket `/ws`)

| Direction | Message |
|---|---|
| client -> server | `{"t":"hello","bidder":"alice"}` |
| client -> server | `{"t":"bid","id":"<unique>","item":"tv","amount":12500}` (amount in cents; same `id` = same bid) |
| server -> client | `{"t":"welcome","bidder":"alice","now":<ms>}` then a snapshot |
| server -> client | `{"t":"snap","seq":N,"now":<ms>,"auctions":[{id,title,stock,status,endsAt,ver,toBeat,cutoff,top:[[bidder,amount]...]}]}` |
| server -> client | `{"t":"ack","id":"...","ok":true,"rank":2,"amount":12500}` or `{"ok":false,"code":"TOO_LOW","minRequired":12600}` |

Result codes: `OK`, `TOO_LOW`, `AUCTION_CLOSED`, `AUCTION_NOT_STARTED`, `AUCTION_NOT_FOUND`, `INVALID_BID`,
`RATE_LIMITED`, `OVERLOADED`, `NOT_AUTHENTICATED`.

## Scope and known limits

Prototype scope, stated honestly: bidder identity is claimed in `hello` (no authentication, add a signed token
in production); no TLS (terminate it at a reverse proxy); no payment; one engine process owns all auctions
(about 700,000 decisions/s on one core; to go beyond, shard auctions by id across engine processes - the
design supports it because each auction has exactly one owner); the WAL survives a process crash, and
survives power loss with `--fsync` (not benchmarked). Verified on Linux with Node 22; Windows/macOS fall
back to Node's cluster connection sharing.

## License

[MIT](LICENSE) © 2026 Shayan Malik and Syed Muhammad Moiz
