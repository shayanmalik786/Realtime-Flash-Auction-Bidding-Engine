#!/usr/bin/env node
'use strict';
/**
 * End-to-end load test.
 *
 *   node loadtest/loadtest.js [--clients=50000] [--procs=4] [--workers=4]
 *        [--auctions=3] [--stock=100] [--rush=10] [--bids=2] [--broadcast-ms=250]
 *        [--ramp=3000] [--keep-wal]
 *
 * 1. starts the server (engine + N gateway workers) as a child process
 * 2. spawns P load-generator processes holding `clients` WebSocket bidders in total
 * 3. when everyone is connected, opens the auctions; every bot fires its bids in the
 *    final `rush` seconds (25% of them as last-800ms snipers)
 * 4. verifies, after the auctions close:
 *      - every bid got exactly one answer
 *      - no process crashed / restarted
 *      - every client holds the IDENTICAL final board and it equals the engine's
 *      - each board has exactly min(stock, distinct bidders) unique winners, sorted
 *      - replaying the write-ahead log reproduces the same winners
 */
const { spawn, fork } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const net = require('node:net');

const A = Object.fromEntries(
  process.argv.slice(2).map((a) => {
    const [k, v] = a.replace(/^--/, '').split('=');
    return [k, v === undefined ? true : v];
  }),
);
const CLIENTS = Number(A.clients || 50_000);
const PROCS = Number(A.procs || Math.max(2, Math.ceil(CLIENTS / 12_500)));
const WORKERS = Number(A.workers || Math.max(2, Math.ceil(CLIENTS / 12_500)));
const N_AUCTIONS = Number(A.auctions || 3);
const STOCK = Number(A.stock || 100);
const RUSH = Number(A.rush || 10);
const BIDS = Number(A.bids || 2);
const BROADCAST_MS = Number(A['broadcast-ms'] || 250);
const RAMP = Number(A.ramp || 3000); // new sockets / sec / process
const LEAD_S = 3;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const pct = (arr, p) => (arr.length ? arr[Math.min(arr.length - 1, Math.floor((p / 100) * arr.length))] : NaN);
const fmt = (n, d = 1) => (Number.isFinite(n) ? n.toFixed(d) : 'n/a');

function freePort() {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.listen(0, '127.0.0.1', () => {
      const p = s.address().port;
      s.close(() => resolve(p));
    });
  });
}

const checks = [];
function check(name, ok, detail = '') {
  checks.push({ name, ok: !!ok, detail });
  console.log(`  ${ok ? 'PASS' : 'FAIL'}  ${name}${detail ? '  (' + detail + ')' : ''}`);
}

async function main() {
  const root = path.join(__dirname, '..');
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'flash-load-'));
  const walFile = path.join(tmp, 'wal.jsonl');
  const port = await freePort();
  const adminPort = await freePort();
  const admin = `http://127.0.0.1:${adminPort}`;

  console.log(`\nFlash-auction load test: ${CLIENTS.toLocaleString()} concurrent bidders, ${N_AUCTIONS} auctions x ${STOCK} units, rush ${RUSH}s, ${BIDS} bids/bot`);
  console.log(`server: 1 engine + ${WORKERS} gateway workers | generators: ${PROCS} processes | broadcast every ${BROADCAST_MS} ms | host: ${os.cpus().length} CPU, ${Math.round(os.totalmem() / 2 ** 30)} GB RAM\n`);

  // ------------------------------------------------------------- server
  const server = spawn(process.execPath, [path.join(root, 'src', 'index.js'), `--port=${port}`, `--admin-port=${adminPort}`, `--workers=${WORKERS}`, `--wal=${walFile}`, `--broadcast-ms=${BROADCAST_MS}`], { stdio: ['ignore', 'pipe', 'pipe'] });
  let serverExit = null;
  let serverLog = '';
  server.stdout.on('data', (d) => (serverLog += d));
  server.stderr.on('data', (d) => (serverLog += d));
  server.on('exit', (c, s) => (serverExit = { c, s }));
  for (let i = 0; i < 200 && !serverLog.includes('open http'); i++) await sleep(100);
  if (!serverLog.includes('open http')) throw new Error('server failed to start:\n' + serverLog);
  const metrics0 = await (await fetch(`${admin}/metrics`)).json();
  await sleep(1200);
  const pidsBefore = (await (await fetch(`${admin}/metrics`)).json()).gateways.map((g) => g.pid).sort();

  // ---------------------------------------------------------- generators
  const perProc = Math.ceil(CLIENTS / PROCS);
  const procs = [];
  // Linux: spread over several loopback source IPs to avoid the ~28k ephemeral-port limit per (src,dst) pair.
  // Other OSes only guarantee 127.0.0.1 and have smaller ephemeral ranges: keep --clients <= ~15000 there.
  const localAddresses = process.platform === 'linux' && !A['single-ip'] ? Array.from({ length: 8 }, (_, i) => `127.0.0.${10 + i}`) : [null];
  const connectedMsgs = [];
  for (let p = 0; p < PROCS; p++) {
    const count = Math.min(perProc, CLIENTS - p * perProc);
    if (count <= 0) break;
    const child = fork(path.join(__dirname, 'client-proc.js'), [], {
      env: { ...process.env, LT_CFG: JSON.stringify({ url: `ws://127.0.0.1:${port}/ws`, count, startIdx: p * perProc, rampPerSec: RAMP, rushMs: RUSH * 1000, bidsPerBot: BIDS, sniperShare: 0.25, sniperMs: 800, expectAuctions: N_AUCTIONS, localAddresses }) },
    });
    try {
      os.setPriority(child.pid, 10); // generators stand in for remote clients: let the server under test win CPU contention
    } catch {
      /* not permitted on this OS */
    }
    const ready = new Promise((r) => child.once('message', (m) => m.k === 'ready' && r()));
    procs.push({ child, ready, count });
  }
  await Promise.all(procs.map((p) => p.ready));

  const t0 = Date.now();
  console.log('connecting bidders ...');
  const connected = Promise.all(
    procs.map(
      (p) =>
        new Promise((resolve) => {
          p.child.on('message', function onMsg(m) {
            if (m.k === 'connected') {
              p.child.off('message', onMsg);
              connectedMsgs.push(m);
              resolve(m);
            }
          });
          p.child.send({ k: 'connect' });
        }),
    ),
  );
  const prog = setInterval(async () => {
    try {
      const m = await (await fetch(`${admin}/metrics`)).json();
      process.stdout.write(`\r  ${m.gateways.reduce((s, g) => s + g.connections, 0).toLocaleString()} sockets open on server   `);
    } catch {
      /* ignore */
    }
  }, 1000);
  await connected;
  clearInterval(prog);
  const connectSecs = (Date.now() - t0) / 1000;
  const nConnected = connectedMsgs.reduce((s, m) => s + m.connected, 0);
  const nFailed = connectedMsgs.reduce((s, m) => s + m.failed, 0);
  console.log(`\r  connected ${nConnected.toLocaleString()} / ${CLIENTS.toLocaleString()} bidders in ${fmt(connectSecs)} s (${nFailed} failed, ${connectedMsgs.reduce((s, m) => s + m.retries, 0).toLocaleString()} connection retries)${' '.repeat(10)}`);
  if (nFailed) console.log('  connection errors:', [...new Set(connectedMsgs.flatMap((m) => m.errors))].join(' | '));

  await sleep(2500); // let workers report their final connection counts
  const peak = await (await fetch(`${admin}/metrics`)).json();
  const openSockets = peak.gateways.reduce((s, g) => s + g.connections, 0);
  console.log(`  server reports ${openSockets.toLocaleString()} open sockets across ${peak.gateways.length} gateway workers (${peak.gateways.map((g) => g.connections.toLocaleString()).join(' / ')})`);

  // ------------------------------------------------------------- auctions
  const cpuStart = await (await fetch(`${admin}/metrics`)).json();
  console.log(`opening ${N_AUCTIONS} auctions; bots will bid during the final ${RUSH} s ...`);
  const dur = (LEAD_S + RUSH) * 1000;
  const items = [];
  for (let i = 0; i < N_AUCTIONS; i++) {
    const body = { id: `item${i + 1}`, title: `Limited item ${i + 1}`, stock: STOCK, startPrice: 10_000, minIncrement: 100, startsInMs: 0, durationMs: dur };
    const r = await fetch(`${admin}/auctions`, { method: 'POST', body: JSON.stringify(body) });
    if (r.status !== 201) throw new Error('could not create auction: ' + (await r.text()));
    items.push(body.id);
  }
  const midSamples = [];
  const sampler = setInterval(async () => {
    try {
      midSamples.push(await (await fetch(`${admin}/metrics`)).json());
    } catch {
      /* ignore */
    }
  }, 1000);
  await sleep(dur + 4500); // auction + settle time for the last snapshots to land
  clearInterval(sampler);

  // -------------------------------------------------------------- collect
  // wait (bounded) until every generator has read the answers to all its bids
  for (let i = 0; i < 40; i++) {
    const left = await Promise.all(procs.map((p) => new Promise((resolve) => { p.child.once('message', (m) => resolve(m.pending)); p.child.send({ k: 'pending' }); })));
    if (left.every((n) => n === 0)) break;
    await sleep(1000);
  }
  const results = await Promise.all(
    procs.map(
      (p) =>
        new Promise((resolve) => {
          p.child.once('message', resolve);
          p.child.send({ k: 'collect' });
        }),
    ),
  );
  const finalAdmin = (await (await fetch(`${admin}/auctions?top=1000`)).json()).auctions;
  const metrics1 = await (await fetch(`${admin}/metrics`)).json();
  const pidsAfter = metrics1.gateways.map((g) => g.pid).sort();

  // ------------------------------------------------------------ aggregate
  const lat = results.flatMap((r) => r.latency).sort((a, b) => a - b);
  const lag = results.flatMap((r) => r.snapLag).sort((a, b) => a - b);
  const sum = (f) => results.reduce((s, r) => s + f(r), 0);
  const bidsSent = sum((r) => r.stats.bidsSent);
  const acks = sum((r) => r.stats.acks);
  const noAck = sum((r) => r.noAck);
  const closedUnexpectedly = sum((r) => r.stats.closedUnexpectedly);
  const withoutSnapshot = sum((r) => r.withoutSnapshot);
  const byCode = {};
  for (const r of results) for (const [k, v] of Object.entries(r.stats.byCode)) byCode[k] = (byCode[k] || 0) + v;

  console.log('\nResults');
  console.log('-------');
  console.log(`  sockets held by server at start    : ${openSockets.toLocaleString()}`);
  console.log(`  bids sent / acknowledged           : ${bidsSent.toLocaleString()} / ${acks.toLocaleString()}`);
  console.log(`  outcomes                           : ${Object.entries(byCode).map(([k, v]) => `${k}=${v.toLocaleString()}`).join('  ')}`);
  console.log(`  bid->ack latency (ms)              : p50 ${fmt(pct(lat, 50))}  p95 ${fmt(pct(lat, 95))}  p99 ${fmt(pct(lat, 99))}  max ${fmt(lat[lat.length - 1])}`);
  console.log(`  snapshot lag, sampled bots (ms)    : p50 ${fmt(pct(lag, 50))}  p95 ${fmt(pct(lag, 95))}  p99 ${fmt(pct(lag, 99))}  (n=${lag.length.toLocaleString()})`);
  // server-side latency: gateway receive -> engine decision + durable WAL write -> ack written to socket
  const edges = metrics1.gateways[0].bidLatency.edgesMs;
  const merged = edges.map(() => 0).concat([0]);
  for (const g of metrics1.gateways) g.bidLatency.counts.forEach((c, i) => (merged[i] += c));
  const totalLat = merged.reduce((a, b) => a + b, 0);
  const pctBucket = (p) => {
    let acc = 0;
    for (let i = 0; i < merged.length; i++) {
      acc += merged[i];
      if (acc >= (p / 100) * totalLat) return i < edges.length ? `<= ${edges[i]}` : `> ${edges[edges.length - 1]}`;
    }
    return 'n/a';
  };
  console.log(`  SERVER-SIDE bid latency (ms)       : p50 ${pctBucket(50)}  p95 ${pctBucket(95)}  p99 ${pctBucket(99)}  (n=${totalLat.toLocaleString()}, gateway-in -> engine+WAL -> ack-out, excludes load-generator delay)`);
  const engLag = metrics1.engine.eventLoopDelayMs;
  console.log(`  engine event-loop delay (ms)       : mean ${engLag.mean}  p99 ${engLag.p99}  max ${engLag.max}`);
  console.log(`  gateway event-loop delay p99 (ms)  : ${metrics1.gateways.map((g) => g.eventLoopDelayMs.p99).join(', ')}`);
  const cpuEngine = (metrics1.engine.cpuMs - cpuStart.engine.cpuMs) / 1000;
  const cpuGw = metrics1.gateways.reduce((s, g) => s + g.cpuMs, 0) / 1000 - cpuStart.gateways.reduce((s, g) => s + g.cpuMs, 0) / 1000;
  const cpuGen = results.reduce((s, r) => s + r.cpuMs, 0) / 1000;
  const wall = dur / 1000 + 4.5;
  console.log(`  CPU-seconds during auction phase   : engine ${fmt(cpuEngine)}, gateways ${fmt(cpuGw)} (server total ${fmt(cpuEngine + cpuGw)} over ${fmt(wall)} s wall = ${fmt((cpuEngine + cpuGw) / wall, 2)} cores) | load generators ${fmt(cpuGen)} total incl. connect phase`);
  console.log(`  memory RSS (MB)                    : engine ${metrics1.engine.rssMB}, gateways ${metrics1.gateways.map((g) => g.rssMB).join('/')}, generators ${results.map((r) => r.rssMB).join('/')}`);
  console.log(`  snapshots published / sent         : ${metrics1.engine.snapshotsPublished} / ${metrics1.gateways.reduce((s, g) => s + g.snapshotsSent, 0).toLocaleString()} (conflated ${metrics1.gateways.reduce((s, g) => s + g.snapshotsConflated, 0)})`);
  console.log(`  WAL: ${metrics1.engine.wal.lines.toLocaleString()} lines in ${metrics1.engine.wal.batches.toLocaleString()} group-commit writes (largest batch ${metrics1.engine.wal.maxBatch})`);
  console.log(`  peak in-flight bids on one gateway : ${Math.max(...metrics1.gateways.map((g) => g.peakInflight))}`);

  console.log('\nVerification');
  console.log('------------');
  check('all bidders connected', nConnected === CLIENTS, `${nConnected}/${CLIENTS}`);
  check('every bid received exactly one answer', bidsSent === acks && noAck === 0, `sent ${bidsSent}, acked ${acks}, unanswered ${noAck}`);
  check('no INTERNAL_ERROR / PERSISTENCE_ERROR / OVERLOADED answers', !byCode.INTERNAL_ERROR && !byCode.PERSISTENCE_ERROR && !byCode.OVERLOADED, JSON.stringify(byCode));
  check('server and all gateway workers survived (no crash, no restart)', serverExit === null && JSON.stringify(pidsBefore) === JSON.stringify(pidsAfter), `pids ${pidsBefore.join(',')} -> ${pidsAfter.join(',')}`);
  check('no client was disconnected by the server', closedUnexpectedly === 0, `${closedUnexpectedly} unexpected closes; slowKilled=${metrics1.gateways.reduce((s, g) => s + g.slowKilled, 0)}`);
  check('every client received snapshots', withoutSnapshot === 0, `${withoutSnapshot} without`);

  for (const a of finalAdmin) {
    const keys = {};
    for (const r of results) for (const [k, v] of Object.entries(r.finals[a.id] || {})) keys[k] = (keys[k] || 0) + v;
    const distinct = Object.keys(keys);
    const engineKey = JSON.stringify(['CLOSED', a.ver, a.top.slice(0, 10)]); // broadcast snapshots carry the top 10
    check(`${a.id}: closed, and all ${nConnected.toLocaleString()} clients hold the identical final board`, a.status === 'CLOSED' && distinct.length === 1 && distinct[0] === engineKey && keys[engineKey] === nConnected, `${distinct.length} distinct board(s)`);
    const uniq = new Set(a.top.map((t) => t[0])).size;
    const sorted = a.top.every((t, i) => i === 0 || a.top[i - 1][1] >= t[1]);
    check(`${a.id}: exactly ${a.stock} unique winners, sorted by price`, uniq === a.top.length && a.top.length === a.stock && sorted, `winning prices ${a.top[0]?.[1]} .. ${a.top[a.top.length - 1]?.[1]} (cents)`);
  }
  // full-board check against the WAL (view() truncates to 20 for broadcast; admin API returns up to 1000)
  const bidsAcceptedEngine = metrics1.engine.accepted;
  const acceptedClient = byCode.OK || 0;
  check('accepted-bid count matches between clients and engine', bidsAcceptedEngine === acceptedClient, `${acceptedClient} vs ${bidsAcceptedEngine}`);

  // WAL replay must reproduce the same final state
  server.kill('SIGTERM');
  await new Promise((r) => (serverExit ? r() : server.once('exit', r)));
  const { EngineHost } = require('../src/host');
  const replayed = await new EngineHost({ walPath: walFile }).start();
  let walOk = true;
  for (const a of finalAdmin) {
    const r = replayed.engine.get(a.id);
    const full = r.board.map((e) => [e.bidder, e.amount]);
    if (JSON.stringify(full) !== JSON.stringify(a.top) || !r.closed) walOk = false;
  }
  check('replaying the write-ahead log reproduces every auction exactly', walOk && replayed.recovered > 0, `${replayed.recovered.toLocaleString()} events replayed`);
  await replayed.stop();

  for (const p of procs) p.child.send({ k: 'exit' });
  const failed = checks.filter((c) => !c.ok);
  console.log(`\n${failed.length ? 'FAILED' : 'ALL CHECKS PASSED'} (${checks.length - failed.length}/${checks.length})`);

  const out = {
    when: new Date().toISOString(),
    config: { CLIENTS, PROCS, WORKERS, N_AUCTIONS, STOCK, RUSH, BIDS, BROADCAST_MS, cpus: os.cpus().length, ramGB: Math.round(os.totalmem() / 2 ** 30), node: process.version },
    connected: nConnected, connectSecs, bidsSent, acks, byCode,
    serverSideLatencyBuckets: { edges, counts: merged },
    latencyMs: { p50: pct(lat, 50), p95: pct(lat, 95), p99: pct(lat, 99), max: lat[lat.length - 1] },
    snapshotLagMs: { p50: pct(lag, 50), p95: pct(lag, 95), p99: pct(lag, 99) },
    engine: metrics1.engine, gateways: metrics1.gateways,
    checks,
  };
  fs.mkdirSync(path.join(__dirname, 'results'), { recursive: true });
  fs.writeFileSync(path.join(__dirname, 'results', `run-${CLIENTS}.json`), JSON.stringify(out, null, 2));
  if (!A['keep-wal']) fs.rmSync(tmp, { recursive: true, force: true });
  setTimeout(() => process.exit(failed.length ? 1 : 0), 300);
}

main().catch((err) => {
  console.error('\nload test aborted:', err);
  process.exit(2);
});
