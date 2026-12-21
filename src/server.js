'use strict';
/**
 * Process topology
 * ----------------
 *            +--------------------- engine process (primary) --------------------+
 *            |  EngineHost: AuctionEngine (single writer) + WAL + snapshot clock |
 *            |  Admin HTTP API (127.0.0.1)                                       |
 *            +-----------+--------------------------------------^----------------+
 *                 snapshots (IPC)                          bids (IPC, batched)
 *            +-----------v------------+   ...   +----------------+-------------+
 *            |  gateway worker #1     |         |  gateway worker #N           |
 *            |  <= ~20k WebSockets    |         |  <= ~20k WebSockets          |
 *            +------------------------+         +------------------------------+
 *
 * One process cannot hold 50,000 sockets on a default OS (per-process file
 * descriptor limits), and one thread cannot push 50,000 frames per snapshot
 * without hurting bid latency. So sockets are spread over N gateway workers
 * while ALL bid decisions stay in the single engine process (no distributed
 * locking, no races). workers = 0 runs everything in one process (tests, small demos).
 */
const cluster = require('node:cluster');
const fs = require('node:fs');
const path = require('node:path');
const { EngineHost } = require('./host');
const { createGateway } = require('./gateway');
const { startAdmin } = require('./admin');

/** SO_REUSEPORT load-balancing across workers: Linux only, and Node >= 22.12 (or >= 23.1). */
function supportsReusePort() {
  if (process.platform !== 'linux') return false;
  const [maj, min] = process.versions.node.split('.').map(Number);
  return maj > 23 || (maj === 23 && min >= 1) || (maj === 22 && min >= 12);
}

const INDEX_HTML_PATH = path.join(__dirname, '..', 'public', 'index.html');

function readIndex() {
  try {
    return fs.readFileSync(INDEX_HTML_PATH);
  } catch {
    return null;
  }
}

/**
 * @param {object} o
 * @param {number} [o.port=8080]        public WebSocket/HTTP port (0 = random, workers=0 only)
 * @param {number} [o.adminPort=8081]   admin API port (0 = random)
 * @param {number} [o.workers=0]        gateway worker processes (0 = in-process)
 * @param {string|null} [o.walPath]     write-ahead log file (null = memory only)
 */
async function startServer(o = {}) {
  const opts = {
    port: 8080,
    adminPort: 8081,
    workers: 0,
    host: '0.0.0.0',
    walPath: null,
    walFsync: false,
    broadcastMs: 100,
    adminToken: process.env.ADMIN_TOKEN || undefined,
    gateway: {},
    quiet: false,
    ...o,
  };
  const log = (...a) => {
    if (!opts.quiet) console.log('[flash]', ...a);
  };

  const host = new EngineHost({ walPath: opts.walPath, walFsync: opts.walFsync, broadcastMs: opts.broadcastMs, log: (...a) => console.error('[engine]', ...a) });
  await host.start();
  if (host.recovered) log(`recovered ${host.recovered} events from WAL`);

  if (opts.workers > 0) return startCluster(opts, host, log);
  return startSingle(opts, host, log);
}

// --------------------------------------------------------------- single mode
async function startSingle(opts, host, log) {
  const gw = createGateway({
    ...opts.gateway,
    host: opts.host,
    port: opts.port,
    indexHtml: readIndex(),
    submitBid: (bid, cb) => host.submitBid(bid, cb),
  });
  host.onSnapshot((s) => gw.pushSnapshot(s));
  if (host.latest) gw.pushSnapshot(host.latest);
  const port = await gw.listen();

  const getMetrics = () => ({ mode: 'single', engine: host.metrics(), gateways: [gw.getStats()] });
  const admin = await startAdmin({ host, port: opts.adminPort, token: opts.adminToken, getMetrics });

  log(`listening on :${port} (single process), admin on 127.0.0.1:${admin.port}`);
  return {
    port,
    adminPort: admin.port,
    host,
    getMetrics,
    async stop() {
      await gw.close();
      await new Promise((r) => admin.server.close(r));
      await host.stop();
    },
  };
}

// -------------------------------------------------------------- cluster mode
async function startCluster(opts, host, log) {
  if (!opts.port) throw new Error('cluster mode needs a fixed port');
  let stopping = false;
  const workerStats = new Map(); // worker.id -> latest stats
  const ackQueues = new Map(); // worker.id -> pending acks (flushed once per loop turn)
  const ready = []; // workers listening

  cluster.setupPrimary({
    exec: path.join(__dirname, 'worker.js'),
    args: [],
    silent: false,
  });

  const workerEnv = () => ({
    FLASH_WORKER_CFG: JSON.stringify({ host: opts.host, port: opts.port, gateway: { reusePort: supportsReusePort(), ...opts.gateway } }),
  });

  function flushAcks(worker) {
    const q = ackQueues.get(worker.id);
    ackQueues.delete(worker.id);
    if (q && worker.isConnected()) worker.send({ k: 'acks', list: q });
  }

  function onWorkerMessage(worker, msg) {
    if (!msg || typeof msg !== 'object') return;
    if (msg.k === 'bids') {
      for (const { c, bid } of msg.list) {
        host.submitBid(bid, (res) => {
          let q = ackQueues.get(worker.id);
          if (!q) {
            q = [];
            ackQueues.set(worker.id, q);
            setImmediate(() => flushAcks(worker));
          }
          q.push({ c, res });
        });
      }
    } else if (msg.k === 'stats') {
      workerStats.set(worker.id, msg.stats);
    } else if (msg.k === 'ready') {
      ready.push(worker.id); // sent by the worker once its listen() succeeded
      if (host.latest && worker.isConnected()) worker.send({ k: 'snap', snap: host.latest });
    }
  }

  function spawn() {
    const w = cluster.fork(workerEnv());
    w.on('message', (m) => onWorkerMessage(w, m));
    return w;
  }

  cluster.on('exit', (worker, code, signal) => {
    workerStats.delete(worker.id);
    ackQueues.delete(worker.id);
    if (stopping) return;
    log(`gateway worker ${worker.process.pid} died (${signal || code}); respawning - engine state is untouched`);
    spawn();
  });

  host.onSnapshot((snap) => {
    for (const id in cluster.workers) {
      const w = cluster.workers[id];
      if (w && w.isConnected()) w.send({ k: 'snap', snap });
    }
  });

  for (let i = 0; i < opts.workers; i++) spawn();
  // wait until every worker is listening
  await new Promise((resolve, reject) => {
    const t0 = Date.now();
    const iv = setInterval(() => {
      if (ready.length >= opts.workers) {
        clearInterval(iv);
        resolve();
      } else if (Date.now() - t0 > 15_000) {
        clearInterval(iv);
        reject(new Error('gateway workers failed to start'));
      }
    }, 20);
  });

  const getMetrics = () => ({
    mode: `cluster(${opts.workers})`,
    engine: host.metrics(),
    gateways: Array.from(workerStats.values()),
  });
  const admin = await startAdmin({ host, port: opts.adminPort, token: opts.adminToken, getMetrics });
  log(`listening on :${opts.port} (${opts.workers} gateway workers), admin on 127.0.0.1:${admin.port}`);

  return {
    port: opts.port,
    adminPort: admin.port,
    host,
    getMetrics,
    workerPids: () => Object.values(cluster.workers).filter(Boolean).map((w) => w.process.pid),
    async stop() {
      stopping = true;
      await new Promise((resolve) => {
        const ws = Object.values(cluster.workers).filter(Boolean);
        if (!ws.length) return resolve();
        let left = ws.length;
        for (const w of ws) {
          w.once('exit', () => --left === 0 && resolve());
          try {
            w.send({ k: 'shutdown' });
          } catch {
            /* ignore */
          }
          setTimeout(() => w.process.kill('SIGKILL'), 4000).unref();
        }
      });
      await new Promise((r) => admin.server.close(r));
      await host.stop();
    },
  };
}

module.exports = { startServer };
