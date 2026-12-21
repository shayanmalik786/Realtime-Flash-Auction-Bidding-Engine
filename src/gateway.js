'use strict';
// monitorEventLoopDelay samples a 10 ms timer: lag = observed interval minus 10 ms
const lagMs = (ns) => +Math.max(0, ns / 1e6 - 10).toFixed(2);
/**
 * Gateway - the client-facing WebSocket layer. Holds sockets, nothing else:
 * it never decides a bid, it only forwards bids to the engine and fans out
 * the engine's snapshots.
 *
 * Replaces request/response polling (stale reads) with server push:
 *   - every snapshot carries a monotonically increasing `seq` and per-auction `ver`
 *   - snapshots are CONFLATED: a slow client simply skips to the newest one
 *   - fan-out is sliced (CHUNK sockets per event-loop turn) so bid handling is
 *     never starved by a broadcast
 *   - backpressure: socket write-buffers are watched; hopeless slow consumers
 *     are dropped instead of letting memory grow until the process crashes
 *   - per-connection token-bucket rate limit, 2 KB message cap, connection cap,
 *     in-flight cap -> overload is answered with an error, not a crash
 */
const http = require('node:http');
const { WebSocketServer } = require('ws');
const { monitorEventLoopDelay, performance } = require('node:perf_hooks');

const BIDDER_RE = /^[A-Za-z0-9_.-]{1,32}$/;

const DEFAULTS = {
  host: '0.0.0.0',
  port: 8080,
  maxConnections: 60_000,
  maxInflight: 20_000, // bids forwarded to the engine and not yet answered
  chunk: 1000, // sockets served per event-loop turn during fan-out
  rateBurst: 12, // token bucket: burst size
  rateRefillPerSec: 6, // token bucket: sustained msgs/sec per connection
  maxPayload: 2048,
  skipBufferedBytes: 64 * 1024, // conflate: do not queue another snapshot behind this much
  killBufferedBytes: 1024 * 1024, // drop clients this far behind
  heartbeatMs: 25_000,
  maxBadMessages: 10,
  reusePort: false, // Linux: every worker binds the port itself; the kernel balances new connections
};

const cpuMs = () => {
  const u = process.cpuUsage();
  return Math.round((u.user + u.system) / 1000);
};

// Server-side bid latency: gateway receives bid -> engine decided + WAL durable -> ack handed to the socket
const LAT_EDGES = [0.5, 1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000];

function createGateway(opts) {
  const cfg = { ...DEFAULTS, ...opts };
  const { submitBid, indexHtml } = cfg;
  const log = cfg.log || (() => {});

  const conns = new Set();
  let latest = null; // { seq, str }
  const stats = {
    connections: 0,
    peakConnections: 0,
    totalAccepted: 0,
    refusedCapacity: 0,
    bidsForwarded: 0,
    acksSent: 0,
    rateLimited: 0,
    overloaded: 0,
    badMessages: 0,
    slowKilled: 0,
    snapshotsSent: 0,
    snapshotsConflated: 0,
    inflight: 0,
    peakInflight: 0,
  };
  const latCounts = new Array(LAT_EDGES.length + 1).fill(0);
  const observeLatency = (ms) => {
    let i = 0;
    while (i < LAT_EDGES.length && ms > LAT_EDGES[i]) i++;
    latCounts[i]++;
  };
  const loopDelay = monitorEventLoopDelay({ resolution: 10 });
  loopDelay.enable();

  // ------------------------------------------------------------- HTTP side
  const server = http.createServer((req, res) => {
    const url = req.url.split('?')[0];
    if (req.method === 'GET' && (url === '/' || url === '/index.html') && indexHtml) {
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
      res.end(indexHtml);
    } else if (req.method === 'GET' && url === '/health') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, connections: conns.size }));
    } else {
      res.writeHead(404, { 'content-type': 'text/plain' });
      res.end('not found');
    }
  });
  server.keepAliveTimeout = 5000;

  const wss = new WebSocketServer({ noServer: true, maxPayload: cfg.maxPayload, perMessageDeflate: false });

  server.on('upgrade', (req, socket, head) => {
    socket.on('error', () => {});
    if (req.url.split('?')[0] !== '/ws') {
      socket.destroy();
      return;
    }
    if (conns.size >= cfg.maxConnections) {
      stats.refusedCapacity++;
      socket.end('HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nRetry-After: 2\r\n\r\n');
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => onConnection(ws));
  });

  // ----------------------------------------------------------- connections
  function send(c, obj) {
    const ws = c.ws;
    if (ws.readyState !== 1) return false;
    if (ws.bufferedAmount > cfg.killBufferedBytes) {
      kill(c);
      return false;
    }
    ws.send(typeof obj === 'string' ? obj : JSON.stringify(obj));
    return true;
  }

  function kill(c) {
    stats.slowKilled++;
    try {
      c.ws.terminate();
    } catch {
      /* ignore */
    }
  }

  function onConnection(ws) {
    const c = { ws, bidder: null, tokens: cfg.rateBurst, refilledAt: Date.now(), alive: true, bad: 0, sentSeq: 0 };
    conns.add(c);
    stats.connections = conns.size;
    stats.totalAccepted++;
    if (conns.size > stats.peakConnections) stats.peakConnections = conns.size;

    ws.on('message', (data, isBinary) => {
      if (isBinary) return badMessage(c, 'BINARY_NOT_SUPPORTED');
      onMessage(c, data.toString('utf8'));
    });
    ws.on('pong', () => {
      c.alive = true;
    });
    ws.on('error', () => {});
    ws.on('close', () => {
      conns.delete(c);
      stats.connections = conns.size;
    });
  }

  function badMessage(c, code) {
    stats.badMessages++;
    send(c, { t: 'error', code });
    if (++c.bad > cfg.maxBadMessages) {
      try {
        c.ws.close(1008, 'too many invalid messages');
      } catch {
        /* ignore */
      }
    }
  }

  function takeToken(c) {
    const now = Date.now();
    c.tokens = Math.min(cfg.rateBurst, c.tokens + ((now - c.refilledAt) / 1000) * cfg.rateRefillPerSec);
    c.refilledAt = now;
    if (c.tokens < 1) return false;
    c.tokens -= 1;
    return true;
  }

  function onMessage(c, text) {
    if (!takeToken(c)) {
      stats.rateLimited++;
      // Echo the bid id when possible so the client can correlate and back off.
      let id;
      try {
        id = JSON.parse(text).id;
      } catch {
        /* ignore */
      }
      send(c, { t: 'ack', id: typeof id === 'string' ? id.slice(0, 40) : undefined, ok: false, code: 'RATE_LIMITED' });
      return;
    }
    let m;
    try {
      m = JSON.parse(text);
    } catch {
      return badMessage(c, 'BAD_JSON');
    }
    if (!m || typeof m !== 'object') return badMessage(c, 'BAD_MESSAGE');

    switch (m.t) {
      case 'hello': {
        if (typeof m.bidder !== 'string' || !BIDDER_RE.test(m.bidder)) return badMessage(c, 'BAD_BIDDER');
        c.bidder = m.bidder;
        send(c, { t: 'welcome', bidder: c.bidder, now: Date.now() });
        if (latest) {
          send(c, latest.str);
          c.sentSeq = latest.seq;
        }
        break;
      }
      case 'ping':
        send(c, { t: 'pong', c: typeof m.c === 'number' ? m.c : 0, now: Date.now() });
        break;
      case 'bid': {
        if (!c.bidder) return send(c, { t: 'ack', id: m.id, ok: false, code: 'NOT_AUTHENTICATED' });
        if (typeof m.id !== 'string' || m.id.length > 40) return badMessage(c, 'BAD_BID');
        if (stats.inflight >= cfg.maxInflight) {
          stats.overloaded++;
          return send(c, { t: 'ack', id: m.id, ok: false, code: 'OVERLOADED' });
        }
        if (++stats.inflight > stats.peakInflight) stats.peakInflight = stats.inflight;
        stats.bidsForwarded++;
        const t0 = performance.now();
        submitBid({ bidder: c.bidder, item: m.item, amount: m.amount, id: m.id }, (res) => {
          stats.inflight--;
          stats.acksSent++;
          send(c, { t: 'ack', id: m.id, ...res });
          observeLatency(performance.now() - t0);
        });
        break;
      }
      default:
        badMessage(c, 'UNKNOWN_TYPE');
    }
  }

  // ------------------------------------------------------------- fan-out
  let passing = false;

  /** Called with every new engine snapshot ({seq, str}). Newest always wins. */
  function pushSnapshot(snap) {
    if (latest && snap.seq <= latest.seq) return; // ignore stale / duplicate
    latest = snap;
    if (!passing) startPass();
  }

  function startPass() {
    passing = true;
    const list = Array.from(conns);
    const passSeq = latest.seq;
    let i = 0;
    const step = () => {
      const snap = latest; // always send the freshest known snapshot
      const end = Math.min(i + cfg.chunk, list.length);
      for (; i < end; i++) {
        const c = list[i];
        if (!c.bidder || c.ws.readyState !== 1 || c.sentSeq >= snap.seq) continue;
        const buffered = c.ws.bufferedAmount;
        if (buffered > cfg.killBufferedBytes) {
          kill(c);
          continue;
        }
        if (buffered > cfg.skipBufferedBytes) {
          stats.snapshotsConflated++; // client is behind: it will get the next one
          continue;
        }
        c.ws.send(snap.str);
        c.sentSeq = snap.seq;
        stats.snapshotsSent++;
      }
      if (i < list.length) return setImmediate(step);
      passing = false;
      if (latest.seq !== passSeq) startPass(); // something newer arrived meanwhile
    };
    step();
  }

  // ----------------------------------------------------------- heartbeat
  const hb = setInterval(() => {
    for (const c of conns) {
      if (!c.alive) {
        c.ws.terminate();
        continue;
      }
      c.alive = false;
      try {
        c.ws.ping();
      } catch {
        /* ignore */
      }
    }
  }, cfg.heartbeatMs);
  hb.unref();

  // ------------------------------------------------------------- lifecycle
  function listen() {
    return new Promise((resolve, reject) => {
      server.once('error', reject);
      const listenOpts = { port: cfg.port, host: cfg.host, backlog: 8192 };
      if (cfg.reusePort) {
        listenOpts.exclusive = true; // do not share one handle through the cluster primary...
        listenOpts.reusePort = true; // ...every worker binds the port; the kernel spreads connections
      }
      server.listen(listenOpts, () => {
        server.off('error', reject);
        resolve(server.address().port);
      });
    });
  }

  function close() {
    clearInterval(hb);
    loopDelay.disable();
    for (const c of conns) {
      try {
        c.ws.close(1001, 'server shutting down');
      } catch {
        /* ignore */
      }
    }
    return new Promise((resolve) => {
      const t = setTimeout(() => {
        for (const c of conns) c.ws.terminate();
        server.closeAllConnections?.();
      }, 1500);
      server.close(() => {
        clearTimeout(t);
        resolve();
      });
      server.closeIdleConnections?.();
    });
  }

  function getStats() {
    return {
      ...stats,
      connections: conns.size,
      eventLoopDelayMs: {
        mean: lagMs(loopDelay.mean),
        p99: lagMs(loopDelay.percentile(99)),
        max: lagMs(loopDelay.max),
      },
      rssMB: Math.round(process.memoryUsage().rss / 1048576),
      bidLatency: { edgesMs: LAT_EDGES, counts: latCounts.slice() },
      cpuMs: cpuMs(),
    };
  }

  return { listen, close, pushSnapshot, getStats, server };
}

module.exports = { createGateway };
