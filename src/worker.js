'use strict';
/**
 * Gateway worker process (cluster mode). Holds WebSocket connections and
 * relays bids / snapshots to and from the engine process over IPC.
 * If the engine process disappears the worker exits (it can serve nothing
 * without it); if THIS worker dies the engine respawns it and clients reconnect.
 */
const fs = require('node:fs');
const path = require('node:path');
const { createGateway } = require('./gateway');

const cfg = JSON.parse(process.env.FLASH_WORKER_CFG || '{}');

let indexHtml = null;
try {
  indexHtml = fs.readFileSync(path.join(__dirname, '..', 'public', 'index.html'));
} catch {
  /* optional */
}

const pending = new Map(); // correlation id -> callback
let nextId = 1;
let outQueue = [];
let flushScheduled = false;

function flushBids() {
  flushScheduled = false;
  const list = outQueue;
  outQueue = [];
  if (list.length && process.connected) process.send({ k: 'bids', list });
}

const gw = createGateway({
  ...cfg.gateway,
  host: cfg.host,
  port: cfg.port,
  indexHtml,
  submitBid(bid, cb) {
    const c = nextId++;
    pending.set(c, cb);
    outQueue.push({ c, bid });
    if (!flushScheduled) {
      flushScheduled = true;
      setImmediate(flushBids);
    }
  },
});

process.on('message', (msg) => {
  if (!msg) return;
  if (msg.k === 'snap') gw.pushSnapshot(msg.snap);
  else if (msg.k === 'acks') {
    for (const { c, res } of msg.list) {
      const cb = pending.get(c);
      if (cb) {
        pending.delete(c);
        cb(res);
      }
    }
  } else if (msg.k === 'shutdown') {
    gw.close().finally(() => process.exit(0));
  }
});

process.on('disconnect', () => process.exit(1)); // engine process is gone

setInterval(() => {
  if (process.connected) process.send({ k: 'stats', stats: { pid: process.pid, ...gw.getStats() } });
}, 1000).unref();

gw.listen()
  .then(() => process.send({ k: 'ready' }))
  .catch((err) => {
    console.error('[worker] listen failed:', err.message);
    process.exit(1);
  });

process.on('uncaughtException', (err) => {
  console.error('[worker] uncaught exception:', err);
  process.exit(1); // let the engine respawn a clean worker
});
