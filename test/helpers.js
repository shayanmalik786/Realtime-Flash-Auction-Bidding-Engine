'use strict';
const WebSocket = require('ws');
const net = require('node:net');

/** Resolve a free TCP port. */
function freePort() {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.once('error', reject);
    s.listen(0, '127.0.0.1', () => {
      const { port } = s.address();
      s.close(() => resolve(port));
    });
  });
}

/** WebSocket test client with an inbox and awaitable predicates. */
class Client {
  constructor(port, bidder, { hello = true, host = '127.0.0.1' } = {}) {
    this.bidder = bidder;
    this.inbox = [];
    this.waiters = [];
    this.closed = false;
    this.closeCode = null;
    this.ws = new WebSocket(`ws://${host}:${port}/ws`, { perMessageDeflate: false });
    this.opened = new Promise((resolve, reject) => {
      this.ws.once('open', () => {
        if (hello) this.send({ t: 'hello', bidder });
        resolve(this);
      });
      this.ws.once('error', reject);
    });
    this.ws.on('message', (d) => {
      const m = JSON.parse(d.toString());
      this.inbox.push(m);
      this.waiters = this.waiters.filter((w) => {
        if (w.pred(m)) {
          w.resolve(m);
          return false;
        }
        return true;
      });
    });
    this.ws.on('close', (code) => {
      this.closed = true;
      this.closeCode = code;
      for (const w of this.waiters) w.reject(new Error('socket closed while waiting'));
      this.waiters = [];
    });
    this.ws.on('error', () => {});
  }

  send(obj) {
    this.ws.send(typeof obj === 'string' ? obj : JSON.stringify(obj));
  }

  /** Resolve with the first message (already received or future) matching pred. */
  next(pred, ms = 5000) {
    const hit = this.inbox.find(pred);
    if (hit) return Promise.resolve(hit);
    return new Promise((resolve, reject) => {
      const t = setTimeout(() => {
        this.waiters = this.waiters.filter((w) => w.resolve !== resolve);
        reject(new Error('timeout waiting for message'));
      }, ms);
      this.waiters.push({
        pred,
        resolve: (m) => {
          clearTimeout(t);
          resolve(m);
        },
        reject,
      });
    });
  }

  /** Send a bid and await its ack. */
  bid(item, amount, id) {
    id = id || `${this.bidder}-${Math.random().toString(36).slice(2, 10)}`;
    this.send({ t: 'bid', id, item, amount });
    return this.next((m) => m.t === 'ack' && m.id === id, 10_000);
  }

  latestSnap() {
    for (let i = this.inbox.length - 1; i >= 0; i--) if (this.inbox[i].t === 'snap') return this.inbox[i];
    return null;
  }

  close() {
    try {
      this.ws.close();
    } catch {
      /* ignore */
    }
  }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function connectMany(port, n, prefix) {
  const cs = Array.from({ length: n }, (_, i) => new Client(port, `${prefix}${i}`));
  await Promise.all(cs.map((c) => c.opened));
  await Promise.all(cs.map((c) => c.next((m) => m.t === 'welcome')));
  return cs;
}

module.exports = { Client, freePort, sleep, connectMany };
