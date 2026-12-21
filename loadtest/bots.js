'use strict';
/**
 * BotFleet - lightweight simulated bidders, used by the load test and the demo.
 *
 * To make 10k+ bots per process affordable, a bot does NOT parse every
 * snapshot: it keeps the newest raw frame and parses it only when it must
 * decide something (planning, placing a bid, final verification).
 */
const { LiteSocket } = require('./lite-ws');
const { performance } = require('node:perf_hooks');

const C = { w: 0x77, s: 0x73, a: 0x61, e: 0x65 }; // 7th byte of {"t":"<type>..."}

class BotFleet {
  constructor(o) {
    this.o = {
      url: 'ws://127.0.0.1:8080/ws',
      prefix: 'bot',
      rushMs: 10_000, // bids are spread over the final rushMs of each auction
      bidsPerBot: 2,
      sniperShare: 0.25, // fraction of bots that fire everything in the last sniperMs
      sniperMs: 800,
      itemsPerBot: 1, // 1 => each bot picks a single auction; otherwise each is picked with pickProb
      pickProb: 0.7,
      expectAuctions: 1, // plan only once this many auctions are LIVE (so bots spread over all of them)
      planOnce: true, // stop parsing snapshots once planned (load test); demo keeps planning new auctions
      retryOnLow: false,
      sampleEvery: 100, // every Nth bot measures snapshot lag
      localAddresses: [null],
      connectRetries: 6, // like the real browser client: reconnect with backoff + jitter
      ...o,
    };
    this.bots = [];
    this.stats = { attempted: 0, connected: 0, failed: 0, connectRetries: 0, closedUnexpectedly: 0, bidsSent: 0, acks: 0, byCode: {}, rateLimitedRetries: 0 };
    this.latency = []; // ms, bid send -> ack
    this.snapLag = []; // ms, server snapshot timestamp -> arrival (sampled bots)
    this.errorSamples = [];
    this.finished = false;
  }

  // ------------------------------------------------------------ connecting
  /** Connect `count` bots starting at id `startIdx`, `perSec` new sockets per second. */
  connect(count, startIdx, perSec) {
    return new Promise((resolve) => {
      let launched = 0;
      let settled = 0;
      const total = count;
      const done = () => {
        if (++settled === total) resolve();
      };
      const slice = 50; // ms
      const perSlice = Math.max(1, Math.round((perSec * slice) / 1000));
      const timer = setInterval(() => {
        const n = Math.min(perSlice, total - launched);
        for (let k = 0; k < n; k++) this._launch(startIdx + launched + k, done);
        launched += n;
        if (launched >= total) clearInterval(timer);
      }, slice);
    });
  }

  _launch(idx, settle) {
    const o = this.o;
    const name = `${o.prefix}${idx}`;
    const bot = {
      name, idx, ws: null, lastSnap: null, parsedFor: null, parsed: null,
      planned: new Set(), planDone: false, myBest: Object.create(null), pending: new Map(),
      n: 0, welcomed: false, settled: false, offset: 0, sampler: idx % o.sampleEvery === 0,
    };
    this.stats.attempted++;
    this.bots.push(bot);
    this._connectBot(bot, 0, settle);
  }

  _connectBot(bot, attempt, settle) {
    const o = this.o;
    const settleOnce = () => {
      if (!bot.settled) {
        bot.settled = true;
        settle();
      }
    };
    let failedHandled = false;
    const onFail = (err) => {
      if (failedHandled || bot.welcomed) return;
      failedHandled = true;
      this._err(err);
      if (attempt < o.connectRetries && !this.finished) {
        this.stats.connectRetries++;
        const delay = Math.min(5000, 250 * 2 ** attempt) * (0.5 + Math.random());
        setTimeout(() => this._connectBot(bot, attempt + 1, settle), delay);
      } else {
        this.stats.failed++;
        settleOnce();
      }
    };
    let ws;
    try {
      ws = new LiteSocket(o.url, { localAddress: o.localAddresses[bot.idx % o.localAddresses.length] || undefined });
    } catch (err) {
      return onFail(err);
    }
    bot.ws = ws;
    ws.on('open', () => ws.send(JSON.stringify({ t: 'hello', bidder: bot.name })));
    ws.on('message', (data) => {
      switch (data[6]) {
        case C.s:
          bot.lastSnap = data;
          if (!bot.planDone) this._plan(bot);
          if (bot.sampler) this._sampleLag(data);
          break;
        case C.a:
          this._onAck(bot, JSON.parse(data));
          break;
        case C.w:
          bot.welcomed = true;
          this.stats.connected++;
          settleOnce();
          break;
        default:
          break;
      }
    });
    ws.on('error', (err) => onFail(err));
    ws.on('close', () => {
      if (!bot.welcomed) onFail(new Error('closed before welcome'));
      else if (!this.finished) this.stats.closedUnexpectedly++;
    });
  }

  _err(err) {
    if (this.errorSamples.length < 5) this.errorSamples.push(String(err && err.message ? err.message : err));
  }

  // --------------------------------------------------------------- planning
  _view(bot) {
    if (bot.parsedFor !== bot.lastSnap) {
      bot.parsed = JSON.parse(bot.lastSnap);
      bot.parsedFor = bot.lastSnap;
    }
    return bot.parsed;
  }

  _plan(bot) {
    const o = this.o;
    const snap = this._view(bot);
    const live = snap.auctions.filter((a) => a.status === 'LIVE' && !bot.planned.has(a.id));
    if (!live.length) return;
    if (o.itemsPerBot === 1 && snap.auctions.length < o.expectAuctions) return;
    bot.offset = 0; // bots share the server's machine clock; deriving an offset from a delayed snapshot would only add the delivery lag as error
    let chosen;
    if (o.itemsPerBot === 1) {
      const all = snap.auctions.filter((a) => a.status === 'LIVE');
      chosen = [all[bot.idx % all.length]].filter((a) => !bot.planned.has(a.id));
    } else {
      chosen = live.filter(() => Math.random() < o.pickProb);
    }
    const sniper = Math.random() < o.sniperShare;
    for (const a of live) bot.planned.add(a.id); // decide once per auction, whether or not this bot takes part
    for (const a of chosen) {
      for (let k = 0; k < o.bidsPerBot; k++) {
        const before = sniper ? Math.random() * o.sniperMs : 100 + Math.random() * (o.rushMs - 100);
        const fireAtLocal = a.endsAt - before - bot.offset;
        setTimeout(() => this._fire(bot, a.id), Math.max(0, fireAtLocal - Date.now()));
      }
    }
    if (o.planOnce && chosen.length) bot.planDone = true;
  }

  _fire(bot, item, forced) {
    const ws = bot.ws;
    if (!ws || ws.readyState !== 1) return;
    const a = this._view(bot).auctions.find((x) => x.id === item);
    if (!a) return;
    const mine = bot.myBest[item];
    const onBoard = mine && a.top.some((t) => t[0] === bot.name);
    let amount;
    if (forced) amount = forced;
    else if (onBoard) amount = mine + a.minIncrement * (1 + Math.floor(Math.random() * 3));
    else amount = a.toBeat + a.minIncrement * Math.floor(Math.random() * 4);
    const id = `${bot.name}-${++bot.n}`;
    bot.pending.set(id, { t0: performance.now(), item, amount, tries: forced ? 1 : 0 });
    this.stats.bidsSent++;
    ws.send(JSON.stringify({ t: 'bid', id, item, amount }));
  }

  _onAck(bot, m) {
    const p = bot.pending.get(m.id);
    if (!p) return;
    bot.pending.delete(m.id);
    this.stats.acks++;
    this.latency.push(performance.now() - p.t0);
    this.stats.byCode[m.code] = (this.stats.byCode[m.code] || 0) + 1;
    if (m.ok) bot.myBest[p.item] = Math.max(bot.myBest[p.item] || 0, m.amount);
    else if (m.code === 'TOO_LOW' && this.o.retryOnLow && p.tries < 2 && m.minRequired) {
      setTimeout(() => {
        const id = `${bot.name}-${++bot.n}`;
        if (!bot.ws || bot.ws.readyState !== 1) return;
        bot.pending.set(id, { t0: performance.now(), item: p.item, amount: m.minRequired, tries: p.tries + 1 });
        this.stats.bidsSent++;
        bot.ws.send(JSON.stringify({ t: 'bid', id, item: p.item, amount: m.minRequired }));
      }, 50 + Math.random() * 150);
    } else if (m.code === 'RATE_LIMITED') this.stats.rateLimitedRetries++;
  }

  _sampleLag(data) {
    try {
      const s = JSON.parse(data);
      this.snapLag.push(Date.now() - s.now);
    } catch {
      /* ignore */
    }
  }

  // ------------------------------------------------------------ collecting
  pendingCount() {
    let n = 0;
    for (const b of this.bots) n += b.pending.size;
    return n;
  }

  /** Final tallies: which final board does each bot hold? */
  collect() {
    this.finished = true;
    const finals = Object.create(null); // auctionId -> { key -> count }
    let noAck = 0;
    let withoutSnapshot = 0;
    for (const bot of this.bots) {
      if (!bot.welcomed) continue;
      noAck += bot.pending.size;
      if (!bot.lastSnap) {
        withoutSnapshot++;
        continue;
      }
      const snap = this._view(bot);
      for (const a of snap.auctions) {
        const key = JSON.stringify([a.status, a.ver, a.top]);
        const f = (finals[a.id] ||= Object.create(null));
        f[key] = (f[key] || 0) + 1;
      }
    }
    return { stats: this.stats, finals, noAck, withoutSnapshot, errorSamples: this.errorSamples };
  }

  closeAll() {
    this.finished = true;
    for (const b of this.bots) {
      try {
        b.ws && b.ws.terminate();
      } catch {
        /* ignore */
      }
    }
  }
}

module.exports = { BotFleet };
