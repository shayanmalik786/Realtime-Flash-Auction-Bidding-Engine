'use strict';
// monitorEventLoopDelay samples a 10 ms timer: lag = observed interval minus 10 ms
const lagMs = (ns) => +Math.max(0, ns / 1e6 - 10).toFixed(2);
/**
 * EngineHost - owns the one-and-only AuctionEngine instance, its write-ahead
 * log and the snapshot clock.
 *
 *  - submitBid(): commit a bid, reply after it is durable (group-committed WAL)
 *  - a 25 ms tick closes expired auctions and, when state changed, publishes ONE
 *    coalesced snapshot (at most every broadcastMs) - never one message per bid.
 *    This is what turns O(bids x bidders) fan-out into O(bidders / broadcastMs).
 */
const { monitorEventLoopDelay } = require('node:perf_hooks');
const { AuctionEngine, EngineError } = require('./engine');
const { Wal } = require('./wal');
const clock = require('./clock');

class EngineHost {
  constructor(opts = {}) {
    this.walPath = opts.walPath || null; // null => in-memory only
    this.walFsync = !!opts.walFsync;
    this.tickMs = opts.tickMs || 25;
    this.broadcastMs = opts.broadcastMs || 100;
    this.heartbeatMs = opts.heartbeatMs || 1000;
    this.clock = opts.clock || clock.now;
    this.log = opts.log || (() => {});

    this.wal = null;
    this.engine = new AuctionEngine({
      now: this.clock,
      onEvent: (ev) => this.wal && this.wal.append(ev),
    });
    this.listeners = new Set();
    this.seq = 0;
    this.latest = null; // { seq, str }
    this.lastBroadcast = 0;
    this.lastVersionSig = '';
    this.timer = null;
    this.loopDelay = monitorEventLoopDelay({ resolution: 10 });
    this.startedAt = 0;
    this.recovered = 0;
  }

  async start() {
    if (this.walPath) {
      const events = Wal.recover(this.walPath);
      for (const ev of events) this.engine.replay(ev);
      this.recovered = events.length;
      this.wal = new Wal(this.walPath, { fsync: this.walFsync });
      this.wal.open();
    }
    this.engine.sync(this.clock());
    this.loopDelay.enable();
    this.startedAt = this.clock();
    this._publish(true);
    this.timer = setInterval(() => this._tick(), this.tickMs);
    return this;
  }

  async stop() {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    this.loopDelay.disable();
    if (this.wal) await this.wal.close();
  }

  // ------------------------------------------------------------------ bids
  /**
   * @param {{bidder:string,item:string,amount:number,id:string}} bid
   * @param {(res:object)=>void} reply called exactly once
   */
  submitBid(bid, reply) {
    let res;
    try {
      res = this.engine.placeBid(bid, this.clock());
    } catch (err) {
      // Never let a bug in one bid take the engine down.
      this.log('engine error', err);
      return reply({ ok: false, code: 'INTERNAL_ERROR' });
    }
    if (this.wal && this.wal.dirty) {
      this.wal.afterFlush((err) => reply(err ? { ok: false, code: 'PERSISTENCE_ERROR' } : res));
    } else {
      reply(res);
    }
  }

  // ----------------------------------------------------------------- admin
  /**
   * @param {{id:string,title:string,stock:number,startPrice:number,minIncrement:number,
   *          startsInMs?:number,durationMs?:number,startsAt?:number,endsAt?:number}} p
   */
  createAuction(p) {
    const now = this.clock();
    const startsAt = Number.isSafeInteger(p.startsAt) ? p.startsAt : now + (Number.isSafeInteger(p.startsInMs) ? p.startsInMs : 0);
    const endsAt = Number.isSafeInteger(p.endsAt) ? p.endsAt : startsAt + (Number.isSafeInteger(p.durationMs) ? p.durationMs : 60_000);
    const a = this.engine.createAuction({
      id: p.id,
      title: p.title,
      stock: p.stock,
      startPrice: p.startPrice,
      minIncrement: p.minIncrement,
      startsAt,
      endsAt,
    });
    this._publish(true);
    return a;
  }

  // ------------------------------------------------------------- snapshots
  onSnapshot(fn) {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  _signature() {
    let s = '';
    for (const a of this.engine.auctions.values()) s += a.id + ':' + a.ver + ';';
    return s;
  }

  _tick() {
    const now = this.clock();
    const closed = this.engine.sync(now);
    const sig = this._signature();
    const dirty = closed.length > 0 || sig !== this.lastVersionSig;
    if ((dirty && now - this.lastBroadcast >= this.broadcastMs) || now - this.lastBroadcast >= this.heartbeatMs) {
      this._publish(false);
    }
  }

  _publish(force) {
    const now = this.clock();
    this.lastBroadcast = now;
    this.lastVersionSig = this._signature();
    this.seq++;
    const str = JSON.stringify({ t: 'snap', seq: this.seq, now, auctions: this.engine.view(now) });
    this.latest = { seq: this.seq, str };
    for (const fn of this.listeners) {
      try {
        fn(this.latest);
      } catch (err) {
        this.log('snapshot listener error', err);
      }
    }
    return force;
  }

  // --------------------------------------------------------------- metrics
  metrics() {
    const h = this.loopDelay;
    return {
      uptimeMs: this.clock() - this.startedAt,
      recoveredEvents: this.recovered,
      auctions: this.engine.auctions.size,
      bids: this.engine.stats.bids,
      accepted: this.engine.stats.accepted,
      replayedRetries: this.engine.stats.replayed,
      byCode: this.engine.stats.byCode,
      snapshotsPublished: this.seq,
      wal: this.wal ? this.wal.stats : null,
      eventLoopDelayMs: {
        mean: lagMs(h.mean),
        p99: lagMs(h.percentile(99)),
        max: lagMs(h.max),
      },
      rssMB: Math.round(process.memoryUsage().rss / 1048576),
      cpuMs: Math.round((process.cpuUsage().user + process.cpuUsage().system) / 1000),
    };
  }
}

module.exports = { EngineHost, EngineError };
