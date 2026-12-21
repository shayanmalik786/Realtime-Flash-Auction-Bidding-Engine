'use strict';
/**
 * Auction engine - the single-writer core of the system.
 *
 * Why this is race-free
 * ---------------------
 * Every bid is validated AND committed inside one synchronous call to
 * placeBid(). There is no `await` between "read current price" and
 * "write new price", and exactly one process owns the engine, so two bids
 * can never interleave. This removes the lost-update / check-then-act race of
 * a stateless REST API (see demo/naive-race.js for a measured comparison).
 * Clients never decide anything: their view of the price is advisory, the
 * authoritative check happens here, at the commit point.
 *
 * Auction model
 * -------------
 *  - `stock` identical units; the `stock` highest bidders win one unit each.
 *  - Pay-as-bid. One live entry per bidder; a bidder may only RAISE.
 *  - Ties are broken by server arrival sequence (earlier wins), never by
 *    client-supplied timestamps.
 *  - Amounts are integers in minor units (cents) - no floating point.
 *  - Bids are idempotent: re-sending the same (bidder, id) returns the
 *    original outcome and never double-applies.
 *  - A bid is accepted iff  startsAt <= now < endsAt  (server clock).
 */

const clock = require('./clock');

const MAX_AMOUNT = 1_000_000_000_000; // 1e12 minor units
const MAX_IDEM_PER_AUCTION = 400_000;
const ID_RE = /^[A-Za-z0-9_-]{1,32}$/;
const BIDDER_RE = /^[A-Za-z0-9_.-]{1,32}$/;
const BIDID_RE = /^[A-Za-z0-9_-]{1,40}$/;

const CODE = Object.freeze({
  OK: 'OK',
  TOO_LOW: 'TOO_LOW',
  CLOSED: 'AUCTION_CLOSED',
  NOT_STARTED: 'AUCTION_NOT_STARTED',
  NOT_FOUND: 'AUCTION_NOT_FOUND',
  INVALID: 'INVALID_BID',
});

class EngineError extends Error {}

const isInt = (n) => Number.isSafeInteger(n);

/** Higher amount first; for equal amounts the earlier arrival (lower seq) first. */
function cmp(a, b) {
  return b.amount - a.amount || a.seq - b.seq;
}

class Auction {
  constructor(cfg) {
    this.id = cfg.id;
    this.title = cfg.title;
    this.stock = cfg.stock;
    this.startPrice = cfg.startPrice;
    this.minIncrement = cfg.minIncrement;
    this.startsAt = cfg.startsAt;
    this.endsAt = cfg.endsAt;
    this.closed = false;
    this.ver = 0; // bumped on every state change (bid accepted / auction closed)
    this.seq = 0; // arrival counter for accepted bids
    this.board = []; // winners-so-far, sorted by cmp()
    this.byBidder = new Map(); // bidder -> entry on the board
    this.idem = new Map(); // `${bidder}\0${bidId}` -> cached result
  }

  /** Lowest amount a bidder NOT currently on the board must offer. */
  get toBeat() {
    return this.board.length < this.stock
      ? this.startPrice
      : this.board[this.board.length - 1].amount + this.minIncrement;
  }

  status(now) {
    if (this.closed || now >= this.endsAt) return 'CLOSED';
    return now < this.startsAt ? 'SCHEDULED' : 'LIVE';
  }

  /** Binary search for the exact position of `entry` on the board. */
  indexOf(entry) {
    let lo = 0;
    let hi = this.board.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (cmp(this.board[mid], entry) < 0) lo = mid + 1;
      else hi = mid;
    }
    return lo; // first index whose element is >= entry in cmp order
  }
}

class AuctionEngine {
  /**
   * @param {{ now?: () => number, onEvent?: (ev: object) => void }} opts
   */
  constructor({ now = clock.now, onEvent = () => {} } = {}) {
    this.now = now;
    this.onEvent = onEvent;
    this.auctions = new Map();
    this.open = new Set(); // auctions not yet finalised
    this.replaying = false;
    this.stats = { bids: 0, accepted: 0, replayed: 0, byCode: Object.create(null) };
  }

  emit(ev) {
    if (!this.replaying) this.onEvent(ev);
  }

  // ------------------------------------------------------------------ admin
  validateConfig(cfg) {
    if (!cfg || typeof cfg !== 'object') throw new EngineError('config must be an object');
    if (typeof cfg.id !== 'string' || !ID_RE.test(cfg.id)) throw new EngineError('id must match [A-Za-z0-9_-]{1,32}');
    if (typeof cfg.title !== 'string' || cfg.title.length < 1 || cfg.title.length > 80) throw new EngineError('title must be 1-80 chars');
    if (!isInt(cfg.stock) || cfg.stock < 1 || cfg.stock > 1000) throw new EngineError('stock must be an integer 1-1000');
    if (!isInt(cfg.startPrice) || cfg.startPrice < 1 || cfg.startPrice > MAX_AMOUNT) throw new EngineError('startPrice must be a positive integer (minor units)');
    if (!isInt(cfg.minIncrement) || cfg.minIncrement < 1 || cfg.minIncrement > MAX_AMOUNT) throw new EngineError('minIncrement must be a positive integer (minor units)');
    if (!isInt(cfg.startsAt) || !isInt(cfg.endsAt) || cfg.endsAt <= cfg.startsAt) throw new EngineError('endsAt must be after startsAt (epoch ms)');
  }

  createAuction(cfg) {
    this.validateConfig(cfg);
    if (this.auctions.has(cfg.id)) throw new EngineError(`auction "${cfg.id}" already exists`);
    const a = new Auction({
      id: cfg.id,
      title: cfg.title,
      stock: cfg.stock,
      startPrice: cfg.startPrice,
      minIncrement: cfg.minIncrement,
      startsAt: cfg.startsAt,
      endsAt: cfg.endsAt,
    });
    this.auctions.set(a.id, a);
    this.open.add(a);
    a.ver = 1;
    this.emit({ e: 'create', cfg: { id: a.id, title: a.title, stock: a.stock, startPrice: a.startPrice, minIncrement: a.minIncrement, startsAt: a.startsAt, endsAt: a.endsAt } });
    return a;
  }

  get(id) {
    return this.auctions.get(id);
  }

  // ----------------------------------------------------------- time handling
  /**
   * Finalise every auction whose deadline has passed.
   * @returns {Auction[]} auctions closed by this call
   */
  sync(now = this.now()) {
    let closed = null;
    for (const a of this.open) {
      if (now >= a.endsAt) {
        this._close(a);
        (closed ||= []).push(a);
      }
    }
    return closed || [];
  }

  _close(a) {
    a.closed = true;
    a.ver++;
    this.open.delete(a);
    // Free the idempotency cache's bulk: the auction can accept no more bids,
    // but keep it so late retries still get their original answer.
    this.emit({ e: 'close', item: a.id, at: a.endsAt, winners: a.board.map((x) => [x.bidder, x.amount]) });
  }

  // ------------------------------------------------------------------- bids
  /**
   * Validate and commit one bid atomically.
   * @param {{bidder:string,item:string,amount:number,id:string}} bid
   * @param {number} [now]
   * @returns {{ok:boolean, code:string, item?:string, amount?:number, rank?:number,
   *            ver?:number, minRequired?:number, replayed?:boolean}}
   */
  placeBid(bid, now = this.now()) {
    this.stats.bids++;
    const res = this._place(bid, now);
    if (res.replayed) {
      this.stats.replayed++; // an idempotent retry: answered from cache, changed nothing
    } else {
      this.stats.byCode[res.code] = (this.stats.byCode[res.code] || 0) + 1;
      if (res.ok) this.stats.accepted++;
    }
    return res;
  }

  _place(bid, now) {
    if (
      !bid ||
      typeof bid.bidder !== 'string' || !BIDDER_RE.test(bid.bidder) ||
      typeof bid.item !== 'string' || !ID_RE.test(bid.item) ||
      typeof bid.id !== 'string' || !BIDID_RE.test(bid.id) ||
      !isInt(bid.amount) || bid.amount < 1 || bid.amount > MAX_AMOUNT
    ) {
      return { ok: false, code: CODE.INVALID };
    }

    const a = this.auctions.get(bid.item);
    if (!a) return { ok: false, code: CODE.NOT_FOUND, item: bid.item };

    // Idempotency first: a retry of an already-decided bid returns the same answer,
    // even if the auction has closed in the meantime.
    const key = `${bid.bidder}\0${bid.id}`;
    const cached = a.idem.get(key);
    if (cached) return { ...cached, replayed: true };

    if (!a.closed && now >= a.endsAt) {
      // Deadline passed but the tick has not finalised yet: finalise now so the
      // decision never depends on timer precision.
      this.sync(now);
    }
    if (a.closed) return { ok: false, code: CODE.CLOSED, item: a.id, ver: a.ver };
    if (now < a.startsAt) return { ok: false, code: CODE.NOT_STARTED, item: a.id, ver: a.ver };

    const existing = a.byBidder.get(bid.bidder);
    let min;
    if (existing) min = existing.amount + a.minIncrement; // raising own bid
    else min = a.toBeat; // new entrant

    let res;
    if (bid.amount < min) {
      res = { ok: false, code: CODE.TOO_LOW, item: a.id, amount: bid.amount, minRequired: min, ver: a.ver };
    } else {
      if (existing) {
        a.board.splice(a.indexOf(existing), 1);
      } else if (a.board.length >= a.stock) {
        const evicted = a.board.pop(); // lowest winner is outbid
        a.byBidder.delete(evicted.bidder);
      }
      const entry = { bidder: bid.bidder, amount: bid.amount, seq: ++a.seq };
      a.board.splice(a.indexOf(entry), 0, entry);
      a.byBidder.set(entry.bidder, entry);
      a.ver++;
      res = { ok: true, code: CODE.OK, item: a.id, amount: entry.amount, rank: a.indexOf(entry) + 1, seq: entry.seq, ver: a.ver };
      this.emit({ e: 'bid', item: a.id, bidder: bid.bidder, amount: bid.amount, id: bid.id, at: now });
    }

    a.idem.set(key, res);
    if (a.idem.size > MAX_IDEM_PER_AUCTION) {
      // Bound memory: drop the oldest ~10% (Map iterates in insertion order).
      let n = Math.floor(MAX_IDEM_PER_AUCTION / 10);
      for (const k of a.idem.keys()) {
        a.idem.delete(k);
        if (--n <= 0) break;
      }
    }
    return res;
  }

  // --------------------------------------------------------------- snapshots
  /** Plain-object view of every auction, safe to JSON-serialise. */
  view(now = this.now(), topN = 10) {
    const out = [];
    for (const a of this.auctions.values()) {
      const full = a.board.length >= a.stock;
      out.push({
        id: a.id,
        title: a.title,
        stock: a.stock,
        startPrice: a.startPrice,
        minIncrement: a.minIncrement,
        startsAt: a.startsAt,
        endsAt: a.endsAt,
        status: a.status(now),
        ver: a.ver,
        toBeat: a.toBeat,
        filled: a.board.length,
        cutoff: full ? a.board[a.board.length - 1].amount : null,
        top: a.board.slice(0, topN).map((e) => [e.bidder, e.amount]),
      });
    }
    return out;
  }

  // ------------------------------------------------------------------ replay
  /** Re-apply a persisted event (crash recovery). Does not re-emit. */
  replay(ev) {
    this.replaying = true;
    try {
      switch (ev.e) {
        case 'create':
          this.createAuction(ev.cfg);
          break;
        case 'bid': {
          const r = this._place({ bidder: ev.bidder, item: ev.item, amount: ev.amount, id: ev.id }, ev.at);
          if (!r.ok) throw new EngineError(`WAL inconsistency: bid ${ev.id} replayed as ${r.code}`);
          break;
        }
        case 'close':
          this.sync(ev.at);
          break;
        default:
          throw new EngineError(`unknown WAL event "${ev.e}"`);
      }
    } finally {
      this.replaying = false;
    }
  }
}

module.exports = { AuctionEngine, Auction, EngineError, CODE, MAX_AMOUNT };
