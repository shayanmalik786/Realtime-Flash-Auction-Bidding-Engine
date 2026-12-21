'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { AuctionEngine, CODE } = require('../src/engine');

const T0 = 1_000_000;
function mk(opts = {}) {
  const events = [];
  const e = new AuctionEngine({ now: () => T0, onEvent: (ev) => events.push(ev) });
  e.createAuction({
    id: 'a1', title: 'Test item', stock: opts.stock ?? 3, startPrice: 100, minIncrement: 10,
    startsAt: T0, endsAt: T0 + 10_000,
  });
  return { e, events };
}
let n = 0;
const bid = (bidder, amount, item = 'a1', id = `b${++n}`) => ({ bidder, item, amount, id });

test('accepts a valid first bid and ranks it', () => {
  const { e } = mk();
  const r = e.placeBid(bid('alice', 100), T0 + 1);
  assert.equal(r.ok, true);
  assert.equal(r.rank, 1);
});

test('rejects below the start price with the required minimum', () => {
  const { e } = mk();
  const r = e.placeBid(bid('alice', 99), T0 + 1);
  assert.equal(r.code, CODE.TOO_LOW);
  assert.equal(r.minRequired, 100);
});

test('limited stock: only the top `stock` bidders stay on the board; lowest is evicted', () => {
  const { e } = mk({ stock: 3 });
  e.placeBid(bid('a', 100), T0 + 1);
  e.placeBid(bid('b', 120), T0 + 2);
  e.placeBid(bid('c', 110), T0 + 3);
  // board full; to beat = 100 + 10
  assert.equal(e.get('a1').toBeat, 110);
  assert.equal(e.placeBid(bid('d', 105), T0 + 4).code, CODE.TOO_LOW);
  const r = e.placeBid(bid('d', 110), T0 + 5);
  assert.equal(r.ok, true);
  const top = e.view(T0 + 5)[0].top.map((x) => x[0]);
  assert.deepEqual(top, ['b', 'c', 'd']); // 'a' (100) evicted; c(110) before d(110) by arrival
});

test('equal amounts are ordered by server arrival, earlier wins', () => {
  const { e } = mk({ stock: 5 });
  e.placeBid(bid('x', 150), T0 + 1);
  e.placeBid(bid('y', 150), T0 + 2);
  e.placeBid(bid('z', 150), T0 + 3);
  assert.deepEqual(e.view(T0 + 4)[0].top.map((t) => t[0]), ['x', 'y', 'z']);
});

test('a bidder can only raise own bid, by at least minIncrement, and keeps one slot', () => {
  const { e } = mk();
  e.placeBid(bid('a', 100), T0 + 1);
  assert.equal(e.placeBid(bid('a', 105), T0 + 2).code, CODE.TOO_LOW);
  assert.equal(e.placeBid(bid('a', 90), T0 + 2).code, CODE.TOO_LOW);
  const r = e.placeBid(bid('a', 110), T0 + 3);
  assert.equal(r.ok, true);
  assert.equal(e.get('a1').board.length, 1);
});

test('deadline is exact: now < endsAt accepted, now >= endsAt rejected', () => {
  const { e } = mk();
  assert.equal(e.placeBid(bid('a', 100), T0 + 9_999).ok, true);
  assert.equal(e.placeBid(bid('b', 200), T0 + 10_000).code, CODE.CLOSED);
  assert.equal(e.placeBid(bid('c', 300), T0 + 20_000).code, CODE.CLOSED);
});

test('bids before the start are rejected', () => {
  const { e } = mk();
  assert.equal(e.placeBid(bid('a', 100), T0 - 1).code, CODE.NOT_STARTED);
});

test('unknown auction and malformed input never throw', () => {
  const { e } = mk();
  assert.equal(e.placeBid(bid('a', 100, 'nope'), T0 + 1).code, CODE.NOT_FOUND);
  for (const bad of [
    null, undefined, {}, { bidder: 'a', item: 'a1', amount: 1.5, id: 'x' },
    { bidder: 'a', item: 'a1', amount: -5, id: 'x' }, { bidder: 'a', item: 'a1', amount: NaN, id: 'x' },
    { bidder: 'a', item: 'a1', amount: Infinity, id: 'x' }, { bidder: 'a', item: 'a1', amount: '100', id: 'x' },
    { bidder: '', item: 'a1', amount: 100, id: 'x' }, { bidder: 'a b', item: 'a1', amount: 100, id: 'x' },
    { bidder: 'a', item: 'a1', amount: 2 ** 53, id: 'x' }, { bidder: 'a', item: 'a1', amount: 100, id: '' },
  ]) {
    assert.equal(e.placeBid(bad, T0 + 1).code, CODE.INVALID, JSON.stringify(bad));
  }
  assert.equal(e.get('a1').board.length, 0);
});

test('idempotent: retrying the same bid id returns the original result and never double-applies', () => {
  const { e, events } = mk();
  const b = bid('a', 100, 'a1', 'same-id');
  const r1 = e.placeBid(b, T0 + 1);
  const r2 = e.placeBid(b, T0 + 2);
  assert.equal(r2.replayed, true);
  assert.equal(r2.rank, r1.rank);
  assert.equal(e.get('a1').board.length, 1);
  assert.equal(events.filter((x) => x.e === 'bid').length, 1);
  // still answered after the auction closed
  assert.equal(e.placeBid(b, T0 + 50_000).replayed, true);
});

test('closing emits one close event with the final winners and bumps the version', () => {
  const { e, events } = mk();
  e.placeBid(bid('a', 100), T0 + 1);
  const v = e.get('a1').ver;
  const closed = e.sync(T0 + 10_000);
  assert.equal(closed.length, 1);
  assert.equal(e.get('a1').ver, v + 1);
  assert.equal(e.sync(T0 + 11_000).length, 0); // idempotent
  const ce = events.filter((x) => x.e === 'close');
  assert.equal(ce.length, 1);
  assert.deepEqual(ce[0].winners, [['a', 100]]);
});

test('config validation', () => {
  const e = new AuctionEngine({ now: () => T0 });
  const ok = { id: 'x', title: 't', stock: 1, startPrice: 1, minIncrement: 1, startsAt: 1, endsAt: 2 };
  e.createAuction(ok);
  assert.throws(() => e.createAuction(ok), /already exists/);
  for (const patch of [{ id: 'bad id' }, { stock: 0 }, { stock: 1.5 }, { startPrice: 0 }, { minIncrement: -1 }, { endsAt: 1 }, { title: '' }]) {
    assert.throws(() => e.createAuction({ ...ok, id: 'y', ...patch }), /./, JSON.stringify(patch));
  }
});

test('RANDOMISED: 300k adversarial bids keep every invariant and match an independent model', () => {
  // xorshift for reproducibility
  let s = 123456789;
  const rnd = () => ((s ^= s << 13), (s ^= s >>> 17), (s ^= s << 5), (s >>> 0) / 4294967296);
  const STOCK = 7;
  const e = new AuctionEngine({ now: () => T0 });
  e.createAuction({ id: 'r', title: 'r', stock: STOCK, startPrice: 50, minIncrement: 5, startsAt: T0, endsAt: T0 + 1e9 });
  const a = e.get('r');
  const best = new Map(); // bidder -> {amount, seq} of best ACCEPTED bid (independent model)
  let seq = 0;
  for (let i = 0; i < 300_000; i++) {
    const bidder = 'u' + Math.floor(rnd() * 2000);
    const amount = 20 + Math.floor(rnd() * 3000);
    const r = e.placeBid({ bidder, item: 'r', amount, id: 'i' + i }, T0 + 1 + i);
    if (r.ok) {
      seq++;
      best.set(bidder, { amount, seq });
      assert.equal(r.seq, seq);
    }
    if (i % 997 === 0 || i < 50) {
      // invariants
      assert.ok(a.board.length <= STOCK);
      assert.equal(new Set(a.board.map((x) => x.bidder)).size, a.board.length);
      for (let k = 1; k < a.board.length; k++) {
        const p = a.board[k - 1];
        const q = a.board[k];
        assert.ok(p.amount > q.amount || (p.amount === q.amount && p.seq < q.seq));
      }
      assert.equal(a.byBidder.size, a.board.length);
    }
  }
  // Independent model: top-STOCK of each bidder's best accepted bid.
  const model = [...best.entries()]
    .map(([bidder, v]) => ({ bidder, ...v }))
    .sort((x, y) => y.amount - x.amount || x.seq - y.seq)
    .slice(0, STOCK)
    .map((x) => [x.bidder, x.amount]);
  assert.deepEqual(a.board.map((x) => [x.bidder, x.amount]), model);
});
