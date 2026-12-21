'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const WebSocket = require('ws');
const { startServer } = require('../src/server');
const { Client, sleep, connectMany } = require('./helpers');

async function withServer(fn, opts = {}) {
  const srv = await startServer({ port: 0, adminPort: 0, workers: 0, quiet: true, ...opts });
  try {
    await fn(srv);
  } finally {
    await srv.stop();
  }
}

const create = (srv, over = {}) =>
  srv.host.createAuction({ id: 'item', title: 'Item', stock: 5, startPrice: 100, minIncrement: 10, startsInMs: 0, durationMs: 60_000, ...over });

test('hello -> welcome + immediate snapshot; clock info included', async () => {
  await withServer(async (srv) => {
    create(srv);
    const c = new Client(srv.port, 'alice');
    await c.opened;
    const w = await c.next((m) => m.t === 'welcome');
    assert.equal(w.bidder, 'alice');
    assert.ok(Math.abs(w.now - Date.now()) < 2000);
    const s = await c.next((m) => m.t === 'snap');
    assert.equal(s.auctions[0].id, 'item');
    assert.equal(s.auctions[0].status, 'LIVE');
    c.close();
  });
});

test('serves the web client and /health over HTTP', async () => {
  await withServer(async (srv) => {
    const r = await fetch(`http://127.0.0.1:${srv.port}/`);
    assert.equal(r.status, 200);
    assert.match(await r.text(), /Flash Auction/);
    const h = await (await fetch(`http://127.0.0.1:${srv.port}/health`)).json();
    assert.equal(h.ok, true);
    assert.equal((await fetch(`http://127.0.0.1:${srv.port}/nope`)).status, 404);
  });
});

test('RACE TEST: 400 bidders fire simultaneously - final result equals the independent model, no lost or double bids', async () => {
  await withServer(async (srv) => {
    create(srv, { id: 'race', stock: 5, durationMs: 60_000 });
    const cs = await connectMany(srv.port, 400, 'r');
    // Everyone bids at the same instant, drawn from a tiny range => heavy ties and contention.
    // (bid count per client is kept under the per-connection rate-limit burst)
    const all = [];
    for (const c of cs) {
      for (let k = 0; k < 3; k++) {
        all.push(c.bid('race', 100 + 10 * Math.floor(Math.random() * 12) + k * 10));
      }
    }
    const acks = await Promise.all(all);
    assert.equal(acks.length, 1200);
    const accepted = acks.filter((a) => a.ok);
    // Every ack carries exactly one verdict
    for (const a of acks) assert.ok(a.ok === true || ['TOO_LOW', 'RATE_LIMITED'].includes(a.code), a.code);
    assert.ok(accepted.length >= 5);

    // Independent model from the ack stream: best accepted bid per bidder, ordered by (amount desc, arrival seq asc)
    const best = new Map();
    for (const a of accepted) {
      const idx = acks.indexOf(a);
      const bidder = cs[Math.floor(idx / 3)].bidder;
      const cur = best.get(bidder);
      if (!cur || a.amount > cur.amount) best.set(bidder, { amount: a.amount, seq: a.seq });
    }
    const model = [...best.entries()]
      .map(([bidder, v]) => [bidder, v.amount, v.seq])
      .sort((x, y) => y[1] - x[1] || x[2] - y[2])
      .slice(0, 5)
      .map((x) => [x[0], x[1]]);

    await sleep(300); // let one coalesced snapshot go out
    const snap = cs[0].latestSnap();
    const view = snap.auctions.find((a) => a.id === 'race');
    assert.deepEqual(view.top, model, 'broadcast board must equal model');
    assert.deepEqual(srv.host.engine.get('race').board.map((e) => [e.bidder, e.amount]), model, 'engine board must equal model');
    assert.equal(view.top.length, 5);
    assert.equal(new Set(view.top.map((t) => t[0])).size, 5);
    // accepted seq numbers are unique & gapless => no bid applied twice or lost
    const seqs = accepted.map((a) => a.seq).sort((x, y) => x - y);
    assert.deepEqual(seqs, seqs.map((_, i) => i + 1));
    cs.forEach((c) => c.close());
  });
});

test('snapshots reach every client, in order, with monotonic seq and versions (no stale reads)', async () => {
  await withServer(async (srv) => {
    create(srv, { id: 'mono' });
    const cs = await connectMany(srv.port, 30, 'm');
    for (let round = 0; round < 6; round++) {
      await Promise.all(cs.slice(0, 10).map((c, i) => c.bid('mono', 100 + round * 200 + i * 10)));
      await sleep(130);
    }
    await sleep(300);
    for (const c of cs) {
      const snaps = c.inbox.filter((m) => m.t === 'snap');
      assert.ok(snaps.length >= 2);
      for (let i = 1; i < snaps.length; i++) {
        assert.ok(snaps[i].seq > snaps[i - 1].seq, 'seq strictly increasing');
        const v0 = snaps[i - 1].auctions.find((a) => a.id === 'mono').ver;
        const v1 = snaps[i].auctions.find((a) => a.id === 'mono').ver;
        assert.ok(v1 >= v0, 'auction version never goes backwards');
      }
    }
    // after settling, every client holds the identical newest board
    const keys = new Set(cs.map((c) => JSON.stringify(c.latestSnap().auctions.find((a) => a.id === 'mono').top)));
    assert.equal(keys.size, 1);
    cs.forEach((c) => c.close());
  });
});

test('coalescing: 1,000 accepted bids in a burst produce far fewer snapshots than bids', async () => {
  await withServer(async (srv) => {
    create(srv, { id: 'burst', stock: 1000, startPrice: 1, minIncrement: 1 });
    const watcher = (await connectMany(srv.port, 1, 'w'))[0];
    const bidders = await connectMany(srv.port, 100, 'b');
    const before = watcher.inbox.filter((m) => m.t === 'snap').length;
    const acks = await Promise.all(bidders.flatMap((c, i) => Array.from({ length: 10 }, (_, k) => c.bid('burst', 10 + i + k * 1000))));
    assert.equal(acks.filter((a) => a.ok).length, 1000);
    await sleep(300);
    const got = watcher.inbox.filter((m) => m.t === 'snap').length - before;
    assert.ok(got < 60, `expected coalesced snapshots, got ${got}`);
    bidders.forEach((c) => c.close());
    watcher.close();
  });
});

test('deadline: bids before start / after close are rejected; close is broadcast and final', async () => {
  await withServer(async (srv) => {
    create(srv, { id: 'soon', startsInMs: 400, durationMs: 1200 });
    const c = (await connectMany(srv.port, 1, 'd'))[0];
    assert.equal((await c.bid('soon', 100)).code, 'AUCTION_NOT_STARTED');
    await sleep(500);
    assert.equal((await c.bid('soon', 100)).ok, true);
    await c.next((m) => m.t === 'snap' && m.auctions.find((a) => a.id === 'soon').status === 'CLOSED', 4000);
    const late = await c.bid('soon', 9999);
    assert.equal(late.code, 'AUCTION_CLOSED');
    const closed = c.latestSnap().auctions.find((a) => a.id === 'soon');
    assert.deepEqual(closed.top, [['d0', 100]]);
    c.close();
  });
});

test('idempotency across connections: same bid id from a reconnected client is not applied twice', async () => {
  await withServer(async (srv) => {
    create(srv, { id: 'idem' });
    const c1 = (await connectMany(srv.port, 1, 'u'))[0];
    const a1 = await c1.bid('idem', 150, 'retry-me');
    c1.close();
    await sleep(50);
    const c2 = (await connectMany(srv.port, 1, 'u'))[0]; // same bidder name, new socket
    const a2 = await c2.bid('idem', 150, 'retry-me');
    assert.equal(a1.ok, true);
    assert.equal(a2.replayed, true);
    assert.equal(srv.host.engine.get('idem').board.length, 1);
    c2.close();
  });
});

test('protocol hardening: bad JSON, unknown type, bid before hello, invalid fields', async () => {
  await withServer(async (srv) => {
    create(srv);
    const raw = new Client(srv.port, 'x', { hello: false });
    await raw.opened;
    raw.send('{not json');
    assert.equal((await raw.next((m) => m.t === 'error')).code, 'BAD_JSON');
    raw.send({ t: 'wat' });
    await raw.next((m) => m.t === 'error' && m.code === 'UNKNOWN_TYPE');
    raw.send({ t: 'bid', id: 'z1', item: 'item', amount: 100 });
    assert.equal((await raw.next((m) => m.t === 'ack' && m.id === 'z1')).code, 'NOT_AUTHENTICATED');
    raw.send({ t: 'hello', bidder: 'bad name!' });
    await raw.next((m) => m.t === 'error' && m.code === 'BAD_BIDDER');
    raw.send({ t: 'hello', bidder: 'ok' });
    await raw.next((m) => m.t === 'welcome');
    for (const [i, amount] of [1.5, -1, '100', null, 1e30].entries()) {
      raw.send({ t: 'bid', id: `bad${i}`, item: 'item', amount });
      assert.equal((await raw.next((m) => m.t === 'ack' && m.id === `bad${i}`)).code, 'INVALID_BID');
    }
    raw.send({ t: 'bid', id: 'nf', item: 'ghost', amount: 100 });
    assert.equal((await raw.next((m) => m.t === 'ack' && m.id === 'nf')).code, 'AUCTION_NOT_FOUND');
    assert.equal(raw.closed, false, 'connection survives garbage');
    raw.close();
  });
});

test('oversized frames are refused (connection closed with 1009)', async () => {
  await withServer(async (srv) => {
    const c = new Client(srv.port, 'big');
    await c.opened;
    c.send('x'.repeat(5000));
    await sleep(200);
    assert.equal(c.closed, true);
    assert.equal(c.closeCode, 1009);
  });
});

test('per-connection rate limit protects the engine from a flooding client', async () => {
  await withServer(async (srv) => {
    create(srv);
    const c = (await connectMany(srv.port, 1, 'flood'))[0];
    const acks = await Promise.all(Array.from({ length: 80 }, (_, i) => c.bid('item', 100 + i * 10)));
    const limited = acks.filter((a) => a.code === 'RATE_LIMITED').length;
    assert.ok(limited >= 50, `expected most of the flood to be rate limited, got ${limited}`);
    // a well-behaved client is unaffected
    const calm = (await connectMany(srv.port, 1, 'calm'))[0];
    assert.equal((await calm.bid('item', 100000)).ok, true);
    c.close();
    calm.close();
  });
});

test('connection cap: connection beyond maxConnections is refused with 503, existing ones unaffected', async () => {
  await withServer(
    async (srv) => {
      const a = (await connectMany(srv.port, 2, 'cap'))[0];
      const status = await new Promise((resolve) => {
        const ws = new WebSocket(`ws://127.0.0.1:${srv.port}/ws`);
        ws.on('unexpected-response', (_req, res) => resolve(res.statusCode));
        ws.on('error', () => {});
        ws.on('open', () => resolve('opened'));
      });
      assert.equal(status, 503);
      assert.equal((await a.bid('nothing', 5)).code, 'AUCTION_NOT_FOUND'); // still alive
      a.close();
    },
    { gateway: { maxConnections: 2 } },
  );
});

test('admin API: create auction, validation errors, metrics', async () => {
  await withServer(async (srv) => {
    const base = `http://127.0.0.1:${srv.adminPort}`;
    const post = (body) => fetch(`${base}/auctions`, { method: 'POST', body: JSON.stringify(body) });
    let r = await post({ id: 'adm', title: 'Admin item', stock: 2, startPrice: 500, minIncrement: 50, durationMs: 30_000 });
    assert.equal(r.status, 201);
    assert.equal((await post({ id: 'adm', title: 'dup', stock: 2, startPrice: 500, minIncrement: 50, durationMs: 30_000 })).status, 400);
    assert.equal((await post({ id: 'x', title: 'bad', stock: 0, startPrice: 1, minIncrement: 1 })).status, 400);
    r = await fetch(`${base}/auctions`, { method: 'POST', body: 'garbage' });
    assert.equal(r.status, 400);
    const list = await (await fetch(`${base}/auctions`)).json();
    assert.equal(list.auctions.length, 1);
    const m = await (await fetch(`${base}/metrics`)).json();
    assert.equal(m.engine.auctions, 1);
    assert.equal(m.mode, 'single');
  });
});
