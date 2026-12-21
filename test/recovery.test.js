'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { EngineHost } = require('../src/host');
const { Wal } = require('../src/wal');

function tmpWal() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'flash-wal-'));
  return { dir, file: path.join(dir, 'wal.jsonl') };
}
const submit = (host, bid) => new Promise((resolve) => host.submitBid(bid, resolve));

test('crash recovery: state rebuilt exactly from the WAL, retries still de-duplicated', async () => {
  const { file } = tmpWal();
  const h1 = await new EngineHost({ walPath: file }).start();
  h1.createAuction({ id: 'a', title: 'A', stock: 3, startPrice: 100, minIncrement: 10, durationMs: 600_000 });
  const results = [];
  for (let i = 0; i < 200; i++) {
    results.push(await submit(h1, { bidder: `u${i % 40}`, item: 'a', amount: 100 + i * 10, id: `bid${i}` }));
  }
  const before = h1.engine.get('a').board.map((e) => [e.bidder, e.amount, e.seq]);
  await h1.stop(); // (a hard kill is covered by the torn-line test below)

  const h2 = await new EngineHost({ walPath: file }).start();
  assert.ok(h2.recovered > 0);
  const after = h2.engine.get('a').board.map((e) => [e.bidder, e.amount, e.seq]);
  assert.deepEqual(after, before);
  // A client that never got its ack retries after the restart: same answer, not applied twice
  const accepted = results.findIndex((r) => r.ok);
  const retry = await submit(h2, { bidder: `u${accepted % 40}`, item: 'a', amount: 100 + accepted * 10, id: `bid${accepted}` });
  assert.equal(retry.replayed, true);
  assert.deepEqual(h2.engine.get('a').board.map((e) => [e.bidder, e.amount, e.seq]), before);
  // and the new process keeps accepting bids and logging them
  const r = await submit(h2, { bidder: 'newcomer', item: 'a', amount: 999_999, id: 'after-restart' });
  assert.equal(r.ok, true);
  await h2.stop();
  const h3 = await new EngineHost({ walPath: file }).start();
  assert.equal(h3.engine.get('a').board[0].bidder, 'newcomer');
  await h3.stop();
});

test('torn final line (crash mid-write) is discarded, earlier bids survive, log stays appendable', async () => {
  const { file } = tmpWal();
  const h1 = await new EngineHost({ walPath: file }).start();
  h1.createAuction({ id: 't', title: 'T', stock: 2, startPrice: 10, minIncrement: 1, durationMs: 600_000 });
  await submit(h1, { bidder: 'a', item: 't', amount: 50, id: 'x1' });
  await submit(h1, { bidder: 'b', item: 't', amount: 60, id: 'x2' });
  await h1.stop();
  fs.appendFileSync(file, '{"e":"bid","item":"t","bidder":"c","amo'); // power cut mid-line
  const h2 = await new EngineHost({ walPath: file }).start();
  assert.deepEqual(h2.engine.get('t').board.map((e) => [e.bidder, e.amount]), [['b', 60], ['a', 50]]);
  await submit(h2, { bidder: 'c', item: 't', amount: 70, id: 'x3' });
  await h2.stop();
  const h3 = await new EngineHost({ walPath: file }).start();
  assert.deepEqual(h3.engine.get('t').board.map((e) => [e.bidder, e.amount]), [['c', 70], ['b', 60]]);
  await h3.stop();
});

test('auction that expired while the server was down comes back CLOSED and refuses bids', async () => {
  const { file } = tmpWal();
  let t = 1_000_000;
  const h1 = await new EngineHost({ walPath: file, clock: () => t }).start();
  h1.createAuction({ id: 'e', title: 'E', stock: 1, startPrice: 10, minIncrement: 1, durationMs: 5_000 });
  await submit(h1, { bidder: 'a', item: 'e', amount: 99, id: 'k1' });
  await h1.stop();
  t += 60_000; // downtime
  const h2 = await new EngineHost({ walPath: file, clock: () => t }).start();
  assert.equal(h2.engine.get('e').closed, true);
  assert.equal((await submit(h2, { bidder: 'z', item: 'e', amount: 5000, id: 'k2' })).code, 'AUCTION_CLOSED');
  assert.deepEqual(h2.engine.get('e').board.map((x) => [x.bidder, x.amount]), [['a', 99]]);
  await h2.stop();
});

test('group commit: many bids in one turn are written with few write() calls; acks only after the data is written', async () => {
  const { file } = tmpWal();
  const h = await new EngineHost({ walPath: file }).start();
  h.createAuction({ id: 'g', title: 'G', stock: 500, startPrice: 1, minIncrement: 1, durationMs: 600_000 });
  const rs = await Promise.all(Array.from({ length: 500 }, (_, i) => submit(h, { bidder: `g${i}`, item: 'g', amount: 10 + i, id: `g${i}` })));
  assert.equal(rs.every((r) => r.ok), true);
  // every acked bid is already on disk
  const lines = fs.readFileSync(file, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  assert.equal(lines.filter((l) => l.e === 'bid').length, 500);
  assert.ok(h.wal.stats.batches < 50, `batches=${h.wal.stats.batches}`);
  await h.stop();
});

test('Wal.recover: corrupt line in the middle stops replay there (nothing after it is trusted)', () => {
  const { file } = tmpWal();
  fs.writeFileSync(file, '{"e":"x"}\nGARBAGE\n{"e":"y"}\n');
  const ev = Wal.recover(file);
  assert.equal(ev.length, 1);
  assert.equal(fs.readFileSync(file, 'utf8'), '{"e":"x"}\n');
});
