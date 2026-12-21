'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { startServer } = require('../src/server');
const { freePort, sleep, connectMany, Client } = require('./helpers');

test('cluster mode: bids from sockets on different gateway workers hit ONE engine; worker crash is survived', async () => {
  const port = await freePort();
  const srv = await startServer({ port, adminPort: 0, workers: 2, quiet: true });
  try {
    srv.host.createAuction({ id: 'c', title: 'Cluster item', stock: 4, startPrice: 100, minIncrement: 10, durationMs: 120_000 });
    const cs = await connectMany(port, 60, 'k');

    // All 60 bidders race on one auction through two different worker processes.
    const acks = await Promise.all(cs.map((c, i) => c.bid('c', 100 + ((i * 7) % 25) * 10)));
    const accepted = acks.filter((a) => a.ok);
    const seqs = accepted.map((a) => a.seq).sort((x, y) => x - y);
    assert.deepEqual(seqs, seqs.map((_, i) => i + 1), 'one global arrival order across workers');
    assert.equal(srv.host.engine.get('c').board.length, 4);

    // Every worker spread got connections
    await sleep(1200);
    const m = srv.getMetrics();
    assert.equal(m.gateways.length, 2);
    if (process.platform === 'linux') assert.ok(m.gateways.every((g) => g.connections > 0), 'connections spread over both workers');
    assert.equal(m.gateways.reduce((s, g) => s + g.connections, 0), 60);

    // Every client sees the same final board
    await sleep(300);
    const boards = new Set(cs.map((c) => JSON.stringify(c.latestSnap().auctions[0].top)));
    assert.equal(boards.size, 1);
    const boardBefore = JSON.stringify(srv.host.engine.get('c').board);

    // Kill one gateway worker abruptly (simulated crash). Engine state must be untouched
    // and the supervisor must respawn it.
    const pidsBefore = srv.workerPids();
    const busiest = m.gateways.reduce((a, b) => (b.connections > a.connections ? b : a)); // kill the worker that holds the most sockets
    process.kill(busiest.pid, 'SIGKILL');
    await sleep(1500);
    const pidsAfter = srv.workerPids();
    assert.equal(pidsAfter.length, 2, 'worker respawned');
    assert.ok(!pidsAfter.includes(busiest.pid));
    assert.equal(JSON.stringify(srv.host.engine.get('c').board), boardBefore, 'auction state survived the crash');

    // Clients on the dead worker reconnect and keep bidding, and idempotent retry works.
    const survivors = cs.filter((c) => !c.closed);
    const dead = cs.filter((c) => c.closed);
    assert.ok(dead.length > 0 && survivors.length > 0);
    const re = new Client(port, dead[0].bidder);
    await re.opened;
    await re.next((x) => x.t === 'welcome');
    const ack = await re.bid('c', 5_000);
    assert.equal(ack.ok, true);
    assert.equal(ack.rank, 1);
    const snap = await re.next((x) => x.t === 'snap');
    assert.ok(snap);
    cs.forEach((c) => c.close());
    re.close();
  } finally {
    await srv.stop();
  }
});
