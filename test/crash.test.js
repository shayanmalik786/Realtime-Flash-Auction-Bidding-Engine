'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { spawn } = require('node:child_process');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { freePort, sleep, Client } = require('./helpers');

function startChild(port, adminPort, wal) {
  const child = spawn(process.execPath, [path.join(__dirname, '..', 'src', 'index.js'), `--port=${port}`, `--admin-port=${adminPort}`, '--workers=0', `--wal=${wal}`], {
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('server did not start')), 10_000);
    child.stdout.on('data', (d) => {
      if (String(d).includes('open http')) {
        clearTimeout(t);
        resolve(child);
      }
    });
    child.once('exit', (c) => reject(new Error('server exited early: ' + c)));
  });
}

test('HARD CRASH (kill -9) of the whole server: every bid that was acknowledged survives the restart', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'flash-crash-'));
  const wal = path.join(dir, 'wal.jsonl');
  const port = await freePort();
  const adminPort = await freePort();

  let child = await startChild(port, adminPort, wal);
  const admin = `http://127.0.0.1:${adminPort}`;
  const r = await fetch(`${admin}/auctions`, { method: 'POST', body: JSON.stringify({ id: 'k9', title: 'Crash test', stock: 5, startPrice: 100, minIncrement: 1, durationMs: 300_000 }) });
  assert.equal(r.status, 201);

  const clients = Array.from({ length: 50 }, (_, i) => new Client(port, `c${i}`));
  await Promise.all(clients.map((c) => c.opened));
  await Promise.all(clients.map((c) => c.next((m) => m.t === 'welcome')));
  const acks = await Promise.all(clients.flatMap((c, i) => [c.bid('k9', 200 + i, `first-${i}`), c.bid('k9', 400 + i * 3, `second-${i}`)]));
  const acked = acks.filter((a) => a.ok).length;
  assert.ok(acked > 5);
  const boardBefore = (await (await fetch(`${admin}/auctions`)).json()).auctions[0].top;

  child.kill('SIGKILL'); // no graceful shutdown, no flush
  await new Promise((r2) => child.once('exit', r2));
  clients.forEach((c) => c.close());

  child = await startChild(port, adminPort, wal);
  try {
    const after = (await (await fetch(`${admin}/auctions`)).json()).auctions[0];
    assert.deepEqual(after.top, boardBefore, 'winners identical after crash + recovery');
    // A client retrying an unacknowledged-looking bid gets the original answer
    const c = new Client(port, 'c3');
    await c.opened;
    await c.next((m) => m.t === 'welcome');
    const original = acks[2 * 3 + 1]; // c3's second bid, as acknowledged before the crash
    const again = await c.bid('k9', 400 + 3 * 3, 'second-3');
    assert.equal(again.replayed, true, 'retry is recognised after recovery');
    assert.equal(again.ok, original.ok);
    assert.equal(again.rank, original.rank);
    c.close();
  } finally {
    child.kill('SIGKILL');
    await sleep(50);
  }
});
