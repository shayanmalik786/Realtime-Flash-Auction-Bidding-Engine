'use strict';
// Runs the REAL web client (public/index.html) in jsdom against a REAL server over a real WebSocket.
// Needs the optional dev dependency `jsdom`  (npm install && npm run test:ui).
const test = require('node:test');
const assert = require('node:assert/strict');
const { startServer } = require('../src/server');
const { Client, sleep } = require('./helpers');

let JSDOM;
let VirtualConsole;
try {
  ({ JSDOM, VirtualConsole } = require('jsdom'));
} catch {
  /* handled below */
}

async function openPage(srv) {
  const errors = [];
  const vc = new VirtualConsole();
  vc.on('jsdomError', (e) => errors.push(String(e.detail || e.message || e)));
  const dom = await JSDOM.fromURL(`http://127.0.0.1:${srv.port}/`, {
    runScripts: 'dangerously',
    resources: 'usable',
    pretendToBeVisual: true,
    virtualConsole: vc,
    beforeParse(w) {
      w.prompt = () => null;
      w.crypto = require('node:crypto').webcrypto;
    },
  });
  return { dom, w: dom.window, d: dom.window.document, errors };
}
const submit = (w, d) => d.querySelector('form').dispatchEvent(new w.Event('submit', { cancelable: true, bubbles: true }));

test('web client: render, push updates, bid, too-low, validation, outbid, close', { skip: !JSDOM && 'jsdom not installed', timeout: 60_000 }, async () => {
  const srv = await startServer({ port: 0, adminPort: 0, workers: 0, quiet: true });
  srv.host.createAuction({ id: 'tv', title: 'Test TV', stock: 2, startPrice: 10000, minIncrement: 500, startsInMs: 0, durationMs: 12_000 });
  const { w, d, errors } = await openPage(srv);
  const rivals = [];
  try {
    await sleep(1200);
    assert.equal(d.getElementById('conn').textContent, 'live');
    assert.match(d.querySelector('.title').textContent, /Test TV/);
    assert.match(d.querySelector('.price').textContent, /\$100\.00/);
    const me = w.__flash.state().me;

    const rival = new Client(srv.port, 'rival');
    rivals.push(rival);
    await rival.opened;
    await rival.next((m) => m.t === 'welcome');
    await rival.bid('tv', 12000);
    await sleep(400);
    assert.match(d.querySelector('ol').textContent, /rival/);
    assert.match(d.querySelector('ol').textContent, /\$120\.00/);

    const input = d.querySelector('input[type=text]');
    input.value = '130.50';
    submit(w, d);
    await sleep(500);
    assert.match(d.querySelector('ol').textContent, new RegExp(me));
    assert.match(d.querySelector('.status').textContent, /winning/i);
    assert.match(d.getElementById('log').textContent, /accepted \(rank #1\)/);

    input.value = '1.00';
    submit(w, d);
    await sleep(400);
    assert.match(d.getElementById('log').textContent, /too low/);
    input.value = 'abc';
    submit(w, d);
    await sleep(100);
    assert.match(d.getElementById('log').textContent, /valid amount/);

    const rival2 = new Client(srv.port, 'rival2');
    rivals.push(rival2);
    await rival2.opened;
    await rival2.next((m) => m.t === 'welcome');
    await rival.bid('tv', 14500);
    await rival2.bid('tv', 15000);
    await sleep(500);
    assert.match(d.querySelector('.status').textContent, /Outbid/);

    assert.ok(d.querySelector('.card').className.includes('final'), 'final-10-seconds highlight');
    for (let i = 0; i < 60 && d.querySelector('.badge').textContent !== 'CLOSED'; i++) await sleep(250);
    assert.equal(d.querySelector('.badge').textContent, 'CLOSED');
    assert.equal(d.querySelector('.timer').textContent, 'Closed');
    assert.ok(d.querySelector('input[type=text]').disabled);
    assert.equal(errors.length, 0, errors.join(' | '));
  } finally {
    rivals.forEach((c) => c.close());
    w.close();
    await srv.stop();
  }
});

test('web client: auto-reconnect, offline bid queued and delivered exactly once', { skip: !JSDOM && 'jsdom not installed', timeout: 60_000 }, async () => {
  const srv = await startServer({ port: 0, adminPort: 0, workers: 0, quiet: true });
  srv.host.createAuction({ id: 'tv', title: 'Test TV', stock: 2, startPrice: 10000, minIncrement: 500, startsInMs: 0, durationMs: 60_000 });
  const { w, d, errors } = await openPage(srv);
  try {
    await sleep(1000);
    assert.equal(d.getElementById('conn').textContent, 'live');
    w.__flash.drop();
    await sleep(50);
    assert.notEqual(d.getElementById('conn').textContent, 'live');
    w.__flash.placeBid('tv', 12000); // while offline
    assert.match(d.getElementById('log').textContent, /Offline - bid will be sent on reconnect/);
    await sleep(2500);
    assert.equal(d.getElementById('conn').textContent, 'live');
    assert.equal(w.__flash.state().pending, 0);
    assert.equal(srv.host.engine.get('tv').board.length, 1);
    w.__flash.placeBid('tv', 13000);
    w.__flash.drop(); // ack may be lost with the socket -> client resends the same bid id
    await sleep(2500);
    assert.equal(w.__flash.state().pending, 0);
    assert.equal(srv.host.engine.get('tv').board[0].amount, 13000);
    assert.equal(srv.host.engine.stats.accepted, 2, 'exactly two distinct bids applied');
    assert.equal(errors.length, 0, errors.join(' | '));
  } finally {
    w.close();
    await srv.stop();
  }
});
