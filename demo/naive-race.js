#!/usr/bin/env node
'use strict';
/**
 * Reproduces the company's problem and shows the fix, side by side.
 *
 * A: "standard REST API" bidding handler: read item -> validate -> write item,
 *    with an asynchronous datastore in between (1-3 ms, like a networked DB).
 *    This is the classic check-then-act race: concurrent handlers read the same
 *    state, each decides it is the winner and overwrites the others (lost updates);
 *    clients also see stale prices.
 *
 * B: this project's engine: validate + commit in one synchronous step.
 *
 * Both receive the SAME 3,000 simultaneous bids for an item with 5 units.
 *   node demo/naive-race.js
 */
const { AuctionEngine } = require('../src/engine');

const STOCK = 5;
const BIDS = 3000;
const START = 100;
const INC = 1;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const latency = () => 1 + Math.random() * 2;

// deterministic bid list so both implementations see exactly the same input
let seed = 42;
const rnd = () => ((seed = (seed * 1664525 + 1013904223) >>> 0) / 4294967296);
const bids = Array.from({ length: BIDS }, (_, i) => ({ bidder: `user${i}`, amount: START + Math.floor(rnd() * 5000), id: `b${i}` }));

/**
 * The truth: the winning PRICES are the STOCK highest bid amounts (one bid per bidder).
 * Which of several bidders with an identical amount wins is decided by arrival order
 * (earlier wins) - that depends on network timing, so we compare prices, not names.
 */
const truePrices = bids.map((b) => b.amount).sort((a, b) => b - a).slice(0, STOCK);

/** multiset difference a \ b (both sorted-agnostic) */
function minus(a, b) {
  const rest = [...b];
  const out = [];
  for (const x of a) {
    const i = rest.indexOf(x);
    if (i === -1) out.push(x);
    else rest.splice(i, 1);
  }
  return out;
}

// ------------------------------------------------------------------ A: naive
async function naive() {
  const db = { board: [] }; // [{bidder, amount}] top STOCK
  const get = async () => {
    await sleep(latency());
    return JSON.parse(JSON.stringify(db.board));
  };
  const put = async (board) => {
    await sleep(latency());
    db.board = board;
  };
  const stalePrices = { n: 0 };

  async function handleBid(b) {
    const board = await get(); // READ
    const toBeat = board.length < STOCK ? START : board[board.length - 1].amount + INC;
    if (b.amount < toBeat) return { ok: false }; // validated against possibly-stale state
    board.push({ bidder: b.bidder, amount: b.amount });
    board.sort((x, y) => y.amount - x.amount);
    board.length = Math.min(board.length, STOCK);
    await put(board); // WRITE (overwrites whatever anyone else wrote meanwhile)
    return { ok: true, rankedInTop: board.some((x) => x.bidder === b.bidder) };
  }

  const results = await Promise.all(bids.map((b) => handleBid(b)));
  const finalPrices = db.board.map((x) => x.amount).sort((a, b) => b - a);
  void results;
  void stalePrices;
  return { finalPrices, finalTop: db.board.map((x) => `${x.bidder}@${x.amount}`) };
}

// ----------------------------------------------------------- B: this engine
async function engine() {
  const e = new AuctionEngine({ now: () => 1000 });
  e.createAuction({ id: 'x', title: 'x', stock: STOCK, startPrice: START, minIncrement: INC, startsAt: 0, endsAt: 1e12 });
  // same concurrency: every bid is "in flight" at once; each goes through the async hop, then commits atomically
  const results = await Promise.all(
    bids.map(async (b) => {
      await sleep(latency());
      return e.placeBid({ bidder: b.bidder, item: 'x', amount: b.amount, id: b.id });
    }),
  );
  void results;
  const board = e.get('x').board;
  return { finalPrices: board.map((x) => x.amount), finalTop: board.map((x) => `${x.bidder}@${x.amount}`) };
}

(async () => {
  console.log(`\n${BIDS.toLocaleString()} simultaneous bids, ${STOCK} units in stock, same input for both implementations\n`);
  console.log('Correct winning prices (cents):', truePrices.join(', '));
  const a = await naive();
  const b = await engine();
  const line = (name, r) => {
    const missing = minus(truePrices, r.finalPrices); // winning prices that did not make it
    const wrong = minus(r.finalPrices, truePrices); // declared winners whose price is not a winning price
    const ok = missing.length === 0 && wrong.length === 0 && r.finalPrices.length === STOCK;
    console.log(`\n${name}`);
    console.log('  final winners    :', r.finalTop.join(', '));
    console.log(`  winning prices that are MISSING from the result : ${missing.length}${missing.length ? '  (' + missing.join(', ') + ')' : ''}`);
    console.log(`  declared winners that do NOT deserve to win     : ${wrong.length}${wrong.length ? '  (prices ' + wrong.join(', ') + ')' : ''}`);
    console.log(`  RESULT: ${ok ? 'CORRECT' : 'WRONG - lost updates / race condition'}`);
    return ok;
  };
  const okA = line('A) read -> validate -> write over an async datastore (typical REST handler)', a);
  const okB = line('B) this engine (validate + commit atomically in one step)', b);
  console.log(`\n${!okA && okB ? 'Reproduced the race in A and eliminated it in B.' : okA ? 'Note: the naive version happened to be correct this run - run again; races are timing dependent.' : 'UNEXPECTED: engine result wrong'}\n`);
  process.exit(okB ? 0 : 1);
})();
