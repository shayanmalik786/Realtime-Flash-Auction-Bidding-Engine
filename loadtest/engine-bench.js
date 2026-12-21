#!/usr/bin/env node
'use strict';
// Raw single-thread decision throughput of the bidding engine (no network, no WAL).
const { AuctionEngine } = require('../src/engine');
const N = Number(process.argv[2] || 2_000_000);
const BIDDERS = 50_000;
const e = new AuctionEngine({ now: () => 1000 });
e.createAuction({ id: 'b', title: 'bench', stock: 100, startPrice: 1000, minIncrement: 1, startsAt: 0, endsAt: 1e12 });
const bids = new Array(N);
let s = 7;
const rnd = () => ((s = (s * 1664525 + 1013904223) >>> 0) / 4294967296);
for (let i = 0; i < N; i++) bids[i] = { bidder: 'u' + Math.floor(rnd() * BIDDERS), item: 'b', amount: 1000 + Math.floor(rnd() * 100000), id: 'i' + i };
const t0 = process.hrtime.bigint();
for (let i = 0; i < N; i++) e.placeBid(bids[i], 1000);
const ms = Number(process.hrtime.bigint() - t0) / 1e6;
console.log(`${N.toLocaleString()} bids from ${BIDDERS.toLocaleString()} bidders: ${ms.toFixed(0)} ms -> ${Math.round(N / (ms / 1000)).toLocaleString()} decisions/s on ONE core (${(ms * 1000 / N).toFixed(2)} us/bid)`);
console.log('accepted:', e.stats.accepted.toLocaleString(), ' by code:', JSON.stringify(e.stats.byCode));
