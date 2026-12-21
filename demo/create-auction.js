#!/usr/bin/env node
'use strict';
// Create an auction on a running server through the admin API.
//   node demo/create-auction.js --id=tv --title="4K TV" --stock=3 --start-price=50000 --increment=500 --duration=60
// Prices are in minor units (cents). Admin API: --admin=http://127.0.0.1:8081  (--token=... if ADMIN_TOKEN is set)
const a = Object.fromEntries(process.argv.slice(2).map((x) => x.replace(/^--/, '').split(/=(.*)/s).slice(0, 2)));
const base = a.admin || 'http://127.0.0.1:8081';
const body = {
  id: a.id || `auction-${Date.now().toString(36)}`,
  title: a.title || 'Flash item',
  stock: Number(a.stock || 5),
  startPrice: Number(a['start-price'] || 10_000),
  minIncrement: Number(a.increment || 100),
  startsInMs: Number(a['starts-in'] || 0) * 1000,
  durationMs: Number(a.duration || 60) * 1000,
};
fetch(`${base}/auctions`, { method: 'POST', headers: a.token ? { 'x-admin-token': a.token } : {}, body: JSON.stringify(body) })
  .then(async (r) => {
    console.log(r.status, await r.text());
    process.exit(r.ok ? 0 : 1);
  })
  .catch((e) => {
    console.error('could not reach the admin API at', base, '-', e.message);
    process.exit(1);
  });
