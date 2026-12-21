#!/usr/bin/env node
'use strict';
/**
 * One-command live demo:  npm run demo
 *   - starts the server (engine + 2 gateway workers, or --workers=0 for one process)
 *   - opens 3 flash auctions of ~40 s, then a new round every time they finish
 *   - runs ~300 simulated bidders so the dashboard is alive
 *   Open http://localhost:8080 and bid against the bots.
 */
const os = require('node:os');
const path = require('node:path');
const { startServer } = require('../src/server');
const { BotFleet } = require('../loadtest/bots');

const argv = Object.fromEntries(process.argv.slice(2).map((a) => a.replace(/^--/, '').split('=')));
const PORT = Number(argv.port || 8080);
const WORKERS = argv.workers !== undefined ? Number(argv.workers) : Math.min(2, os.cpus().length);
const BOTS = Number(argv.bots || 300);
const ROUND_MS = Number(argv.round || 40) * 1000;

const CATALOG = [
  ['phone', 'Flagship Phone 256GB', 5, 50_000, 500],
  ['console', 'Game Console Bundle', 10, 30_000, 250],
  ['headphones', 'Noise-Cancelling Headphones', 20, 8_000, 100],
];

(async () => {
  const server = await startServer({ port: PORT, adminPort: PORT + 1, workers: WORKERS, walPath: path.join(os.tmpdir(), `flash-demo-${process.pid}.jsonl`) });
  let round = 0;
  const openRound = () => {
    round++;
    for (const [id, title, stock, startPrice, inc] of CATALOG) {
      server.host.createAuction({ id: `${id}-r${round}`, title: `${title} (round ${round})`, stock, startPrice, minIncrement: inc, startsInMs: 0, durationMs: ROUND_MS });
    }
    console.log(`[demo] round ${round} open for ${ROUND_MS / 1000}s`);
  };
  openRound();
  let nextRoundScheduled = false;
  setInterval(() => {
    if (server.host.engine.open.size === 0 && !nextRoundScheduled) {
      nextRoundScheduled = true; // exactly one new round per finished round
      setTimeout(() => {
        nextRoundScheduled = false;
        openRound();
      }, 6000);
    }
  }, 2000).unref();

  const fleet = new BotFleet({
    url: `ws://127.0.0.1:${PORT}/ws`,
    prefix: 'bot',
    rushMs: Math.min(15_000, ROUND_MS - 3000),
    bidsPerBot: 3,
    sniperShare: 0.3,
    itemsPerBot: 3,
    pickProb: 0.5,
    planOnce: false,
    retryOnLow: true,
    expectAuctions: 1,
  });
  await new Promise((r) => setTimeout(r, 500));
  await fleet.connect(BOTS, 0, 200);
  console.log(`[demo] ${fleet.stats.connected} simulated bidders connected`);
  console.log(`\n  >>> open http://localhost:${PORT}/  and bid against the bots (Ctrl+C to quit)\n`);

  const stop = async () => {
    fleet.closeAll();
    await server.stop();
    process.exit(0);
  };
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
