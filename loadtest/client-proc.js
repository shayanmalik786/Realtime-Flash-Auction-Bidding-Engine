'use strict';
/** One load-generator process; driven over IPC by loadtest.js. */
const { BotFleet } = require('./bots');

const cfg = JSON.parse(process.env.LT_CFG);
const fleet = new BotFleet({
  url: cfg.url,
  prefix: 'u',
  rushMs: cfg.rushMs,
  bidsPerBot: cfg.bidsPerBot,
  sniperShare: cfg.sniperShare,
  sniperMs: cfg.sniperMs,
  localAddresses: cfg.localAddresses,
  itemsPerBot: 1,
  expectAuctions: cfg.expectAuctions,
  planOnce: true,
});

process.on('message', async (msg) => {
  if (msg.k === 'connect') {
    await fleet.connect(cfg.count, cfg.startIdx, cfg.rampPerSec);
    process.send({
      k: 'connected',
      connected: fleet.stats.connected,
      failed: fleet.stats.failed,
      retries: fleet.stats.connectRetries,
      errors: fleet.errorSamples,
      rssMB: Math.round(process.memoryUsage().rss / 1048576),
    });
  } else if (msg.k === 'pending') {
    process.send({ k: 'pending', pending: fleet.pendingCount() });
  } else if (msg.k === 'collect') {
    const r = fleet.collect();
    process.send({
      k: 'result',
      ...r,
      latency: fleet.latency,
      snapLag: fleet.snapLag,
      rssMB: Math.round(process.memoryUsage().rss / 1048576),
      cpuMs: Math.round((process.cpuUsage().user + process.cpuUsage().system) / 1000),
    });
  } else if (msg.k === 'exit') {
    fleet.closeAll();
    process.exit(0);
  }
});
process.on('disconnect', () => process.exit(0));
process.send({ k: 'ready' });
