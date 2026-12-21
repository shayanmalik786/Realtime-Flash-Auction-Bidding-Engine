#!/usr/bin/env node
'use strict';
/**
 * Entry point.
 *   node src/index.js [--port=8080] [--admin-port=8081] [--workers=2]
 *                     [--wal=data/wal.jsonl | --wal=none] [--fsync] [--seed]
 * Environment: PORT, ADMIN_PORT, WORKERS, WAL_PATH, ADMIN_TOKEN
 */
const os = require('node:os');
const path = require('node:path');
const { startServer } = require('./server');

function arg(name, envName, fallback) {
  const hit = process.argv.find((a) => a === `--${name}` || a.startsWith(`--${name}=`));
  if (hit) return hit.includes('=') ? hit.split('=').slice(1).join('=') : true;
  if (envName && process.env[envName] !== undefined) return process.env[envName];
  return fallback;
}

async function main() {
  const workers = Number(arg('workers', 'WORKERS', Math.min(2, os.availableParallelism ? os.availableParallelism() : 2)));
  const walArg = arg('wal', 'WAL_PATH', path.join(__dirname, '..', 'data', 'wal.jsonl'));
  const server = await startServer({
    port: Number(arg('port', 'PORT', 8080)),
    adminPort: Number(arg('admin-port', 'ADMIN_PORT', 8081)),
    workers: Number.isFinite(workers) ? workers : 0,
    walPath: walArg === 'none' || walArg === '' ? null : walArg,
    walFsync: !!arg('fsync', 'WAL_FSYNC', false),
    broadcastMs: Number(arg('broadcast-ms', 'BROADCAST_MS', 100)),
  });

  if (arg('seed', null, false)) {
    const mk = (id, title, stock, startPrice, minIncrement) =>
      server.host.createAuction({ id, title, stock, startPrice, minIncrement, startsInMs: 0, durationMs: 5 * 60_000 });
    for (const a of [
      ['phone', 'Flagship Phone 256GB', 5, 50_000, 500],
      ['console', 'Game Console Bundle', 10, 30_000, 250],
      ['headphones', 'Noise-Cancelling Headphones', 20, 8_000, 100],
    ]) {
      try {
        mk(...a);
      } catch (e) {
        console.log(`[flash] seed skipped (${e.message})`);
      }
    }
  }
  console.log(`[flash] open http://localhost:${server.port}/  (Ctrl+C to stop)`);

  let stopping = false;
  const shutdown = async (sig) => {
    if (stopping) return;
    stopping = true;
    console.log(`[flash] ${sig} - shutting down gracefully`);
    try {
      await server.stop();
    } finally {
      process.exit(0);
    }
  };
  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

main().catch((err) => {
  console.error('[flash] fatal:', err);
  process.exit(1);
});
