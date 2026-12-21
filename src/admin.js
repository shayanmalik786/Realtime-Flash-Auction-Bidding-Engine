'use strict';
/**
 * Tiny admin HTTP API (bound to 127.0.0.1 by default). Lives in the engine
 * process. Optional shared-secret via the x-admin-token header.
 *
 *   POST /auctions   create an auction
 *   GET  /auctions   current state of every auction
 *   GET  /metrics    engine + gateway metrics
 *   GET  /health
 */
const http = require('node:http');
const { EngineError } = require('./engine');

function startAdmin({ host, port, bind = '127.0.0.1', token, getMetrics }) {
  const server = http.createServer((req, res) => {
    const reply = (code, obj) => {
      res.writeHead(code, { 'content-type': 'application/json' });
      res.end(JSON.stringify(obj));
    };
    const [url, query = ''] = req.url.split('?');
    if (url === '/health') return reply(200, { ok: true });
    if (token && req.headers['x-admin-token'] !== token) return reply(401, { error: 'unauthorized' });

    if (req.method === 'GET' && url === '/auctions') {
      const top = Math.min(1000, Math.max(1, parseInt(new URLSearchParams(query).get('top'), 10) || 20));
      return reply(200, { auctions: host.engine.view(host.clock(), top) });
    }
    if (req.method === 'GET' && url === '/metrics') {
      return reply(200, getMetrics());
    }
    if (req.method === 'POST' && url === '/auctions') {
      let size = 0;
      const chunks = [];
      req.on('data', (d) => {
        size += d.length;
        if (size > 4096) {
          reply(413, { error: 'body too large' });
          req.destroy();
        } else chunks.push(d);
      });
      req.on('end', () => {
        if (res.writableEnded) return;
        let body;
        try {
          body = JSON.parse(Buffer.concat(chunks).toString('utf8'));
        } catch {
          return reply(400, { error: 'invalid JSON' });
        }
        try {
          const a = host.createAuction(body);
          reply(201, { id: a.id, startsAt: a.startsAt, endsAt: a.endsAt });
        } catch (err) {
          if (err instanceof EngineError) reply(400, { error: err.message });
          else reply(500, { error: 'internal error' });
        }
      });
      return;
    }
    reply(404, { error: 'not found' });
  });

  return new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, bind, () => resolve({ server, port: server.address().port }));
  });
}

module.exports = { startAdmin };
