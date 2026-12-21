'use strict';
/**
 * Minimal RFC 6455 WebSocket client for the load generators: text frames only,
 * single-frame messages (which is all the server ever sends), answers pings,
 * performs the real HTTP upgrade handshake and masks client frames.
 * ~5x cheaper per message than a general-purpose library, which lets one laptop
 * host tens of thousands of simulated bidders.
 */
const net = require('node:net');
const crypto = require('node:crypto');

class LiteSocket {
  constructor(url, { localAddress } = {}) {
    const u = new URL(url);
    this.handlers = { open: [], message: [], error: [], close: [] };
    this.readyState = 0; // 0 connecting, 1 open, 3 closed
    this.pending = null; // unparsed bytes
    this.upgraded = false;
    this.head = null; // bytes of the HTTP upgrade response received so far
    const sock = (this.sock = net.connect({ host: u.hostname, port: Number(u.port) || 80, localAddress }));
    sock.setNoDelay(true);
    sock.on('connect', () => {
      const key = crypto.randomBytes(16).toString('base64');
      sock.write(`GET ${u.pathname || '/'} HTTP/1.1\r\nHost: ${u.host}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: ${key}\r\nSec-WebSocket-Version: 13\r\n\r\n`);
    });
    sock.on('data', (d) => this._data(d));
    sock.on('error', (e) => this._emit('error', e));
    sock.on('close', () => {
      const was = this.readyState;
      this.readyState = 3;
      if (was !== 3) this._emit('close');
    });
  }

  on(ev, fn) {
    this.handlers[ev].push(fn);
    return this;
  }

  _emit(ev, a) {
    for (const fn of this.handlers[ev]) fn(a);
  }

  _data(d) {
    if (!this.upgraded) {
      const buf = this.head ? Buffer.concat([this.head, d]) : d;
      const end = buf.indexOf('\r\n\r\n');
      if (end === -1) {
        this.head = buf;
        return buf.length > 8192 ? this._fail('handshake too long') : undefined;
      }
      const statusLine = buf.toString('latin1', 0, Math.min(end, 200)).split('\r\n')[0];
      if (!/^HTTP\/1\.1 101/.test(statusLine)) return this._fail(`unexpected response: ${statusLine}`);
      this.head = null;
      this.upgraded = true;
      this.readyState = 1;
      this._emit('open');
      const rest = buf.subarray(end + 4); // frames that arrived in the same packet as the upgrade response
      if (rest.length) this._frames(rest);
      return;
    }
    this._frames(d);
  }

  _fail(msg) {
    this._emit('error', new Error(msg));
    this.sock.destroy();
  }

  _frames(d) {
    let buf = this.pending ? Buffer.concat([this.pending, d]) : d;
    this.pending = null;
    let pos = 0;
    while (buf.length - pos >= 2) {
      const b0 = buf[pos];
      const b1 = buf[pos + 1];
      let len = b1 & 0x7f;
      let hdr = 2;
      if (len === 126) {
        if (buf.length - pos < 4) break;
        len = buf.readUInt16BE(pos + 2);
        hdr = 4;
      } else if (len === 127) {
        if (buf.length - pos < 10) break;
        len = Number(buf.readBigUInt64BE(pos + 2));
        hdr = 10;
      }
      if (buf.length - pos < hdr + len) break;
      const payload = buf.subarray(pos + hdr, pos + hdr + len);
      pos += hdr + len;
      switch (b0 & 0x0f) {
        case 0x1:
          this._emit('message', payload);
          break;
        case 0x9:
          this._write(0xa, payload); // pong
          break;
        case 0x8:
          this._write(0x8, payload);
          this.sock.end();
          break;
        default:
          break;
      }
    }
    if (pos < buf.length) this.pending = Buffer.from(buf.subarray(pos));
  }

  _write(opcode, payload) {
    const n = payload.length;
    const hdr = n < 126 ? 2 : 4;
    const out = Buffer.allocUnsafe(hdr + 4 + n);
    out[0] = 0x80 | opcode;
    if (n < 126) out[1] = 0x80 | n;
    else {
      out[1] = 0x80 | 126;
      out.writeUInt16BE(n, 2);
    }
    const m32 = (Math.random() * 0x100000000) >>> 0;
    const mask = [m32 >>> 24, (m32 >>> 16) & 255, (m32 >>> 8) & 255, m32 & 255];
    for (let i = 0; i < 4; i++) out[hdr + i] = mask[i];
    for (let i = 0; i < n; i++) out[hdr + 4 + i] = payload[i] ^ mask[i & 3];
    this.sock.write(out);
  }

  send(str) {
    if (this.readyState !== 1) throw new Error('socket not open');
    this._write(0x1, Buffer.from(str));
  }

  terminate() {
    this.sock.destroy();
  }
}

module.exports = { LiteSocket };
