'use strict';
/**
 * Write-ahead log: append-only JSON-lines file with group commit.
 *
 * Every accepted bid is appended; many bids that arrive in the same event-loop
 * turn are written with ONE write() call (group commit). Callers that need
 * durability register a callback with afterFlush(); the bid acknowledgement is
 * released only once the line is in the OS (and, with fsync=true, on disk).
 *
 * Recovery tolerates a torn (half-written) final line caused by a crash.
 */
const fs = require('node:fs');
const path = require('node:path');

class Wal {
  constructor(file, { fsync = false } = {}) {
    this.file = file;
    this.fsync = fsync;
    this.fd = null;
    this.buf = [];
    this.waiters = [];
    this.writing = false;
    this.scheduled = false;
    this.closed = false;
    this.error = null;
    this.stats = { lines: 0, batches: 0, maxBatch: 0 };
  }

  /** Read & validate an existing log. Truncates a torn trailing line. */
  static recover(file) {
    if (!fs.existsSync(file)) return [];
    const raw = fs.readFileSync(file);
    const events = [];
    let good = 0; // byte offset just after the last valid line
    let pos = 0;
    while (pos < raw.length) {
      const nl = raw.indexOf(0x0a, pos);
      if (nl === -1) break; // no newline => torn final line
      const line = raw.toString('utf8', pos, nl);
      if (line.length) {
        try {
          events.push(JSON.parse(line));
        } catch {
          break; // corrupt line: stop here, everything after is untrusted
        }
      }
      pos = nl + 1;
      good = pos;
    }
    if (good < raw.length) fs.truncateSync(file, good);
    return events;
  }

  open() {
    fs.mkdirSync(path.dirname(path.resolve(this.file)), { recursive: true });
    this.fd = fs.openSync(this.file, 'a');
  }

  get dirty() {
    return this.buf.length > 0 || this.writing;
  }

  append(obj) {
    if (this.closed) return;
    this.buf.push(JSON.stringify(obj));
    this.stats.lines++;
    this._schedule();
  }

  /** Run cb once everything appended so far has been written. */
  afterFlush(cb) {
    if (!this.dirty) return cb(this.error);
    this.waiters.push(cb);
    this._schedule();
  }

  _schedule() {
    if (this.scheduled || this.writing) return;
    this.scheduled = true;
    setImmediate(() => {
      this.scheduled = false;
      this._flush();
    });
  }

  _flush() {
    if (this.writing || this.fd === null) return;
    if (this.buf.length === 0) {
      const w = this.waiters;
      this.waiters = [];
      for (const cb of w) cb(this.error);
      return;
    }
    const lines = this.buf;
    const waiters = this.waiters;
    this.buf = [];
    this.waiters = [];
    this.writing = true;
    this.stats.batches++;
    if (lines.length > this.stats.maxBatch) this.stats.maxBatch = lines.length;
    const data = Buffer.from(lines.join('\n') + '\n');

    const done = (err) => {
      this.writing = false;
      if (err) this.error = err;
      for (const cb of waiters) cb(this.error);
      if (this.buf.length || this.waiters.length) this._schedule();
    };

    let off = 0;
    const writeMore = () => {
      fs.write(this.fd, data, off, data.length - off, null, (err, n) => {
        if (err) return done(err);
        off += n;
        if (off < data.length) return writeMore();
        if (this.fsync) fs.fsync(this.fd, (e2) => done(e2));
        else done(null);
      });
    };
    writeMore();
  }

  /** Flush everything and close the file. */
  close() {
    return new Promise((resolve) => {
      this.closed = true;
      const finish = () => {
        if (this.fd !== null) {
          try {
            fs.closeSync(this.fd);
          } catch {
            /* ignore */
          }
          this.fd = null;
        }
        resolve();
      };
      const drain = () => {
        if (this.writing) return setImmediate(drain);
        if (this.buf.length) {
          this._flush();
          return setImmediate(drain);
        }
        finish();
      };
      drain();
    });
  }
}

module.exports = { Wal };
