'use strict';
// Monotonic millisecond clock anchored to wall-clock time at start-up.
// Immune to NTP / manual wall-clock jumps while the process is running,
// so auction deadlines can never move backwards.
const { performance } = require('node:perf_hooks');

const base = Date.now() - performance.now();

function now() {
  return Math.floor(base + performance.now());
}

module.exports = { now };
