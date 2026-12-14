'use strict';

const dns = require('node:dns');
const fs = require('node:fs');
const net = require('node:net');

function finish(code, outcome) {
  fs.writeSync(1, `${outcome}\n`);
  process.exit(code);
}

const host = process.env.PROBE_HOST;
const expected = process.env.PROBE_EXPECTED_IPV4;
if (process.env.PROBE_ISOLATED !== '1' || !host || !net.isIPv4(expected)) {
  finish(2, 'BAD_CONFIG');
} else {
  const watchdog = setTimeout(() => finish(2, 'WATCHDOG'), 5000);
  dns.lookup(host, { all: true, family: 4 }, (error, addresses) => {
    if (error) return finish(2, 'DNS_ERROR');
    if (addresses.length !== 1 || addresses[0].address !== expected) {
      return finish(2, 'DNS_MISMATCH');
    }
    const started = process.hrtime.bigint();
    const socket = net.connect(10000, expected);
    socket.setTimeout(3000, () => {
      if (!socket.connecting) return finish(2, 'TIMEOUT_NOT_CONNECTING');
      if (process.hrtime.bigint() - started < 3_000_000_000n) {
        return finish(2, 'EARLY_TIMEOUT');
      }
      clearTimeout(watchdog);
      socket.destroy();
      finish(0, 'CONNECT_TIMEOUT');
    });
    socket.on('connect', () => finish(1, 'CONNECTED'));
    socket.on('error', () => finish(2, 'SOCKET_ERROR'));
  });
}
