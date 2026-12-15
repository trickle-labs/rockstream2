'use strict';

const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { EventEmitter } = require('node:events');
const fs = require('node:fs');
const vm = require('node:vm');

const source = fs.readFileSync(`${__dirname}/isolation-probe.js`, 'utf8');

const processResult = spawnSync(process.execPath, [`${__dirname}/isolation-probe.js`], {
  env: {}, encoding: 'utf8', timeout: 10000,
});
assert.equal(processResult.error, undefined);
assert.equal(processResult.signal, null);
assert.equal(processResult.status, 2);
assert.equal(processResult.stdout, 'BAD_CONFIG\n');
assert.equal(processResult.stderr, '');

function run(scenario) {
  const socket = new EventEmitter();
  socket.connecting = scenario !== 'timeout-not-connecting';
  socket.setTimeout = (ms, callback) => { assert.equal(ms, 3000); socket.timeout = callback; };
  socket.destroy = () => { socket.destroyed = true; };
  let watchdog, lookup, output = '', lookups = 0, connects = 0, clock = 0n;
  const exited = {};
  const env = {
    PROBE_ISOLATED: scenario === 'not-isolated' ? '' : '1',
    PROBE_HOST: 'azurite.example',
    PROBE_EXPECTED_IPV4: scenario === 'bad-address' ? 'invalid' : '192.0.2.10',
  };
  const context = {
    require(name) {
      if (name === 'node:fs') return { writeSync(_fd, text) { output += text; } };
      if (name === 'node:dns') return { lookup(host, options, callback) {
        assert.equal(host, 'azurite.example');
        assert.deepEqual({ ...options }, { all: true, family: 4 });
        lookups++;
        lookup = callback;
      } };
      if (name === 'node:net') return {
        isIPv4: value => value === '192.0.2.10',
        connect(port, ip) {
          assert.equal(port, 10000);
          assert.equal(ip, '192.0.2.10');
          connects++;
          return socket;
        },
      };
      throw Error(`unexpected module ${name}`);
    },
    process: {
      env,
      hrtime: { bigint: () => clock },
      exit(code) { exited.code = code; throw exited; },
    },
    setTimeout(callback, ms) { assert.equal(ms, 5000); watchdog = callback; return 1; },
    clearTimeout(id) { assert.equal(id, 1); },
  };
  try {
    vm.runInNewContext(source, context);
    if (scenario === 'watchdog') watchdog();
    else if (scenario === 'dns-error') lookup(new Error('failure'));
    else if (scenario === 'dns-mismatch') lookup(null, [{ address: '192.0.2.11', family: 4 }]);
    else if (scenario === 'dns-multiple') lookup(null, [
      { address: '192.0.2.10', family: 4 }, { address: '192.0.2.11', family: 4 },
    ]);
    else {
      lookup(null, [{ address: '192.0.2.10', family: 4 }]);
      if (scenario === 'connected') socket.emit('connect');
      else if (scenario === 'socket-error') socket.emit('error', new Error('failure'));
      else {
        clock = scenario === 'early-timeout' ? 2_999_999_999n : 3_000_000_000n;
        socket.timeout();
      }
    }
    assert.fail('probe did not exit');
  } catch (error) {
    if (error !== exited) throw error;
  }
  return { code: exited.code, output: output.trim(), lookups, connects, destroyed: !!socket.destroyed };
}

for (const [scenario, code, output, lookups, connects, destroyed] of [
  ['not-isolated', 2, 'BAD_CONFIG', 0, 0, false],
  ['bad-address', 2, 'BAD_CONFIG', 0, 0, false],
  ['watchdog', 2, 'WATCHDOG', 1, 0, false],
  ['dns-error', 2, 'DNS_ERROR', 1, 0, false],
  ['dns-mismatch', 2, 'DNS_MISMATCH', 1, 0, false],
  ['dns-multiple', 2, 'DNS_MISMATCH', 1, 0, false],
  ['connected', 1, 'CONNECTED', 1, 1, false],
  ['socket-error', 2, 'SOCKET_ERROR', 1, 1, false],
  ['timeout-not-connecting', 2, 'TIMEOUT_NOT_CONNECTING', 1, 1, false],
  ['early-timeout', 2, 'EARLY_TIMEOUT', 1, 1, false],
  ['timeout', 0, 'CONNECT_TIMEOUT', 1, 1, true],
]) assert.deepEqual(run(scenario), { code, output, lookups, connects, destroyed });

const pod = fs.readFileSync(`${__dirname}/isolation-probe-pod.yaml`, 'utf8');
for (const required of [
  'command: ["node", "/probe/isolation-probe.js"]',
  'automountServiceAccountToken: false',
  'restartPolicy: Never',
  'imagePullPolicy: Never',
  'key: isolated',
  'key: host',
  'key: expected-ipv4',
]) assert.ok(pod.includes(required), `pod lacks ${required}`);
console.log('11 offline isolation-probe controls passed');
