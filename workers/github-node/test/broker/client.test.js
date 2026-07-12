'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const net = require('node:net');
const os = require('node:os');
const path = require('node:path');
const test = require('node:test');

const {
  BROKER_MAX_FRAME_BYTES,
  BROKER_SOCKET_RELATIVE,
  pollOTP,
} = require('../../src/broker/client');

test('broker client sends one closed OTP request and returns the transient code', async (t) => {
  const runDirectory = brokerRunDirectory();
  const capabilityToken = ['BROKER', 'CAPABILITY', 'TOKEN', 'MARKER'].join('_');
  const otp = 'BROKER_OTP_MARKER';
  let captured;
  const registeredSecrets = [];
  await withBroker(t, runDirectory, async (socket) => {
    captured = await readOneFrame(socket);
    socket.end(`${JSON.stringify({ schemaVersion: 'v1', ok: true, code: otp })}\n`);
  }, async () => {
    const code = await pollOTP({
      runDirectory,
      capabilityToken,
      identityRef: 'identity-broker-fixture',
      purpose: 'github-signup',
      deadline: new Date(Date.now() + 2_000).toISOString(),
      registerSecret: (value) => registeredSecrets.push(value),
    });
    assert.equal(code, otp);
  });

  assert.deepEqual(Object.keys(captured).sort(), [
    'capabilityToken',
    'identityRef',
    'operation',
    'purpose',
    'schemaVersion',
  ]);
  assert.deepEqual(captured, {
    schemaVersion: 'v1',
    operation: 'mail.otp.poll',
    capabilityToken,
    identityRef: 'identity-broker-fixture',
    purpose: 'github-signup',
  });
  assert.deepEqual(registeredSecrets, [otp]);
});

test('broker provider failures map to stable adapter categories without reason text', async (t) => {
  const runDirectory = brokerRunDirectory();
  const marker = 'SENSITIVE_PROVIDER_REASON';
  await withBroker(t, runDirectory, async (socket) => {
    await readOneFrame(socket);
    socket.end(`${JSON.stringify({
      schemaVersion: 'v1',
      ok: false,
      error: { category: 'transient_network', reasonCode: 'provider_timeout' },
    })}\n`);
  }, async () => {
    await assert.rejects(
      pollOTP(brokerInput(runDirectory, marker)),
      (error) => {
        assert.equal(error.category, 'transient_network');
        assert.equal(error.code, 'otp_provider_timeout');
        assert.equal(error.message, 'OTP provider is temporarily unavailable');
        assert.equal(String(error).includes(marker), false);
        return true;
      },
    );
  });
});

test('broker rejects trailing, oversized, malformed, and EOF responses', async (t) => {
  const cases = [
    {
      name: 'trailing frame',
      response: `${JSON.stringify({ schemaVersion: 'v1', ok: true, code: '123456' })}\n{}\n`,
    },
    { name: 'oversized frame', response: `${'x'.repeat(BROKER_MAX_FRAME_BYTES + 1)}\n` },
    { name: 'malformed response', response: '{not-json}\n' },
    { name: 'EOF', response: '' },
  ];
  for (const fixture of cases) {
    await t.test(fixture.name, async (t) => {
      const runDirectory = brokerRunDirectory();
      await withBroker(t, runDirectory, async (socket) => {
        await readOneFrame(socket);
        socket.end(fixture.response);
      }, async () => {
        await assert.rejects(
          pollOTP(brokerInput(runDirectory)),
          (error) => {
            assert.equal(error.category, 'fatal');
            assert.equal(error.code, 'otp_broker_protocol');
            assert.equal(error.message, 'OTP broker returned an invalid response');
            return true;
          },
        );
      });
    });
  }
});

test('broker timeout is bounded and cancellation closes the active connection', async (t) => {
  await t.test('deadline', async (t) => {
    const runDirectory = brokerRunDirectory();
    let connectionClosed = false;
    await withBroker(t, runDirectory, async (socket) => {
      await readOneFrame(socket);
      socket.on('close', () => { connectionClosed = true; });
    }, async () => {
      await assert.rejects(
        pollOTP({
          ...brokerInput(runDirectory),
          deadline: new Date(Date.now() + 30).toISOString(),
        }),
        (error) => error.category === 'transient_network' && error.code === 'otp_broker_timeout',
      );
      await waitFor(() => connectionClosed);
    });
  });

  await t.test('abort', async (t) => {
    const runDirectory = brokerRunDirectory();
    const controller = new AbortController();
    let connectionClosed = false;
    await withBroker(t, runDirectory, async (socket) => {
      await readOneFrame(socket);
      socket.on('close', () => { connectionClosed = true; });
      controller.abort();
    }, async () => {
      await assert.rejects(
        pollOTP({ ...brokerInput(runDirectory), signal: controller.signal }),
        (error) => error.code === 'cancelled',
      );
      await waitFor(() => connectionClosed);
    });
  });
});

test('broker validates request and frame size before opening a socket', async () => {
  const runDirectory = brokerRunDirectory();
  for (const input of [
    { ...brokerInput(runDirectory), runDirectory: 'relative/path' },
    { ...brokerInput(runDirectory), identityRef: '' },
    { ...brokerInput(runDirectory), purpose: 'unknown-purpose' },
    { ...brokerInput(runDirectory), capabilityToken: 'x'.repeat(BROKER_MAX_FRAME_BYTES) },
  ]) {
    await assert.rejects(
      pollOTP(input),
      (error) => error.category === 'invalid_config' && error.code === 'otp_broker_input',
    );
  }
  assert.equal(fs.existsSync(path.join(runDirectory, BROKER_SOCKET_RELATIVE)), false);

  await assert.rejects(
    pollOTP({ ...brokerInput(runDirectory), connect: () => ({}) }),
    (error) => error.category === 'transient_network' && error.code === 'otp_broker_transport',
  );
});

function brokerRunDirectory() {
  const runDirectory = fs.mkdtempSync(path.join(os.tmpdir(), 'keypool-node-broker-'));
  fs.mkdirSync(path.join(runDirectory, path.dirname(BROKER_SOCKET_RELATIVE)), {
    recursive: true,
    mode: 0o700,
  });
  return runDirectory;
}

function brokerInput(runDirectory, capabilityToken = 'BROKER_TOKEN_FIXTURE') {
  return {
    runDirectory,
    capabilityToken,
    identityRef: 'identity-broker-fixture',
    purpose: 'github-signup',
    deadline: new Date(Date.now() + 2_000).toISOString(),
  };
}

async function withBroker(_t, runDirectory, handle, action) {
  const socketPath = path.join(runDirectory, BROKER_SOCKET_RELATIVE);
  const sockets = new Set();
  const server = net.createServer((socket) => {
    sockets.add(socket);
    socket.once('close', () => sockets.delete(socket));
    Promise.resolve(handle(socket)).catch((error) => socket.destroy(error));
  });
  await new Promise((resolve, reject) => {
    server.once('error', reject);
    server.listen(socketPath, resolve);
  });
  try {
    await action();
  } finally {
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve) => {
      if (!server.listening) {
        resolve();
        return;
      }
      server.close(() => resolve());
    });
  }
}

function readOneFrame(socket) {
  return new Promise((resolve, reject) => {
    let buffer = Buffer.alloc(0);
    socket.on('data', (chunk) => {
      buffer = Buffer.concat([buffer, chunk]);
      const newline = buffer.indexOf(0x0a);
      if (newline < 0) return;
      try {
        resolve(JSON.parse(buffer.subarray(0, newline).toString('utf8')));
      } catch (error) {
        reject(error);
      }
    });
    socket.once('error', reject);
    socket.once('end', () => {
      if (buffer.indexOf(0x0a) < 0) reject(new Error('request ended before frame'));
    });
  });
}

async function waitFor(predicate) {
  const deadline = Date.now() + 1_000;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error('condition was not reached');
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}
