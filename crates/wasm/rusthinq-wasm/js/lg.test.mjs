// node --test crates/wasm/rusthinq-wasm/js/lg.test.mjs   (RUSTHINQ_WASM: the built module)
// The LG bridge end to end: a simulated appliance through the broker and the runtime, a
// simulated LG account over HTTPS and a simulated LG MQTT server, all on real sockets.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import net from 'node:net';
import { test } from 'node:test';
import { open, publish, waitFor } from './appliance.test-util.mjs';
import { Authority } from './authority.mjs';
import { FakeLg, api, fakeRequest, homes, ok, pairings, provision, signIn } from './lg.test-util.mjs';
import { answer } from './cloud.mjs';
import { RuntimeHost } from './runtime.mjs';
import { RusthinqWasm } from './rusthinq-wasm.mjs';

const wasmPath = process.env.RUSTHINQ_WASM;
const module = wasmPath ? new WebAssembly.Module(readFileSync(wasmPath)) : null;
const options = { skip: !module && 'RUSTHINQ_WASM not set' };

test('a paired appliance is bridged to LG both ways and unpaired through the account', options, async () => {
  const lg = new FakeLg();
  const mqttPort = await lg.listen();
  const engine = await RusthinqWasm.load(module);
  engine.sources({ drivers: {}, modules: {} });
  const replies = [...signIn(), homes(), ok({ devices: [{ deviceId: 'd' }] })];
  const sent = [];
  // Real keys: the bridge connects only with material valid now.
  const authority = await Authority.generate(engine, 'ca.example');
  const { cert, key } = authority.server('mqtt.example');
  const keys = { ca_certificate: authority.certificatePem, private_key: key, certificate: cert };
  const saved = { pairings: pairings(mqttPort, {}, keys), credentials: { country: 'KR', refresh: 'refresh' }, writes: 0 };
  const events = [];
  let state = null;
  const host = await RuntimeHost.open(engine, {
    load: () => state,
    save: async (bytes) => { state = bytes; },
    onEvent: (event) => events.push(event),
    settings: { grace_ms: 100 },
    lg: {
      load: () => ({ pairings: saved.pairings, credentials: saved.credentials }),
      savePairings: async (bytes) => { saved.pairings = bytes; saved.writes += 1; },
      saveCredentials: async (credentials) => { saved.credentials = credentials; },
      request: fakeRequest(replies, sent),
      // Plain TCP to the simulated LG server, which has no TLS.
      connect: ({ port }) => {
        assert.equal(port, mqttPort);
        const socket = net.connect(port, '127.0.0.1');
        socket.once('connect', () => socket.emit('secureConnect'));
        return socket;
      },
    },
  });
  await waitFor(() => host.lgStatus().account.loggedIn, 'signed in');
  const server = net.createServer((socket) => host.serve(socket));
  open.push({ close: () => server.close() });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));

  const appliance = await provision(server.address().port);
  await waitFor(() => host.devices().length === 1, 'device known');
  assert.equal(host.devices()[0].incarnation, 1);
  // The cloud session replays the deploy, LG completes provisioning, and the bridge turns on.
  await waitFor(() => lg.received.some(({ payload }) => payload.cmd === 'completeProvisioning_ack'), 'LG provisioned');
  const predeploy = lg.received.find(({ payload }) => payload.cmd === 'preDeploy');
  assert.deepEqual(predeploy.payload.data, { appInfo: { a: 1 }, platformInfo: { p: 1 } });
  assert.equal(predeploy.topic, 'clip/prov');
  await waitFor(() => host.lgStatus().devices[0]?.connected, 'bridge connected');
  assert.ok(events.some((event) => event.type === 'lg_status' && event.device === 'd'));
  // The account was reconciled against LG's device list.
  assert.ok(events.some((event) => event.type === 'lg_inventory' && event.devices.length === 1));

  // LG → appliance.
  lg.command({ did: 'd', cmd: 'control', data: { power: 'on' } });
  let command;
  while (!command) {
    const { payload } = await appliance.nextPublish();
    if (payload.cmd === 'control') command = payload;
  }
  assert.deepEqual(command.data, { power: 'on' });
  // Appliance → LG.
  appliance.send(publish('clip/message/devices/d', { did: 'd', cmd: 'report', data: { power: 'on' } }));
  await waitFor(() => lg.received.some(({ payload }) => payload.cmd === 'report'), 'report relayed');
  const report = lg.received.find(({ payload }) => payload.cmd === 'report');
  assert.equal(report.topic, 'clip/pub');

  // Unpairing removes the device from the LG account and ends the cloud session.
  replies.push(homes(), ok(null));
  await host.lg('unpair', { device: 'd' });
  assert.equal(sent.at(-1).url, `${api}service/homes/home/devices/delete`);
  assert.equal(saved.writes, 2);
  assert.deepEqual(JSON.parse(saved.pairings).records, {});
  assert.deepEqual(host.lgStatus().devices, []);
  await waitFor(() => lg.sockets.at(-1).destroyed || lg.sockets.at(-1).readableEnded, 'LG connection closed');

  // A callback from elsewhere is refused; logout deletes the credentials before it answers.
  await assert.rejects(host.lg('complete', { url: 'https://evil.example/login/iabClose?code=x' }), { kind: 'invalid_input' });
  assert.deepEqual(await host.lg('logout'), { ok: true });
  assert.equal(saved.credentials, null);
  assert.deepEqual(host.lgStatus().account, {
    loggedIn: false, account: null, stored: false, country: null, busy: false, error: null,
  });
  await host.stop();
});

test('effects are answered with Node crypto', async () => {
  const p256 = await answer({ key: 'p256' });
  assert.match(p256.key.private, /BEGIN PRIVATE KEY/);
  const signed = await answer({ sign: { private: p256.key.private, data: Buffer.from('x').toString('base64') } });
  assert.ok(Buffer.from(signed.signed, 'base64')[0] === 0x30, 'a DER ECDSA signature');
  const rsa = await answer({ key: 'rsa2048' });
  const encrypted = await answer({ encrypt: { key: rsa.key.public, plain: Buffer.from('otp').toString('base64') } });
  assert.equal(Buffer.from(encrypted.encrypted, 'base64').length, 256);
  assert.deepEqual(await answer({ encrypt: { key: 'garbage', plain: '' } }), { error: { kind: 'invalid_input' } });
  assert.deepEqual(await answer({ verify: { certificates: 'nothing' } }), { error: { kind: 'invalid_response' } });
  assert.deepEqual(await answer({ verify: { material: { platform: 'thinq1' }, current: true } }), {});
  assert.equal((await answer({ random: 8 })).random.length, 12);
});

test('pairing material is checked as the daemon checks it', options, async () => {
  const engine = await RusthinqWasm.load(module);
  const authority = await Authority.generate(engine, 'ca.example');
  const { cert, key } = authority.server('mqtt.example');
  const other = authority.server('other.example');
  const material = { platform: 'thinq2', private_key: key, certificate: cert, ca_certificate: authority.certificatePem };
  assert.deepEqual(await answer({ verify: { material, current: true } }), {});
  // Another key, or no CA, is refused.
  assert.ok((await answer({ verify: { material: { ...material, private_key: other.key }, current: false } })).error);
  assert.ok((await answer({ verify: { material: { ...material, ca_certificate: '' }, current: false } })).error);
  assert.deepEqual(await answer({ verify: { certificates: cert } }), {});
});
