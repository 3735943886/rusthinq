// node --test crates/rusthinq-wasm/js/lg.test.mjs   (RUSTHINQ_WASM: the built module)
// The LG bridge end to end: a simulated appliance through the broker and the runtime, a
// simulated LG account over HTTPS and a simulated LG MQTT server, all on real sockets.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { readFileSync } from 'node:fs';
import net from 'node:net';
import { Readable } from 'node:stream';
import { test } from 'node:test';
import { Appliance, connect, open, publish, subscribe, waitFor } from './appliance.test-util.mjs';
import { Authority } from './authority.mjs';
import { answer } from './cloud.mjs';
import { RuntimeHost } from './runtime.mjs';
import { RusthinqWasm } from './rusthinq-wasm.mjs';

const wasmPath = process.env.RUSTHINQ_WASM;
const module = wasmPath ? new WebAssembly.Module(readFileSync(wasmPath)) : null;
const options = { skip: !module && 'RUSTHINQ_WASM not set' };

const api = 'https://api.example/';
const ok = (result) => [200, { resultCode: '0000', result }];
const signIn = () => [
  ok({ uris: { empFrontBaseUri2: api, empOauthBaseUri: api }, thinq2Uri: api }),
  [200, { access_token: 'access', expires_in: 600 }],
  [200, { status: 1, account: { userNo: 'user' } }],
  ok(null),
  ok({ item: [{ homeId: 'home', currentHomeYn: 'Y' }] }),
];
/** `https.request` answering from `replies`, recording what was sent. */
function fakeRequest(replies, sent) {
  return (target, { method, headers }, callback) => {
    const request = new EventEmitter();
    request.setTimeout = () => request;
    request.destroy = () => {};
    request.end = (body) => {
      sent.push({ method, url: target.href, headers, body });
      const [status, json] = replies.shift() ?? [503, {}];
      setImmediate(() => {
        const response = Readable.from([Buffer.from(JSON.stringify(json))]);
        response.statusCode = status;
        response.headers = {};
        callback(response);
      });
    };
    return request;
  };
}

/** LG's MQTT side of one bridged device: provisions it, then records what it relays. */
class FakeLg {
  constructor() {
    this.sockets = [];
    this.received = [];
    this.server = net.createServer((socket) => this.#serve(socket));
    open.push({ close: () => this.server.close() });
  }
  listen() {
    return new Promise((resolve) => this.server.listen(0, '127.0.0.1', () => resolve(this.server.address().port)));
  }
  #serve(socket) {
    this.sockets.push(socket);
    open.push(socket);
    let buffer = Buffer.alloc(0);
    socket.on('data', (data) => {
      buffer = Buffer.concat([buffer, data]);
      for (;;) {
        let length = 0, multiplier = 1, index = 1;
        for (; index < buffer.length; index += 1) {
          length += (buffer[index] & 127) * multiplier;
          multiplier *= 128;
          if (!(buffer[index] & 128)) break;
        }
        if (index >= buffer.length || buffer.length < index + 1 + length) return;
        const first = buffer[0];
        const body = buffer.subarray(index + 1, index + 1 + length);
        buffer = buffer.subarray(index + 1 + length);
        this.#packet(socket, first, body);
      }
    });
  }
  #packet(socket, first, body) {
    switch (first >> 4) {
      case 1: socket.write(Buffer.from([0x20, 2, 0, 0])); break;
      case 8: socket.write(Buffer.from([0x90, 3, body[0], body[1], 1])); break;
      case 3: {
        const topicLength = body.readUInt16BE(0);
        const topic = body.subarray(2, 2 + topicLength).toString();
        const qos = (first >> 1) & 3;
        const offset = 2 + topicLength + (qos ? 2 : 0);
        const payload = JSON.parse(body.subarray(offset).toString().replace(/\0$/, ''));
        this.received.push({ topic, payload });
        if (qos) socket.write(Buffer.from([0x40, 2, body[2 + topicLength], body[3 + topicLength]]));
        if (payload.cmd === 'preDeploy') this.command({ did: 'd', cmd: 'completeProvisioning' });
        break;
      }
      case 12: socket.write(Buffer.from([0xd0, 0])); break;
      default: break;
    }
  }
  command(payload) {
    this.sockets.at(-1).write(publish('clip/d/sub', payload));
  }
}

function pairings(mqttPort) {
  return Buffer.from(JSON.stringify({
    schema: 1,
    next: 1,
    records: {
      d: {
        attempt: { owner: { device: 'd', incarnation: 1, account: 'user' }, sequence: 1 },
        material: {
          platform: 'thinq2', country: 'KR', api_server: 'https://api.example',
          mqtt_server: `ssl://127.0.0.1:${mqttPort}`, ca_certificate: 'CA', private_key: 'KEY',
          certificate: 'CERT', pub_topic: 'clip/pub', prov_topic: 'clip/prov', sub_topic: 'clip/d/sub',
        },
        enabled: true,
      },
    },
  }));
}

/** A ThinQ2 appliance that provisions with a deploy the cloud session can replay. */
async function provision(port) {
  const appliance = new Appliance(port);
  appliance.send(connect('x'));
  await appliance.next();
  appliance.send(subscribe(1, 'lime/devices/d'));
  await appliance.next();
  appliance.send(publish('clip/provisioning/devices/d', {
    did: 'd', cmd: 'deploy', kind: 'MODEL', data: { appInfo: { a: 1 }, platformInfo: { p: 1 } },
  }));
  assert.equal((await appliance.nextPublish()).payload.cmd, 'completeProvisioning');
  appliance.send(publish('clip/message/devices/d', { did: 'd', cmd: 'completeProvisioning_ack' }));
  return appliance;
}

test('a paired appliance is bridged to LG both ways and unpaired through the account', options, async () => {
  const lg = new FakeLg();
  const mqttPort = await lg.listen();
  const engine = await RusthinqWasm.load(module);
  engine.sources({ drivers: {}, modules: {} });
  const replies = [...signIn(), ok({ devices: [{ deviceId: 'd' }] })];
  const sent = [];
  const saved = { pairings: pairings(mqttPort), credentials: { country: 'KR', refresh: 'refresh' }, writes: 0 };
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
  replies.push(ok(null));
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
  assert.deepEqual(await answer({ send: { method: 'GET', url: 'http://plain.example/', headers: [] } }), { error: { kind: 'invalid_input' } });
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
