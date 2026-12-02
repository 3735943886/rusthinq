// node --test crates/rusthinq-wasm/js/broker.test.mjs   (RUSTHINQ_WASM: the built module)
// A simulated appliance on a real TCP socket, served through the wasm broker core.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import net from 'node:net';
import { afterEach, test } from 'node:test';
import { ApplianceBroker } from './broker.mjs';
import { RusthinqError, RusthinqWasm } from './rusthinq-wasm.mjs';

const wasmPath = process.env.RUSTHINQ_WASM;
const module = wasmPath ? new WebAssembly.Module(readFileSync(wasmPath)) : null;
const options = { skip: !module && 'RUSTHINQ_WASM not set' };
const fixedClock = () => ({ mid: 123456, calendar: [26, 9, 1, 5, 6, 7, 4] });

function frame(first, body) {
  const length = [];
  let n = body.length;
  do {
    let byte = n % 128;
    n = Math.floor(n / 128);
    if (n > 0) byte |= 0x80;
    length.push(byte);
  } while (n > 0);
  return Buffer.concat([Buffer.from([first, ...length]), Buffer.from(body)]);
}
const string = (text) => {
  const bytes = Buffer.from(text);
  return Buffer.concat([Buffer.from([bytes.length >> 8, bytes.length & 255]), bytes]);
};
const connect = (client, keepAlive = 60) => frame(0x10, Buffer.concat([
  Buffer.from([0, 4, 0x4d, 0x51, 0x54, 0x54, 4, 2, keepAlive >> 8, keepAlive & 255]), string(client),
]));
const subscribe = (id, filter) => frame(0x82, Buffer.concat([Buffer.from([id >> 8, id & 255]), string(filter), Buffer.from([0])]));
const publish = (topic, payload) => frame(0x30, Buffer.concat([string(topic), Buffer.from(JSON.stringify(payload))]));

const open = [];
afterEach(() => {
  for (const handle of open.splice(0)) handle.destroy?.() ?? handle.close?.();
});

/** An appliance: writes frames, reads packets in order. */
class Appliance {
  constructor(port) {
    this.socket = net.connect(port, '127.0.0.1');
    open.push(this.socket);
    this.buffer = Buffer.alloc(0);
    this.waiting = [];
    this.packets = [];
    this.closed = new Promise((resolve) => this.socket.on('close', resolve));
    this.socket.on('data', (data) => {
      this.buffer = Buffer.concat([this.buffer, data]);
      for (;;) {
        let length = 0, multiplier = 1, index = 1;
        for (; index < this.buffer.length; index += 1) {
          length += (this.buffer[index] & 127) * multiplier;
          multiplier *= 128;
          if (!(this.buffer[index] & 128)) break;
        }
        if (index >= this.buffer.length || this.buffer.length < index + 1 + length) return;
        const packet = { first: this.buffer[0], body: this.buffer.subarray(index + 1, index + 1 + length) };
        this.buffer = this.buffer.subarray(index + 1 + length);
        const waiter = this.waiting.shift();
        if (waiter) waiter(packet); else this.packets.push(packet);
      }
    });
  }
  send(bytes) { this.socket.write(bytes); }
  next() {
    const packet = this.packets.shift();
    if (packet) return Promise.resolve(packet);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('no packet')), 3000);
      this.waiting.push((value) => { clearTimeout(timer); resolve(value); });
    });
  }
  async nextPublish() {
    const { first, body } = await this.next();
    assert.equal(first >> 4, 3, 'a PUBLISH');
    const topicLength = body.readUInt16BE(0);
    return { topic: body.subarray(2, 2 + topicLength).toString(), payload: JSON.parse(body.subarray(2 + topicLength).toString()) };
  }
}

async function setup(settings = {}) {
  const engine = await RusthinqWasm.load(module);
  const events = [];
  const diagnostics = [];
  const broker = new ApplianceBroker(engine, {
    onEvent: (event) => events.push(event), onDiagnostic: (text) => diagnostics.push(text), clock: fixedClock,
  });
  broker.configure(settings);
  const server = net.createServer((socket) => broker.serve(socket));
  open.push({ close: () => { broker.stop(); server.close(); } });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address();
  return { engine, broker, events, diagnostics, server, port };
}
const waitFor = async (check) => {
  for (let i = 0; i < 300 && !check(); i += 1) await new Promise((resolve) => setTimeout(resolve, 10));
  assert.ok(check(), 'condition not reached');
};

async function provision(appliance, did, events) {
  const before = events.length;
  const fresh = () => events.slice(before);
  appliance.send(connect('x'));
  assert.deepEqual([...(await appliance.next()).body], [0, 0]);
  appliance.send(subscribe(1, `lime/devices/${did}`));
  assert.deepEqual([...(await appliance.next()).body], [0, 1, 0]);
  appliance.send(publish(`clip/provisioning/devices/${did}`, { did, cmd: 'deploy', kind: 'model', data: {} }));
  const answer = await appliance.nextPublish();
  assert.equal(answer.topic, `lime/devices/${did}`);
  assert.equal(answer.payload.cmd, 'completeProvisioning');
  assert.equal(answer.payload.mid, 123456);
  appliance.send(publish(`clip/message/devices/${did}`, { did, cmd: 'completeProvisioning_ack' }));
  await waitFor(() => fresh().some((e) => e.type === 'ready' && e.session.device === did));
  return fresh().find((e) => e.type === 'up' && e.session.device === did).session;
}

test('an appliance provisions, syncs time, takes a command and disconnects', options, async () => {
  const { broker, events, diagnostics, server, port } = await setup();
  const appliance = new Appliance(port);
  const session = await provision(appliance, 'd', events);
  assert.deepEqual(broker.sessions(), [session]);

  appliance.send(publish('clip/message/devices/d', { did: 'd', cmd: 'req_timesync' }));
  const sync = await appliance.nextPublish();
  assert.equal(sync.payload.cmd, 'resp_timesync');
  assert.equal(sync.payload.data, Buffer.from([26, 9, 1, 5, 6, 7, 4]).toString('base64'));

  const command = JSON.stringify({ did: 'd', cmd: 'packet', type: 1, data: '00' });
  const delivered = broker.send(session, command);
  const received = await appliance.nextPublish();
  assert.deepEqual(received.payload, JSON.parse(command));
  assert.equal(await delivered, 'sent');
  const sent = events.filter((e) => e.type === 'sent');
  assert.equal(Buffer.from(sent.at(-1).b64, 'base64').toString(), command, 'Sent before the receipt');

  appliance.send(Buffer.from([0xc0, 0]));
  assert.deepEqual([(await appliance.next()).first], [0xd0]);

  appliance.socket.end();
  await waitFor(() => events.some((e) => e.type === 'down'));
  assert.deepEqual(events.at(-1), { type: 'down', session, reason: 'Eof' });
  assert.ok(diagnostics.some((text) => text.startsWith('Closed') && text.includes('reason: Eof')));
  assert.deepEqual(broker.sessions(), []);
  await assert.rejects(broker.send(session, command), (error) => error instanceof RusthinqError && error.kind === 'stale_session');
  server.close();
});

test('a newer connection for the device replaces and closes the older one', options, async () => {
  const { events, server, port } = await setup();
  const first = new Appliance(port);
  const old = await provision(first, 'd', events);
  const second = new Appliance(port);
  const current = await provision(second, 'd', events);
  assert.ok(current.generation > old.generation);
  await first.closed;
  assert.ok(events.some((e) => e.type === 'down' && e.session.generation === old.generation && e.reason === 'Closed'));
  second.socket.destroy();
  server.close();
});

test('an idle connection is closed at the configured deadline', options, async () => {
  const { diagnostics, server, port } = await setup({ idle_timeout_ms: 200 });
  const started = performance.now();
  const appliance = new Appliance(port);
  await appliance.closed;
  const elapsed = performance.now() - started;
  assert.ok(elapsed >= 150 && elapsed < 2000, `closed after ${elapsed} ms`);
  await waitFor(() => diagnostics.some((text) => text.includes('IdleTimeout')));
  server.close();
});

test('stop closes every connection and refuses new ones', options, async () => {
  const { broker, events, server, port } = await setup();
  const appliance = new Appliance(port);
  await provision(appliance, 'd', events);
  broker.stop();
  await appliance.closed;
  const late = new Appliance(port);
  await late.closed;
  server.close();
});
