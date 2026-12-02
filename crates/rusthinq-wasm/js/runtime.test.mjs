// node --test crates/rusthinq-wasm/js/runtime.test.mjs   (RUSTHINQ_WASM: the built module)
// Simulated appliances on real TCP sockets, through the broker, the runtime and a driver.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import net from 'node:net';
import { afterEach, test } from 'node:test';
import { RuntimeHost } from './runtime.mjs';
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


const driver = `
fn start(ctx) { ctx.publish("init"); ctx.send_clip("hello", 1, "{}"); }
fn on_data(ctx, bytes) { ctx.publish("data " + hex_encode(bytes)); }
fn on_set_property(ctx, prop, value) { ctx.publish("command " + prop + "=" + value); ctx.set_timer("later", 50); }
fn on_timer(ctx, name) { ctx.publish("timer " + name); }
fn on_drop(ctx) { ctx.publish("gone"); }
`;
const waitFor = async (check, what = 'condition') => {
  for (let i = 0; i < 300 && !check(); i += 1) await new Promise((resolve) => setTimeout(resolve, 10));
  assert.ok(check(), `${what} not reached`);
};

async function setup({ stored = null, save, settings = {}, source = driver } = {}) {
  const engine = await RusthinqWasm.load(module);
  engine.sources({ drivers: { MODEL: source }, modules: {} });
  const state = { bytes: stored, saves: 0 };
  const publications = [];
  const events = [];
  const host = await RuntimeHost.open(engine, {
    load: () => state.bytes,
    save: save ?? (async (bytes) => { state.bytes = bytes; state.saves += 1; }),
    onPublish: ({ payload, retired }) => publications.push(retired ? `${payload} (retired)` : payload),
    onEvent: (event) => events.push(event),
    clock: fixedClock,
    settings: { grace_ms: 100, ...settings },
  });
  const server = net.createServer((socket) => host.serve(socket));
  open.push({ close: () => server.close() });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return { engine, host, state, publications, events, server, port: server.address().port };
}
async function provision(port, did) {
  const appliance = new Appliance(port);
  appliance.send(connect('x'));
  await appliance.next();
  appliance.send(subscribe(1, `lime/devices/${did}`));
  await appliance.next();
  appliance.send(publish(`clip/provisioning/devices/${did}`, { did, cmd: 'deploy', kind: 'MODEL', data: {} }));
  assert.equal((await appliance.nextPublish()).payload.cmd, 'completeProvisioning');
  appliance.send(publish(`clip/message/devices/${did}`, { did, cmd: 'completeProvisioning_ack' }));
  return appliance;
}
const packet = (did, data) => publish(`clip/message/devices/${did}`, { did, cmd: 'device_packet', type: 2, data });

test('an appliance gets its driver, sends data, takes a command and fires a timer', options, async () => {
  const { host, state, publications, events, port } = await setup();
  const appliance = await provision(port, 'd');
  await waitFor(() => publications.includes('init'), 'init');
  assert.equal((await appliance.nextPublish()).payload.cmd, 'hello');
  appliance.send(packet('d', 'AA01'));
  await waitFor(() => publications.some((text) => text.startsWith('data ')), 'data');
  await host.command('d', 'power', true);
  await waitFor(() => publications.includes('timer later'), 'timer');
  assert.ok(publications.includes('command power=true'));
  const [device] = host.devices();
  assert.equal(device.id, 'd');
  assert.equal(device.online, true);
  assert.equal(device.model, 'MODEL');
  assert.equal(device.driver.failed, false);
  await waitFor(() => JSON.parse(Buffer.from(state.bytes)).metadata.d?.model_name === 'MODEL', 'saved model');
  assert.ok(events.some((event) => event.type === 'online'));
  await assert.rejects(host.command('other', 'power', true), (error) => error instanceof RusthinqError && error.kind === 'unknown_device');
  await host.stop();
});

test('on_drop waits for the offline report, and a reconnect within grace discards it', options, async () => {
  const { host, publications, events, port } = await setup();
  const first = await provision(port, 'd');
  await waitFor(() => publications.includes('init'));
  first.socket.destroy();
  await provision(port, 'd');
  await waitFor(() => publications.filter((text) => text === 'init').length === 2, 'second init');
  await new Promise((resolve) => setTimeout(resolve, 200));
  assert.ok(!publications.some((text) => text.startsWith('gone')), publications.join());
  for (const socket of open.filter((handle) => handle instanceof net.Socket)) socket.destroy();
  await waitFor(() => publications.includes('gone (retired)'), 'gone');
  assert.ok(events.some((event) => event.type === 'offline'));
  await host.stop();
});

test('a reload keeps the session and initializes the new driver', options, async () => {
  const { engine, host, publications, port } = await setup();
  await provision(port, 'd');
  await waitFor(() => publications.includes('init'));
  engine.sources({ drivers: { MODEL: driver.replace('"init"', '"again"') }, modules: {} });
  assert.equal(await host.reload('d'), 2);
  await waitFor(() => publications.includes('again'), 'again');
  engine.sources({ drivers: { MODEL: 'fn broken(' }, modules: {} });
  await assert.rejects(host.reload('d'), (error) => error.kind === 'compile');
  await host.command('d', 'power', 1);
  assert.equal(host.devices()[0].driver.generation, 2);
  await host.stop();
});

test('generations and devices survive a restart', options, async () => {
  const one = await setup();
  await provision(one.port, 'd');
  await waitFor(() => one.publications.includes('init'));
  const { generation } = one.host.sessions()[0];
  await one.host.stop();
  assert.ok(one.publications.includes('gone (retired)'), 'on_drop at stop');
  const two = await setup({ stored: one.state.bytes });
  assert.equal(two.host.devices()[0].id, 'd');
  assert.equal(two.host.devices()[0].online, false);
  await provision(two.port, 'd');
  await waitFor(() => two.publications.includes('init'));
  assert.ok(two.host.sessions()[0].generation > generation);
  await two.host.forget('d');
  await waitFor(() => two.events.some((event) => event.type === 'removed'), 'removed');
  assert.deepEqual(two.host.devices(), []);
  await two.host.stop();
});

test('nothing is admitted before the first save, nor after it failed', options, async () => {
  const engine = await RusthinqWasm.load(module);
  engine.call('runtime_open', { unix_ms: 1 });
  assert.equal(engine.request({ op: 'conn_open' }).error.kind, 'not_ready');
  await assert.rejects(setup({ save: async () => { throw new Error('disk'); } }), (error) => error.kind === 'state');
});

test('a failed save is reported and nothing is saved after it', options, async () => {
  let saves = 0;
  const { host, publications, events, port } = await setup({
    save: async () => { saves += 1; if (saves > 1) throw new Error('disk'); },
  });
  await provision(port, 'd');
  await waitFor(() => publications.includes('init'), 'the device still works');
  await waitFor(() => events.some((event) => event.type === 'store_failed'), 'store_failed');
  assert.equal(saves, 2);
  await host.stop();
  assert.equal(saves, 2);
});

test('several appliances are served while drivers run', options, async () => {
  const { host, publications, port } = await setup();
  const appliances = await Promise.all(['a', 'b', 'c', 'd', 'e'].map((did) => provision(port, did)));
  await waitFor(() => publications.filter((text) => text === 'init').length === 5, 'five drivers');
  for (let round = 0; round < 10; round += 1) {
    appliances.forEach((appliance, index) => appliance.send(packet('abcde'[index], 'AA')));
  }
  await waitFor(() => publications.filter((text) => text.startsWith('data')).length === 50, 'fifty packets');
  await host.stop();
});
