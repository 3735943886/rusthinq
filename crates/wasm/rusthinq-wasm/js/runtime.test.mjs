// node --test crates/wasm/rusthinq-wasm/js/runtime.test.mjs   (RUSTHINQ_WASM: the built module)
// Simulated appliances on real TCP sockets, through the broker, the runtime and a driver.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import net from 'node:net';
import { test } from 'node:test';
import { Appliance, open, packet, provision, waitFor } from './appliance.test-util.mjs';
import { RuntimeHost } from './runtime.mjs';
import { RusthinqError, RusthinqTrap, RusthinqWasm } from './rusthinq-wasm.mjs';

const wasmPath = process.env.RUSTHINQ_WASM;
const module = wasmPath ? new WebAssembly.Module(readFileSync(wasmPath)) : null;
const options = { skip: !module && 'RUSTHINQ_WASM not set' };
// 2026-10-01 05:06:07 UTC, a Thursday.
const fixedClock = () => ({ mid: 1790831167000 });

const driver = `
fn start(ctx) { ctx.publish("init"); ctx.send_clip("hello", 1, "{}"); }
fn on_data(ctx, bytes) { ctx.publish("data " + hex_encode(bytes)); }
fn on_set_property(ctx, prop, value) { ctx.publish("command " + prop + "=" + value); ctx.set_timer("later", 50); }
fn on_timer(ctx, name) { ctx.publish("timer " + name); }
fn on_drop(ctx) { ctx.publish("gone"); }
`;

async function setup({ stored = null, save, settings = {}, source = driver, trapping = false, broker = {}, onTrap } = {}) {
  const trap = { op: null };
  const engine = trapping ? await trappingEngine(trap) : await RusthinqWasm.load(module);
  engine.sources({ drivers: { MODEL: source }, modules: {} });
  engine.call('broker_configure', broker);
  const state = { bytes: stored, saves: 0 };
  const publications = [];
  const events = [];
  const host = await RuntimeHost.open(engine, {
    load: () => state.bytes,
    save: save ?? (async (bytes) => { state.bytes = bytes; state.saves += 1; }),
    onPublish: ({ payload, retired }) => publications.push(retired ? `${payload} (retired)` : payload),
    onEvent: (event) => events.push(event),
    clock: fixedClock,
    ...(onTrap && { onTrap }),
    settings: { grace_ms: 100, ...settings },
  });
  const server = net.createServer((socket) => host.serve(socket));
  open.push({ close: () => server.close() });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  return { engine, trap, host, state, publications, events, server, port: server.address().port };
}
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

test('forgetting an offline device ends without other activity', options, async () => {
  const { host, events, port } = await setup();
  const appliance = await provision(port, 'd');
  await waitFor(() => host.devices()[0]?.driver, 'driver');
  appliance.socket.destroy();
  await waitFor(() => events.some((event) => event.type === 'offline'), 'offline');
  await host.forget('d');
  await waitFor(() => events.some((event) => event.type === 'removed'), 'removed');
  assert.deepEqual(host.devices(), []);
  await host.stop();
});

test('requests after stop reject, and a connection is refused', options, async () => {
  const { host, publications, port } = await setup();
  await provision(port, 'd');
  await waitFor(() => publications.includes('init'));
  const stopping = host.stop();
  const during = host.command('d', 'power', 1).then(() => 'done', () => 'rejected');
  await stopping;
  assert.ok(await settles(during));
  for (const request of [() => host.command('d', 'power', 1), () => host.reload('d'), () => host.forget('d')]) {
    const error = await settles(request().then(() => null, (error) => error));
    assert.ok(error instanceof RusthinqError && error.kind === 'stopped', String(error));
  }
  const late = new Appliance(port);
  assert.ok(await settles(late.closed.then(() => true)), 'closed');
  await settles(host.stop().then(() => true));
});

/** A promise that never settles fails the test instead of hanging it. */
async function settles(promise) {
  let timer;
  const late = new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('never settled')), 3000); });
  try {
    return await Promise.race([promise, late]);
  } finally {
    clearTimeout(timer);
  }
}

// Every op the host can trap in: the trap reaches onTrap once, whoever made the call.
const triggers = {
  conn_open: ({ port }) => { new Appliance(port); },
  conn_feed: ({ appliance }) => appliance.send(packet('d', 'AA')),
  conn_poll: ({ appliance }) => appliance.send(packet('d', 'AA')),
  conn_eof: ({ appliance }) => appliance.socket.end(),
  conn_finish: ({ appliance }) => appliance.socket.resetAndDestroy(),
  conn_tick: ({ port }) => { new Appliance(port); }, // no CONNECT within the idle time
  conn_command: ({ host }) => host.command('d', 'clip', 1),
  route: ({ host }) => host.command('d', 'clip', 1),
  runtime_step: ({ appliance }) => appliance.send(packet('d', 'AA')),
  runtime_command: ({ host }) => host.command('d', 'power', 1),
  runtime_reload: ({ host }) => host.reload('d'),
  runtime_forget: ({ host }) => host.forget('d'),
  runtime_delivered: ({ host }) => host.command('d', 'clip', 1),
  runtime_stored: ({ host }) => host.forget('d'),
  runtime_devices: ({ host }) => host.devices(),
  sessions: ({ host }) => host.sessions(),
  broker_stop: ({ host }) => host.stop(),
  runtime_stop: ({ host }) => host.stop(),
};
for (const [op, trigger] of Object.entries(triggers)) {
  test(`a trap in ${op} ends the host`, options, async () => {
    const traps = [];
    const rig = await setup({
      trapping: true,
      broker: op === 'conn_tick' ? { idle_timeout_ms: 1000 } : {},
      onTrap: (error) => { traps.push(error); throw new Error('consumer'); },
      source: driver.replace('(ctx, prop, value) {', '(ctx, prop, value) { if prop == "clip" { ctx.send_clip("hello", 1, "{}"); }'),
    });
    const { host, port, trap } = rig;
    const appliance = await provision(port, 'd');
    const idle = await provision(port, 'idle');
    await waitFor(() => rig.publications.filter((text) => text === 'init').length === 2, 'drivers');
    await new Promise((resolve) => setTimeout(resolve, 100));
    trap.op = op;
    let outcome;
    try {
      outcome = trigger({ ...rig, appliance });
    } catch (error) {
      outcome = Promise.reject(error);
    }
    // Admitted requests may have resolved before the trap; none may stay pending.
    await settles(Promise.resolve(outcome).then(() => null, () => null));
    await waitFor(() => traps.length > 0, 'onTrap');
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal(traps.length, 1);
    assert.ok(traps[0] instanceof RusthinqTrap);
    assert.ok(await settles(idle.closed.then(() => true)), 'the other appliance is disconnected');
    await assert.rejects(settles(host.command('d', 'power', 1)), RusthinqTrap);
    await assert.rejects(settles(host.stop()), RusthinqTrap);
    const late = new Appliance(port);
    assert.ok(await settles(late.closed.then(() => true)), 'a later connection is refused, not thrown');
  });
}

/** An engine over the real module whose `trap.op` request traps. */
async function trappingEngine(trap) {
  const instance = await WebAssembly.instantiate(module, {});
  const { exports } = instance;
  const rq_call = (ptr, len) => {
    const { op } = JSON.parse(Buffer.from(exports.memory.buffer, ptr, len).toString());
    if (op === trap.op) throw new WebAssembly.RuntimeError('unreachable');
    return exports.rq_call(ptr, len);
  };
  return new RusthinqWasm({ exports: { ...exports, rq_call } });
}

test('a ThinQ1 appliance gets the driver of the model it told over HTTPS', options, async () => {
  const source = `
fn start(ctx) { ctx.publish("init"); }
fn on_data(ctx, bytes) { ctx.publish("data " + hex_encode(bytes)); }
fn on_set_property(ctx, prop, value) { ctx.send_json(\`{"Header":{"x-lgedm-deviceId":"t1"},"Body":{"Cmd":"${'${'}prop}"}}\`); }
`;
  const { host, publications, events } = await setup({ source });
  host.metadata({ device_id: 't1', model_name: 'MODEL', device_type: '201', model_id: '', sw_version: '1.0' });
  const server = net.createServer((socket) => host.serve(socket, { protocol: 'thinq1' }));
  open.push({ close: () => server.close() });
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const socket = net.connect(server.address().port, '127.0.0.1');
  open.push(socket);
  const received = [];
  socket.on('data', (data) => received.push(data));
  const body = Buffer.from(JSON.stringify({ Header: { 'x-lgedm-deviceId': 't1' }, Body: { Cmd: 'DevInfo' } }));
  const length = Buffer.alloc(4);
  length.writeInt32BE(body.length);
  socket.write(Buffer.concat([length, body]));
  await waitFor(() => publications.includes('init'), 'init');
  // Drivers see the monitoring data (B64) only.
  const mon = Buffer.from(JSON.stringify({ Header: { 'x-lgedm-deviceId': 't1' }, Body: { Cmd: 'Mon', Format: 'B64', Data: 'AAE=' } }));
  const monLength = Buffer.alloc(4);
  monLength.writeInt32BE(mon.length);
  socket.write(Buffer.concat([monLength, mon]));
  await waitFor(() => publications.includes('data 0001'), 'data');
  const [device] = host.devices();
  assert.deepEqual([device.id, device.model, device.online], ['t1', 'MODEL', true]);
  assert.ok(events.some((event) => event.type === 'online'));
  await host.command('t1', 'Power', 'on');
  await waitFor(() => Buffer.concat(received).includes('"Cmd":"Power"'), 'command');
  await host.stop();
});
