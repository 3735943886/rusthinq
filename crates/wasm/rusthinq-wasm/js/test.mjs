// node --test crates/wasm/rusthinq-wasm/js/test.mjs
//   RUSTHINQ_WASM          the built rusthinq_wasm.wasm (wasm32-unknown-unknown)
//   RUSTHINQ_WASM_NATIVE   the `jsonl` example binary: the same handle(), natively
//   RUSTHINQ_SCRIPTS_CHECKOUT  optional: run every driver of a rusthinq-scripts checkout
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { readFileSync, readdirSync } from 'node:fs';
import { test } from 'node:test';
import { RusthinqError, RusthinqTrap, RusthinqWasm } from './rusthinq-wasm.mjs';

const wasmPath = process.env.RUSTHINQ_WASM;
const nativePath = process.env.RUSTHINQ_WASM_NATIVE;
const scripts = process.env.RUSTHINQ_SCRIPTS_CHECKOUT;
const module = wasmPath ? new WebAssembly.Module(readFileSync(wasmPath)) : null;
const needsWasm = { skip: !module && 'RUSTHINQ_WASM not set' };

const DRIVER = `fn start(ctx) {
  ctx.publish_raw(ctx.device_topic() + "/model", ctx.model_id(), true);
  ctx.set_timer("poll", 500);
}`;

test('the module imports nothing and exports the ABI', needsWasm, () => {
  assert.deepEqual(WebAssembly.Module.imports(module), []);
  const exported = WebAssembly.Module.exports(module).map((e) => e.name).sort();
  assert.deepEqual(exported, ['memory', 'rq_alloc', 'rq_call', 'rq_free', 'rq_panic']);
});

test('the loader runs a driver and reports engine errors', needsWasm, async () => {
  const engine = await RusthinqWasm.load(module);
  assert.equal(engine.abi().abi, 1);
  assert.deepEqual(engine.sources({ drivers: { M: DRIVER } }), { drivers: 1, modules: 0 });
  const prepared = engine.prepare({ id: 'd', model: 'M', thinq2: true, seed: 1 });
  assert.equal(prepared.generation, 1);
  assert.match(prepared.revision, /^[0-9a-f]{16}$/);
  const invoked = engine.invoke({ id: 'd', generation: 1, function: '__init', input: '' });
  assert.equal(invoked.error, null);
  assert.deepEqual(invoked.outputs, [
    { publish: JSON.stringify({ payload: 'M', retain: true, topic: 'rusthinq/d/model' }) },
    { timer: { name: 'poll', after_ms: 500 } },
  ]);
  assert.throws(() => engine.invoke({ id: 'other', generation: 1, function: '__init', input: '' }),
    (error) => error instanceof RusthinqError && error.kind === 'unknown_device');
  // Unicode crosses the boundary intact, both ways.
  engine.sources({ drivers: { U: 'fn start(ctx) { ctx.publish_raw("t", "냉장고 ✓", false); }' } });
  engine.prepare({ id: 'u', model: 'U', seed: 0 });
  const unicode = engine.invoke({ id: 'u', generation: 1, function: '__init', input: '' });
  assert.equal(JSON.parse(unicode.outputs[0].publish).payload, '냉장고 ✓');
});

test('a trap poisons the instance and carries the panic message', () => {
  const memory = new WebAssembly.Memory({ initial: 1 });
  const message = new TextEncoder().encode('index out of bounds');
  new Uint8Array(memory.buffer, 1024, message.length).set(message);
  const exports = {
    memory,
    rq_alloc: () => 64,
    rq_free: () => {},
    rq_call: () => { throw new WebAssembly.RuntimeError('unreachable'); },
    rq_panic: () => (1024n << 32n) | BigInt(message.length),
  };
  const engine = new RusthinqWasm({ exports });
  assert.throws(() => engine.abi(), (error) => error instanceof RusthinqTrap && error.panic === 'index out of bounds');
  assert.ok(engine.trapped);
  assert.throws(() => engine.devices(), RusthinqTrap, 'every later call fails fast');
});

function driverRequests() {
  const read = (dir, filter = () => true) => Object.fromEntries(readdirSync(`${scripts}/${dir}`)
    .filter((f) => f.endsWith('.rhai')).map((f) => f.slice(0, -5)).filter(filter)
    .map((name) => [name, readFileSync(`${scripts}/${dir}/${name}.rhai`, 'utf8')]));
  const drivers = read('drivers', (name) => !name.endsWith('_common'));
  const requests = [{ op: 'sources', drivers, modules: read('modules') }];
  for (const model of Object.keys(drivers)) {
    for (const thinq2 of [true, false]) {
      const id = `${model}-${thinq2 ? 2 : 1}`;
      requests.push({ op: 'prepare', id, model, thinq2, seed: 1764660000000 });
      requests.push({ op: 'invoke', id, generation: 1, function: '__init', input: '' });
      requests.push({ op: 'revision', id, model });
    }
  }
  return requests;
}

test('wasm and native answer every request identically', {
  skip: (!module || !nativePath) && 'RUSTHINQ_WASM and RUSTHINQ_WASM_NATIVE not set',
}, async () => {
  const requests = scripts ? driverRequests() : [
    { op: 'abi' },
    { op: 'sources', drivers: { M: DRIVER } },
    { op: 'prepare', id: 'd', model: 'M', thinq2: true, seed: 7 },
    { op: 'invoke', id: 'd', generation: 1, function: '__init', input: '' },
    { op: 'invoke', id: 'd', generation: 9, function: '__init', input: '' },
    { op: 'prepare', id: 'd', model: 'M', seed: 8 },
    { op: 'nope' },
  ];
  const engine = await RusthinqWasm.load(module);
  const wasm = requests.map((request) => engine.request(request));
  const native = spawnSync(nativePath, {
    input: requests.map((r) => JSON.stringify(r)).join('\n') + '\n',
    maxBuffer: 1 << 30,
  });
  assert.equal(native.status, 0, native.stderr?.toString());
  const lines = native.stdout.toString().trimEnd().split('\n').map((line) => JSON.parse(line));
  assert.equal(lines.length, requests.length);
  for (let i = 0; i < requests.length; i += 1) {
    assert.deepEqual(wasm[i], lines[i], `request ${i}: ${JSON.stringify(requests[i]).slice(0, 120)}`);
  }
  if (scripts) {
    const prepared = wasm.filter((_, i) => requests[i].op === 'prepare');
    assert.ok(prepared.length > 100 && prepared.every((r) => r.generation === 1), 'every driver prepared');
  }
});
