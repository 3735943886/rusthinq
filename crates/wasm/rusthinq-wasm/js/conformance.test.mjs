// node --test crates/wasm/rusthinq-wasm/js/conformance.test.mjs   (RUSTHINQ_WASM: the built module)
// The scenarios every runtime host must pass; rusthinq-app/tests/host_conformance.rs runs the
// same file through the daemon's host.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import net from 'node:net';
import { test } from 'node:test';
import { open, packet, provision, waitFor } from './appliance.test-util.mjs';
import { RuntimeHost } from './runtime.mjs';
import { RusthinqWasm } from './rusthinq-wasm.mjs';

const wasmPath = process.env.RUSTHINQ_WASM;
const module = wasmPath ? new WebAssembly.Module(readFileSync(wasmPath)) : null;
const { driver, grace_ms, scenarios } = JSON.parse(readFileSync(new URL('../../../core/rusthinq-runtime/tests/host-scenarios.json', import.meta.url)));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

class Rig {
  trace = [];
  seen = 0;
  stored = null;
  broken = false;
  source = driver;
  connections = new Map();

  async open() {
    this.engine = await RusthinqWasm.load(module);
    this.setSource(this.source);
    this.host = await RuntimeHost.open(this.engine, {
      load: () => this.stored,
      save: async (bytes) => {
        if (this.broken) throw new Error('disk');
        this.stored = bytes;
      },
      onPublish: ({ device, payload }) => this.trace.push(`publish ${device} ${payload}`),
      onEvent: ({ type, device }) => {
        if (['online', 'offline', 'removed', 'forget_failed'].includes(type)) this.trace.push(`${type} ${device}`);
      },
      settings: { grace_ms },
    });
    const { host } = this;
    const server = net.createServer((socket) => host.serve(socket));
    open.push({ close: () => server.close() });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    this.port = server.address().port;
  }

  setSource(source) {
    this.source = source;
    this.engine.sources({ drivers: { MODEL: source }, modules: {} });
  }

  /** How a request ended; one that never does fails the scenario. */
  async result(promise) {
    const ended = promise.then(() => 'ok', () => 'error');
    return Promise.race([ended, sleep(3000).then(() => 'pending')]);
  }

  async run(step) {
    if (step.connect) {
      this.connections.set(step.connect, { appliance: await provision(this.port, step.device), device: step.device });
    } else if (step.disconnect) {
      this.connections.get(step.disconnect).appliance.socket.destroy();
      await waitFor(() => this.host.devices().find(({ id }) => id === step.device)?.generation === null, 'session gone');
    } else if (step.packet) {
      const { appliance, device } = this.connections.get(step.packet);
      appliance.send(packet(device, step.data));
    } else if (step.command) return this.result(this.host.command(step.command, step.prop, step.value));
    else if (step.forget) return this.result(this.host.forget(step.forget));
    else if (step.reload) return this.result(this.host.reload(step.reload));
    else if (step.source) this.setSource(step.source);
    else if (step.break_store) this.broken = true;
    else if (step.restart) {
      const ended = await this.result(this.host.stop());
      await this.open();
      return ended;
    } else if (step.stop) return this.result(this.host.stop());
    else if (step.quiet) await sleep(step.quiet);
    else throw new Error(`unknown step ${JSON.stringify(step)}`);
    return 'ok';
  }

  async expect(entries, what) {
    const end = this.seen + entries.length;
    for (let i = 0; i < 300 && this.trace.length < end; i += 1) await sleep(10);
    assert.deepEqual(this.trace.slice(this.seen), entries, what);
    this.seen = this.trace.length;
  }
}

for (const { name, steps } of scenarios) {
  test(`host: ${name}`, { skip: !module && 'RUSTHINQ_WASM not set' }, async () => {
    const rig = new Rig();
    await rig.open();
    for (const [index, step] of steps.entries()) {
      const what = `step ${index} ${JSON.stringify(step)}`;
      assert.equal(await rig.run(step), step.result ?? 'ok', what);
      await rig.expect(step.expect ?? [], what);
    }
    await sleep(100);
    await rig.expect([], 'after the last step');
  });
}
