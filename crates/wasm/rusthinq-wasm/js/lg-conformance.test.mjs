// node --test crates/wasm/rusthinq-wasm/js/lg-conformance.test.mjs   (RUSTHINQ_WASM: the built module)
// The scenarios every host of the LG bridge must pass; rusthinq-app/tests/bridge_conformance.rs
// runs the same file through the daemon's host.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import net from 'node:net';
import { test } from 'node:test';
import { open, publish, waitFor } from './appliance.test-util.mjs';
import { Authority } from './authority.mjs';
import { FakeLg, lgRequest, pairings, provision } from './lg.test-util.mjs';
import { RuntimeHost } from './runtime.mjs';
import { RusthinqWasm } from './rusthinq-wasm.mjs';

const wasmPath = process.env.RUSTHINQ_WASM;
const module = wasmPath ? new WebAssembly.Module(readFileSync(wasmPath)) : null;
const { scenarios } = JSON.parse(readFileSync(new URL('../../../core/rusthinq-cloud/tests/bridge-scenarios.json', import.meta.url)));
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const topics = { pub: 'lg/up', prov: 'lg/provision', sub: 'lg/down' };

class Rig {
  trace = [];
  seen = 0;
  connected = false;

  async open() {
    this.lg = new FakeLg({ trace: this.trace, sub: topics.sub });
    const mqttPort = await this.lg.listen();
    const engine = await RusthinqWasm.load(module);
    engine.sources({ drivers: {}, modules: {} });
    // Real keys: enabling checks the material as the daemon does.
    const authority = await Authority.generate(engine, 'ca.example');
    const { cert, key } = authority.server('device.example');
    const keys = { ca_certificate: authority.certificatePem, private_key: key, certificate: cert };
    const saved = { pairings: pairings(mqttPort, topics, keys), credentials: { country: 'KR', refresh: 'refresh' } };
    this.host = await RuntimeHost.open(engine, {
      load: () => this.state ?? null,
      save: async (bytes) => { this.state = bytes; },
      onEvent: ({ type, device }) => { if (type === 'lg_status' && device === 'd') this.status(); },
      settings: { grace_ms: 100 },
      lg: {
        load: () => saved,
        savePairings: async (bytes) => { saved.pairings = bytes; },
        saveCredentials: async (credentials) => { saved.credentials = credentials; },
        request: lgRequest(['d'], this.trace),
        // Plain TCP to the simulated LG server, which has no TLS.
        connect: ({ port }) => {
          const socket = net.connect(port, '127.0.0.1');
          socket.once('connect', () => socket.emit('secureConnect'));
          return socket;
        },
      },
    });
    const { host } = this;
    await waitFor(() => host.lgStatus().account.loggedIn, 'signed in');
    const server = net.createServer((socket) => host.serve(socket));
    open.push({ close: () => server.close() });
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
    this.port = server.address().port;
  }

  /** `bridge connected` / `bridge disconnected` as `d`'s status changes. */
  status() {
    const connected = this.host.lgStatus().devices.some((d) => d.device === 'd' && d.connected);
    if (connected !== this.connected) this.trace.push(`bridge ${connected ? 'connected' : 'disconnected'}`);
    this.connected = connected;
  }

  async run(step) {
    if (step.connect) {
      this.appliance = await provision(this.port);
      this.listen(this.appliance);
    } else if (step.leave) this.appliance.socket.destroy();
    else if (step.report) this.appliance.send(publish('clip/message/devices/d', { did: 'd', cmd: step.report }));
    else if (step.lg_command) this.lg.command({ did: 'd', cmd: step.lg_command });
    else if (step.lg_drop) this.lg.drop();
    else if (step.enable || step.disable) await this.host.lg('enable', { device: 'd', enabled: !!step.enable });
    else if (step.unpair) await this.host.lg('unpair', { device: 'd' });
    else if (step.logout) await this.host.lg('logout');
    else if (step.stop) await this.host.stop();
    else if (step.quiet) await sleep(step.quiet);
    else throw new Error(`unknown step ${JSON.stringify(step)}`);
  }

  /** What the appliance receives from here on, as `appliance <cmd>`. */
  async listen(appliance) {
    for (;;) {
      let message;
      try {
        message = await appliance.nextPublish();
      } catch {
        if (appliance.socket.destroyed) return;
        continue;
      }
      this.trace.push(`appliance ${message.payload.cmd}`);
    }
  }

  async expect(entries, what) {
    const missing = () => {
      const left = [...entries];
      for (const entry of this.trace.slice(this.seen)) {
        const at = left.indexOf(entry);
        if (at >= 0) left.splice(at, 1);
      }
      return left;
    };
    for (let i = 0; i < 1000 && missing().length; i += 1) {
      this.status();
      await sleep(10);
    }
    assert.deepEqual(missing(), [], `${what}: ${JSON.stringify(this.trace.slice(this.seen))}`);
    this.seen = this.trace.length;
  }
}

for (const { name, steps } of scenarios) {
  test(`bridge: ${name}`, { skip: !module && 'RUSTHINQ_WASM not set' }, async () => {
    const rig = new Rig();
    await rig.open();
    for (const [index, step] of steps.entries()) {
      const what = `step ${index} ${JSON.stringify(step)}`;
      await rig.run(step);
      if (step.quiet) {
        rig.status();
        assert.deepEqual(rig.trace.slice(rig.seen), [], what);
      }
      await rig.expect(step.expect ?? [], what);
    }
  });
}
