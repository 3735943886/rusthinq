// node --test crates/wasm/rusthinq-wasm/js/firmware.test.mjs   (RUSTHINQ_WASM: the built module)
// The firmware front door: a download LG pointed the appliance to reaches LG's "real" server
// (here a TLS server of another CA) untouched; everything else is answered locally.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import net from 'node:net';
import tls from 'node:tls';
import { test } from 'node:test';
import { open, waitFor } from './appliance.test-util.mjs';
import { Authority, tlsOptions } from './authority.mjs';
import { frontDoor } from './firmware.mjs';
import { FakeLg, lgRequest, pairings, provision } from './lg.test-util.mjs';
import { RuntimeHost } from './runtime.mjs';
import { RusthinqWasm } from './rusthinq-wasm.mjs';

const wasmPath = process.env.RUSTHINQ_WASM;
const module = wasmPath ? new WebAssembly.Module(readFileSync(wasmPath)) : null;
const listen = (server) => new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(server.address().port)));

/** A TLS client trusting only `ca`: resolves whether the handshake for `name` succeeded. */
function handshake(port, name, ca) {
  return new Promise((resolve) => {
    const socket = tls.connect({ port, host: '127.0.0.1', servername: name, ca, minVersion: 'TLSv1' });
    open.push(socket);
    // Until the server ends it, so its side of the handshake completes too.
    socket.once('secureConnect', () => socket.once('close', () => resolve(true)).resume());
    socket.once('error', () => resolve(false));
  });
}

test('firmware downloads LG pointed to are relayed; the rest are answered here', { skip: !module && 'RUSTHINQ_WASM not set' }, async () => {
  const engine = await RusthinqWasm.load(module);
  engine.sources({ drivers: {}, modules: {} });
  const ours = await Authority.generate(engine, 'ours.example');
  const lgs = await Authority.generate(engine, 'lg-root.example');

  // LG's "real" download servers: any name, LG's own root.
  const real = tls.createServer(tlsOptions(lgs, 'fw.example'), (socket) => socket.end());
  open.push({ close: () => real.close() });
  const realPort = await listen(real);
  const relayed = [];

  const lg = new FakeLg({ sub: 'lg/down' });
  const mqttPort = await lg.listen();
  const { cert, key } = ours.server('device.example');
  const saved = {
    pairings: pairings(mqttPort, { pub: 'lg/up', prov: 'lg/provision', sub: 'lg/down' }, { ca_certificate: ours.certificatePem, private_key: key, certificate: cert }),
    credentials: { country: 'KR', refresh: 'refresh' },
  };
  let state = null;
  const host = await RuntimeHost.open(engine, {
    load: () => state,
    save: async (bytes) => { state = bytes; },
    settings: { grace_ms: 100 },
    lg: {
      load: () => saved,
      savePairings: async (bytes) => { saved.pairings = bytes; },
      saveCredentials: async (credentials) => { saved.credentials = credentials; },
      request: lgRequest(['d'], []),
      connect: ({ port }) => {
        const socket = net.connect(port, '127.0.0.1');
        socket.once('connect', () => socket.emit('secureConnect'));
        return socket;
      },
      localNames: ['rusthinq.lan'],
    },
  });
  await waitFor(() => host.lgStatus().account.loggedIn, 'signed in');
  const appliances = net.createServer((socket) => host.serve(socket));
  open.push({ close: () => appliances.close() });
  const appliance = await provision(await listen(appliances));
  await waitFor(() => host.lgStatus().devices[0]?.connected, 'bridged');

  const local = tls.createServer(tlsOptions(ours, 'rusthinq.lan'), (socket) => socket.end());
  const diagnostics = [];
  const door = frontDoor(host, local, {
    connect: (name) => { relayed.push(name); return net.connect(realPort, '127.0.0.1'); },
    onDiagnostic: (text) => diagnostics.push(text),
  });
  open.push({ close: () => door.close() });
  const port = await listen(door);

  // Unknown names are answered here, with our certificate.
  assert.equal(await handshake(port, 'other.example', ours.certificatePem), true);
  assert.deepEqual(relayed, []);

  // LG's command names a download host: it is learned before the appliance gets the command.
  lg.command({ did: 'd', cmd: 'otaCtrl', data: { url: 'https://fw.example/image.bin' } });
  assert.equal((await appliance.nextPublish()).payload.cmd, 'otaCtrl');
  assert.equal(await handshake(port, 'FW.example', lgs.certificatePem), true, 'relayed to the real server');
  assert.deepEqual(relayed, ['fw.example']);

  // A name the appliance expects LG's root for fails here once, then its retry is relayed.
  assert.equal(await handshake(port, 'cdn.example', lgs.certificatePem), false);
  assert.equal(await handshake(port, 'cdn.example', lgs.certificatePem), true, 'retry relayed');
  assert.deepEqual(relayed, ['fw.example', 'cdn.example']);

  // This host's own name and names answered here before are never relayed.
  assert.equal(await handshake(port, 'rusthinq.lan', lgs.certificatePem), false);
  assert.equal(await handshake(port, 'rusthinq.lan', ours.certificatePem), true);
  assert.equal(await handshake(port, 'other.example', lgs.certificatePem), false);
  assert.equal(await handshake(port, 'other.example', ours.certificatePem), true);
  assert.deepEqual(relayed, ['fw.example', 'cdn.example']);

  // Not TLS: closed.
  const closed = await new Promise((resolve) => {
    const socket = net.connect(port, '127.0.0.1', () => socket.write('GET / HTTP/1.1\r\n\r\n'));
    socket.on('close', () => resolve(true));
    socket.on('error', () => {});
  });
  assert.equal(closed, true);
  assert.deepEqual(diagnostics, []);
  await host.stop();
});
