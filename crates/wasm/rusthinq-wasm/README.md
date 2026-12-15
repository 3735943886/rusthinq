# rusthinq-wasm

The rusthinq driver engine (`rusthinq-scripting`) and the ThinQ2 appliance broker
(`rusthinq-broker`) as a WebAssembly module, for hosts that are not the rusthinq daemon, such
as a Homey app.

Built for `wasm32-unknown-unknown`, the module **imports nothing**. The host supplies the driver
and module sources, the message seed and every input. It gets back the driver outputs:
publishes, device sends and timer requests. The daemon's behaviour around those outputs
(delivering them, running timers) stays with the host for now.

```sh
cargo build -p rusthinq-wasm --release --target wasm32-unknown-unknown
# target/wasm32-unknown-unknown/release/rusthinq_wasm.wasm
```

```js
import { RusthinqWasm } from './js/rusthinq-wasm.mjs';

const engine = await RusthinqWasm.load(readFileSync('rusthinq_wasm.wasm'));
engine.configure({ topic_prefix: 'rusthinq' });
engine.sources({ drivers: { MODEL: driverSource }, modules: { base: moduleSource } });
const { generation } = engine.prepare({ id: 'dev1', model: 'MODEL', thinq2: true, seed: Date.now() });
const { outputs, error } = engine.invoke({ id: 'dev1', generation, function: '__init', input: '' });
```

- The ABI (`rq_alloc`, `rq_free`, `rq_call`, `rq_panic`; JSON requests and responses) and
  every op are documented in [src/lib.rs](src/lib.rs). `js/rusthinq-wasm.mjs` is a
  dependency-free loader and `js/rusthinq-wasm.d.mts` holds its types.
- **A Rust panic traps the instance.** Panics abort on this target, so the native engine's
  `catch_unwind` cannot contain them. The loader turns a trap into `RusthinqTrap`, with the
  panic message, and refuses every later call. Discard the instance and prepare the devices
  again in a new one; `engine.onTrap` tells whoever owns it. Script errors are ordinary results and do not trap.
- **Appliance connections.** `js/broker.mjs` serves appliances from Node sockets through
  the broker core: `broker.serve(socket)` for each accepted (TLS) socket (ThinQ2 MQTT;
  `broker.serve(socket, { protocol: 'thinq1' })` for ThinQ1), `broker.send(session,
  payload)` for commands, events through `onEvent`. TLS, listening and ports stay with the
  host (ThinQ1-era appliances need Node's legacy TLS settings). The LG bridge is below. Types are in `js/broker.d.mts`.
- **The whole runtime.** `js/runtime.mjs` adds sessions, driver selection, timers, `on_drop`,
  reload and storage on top: `RuntimeHost.open(engine, { load, save, onPublish })`, then
  `host.serve(socket)` and `host.command(device, prop, value)`. `save` must replace the bytes
  atomically and resolve only once they are durable; nothing is admitted before the first
  save. Publications are the driver's own text: their meaning (IL, retained values, entity
  cleanup) is the consumer's. `host.metadata(m)` takes what a ThinQ1 appliance told over HTTPS,
  which selects its driver. Types are in `js/runtime.d.mts`.
- **Certificates.** `js/authority.mjs` is the CA appliances trust: `Authority.generate` or
  `Authority.load`, `tlsOptions(authority, hostname)` for a TLS server that answers any requested
  name as the daemon does, `authority.sign(csr)` for appliance certificates. The module builds the
  certificates (the bytes are the daemon's); Node makes keys and signatures, so no key enters it.
- **HTTPS.** `js/https.mjs` answers what appliances ask over HTTPS as the daemon does, from the
  same `rusthinq-protocol` modules: ThinQ2 provisioning (where the MQTT server is, their root,
  their certificate) and ThinQ1's XML requests, whose metadata goes to `onMetadata`:
  `https.createServer(tlsOptions(authority, name), https(authority, { hostname: name },
  { onMetadata: (m) => host.metadata(m) }))`. Types are in `js/https.d.mts`.
- **The LG bridge.** With an `lg` option, `RuntimeHost` runs the daemon's bridge too, so the
  ThinQ app keeps working: `lg: { load, savePairings, saveCredentials }`, then
  `host.lg('login', { country })` (LG's sign-in page), `host.lg('complete', { url })` (where it
  ended), `host.lg('pair', { device })` (model, device type, protocol and alias, which defaults
  to the model, from what the runtime knows of the appliance, as the daemon's), `enable`,
  `unpair`, `refresh`, `logout`, `inventory` (the account's appliances as LG lists them), and
  `host.lgStatus()`. The account behaves as the daemon's: credentials are stored before a
  sign-in is used, and a logout cancels what was asked before it. The core is
  `rusthinq_cloud::link` (account, pairings, operations, one cloud session per appliance) inside
  the runtime (`src/lg.rs`); `js/cloud.mjs` answers what it asks of Node (HTTPS, keys,
  signatures, RSA, X.509 checks) and opens LG's TLS connections. Firmware downloads LG's
  commands name go to LG's real server: `frontDoor(host, server).listen(443)` from
  `js/firmware.mjs` in front of the HTTPS server, with `lg.localNames` (types in
  `js/firmware.d.mts`); its `connect` must reach LG's real address. The saved pairings and
  credentials hold device keys and the account's token: keep them private. The lower-level
  `cloud_*`, `bridge_*` and `notify_*` ops (`src/cloud.rs`) remain for hosts that want the
  pieces; `tests/cloud.rs` answers their effects the way a host does.
- `examples/jsonl.rs` runs the same request handling natively. `js/test.mjs` checks that
  wasm and native answer identically, over every driver when `RUSTHINQ_SCRIPTS_CHECKOUT` is
  set. `js/broker.test.mjs` runs simulated appliances over real TCP sockets through the wasm
  broker, `js/runtime.test.mjs` with drivers on top, and `js/lg.test.mjs` the LG bridge
  against a simulated LG. `js/lg-conformance.test.mjs` runs the bridge scenarios of
  `rusthinq-cloud/tests/bridge-scenarios.json`, which the daemon runs too
  (`rusthinq-app/tests/bridge_conformance.rs`). `js/conformance.test.mjs`
  runs the scenarios of `rusthinq-runtime/tests/host-scenarios.json`, which the daemon's host
  runs too (`rusthinq-app/tests/host_conformance.rs`): a behaviour both hosts must have belongs
  there. `scripts/check-0.2.sh` runs them all.
