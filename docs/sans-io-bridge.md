# Sans-IO LG bridge

The appliance side runs on sans-IO cores (`docs/sans-io-runtime.md`). The LG side, the bridge that
lets the ThinQ app keep working, did not: `rusthinq-bridge` owns sockets, TLS, HTTP, timers and
tasks itself (tokio, reqwest, tokio-openssl), so only the daemon can bridge. This moves its
decisions into `rusthinq-cloud`, a crate with no tokio, sockets, clock, files or OpenSSL, the same
way as the broker and the runtime: inputs and a `Duration` clock go in, bytes, requests and
deadlines come out. `rusthinq-bridge` becomes the daemon's host of it, and a wasm host can bridge
too.

As before: keys, random numbers, the time, TLS and DNS are the host's.

## What is not sans-IO yet

Across the workspace, after #139–#144:

| Area | Where | What it does | Plan |
| --- | --- | --- | --- |
| LG cloud session | `rusthinq-bridge/session.rs` (removed) | ThinQ2 MQTT client to LG and ThinQ1 RTI session, per bridged appliance | **Step 1 (done here)**; the daemon now runs them through `link` |
| LG HTTP API | `rusthinq-bridge/cloud.rs` (1,800 lines) | gateway, sign-in URL, token exchange and refresh, device list, removal, certificate OTP, pairing, notification subscription | **Step 2 (done here)** |
| Pairing material | `rusthinq-bridge/pairing.rs` | the OTP-encrypted certificate request, the stored material's checks | **Step 2 (done here)**; keys, RSA and X.509 stay with the host |
| Account | `rusthinq-bridge/account.rs` | login state, token renewal timer, inventory | **Step 3 (done here)**; since step 7 the account runs in `link`, and `account.rs` keeps admission and what is published of it |
| Bridge supervision | `rusthinq-app/cloud_devices.rs` (1,100 lines) | which appliance is bridged, reconnect backoff 1–60 s, owner and stale checks, pairing checkpoints | **Step 6 (done here)**: `rusthinq_cloud::link`; **step 7**: the daemon runs it (`rusthinq-bridge/host.rs`) |
| Bridge registry | `rusthinq-bridge/devices.rs` (removed) | registration, bind and unbind to the appliance session, downlink routing | **Step 4 (done here)**; in `link` since step 7 |
| Account notifications | `rusthinq-bridge/notifications.rs` | read-only MQTT subscription to account events | **Step 5 (done here)**; the RSA identity stays with the host |
| Firmware relay | `rusthinq-bridge/passthrough.rs`, `firmware.rs` | HTTPS relay of firmware downloads; `firmware.rs` policy is already pure | **Done**: the policy and the front door's choices are `rusthinq_cloud::firmware`; the daemon's `passthrough.rs` and the wasm host's `js/firmware.mjs` read the ClientHello and pipe |
| DNS | `rusthinq-bridge/resolver.rs` | DoH or plain DNS for LG hosts (0.1 `[bridge] dns`) | Host: a wasm host uses the platform's resolver. The wire encoding can move if a host needs it |
| Outbound TLS | `rusthinq-bridge/transport.rs` | client certificate TLS to LG, ThinQ1 TLS profile | Host |
| External MQTT, retained cleanup, MQTT commands | `rusthinq-app/external_mqtt.rs`, `cleanup_mqtt.rs`, `retained_cleanup.rs`, `mqtt_commands.rs` | publishing to the user's broker | Daemon only: a consumer adapter, not core |
| Management API, dashboard, backup | `rusthinq-app/management.rs`, `api.rs`, `backup.rs` | HTTP for HA, rusthinqctl and the dashboard | Daemon only |
| Driver file watching | `rusthinq-app/driver_watch.rs` | reload on file change | Daemon only; a wasm host passes driver source |
| Persistence formats | `pairing_storage.rs`, `cloud_account.rs`, `lifecycle_storage.rs` | file formats of pairings, account, devices | The device ledger is already the runtime's. Pairings: **`rusthinq_cloud::pairings` (done here)**, the daemon's file wraps it; the account's credentials are `{country, refresh}` |
| Observability | `rusthinq-app/observability.rs` | counters for `/api/health` | Daemon; small, could move later |
| Tools | `rusthinq-tools` (`rusthinq-setup`, packet tools) | CLI | Out of scope |

## Steps

1. **Cloud sessions.** `rusthinq_cloud::session::{Thinq2, Thinq1}`: handshake, provisioning
   (`preDeploy`, `completeProvisioning` and its ack), keepalive, partial-frame and PINGRESP
   deadlines, LG message checks (subscription, `did`, duplicates, commands before provisioning),
   uplink rewriting (`mid`, `kind`, own-topic uplinks), RTI `Alive`, `Mon` start and stop and the
   saved status. A downlink stops the session until the host says it was delivered, as the
   daemon always did. `rusthinq-bridge::session` keeps its API and drives the cores.
2. **HTTP API.** Requests as values (method, URL, headers, body) and responses parsed by the
   core: the gateway, OAuth, the device list and removal, the certificate OTP and pairing, the
   notification subscription. The host signs with HMAC-SHA1, draws nonces, encrypts with the OTP
   key and makes the requests.
3. **Account.** Login state, renewal deadline and inventory as a state machine.
4. **Supervision and registry.** Which appliance is bridged, the session generation, backoff,
   the owner and stale checks, the bind between the appliance session and its cloud session.
5. **Notifications**, then the wasm host's bridge API.
6. **The whole bridge for a wasm host.** The pairing inventory, certificate requests and ThinQ1
   setup in the core; one state machine for account, operations and sessions; inside the wasm
   runtime, and a Node host for it.

Each step keeps the daemon's behaviour: its existing tests pass unchanged, and the core gets its
own tests on a clock the test holds.

## Step 1 notes

- Found while moving: a retained LG publish is refused by the MQTT decoder before the session's
  own "retained" check, so that refusal reason is never logged; the session still ends. Unchanged.
- `openssl::sha::sha256` of a downlink (duplicate detection) became `sha2`; same digest.
- `rusthinq-cloud` builds for `wasm32-unknown-unknown` and `wasm32-wasip1` (`scripts/check-0.2.sh`).

## Step 2 notes

- The flows are the old `async fn`s, moved nearly line for line. They run on
  `rusthinq_cloud::effects`: a flow awaits an `Effect` (send a request, sleep, random bytes, the
  time, generate a key and CSR, RSA-encrypt, check certificates), `Task::resume` hands it to the
  host and takes the `Answer` back. No runtime and no waker: a flow moves only inside `resume`.
  A wasm host answers the same effects from JavaScript.
- What stays with the host: the HTTP client (HTTPS only, no redirects, no retries, 15 s, the
  1 MB body limit), randomness, the clock, P-256 key generation and the CSR, RSA PKCS#1 v1.5
  encryption with LG's OTP key, and X.509 checks of the material (`Check`).
- The OAuth signature (HMAC-SHA1 with the app's fixed key) and the OTP envelope layout moved into
  the core; the envelope test now runs both through OpenSSL and through a scripted host.
- `Material` is the core's. The daemon checks it whole through `rusthinq_bridge::pairing::Validate`
  (structure in the core, key and certificates in OpenSSL), so callers import that trait.
- A flow that changes the account (`sign_in_url`, `exchange_code`, `authenticate`) runs on a copy
  of the client and returns the copy: a discovered gateway is kept, a new account only when the
  whole sign-in succeeded, as before.

## Step 3 notes

- `rusthinq_cloud::account`: the callback code check, the failure classes (credentials refused,
  LG or the network failing, request refused), the renewal schedule on the host's clock (a tenth
  of the lifetime early, at most a minute; transient failures back off to 5 min, refusals from
  5 min to the token's lifetime, local errors stop) and the sign-in completion flow (exchange the
  code, then sign in with the token).
- The daemon kept its command queue, the logout priority and epochs, cancellation of an owned
  operation, the credential store and the published status (until step 8: now only the store
  and what is published).
- `Renewal` no longer panics if a signed-in client had no expiry; it leaves the schedule alone.

## Step 4 notes

- `rusthinq_cloud::bridge::Registry`: registrations fenced by incarnation and generation, the
  bind to one appliance session (`Local`: device and session generation), disable and
  deregistration, and the ThinQ1 downlink checks (`bound`, then `thinq1_payload`). Each change
  returns a `Change` for the host to publish.
- `rusthinq_bridge::devices::BridgeHandle` kept its API: the core behind a mutex, changes on a
  broadcast channel, and the checks only a host can make (the appliance session is live and
  ThinQ1, the firmware relay learns the command, the send itself) in the order they always ran.
  Step 7 removed it: the registry lives in `link`.
- `Reconnect`: 1 s doubling to a minute, back to 1 s after a session that reached Ready, a
  failure logged only when it is news. `downlink` decides where an LG command goes: withheld (a
  ThinQ2 `ack` for an appliance whose driver acks), the ThinQ1 registry, the ThinQ2 broker, not
  delivered (not Ready), or the session ends (not JSON).
- What stays with the host: the supervision task per appliance, its cancellation and stop, the
  pairing checkpoints and the account-owner check against the live client, which are tokio
  tasks watching each other.
- Changed wording only: a ThinQ2 command that is not JSON now ends the session with
  "LG message is not JSON" instead of serde's message.

## Step 5 notes

- `rusthinq_cloud::notifications::Observer`: the read-only subscription's handshake (15 s),
  QoS 0/1 delivery with its PUBACK after the notification, PINGREQ every 25 s and a minute's
  read deadline. The daemon's `notifications::run` drives it; the RSA key and CSR stay in
  OpenSSL.
- The wasm module offers every core: `cloud_*` (sessions, flows, renewal, reconnect, routing),
  `bridge_*` (the registry) and `notify_*`, described in `rusthinq-wasm/src/cloud.rs`. A flow's
  effects go out as JSON and come back as answers; `effects::Task::map` lets the module keep
  flows of different results side by side. Native tests drive the ABI as a host would.
- The JS module that answers the effects from Node came with step 6.

## Step 6 notes

- `rusthinq_cloud::pairings`: the pairing intent inventory and its stored format (unchanged),
  as commits the host stores before they take effect. `rusthinq-app`'s `pairing_storage` wraps
  it and keeps the OpenSSL checks.
- `rusthinq_cloud::pairing::thinq1_setup`: the ThinQ1 time-sync request before each RTI
  connection. This fixed a daemon bug: it sent the request to `service(http_server)`, which
  accepts only `ssl`/`mqtts` URLs while `http_server` is `https`, so every ThinQ1 bridge attempt
  failed before connecting.
- Certificate requests are built in Rust (`rusthinq-certificates::request_info`,
  `request_pem`; byte-identical to OpenSSL's, checked by `certificate_parity`). The host only
  makes keys (`Effect::Key`) and signs (`Effect::Sign`), so a wasm host needs no X.509 writer.
- `rusthinq_cloud::link::Bridge` is the whole bridge for a host: the account and its renewal,
  the pairings, the operations (pair, adopt, enable, unpair, the runtime's deregistration and
  the account reconciliation, one at a time, each with a deadline) and one cloud session per
  enabled appliance with the daemon's activation, delivery, unbind and backoff rules. Flows ask
  the bridge itself through `Effect::Link`; sleeps and the clock come from the host's `now`. A
  store that lands after its operation timed out still takes effect.
- The wasm runtime holds it once `lg_open`ed (`rusthinq-wasm/src/lg.rs`): it is told each
  appliance from the runtime's state, takes the broker's events first, answers the runtime's
  quiesce, Ready and Deregister hooks, and sends its appliance commands through the broker with
  receipts of its own. `js/cloud.mjs` answers its effects with Node, and `RuntimeHost` takes an
  `lg` option. `js/lg.test.mjs` runs it end to end against a simulated LG.
- The daemon did not use `link` yet; step 7 below moved it.
- Not in `link`: the account notification subscription (the `notify_*` ops still offer it),
  the firmware relay (`rusthinq_cloud::firmware`, below), and DNS (the host's resolver).

## Step 7 notes

- The daemon runs `link` too, so the bridge exists once. `rusthinq_bridge::host` is its tokio
  host: reqwest and OpenSSL answer the effects (`cloud::Host`, whose clock the published
  clients share), OpenSSL TLS carries LG's connections (`transport::Connector`, from the pairing
  material), and each effect, store, delivery and connection is one task owned by `host::run`.
  The account's credential store and the pairing file store what the bridge asks, one at a
  time and in order. `rusthinq-app`'s `cloud_devices.rs` is the appliance side only: what the
  runtime knows of each appliance, its events, the broker and server sends (the firmware relay
  learns each LG command first), the pairing file and the forget hooks (`runtime::CloudRemoval`).
- The account in `link` behaves as `rusthinq-bridge`'s account runtime did: login, complete,
  refresh and logout; the sign-in page's client kept apart from the account in use;
  credentials stored before a sign-in is used; logout at once, cancelling what was admitted
  before it (an LG request not yet sent is not sent); a refused renewal stops using the
  account but keeps its credentials; operations end with the account they ran for; disabling
  needs no account. `account.rs` hands each command to `link` as it comes (in order, while
  the bridge is still opening), publishes status, the signed-in client, `link`'s epoch and
  the inventory, and has no queue or epoch of its own; `account::Runtime::run` runs the
  account alone, without appliances.
- Nothing starts before the host's first tick, so a test gateway applies before the stored
  credentials sign in; a host already stopped carries nothing out.
- Removed: the daemon's tokio sessions (`session.rs`), `devices::BridgeHandle`,
  `CloudDeregistration` and `transport::prepare_thinq1`, all now in `link`.

## Step 8 notes: one copy of each decision

What the daemon and wasm hosts each still decided on their own moved into the cores:

- **Appliance facts.** `link::Appliance::from_known` turns what a runtime holds (the session,
  the model its driver was chosen by, the driver's session, the stored metadata, the device
  type it reported) into the bridge's facts: a driver counts for the current session only,
  stored metadata for the current incarnation only, empty text as unknown.
- **Pairing fields.** `Command::Pair` takes the device and incarnation, and optionally the
  alias, model, device type and protocol; `link` fills the rest from those facts when the
  pairing starts (the alias defaults to the model), or fails it as `invalid_input`.
- **The account's inventory on request.** `Command::Inventory`, an operation like the others;
  the reconciliation's listing and this one both publish `Output::Inventory`. The daemon's
  `GET /api/cloud/inventory` and wasm's `lg('inventory')` are it.
- **The account's admission.** The daemon's account handle hands commands to `link`, whose
  epoch, queue, cancellation and input checks are the only ones (see Step 7 notes).
- **The calendar.** `rusthinq_broker::connection::Sample` is the wall clock in milliseconds;
  the broker derives the UTC calendar the timesync reply carries.
- **Timeouts.** An LG connection that does not come up within `link::CONNECT` is closed by the
  bridge: the wasm host has no timer of its own, and the daemon's TLS connector takes the same
  value. Reaching LG's HTTPS servers may take `api::CONNECT`, which each request effect carries.
- **A refused LG command.** `firmware::refused` is the line both hosts write when the firmware
  relay refuses an LG command before it reaches the appliance (that delivery fails).

## Keeping the boundary

The same rules hold for every sans-IO core (`rusthinq-protocol`, `-broker`, `-certificates`,
`-cloud`, `-lifecycle`, `-runtime`, `-scripting` without its `worker` feature):

- **A behaviour lives in the core once; hosts only carry it out.** A decision in host code (an
  `if` on what LG or an appliance said, a timeout, a retry, a backoff) is the smell: the other
  host either lacks it or has a copy that will drift. Before `link`, the daemon's own bridge
  and `link` had drifted apart in five places.
- **Logs are outputs.** A core does not write logs: a flow awaits `Io::log`
  (`Effect::Log`), the bridge returns `Output::Log`, and each host writes them at the level
  the core chose (`rusthinq_bridge::cloud::log` in the daemon, `logs` and `lg_log` events in
  wasm). A `tracing` call in a core would be lost in wasm.
- **No I/O stack in a core's dependencies.** `scripts/check-0.2.sh` fails first if `cargo
  tree` finds tokio, mio, socket2, hyper, reqwest, rumqttc, OpenSSL, native-tls, rustls,
  tracing or log under one of them. The `wasm32-unknown-unknown` builds after it catch what
  needs the OS; the `cargo tree` check also catches what compiles anywhere.
- **Behaviour both hosts must have is tested once, on both.** The runtime's is
  `rusthinq-runtime/tests/host-scenarios.json`, the bridge's
  `rusthinq-cloud/tests/bridge-scenarios.json` (bridging both ways, LG reconnects, disable and
  enable, unpair, logout, the appliance leaving), each run by the daemon's host
  (`rusthinq-app/tests/host_conformance.rs`, `bridge_conformance.rs`) and the wasm host
  (`js/conformance.test.mjs`, `js/lg-conformance.test.mjs`) against their own fake LG.

`link` is one module per concern: `link/mod.rs` (the API, the inputs and the flow driver),
`account_jobs.rs` (sign-in, renewal, logout and the credential store), `operations.rs` (the
operations and their flows) and `sessions.rs` (one cloud session per appliance).

## Firmware relay

An appliance downloads firmware over HTTPS from the host LG's command names. Its traffic comes
here, so a download the bridge answered itself would fail. `rusthinq_cloud::firmware::Hosts`
(moved from `rusthinq-bridge`) decides which TLS connections on the HTTPS port pass,
untouched, to LG's real server: hosts LG's commands named (learned before the command reaches
the appliance), and names whose local handshake failed, so the appliance's retry passes (0.1).
The host's own names and an appliance's own endpoints (its deploy, once Ready) are never
relayed. `Hosts::front_door` and `Hosts::handshake` are the front door's choices, so both
hosts make them the same way:

- the daemon: `rusthinq_server::tls` reads the ClientHello, `rusthinq_bridge::passthrough`
  asks the policy and pipes; `cloud_devices.rs` learns each LG command, the runtime's pump
  protects Ready deploys;
- wasm: the runtime holds a `Hosts` with the LG bridge (`lg_open`'s `local_names`), learns in
  `lg.rs` before a command goes to the broker and protects in the Ready hook;
  `lg_firmware_route` and `lg_firmware_handshake` answer `js/firmware.mjs`, which reads the
  ClientHello and pipes or hands the connection to the local TLS server.

Resolving LG's real address is the host's: the daemon uses DoH when configured; a Node host
passes `connect`. Where the network's DNS points LG's names at the host, the system resolver
would loop back.
