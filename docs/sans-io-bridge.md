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
| LG cloud session | `rusthinq-bridge/session.rs` | ThinQ2 MQTT client to LG and ThinQ1 RTI session, per bridged appliance | **Step 1 (done here)** |
| LG HTTP API | `rusthinq-bridge/cloud.rs` (1,800 lines) | gateway, sign-in URL, token exchange and refresh, device list, removal, certificate OTP, pairing, notification subscription | Step 2 |
| Pairing material | `rusthinq-bridge/pairing.rs` | the OTP-encrypted certificate request, the stored material's checks | Step 2 (crypto stays with the host) |
| Account | `rusthinq-bridge/account.rs` | login state, token renewal timer, inventory | Step 3 |
| Bridge supervision | `rusthinq-app/cloud_devices.rs` (1,100 lines) | which appliance is bridged, reconnect backoff 1–60 s, owner and stale checks, pairing checkpoints | Step 4 |
| Bridge registry | `rusthinq-bridge/devices.rs` | registration, bind and unbind to the appliance session, downlink routing | Step 4 |
| Account notifications | `rusthinq-bridge/notifications.rs` | read-only MQTT subscription to account events | Step 5 |
| Firmware relay | `rusthinq-bridge/passthrough.rs`, `firmware.rs` | HTTPS relay of firmware downloads; `firmware.rs` policy is already pure | `firmware.rs` moves as is; the relay stays a host job |
| DNS | `rusthinq-bridge/resolver.rs` | DoH or plain DNS for LG hosts (0.1 `[bridge] dns`) | Host: a wasm host uses the platform's resolver. The wire encoding can move if a host needs it |
| Outbound TLS | `rusthinq-bridge/transport.rs` | client certificate TLS to LG, ThinQ1 TLS profile | Host |
| External MQTT, retained cleanup, MQTT commands | `rusthinq-app/external_mqtt.rs`, `cleanup_mqtt.rs`, `retained_cleanup.rs`, `mqtt_commands.rs` | publishing to the user's broker | Daemon only: a consumer adapter, not core |
| Management API, dashboard, backup | `rusthinq-app/management.rs`, `api.rs`, `backup.rs` | HTTP for HA, rusthinqctl and the dashboard | Daemon only |
| Driver file watching | `rusthinq-app/driver_watch.rs` | reload on file change | Daemon only; a wasm host passes driver source |
| Persistence formats | `pairing_storage.rs`, `cloud_account.rs`, `lifecycle_storage.rs` | file formats of pairings, account, devices | The device ledger is already the runtime's. Pairing and account records move with steps 3–4 so a wasm host can store them |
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

Each step keeps the daemon's behaviour: its existing tests pass unchanged, and the core gets its
own tests on a clock the test holds.

## Step 1 notes

- Found while moving: a retained LG publish is refused by the MQTT decoder before the session's
  own "retained" check, so that refusal reason is never logged; the session still ends. Unchanged.
- `openssl::sha::sha256` of a downlink (duplicate detection) became `sha2`; same digest.
- `rusthinq-cloud` builds for `wasm32-unknown-unknown` and `wasm32-wasip1` (`scripts/check-0.2.sh`).
