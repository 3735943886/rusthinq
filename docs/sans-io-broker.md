# Sans-IO appliance broker: design proposal

Status: **steps 1 to 4 done and on master** (PRs #133 to #135); the live appliance check is
partly done, see [the runtime design](sans-io-runtime.md#steps).

This proposal moves the decisions of the ThinQ2 appliance MQTT service
(`rusthinq-server/src/mqtt.rs`) and of the shared session registry (`State`, `Guard` in
`rusthinq-server/src/lib.rs`) into a crate without tokio, openssl or a clock. The daemon keeps
its behaviour. It becomes a thin tokio pump around that core. A second host, such as a Homey
app running the core as WebAssembly behind Node sockets, can then serve appliances without
reimplementing the broker.

## Contents

- [Why](#why)
- [What the connection loop does today](#today)
- [Target shape](#target)
- [Semantics to preserve](#semantics)
- [Steps](#steps)
- [Testing](#testing)
- [Out of scope, and what comes after](#later)
- [Open questions](#open)

<a id="why"></a>
## Why

`connection()` mixes three things in one `tokio::select!` loop: socket I/O (packet reads,
frame writes with timeouts and flush), time (idle deadline, the `newProvisioning` follow-up)
and decisions (MQTT session rules, provisioning, routing, diagnostics). The decisions cannot
run without tokio, and they cannot be tested without sockets and real time.

Part of it is already sans-IO. In `rusthinq-protocol`, `mqtt::{length, decode, frame,
publish}` and `thinq2::Session` (`Input` → `Outcome { actions, error, closed }`, with an
injected `now: Duration`) are pure. What is left is the connection logic between them and
the registry that several connections share.

<a id="today"></a>
## What the connection loop does today

Per connection (`mqtt.rs`, `connection()`):

| Concern | Today | Kind |
| --- | --- | --- |
| Framing | `read_packet` reads byte by byte through `mqtt::length`, then `read_exact` | I/O + decision (Eof vs Truncated, size bound) |
| CONNECT | first packet only; CONNACK; keeps client id and Will; idle = max(configured, 300 s grace, 1.5 × keep-alive) | decision |
| SUBSCRIBE / UNSUBSCRIBE | at most 16 filters; SUBACK grants QoS 0; diagnostics `Subscribed` | decision |
| PUBLISH QoS 0/1, QoS 2 + PUBREL | payload bound; QoS 2 store (conflict, capacity); feed `thinq2::Session`; PUBACK / PUBREC / PUBCOMP | decision |
| `thinq2` actions | `Provision` (re-identify, completeProvisioning, arm newProvisioning), `Ready`, `Send`, `TimeSyncRequested`, `Data`, `CloudBound` | decision + registry + clock |
| Downlink commands | `Handle::send` → per-entry `mpsc` → topic filter check → write → `Delivery` | I/O + decision |
| Bridge commands | `Handle::cloud` / `bridge_state` → `mpsc` → `thinq2::Session` → writes | I/O + decision |
| Timers | idle deadline; newProvisioning 4 s after an answered preDeploy | time |
| Diagnostics | `Connected`, `Subscribed`, first-of-kind `PublishIgnored` / `DownlinkRefused`, `Closed` | decision |
| Close | Will event unless clean or `Closed`; `Closed` diagnostic; registry removal + `Down`; queued commands fail | decision + registry + I/O |
| Writes | `write_frame`: write, then flush, under a write timeout, aborted by stop or close; reports bytes written | I/O |

Shared by every connection, ThinQ1 included (`lib.rs`): generation allocation within
`[floor, ceiling]`, the `active` generation set, `entries` (device → current session,
ready flag, per-entry command channels and close signal), `identified` (newest generation
per device, pruned below the oldest active one), `stopped`, the event and diagnostic
broadcasts, and `completions` for `close_and_wait`.

<a id="target"></a>
## Target shape

A new crate, **`rusthinq-broker`** (L3 core). It has no tokio, openssl, chrono or
filesystem, and is held to them by a `clippy.toml` like `rusthinq-scripting`'s and by a
`wasm32-unknown-unknown` check. It depends on `rusthinq-protocol`. `rusthinq-server` keeps
TLS, HTTPS, ThinQ1 HTTP and the tokio pumps, and depends on it.

### Registry

```rust
pub struct Registry<H> { /* State without Mutex, channels or broadcasts */ }

impl<H> Registry<H> {
    pub fn admit(&mut self) -> Result<u64, Reject>;               // generation, joins `active`
    pub fn is_current(&self, conn: &Conn) -> bool;                // Guard::current
    pub fn identify(&mut self, conn: &mut Conn, device: &str, handle: H)
        -> Result<Vec<Effect<H>>, Disconnect>;                     // re-identification, replacement
    pub fn ready(&mut self, conn: &Conn) -> Result<Vec<Effect<H>>, Disconnect>;
    pub fn route(&self, id: &SessionId) -> Result<(&H, Protocol), Reject>;  // Handle::send lookup
    pub fn finish(&mut self, conn: &Conn, reason: Disconnect) -> Vec<Effect<H>>; // Guard::drop
    pub fn stop(&mut self) -> Vec<Effect<H>>;
}

pub enum Effect<H> {
    Event(Event),                                   // broadcast
    Diagnostic(MqttDiagnostic),
    Close(H),                                       // a replaced session's close signal
    GenerationChanged { from: u64, to: u64 },       // remap completions, notify admissions
}
```

`H` is the host's handle to a live connection. For the daemon it holds today's `commands` and
`bridge` senders and the `close` watch. For a Node host it is a connection id. The daemon keeps
the registry in its `Mutex` and applies the effects (broadcast sends, `close.send_replace`,
completion remapping) while holding the lock, exactly where it does today.

### Connection

```rust
pub struct Connection { /* thinq2::Session, filters, QoS 2 store, read buffer, timers,
                           client id, Will, diagnostics dedup, ... */ }

pub enum Input<'a> {
    Eof,                              // peer closed the read side
    Command { payload: &'a [u8], receipt: Receipt },        // Handle::send, already validated
    Bridge  { generation: u64, payload: Option<&'a [u8]>, active: bool, receipt: Receipt },
    Tick,                             // a deadline from `next_deadline` passed
}

impl Connection {
    pub fn feed(&mut self, bytes: &[u8]) -> Result<(), Disconnect>;   // buffer only
    pub fn next_packet<H>(&mut self, registry: &mut Registry<H>, handle: &H,
                          now: Duration, clock: &dyn Clock) -> Option<Vec<Action>>;
    pub fn handle<H>(&mut self, registry: &mut Registry<H>, handle: &H,
                     input: Input<'_>, now: Duration, clock: &dyn Clock) -> Vec<Action>;
    pub fn next_deadline(&self) -> Option<Duration>;
    pub fn finish<H>(&mut self, registry: &mut Registry<H>, reason: Disconnect) -> Vec<Action>;
}

pub enum Action {
    /// Write the whole frame, flushed. `sent` is published after the write if the session is
    /// still current; `receipt` resolves Sent, or Failed / Unknown by bytes written.
    Write { frame: Vec<u8>, sent: Option<Event>, receipt: Option<Receipt> },
    Resolve(Receipt, Delivery),       // a command refused before any write
    Event(Event),
    Diagnostic(MqttDiagnostic),
    Registry(Effect<…>),
    Close(Disconnect),                // stop reading; the host then calls `finish`
}
```

`now` is a monotonic duration on the host's clock, the way `thinq2::Session` already takes it.
`Clock` is today's trait (`Sample { mid, calendar }`). It is pure and injected, and is read
only for completeProvisioning and resp_timesync.

### The daemon's pump

`mqtt.rs` keeps `Broker`, `Handle` and their public API. `connection()` becomes:

```
loop select {
  stop / close            → finish(Closed)
  sleep_until(next_deadline) → handle(Tick)
  reader.read(buf)        → feed(bytes), then next_packet until None; or handle(Eof)
  commands / bridge rx    → handle(Command / Bridge)
}
for action in actions, in order:
  Write    → write_frame (unchanged: timeout, flush, stop/close abort); on error resolve the
             receipt by bytes written, stop executing actions, finish(reason)
  Event    → broadcast;  Diagnostic → diagnostics;  Registry → apply under the lock
  Close    → finish(reason)
```

Reads no longer go byte by byte. The core frames from any split, which also removes the
`read_u8` loop.

<a id="semantics"></a>
## Semantics to preserve

These come from reading `connection()`. The core's tests must pin each of them before the pump
switches over.

1. **Order.** Replies (CONNACK, SUBACK, PUBACK, PUBREC, PUBCOMP) are written before the actions
   of the packet that caused them. The completeProvisioning write comes before
   `ProvisionResult { sent: true }` and the actions that follow it. The action list keeps this
   order, and the pump executes it in order.
2. **A failed write ends the connection.** Today a write error breaks the loop and nothing after
   it runs. The pump stops at the first failed `Write` and calls `finish(reason)`. The core
   models every write as succeeding. That is safe because nothing after a failed write is
   observable. `ProvisionResult { sent: false }` before closing has no effect once the
   connection is gone.
3. **Event::Sent only after the bytes are written and flushed**, and only if the session is
   still current (`Guard::publish`). It rides on `Write::sent`, and the pump checks
   `is_current` after the write.
4. **Delivery receipts:** Sent after a full write, Failed if nothing was written, Unknown if it
   was partial (`write_frame`'s `written`). A command refused before writing is Failed and
   produces a first-of-kind `DownlinkRefused` diagnostic.
5. **Staleness between steps.** Today `guard.current()` is checked at the top of the loop and
   before each action, across awaits. In the core, registry changes happen inside `handle`
   under the lock. A replacing connection sends `Close(handle)` for the old one. The pump's
   `write_frame` already aborts on that close signal, so writes queued for a replaced session
   do not reach the device.
6. **Idle deadline.** It is checked before and after a packet is read, and reset after each
   packet. Before CONNECT it is `idle_timeout`; after, `mqtt_idle_timeout(keep_alive, …)`.
7. **newProvisioning.** It fires 4 s after an answered preDeploy. A repeated preDeploy re-arms
   it and a deploy cancels it. It is skipped silently if the topic is not subscribed, and it
   publishes `Event::Sent`.
8. **Re-identification** (a second Provision on one connection): a new generation within the
   ceiling, `active` moved to it, completions remapped, `Down` for the old ready entry, queued
   commands of the old incarnation failed, the bridge detached with a `BridgeChanged` event.
   The order of these is observable through events.
9. **Close sequence:** the Will only if the disconnect was not clean and the reason is not
   `Closed`, and only if the session is still current or never identified. Then the `Closed`
   diagnostic. Then registry removal with `Down` if it was ready, and `identified` pruning.
   Then the queued and bridge commands fail.
10. **Bounds:** `maximum = max_payload + 4096` for frames, 16 filters, a QoS 2 store of
    `outbound_capacity`, device ids of at most 256 bytes, and diagnostics dedup of 16 kinds
    each.

<a id="steps"></a>
## Steps

Done, on master: step 1 `b2cbb37`, step 2 `f78ced9`, step 3 `feaacee`, step 4
`06b0354`. Still open: the live appliance check of step 3.

Each step leaves the daemon working and the full `check-0.2.sh` passing.

1. **Registry.** Move `State` and `Guard`'s logic into `rusthinq-broker::Registry<H>`.
   `rusthinq-server` keeps `Shared` (`Mutex<Registry<EntryHandle>>`, the broadcasts and
   completions) and applies `Effect`s. ThinQ1's `run` and the MQTT `connection()` call the
   registry instead of touching `State`. No behaviour change. Pure tests for admission,
   replacement, staleness, pruning and the generation ceiling.
2. **Connection core, beside the old loop.** Add `Connection` with framing, the packet rules,
   the `thinq2` action handling, timers, diagnostics and the close sequence, along with pure
   tests for every point in [semantics](#semantics). The old `connection()` still runs.
3. **Switch the pump.** `connection()` becomes the pump above. The server's MQTT tests (19)
   and the app's `runtime_mqtt` tests (14) must pass unchanged. Then a live appliance check:
   provisioning a fresh appliance (preDeploy → newProvisioning → deploy), reconnecting,
   commands, timesync, and the cloud bridge if available.
4. **Expose it to wasm.** New `rusthinq-wasm` ops (still ABI 1: ops were only added), such as
   `conn_open`, `conn_bytes`,
   `conn_eof`, `conn_tick` and `conn_close`, returning the actions as JSON, plus a JS pump
   over Node `net`/`tls` sockets in the loader. The parity test gains recorded appliance
   sessions.

ThinQ1 follows the same pattern: `Thinq1Connection` (`thinq1.rs`) wraps `thinq1::Session`
with the same `Action` rules; `rusthinq-server`'s `run` and the wasm broker both drive it.

<a id="testing"></a>
## Testing

- **Pure core tests**, table-driven: bytes in (any split) → actions out, with `now` and a fixed
  `Clock`. Timers are tested by advancing `now`, without sleeping.
- **Existing integration tests are the regression net**: `rusthinq-server/tests/mqtt.rs` (19)
  and `rusthinq-app/tests/runtime_mqtt.rs` (14), unchanged across step 3.
- **Replay.** `rusthinqctl capture` records application payloads (rx/tx JSONL), not MQTT
  frames, and `rusthinqctl replay` injects rx packets through the management API (see
  [tools and migration](0.2-tools-migration.md#tools-migration-capture-ingress-replay)).
  Neither drives a connection. A new test harness wraps captured rx payloads in a
  CONNECT / SUBSCRIBE / PUBLISH session and drives it through the core and through the
  daemon. Both must produce the same writes and events.
- **wasm parity** (step 4): the same sessions through `rusthinq-wasm` and natively, as the
  scripting parity test does today.

<a id="later"></a>
## Out of scope, and what comes after

- **TLS stays in the host.** ThinQ1 needs TLS 1.0, CBC suites and `SECLEVEL=0`, which rustls
  does not offer, and Node's OpenSSL does. The SNI front door and certificate minting
  (`tls.rs`, `certificates.rs`) are separate steps.
- **HTTPS provisioning and ThinQ1 HTTP**: their answers are `rusthinq_protocol::provisioning`
  and `rusthinq_protocol::thinq1_http`; reading bodies, limits and signing stay in each host.
- **The runtime glue in `rusthinq-app`** connects broker events, the driver engine, timers,
  lifecycle, retained IL publishing and the bridge (`runtime.rs`, `runtime/scripting.rs`). A
  second host would otherwise have to rewrite it, and that would undo the point of this work.
  Once the broker core exists it is the largest remaining piece, and it needs its own design.
- The LG cloud bridge (`rusthinq-bridge`: account, pairing, the cloud MQTT client) is outbound
  and openssl-based. It is optional for a Homey host.

<a id="open"></a>
## Decisions

These were open questions in the first draft.

- **Crate boundary: a new `rusthinq-broker`.** tokio and openssl stay out of its dependency
  graph without feature juggling, the same shape as `rusthinq-protocol` and
  `rusthinq-scripting`.
- **Read backpressure.** The pump reads at most `read_chunk` bytes at a time. The core
  refuses to buffer more than one frame's `maximum` beyond what it has framed.
- **Receipts are opaque `u64` tokens.** The host maps them to its `oneshot` senders, so the
  core holds no host types.
- **One packet at a time.** `feed(bytes)` only buffers. `next_packet(...)` frames and handles
  at most one packet and returns its actions. The pump executes them before asking for the
  next packet. Handling a whole buffer at once would let a later packet change the registry
  (a re-identification, say) before an earlier packet's writes had succeeded. Today that
  later packet would not even have been read.
