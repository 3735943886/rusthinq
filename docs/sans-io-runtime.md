# Sans-IO app runtime: design proposal

Status: **decisions settled; steps 1 to 5 implemented**. Based on `master` at `e362801` (driver engine
without tokio, `rusthinq-broker`, `rusthinq-wasm`). Follows
[the broker design](sans-io-broker.md), whose live appliance check is partly done
([steps](#steps)).

This proposal moves the decisions of `rusthinq-app`'s `Runtime` (`runtime.rs`,
`runtime/scripting.rs`, and the fencing half of `scripts.rs`) into a crate without tokio, a
clock or files. The daemon keeps its behaviour and its public `Runtime` / `Handle` API, and
becomes one host of that crate. `rusthinq-wasm` becomes another. No daemon feature is added.

## Contents

- [Why](#why)
- [What the runtime does today](#today)
- [Target shape](#target)
- [Semantics to preserve](#semantics)
- [The two hosts](#hosts)
- [Steps](#steps)
- [Testing](#testing)
- [Risks](#risks)
- [Out of scope](#later)
- [Decisions](#decisions)

<a id="why"></a>
## Why

The broker turns bytes into appliance events, and the driver engine turns one call into
outputs. Between them, `Runtime` decides which driver a device gets and when, what may call
it, which of its results still count, when timers fire, and when an appliance is offline.
That is about 2,700 lines (`runtime.rs` 1,818 and `runtime/scripting.rs` 840, with tests)
inside a `tokio::select!` loop. Any second host has to rewrite it, and its fencing is the
part that is hardest to get right twice.

Four parts it uses are already pure, so this is mostly moving glue:
`rusthinq-lifecycle::Model` (`Input` → `Outcome`, `now` injected),
`scheduling::Scheduler` (ordering, timers, clock injected), `preparation::Preparation`
(attempts, input buffering) and `scripting::Host` (synchronous execution).

The rule for what moves: **code the daemon itself runs**. Anything only another host needs
goes to `rusthinq-wasm` or to that host.

<a id="today"></a>
## What the runtime does today

| Concern | Where | Kind |
| --- | --- | --- |
| Session up / down, stale generation, capacity, removal in progress | `up`, `down`, `reconcile` | decision + **live registry reads** |
| Lifecycle actions: close superseded, persist, forget steps, removed | `input` | decision + async I/O |
| Model and metadata selection, staging | `stage_model`, `observe_metadata`, the `Ready` branch | decision + wall clock |
| One storage job in flight, deferred action, metadata batches, generation refill | `write_action`, `write_metadata`, `run_inner` | decision + blocking I/O |
| Driver preparation: admission (2 at a time), buffering, retry, staleness | `prepare_driver`, `buffer_driver`, the preparation branch | decision + blocking compile |
| Attach, invoke, reload, retire; fencing by binding, session and generation | `scripts::Owner`, `attach_request`, `reload_request` | decision + worker threads |
| Ordered completions, output dispatch, timers | `script_result`, `script_complete`, `fire_timers` | decision + clock |
| `on_drop` output held until the offline report | `retirement_outputs`, `device_offline`, `release_dropped` | decision |
| Management commands (send, inject, forget, attach, reload, invoke) | `run_inner`, `scripting.rs` | decision + oneshot replies |
| Bridge quiesce and deregistration, firmware endpoint protection | `forget`, `input`, the `Ready` branch | decision + cloud I/O |
| Read snapshots and event broadcast | `Shared`, `emit` | daemon API |
| Shutdown order and drains | `run_inner`, `stop_scripts`, `drain_script_results` | decision + async joins |

Two facts shape the design:

1. **The loop makes synchronous calls whose result steers the very next line.**
   `server.snapshot()`, `protocol()`, `send()` and `close()`, the sink's `try_publish` (an
   error stops the remaining outputs), and worker admission (`Busy`). None of them waits.
2. **Other threads read what the loop writes.** `Handle::publication_current` is called by the
   external MQTT task and checks `devices`, `script_states`, `retired_scripts` and
   `durable_devices`. Today each is updated *before* the publication that depends on it. If
   the publication overtook the update, a valid message would be judged stale and dropped.

<a id="target"></a>
## Target shape

A new crate, **`rusthinq-runtime`** (L6 core), depending on `rusthinq-broker`,
`rusthinq-lifecycle`, `rusthinq-protocol` and, behind its `scripting` feature,
`rusthinq-scripting` without `worker`. It carries the same `clippy.toml` bans and a
`wasm32-unknown-unknown` check. It must also build with `scripting` off, because the app does.

```rust
pub struct Runtime { /* Model, Scheduler<_, _, Duration>, Preparation, script bindings,
                        callbacks, held on_drop output, models, pending metadata,
                        state::Store, generation refill, in-flight jobs, stop phase */ }

/// Monotonic time on the host's clock, and the wall clock for `last_seen_unix`.
pub struct Now { pub mono: Duration, pub unix_secs: u64 }

impl Runtime {
    pub fn new(config: Config, store: state::Store, now: Now) -> Result<Self, Error>;
    pub fn input<H: Host>(&mut self, host: &mut H, input: Input, now: Now);
    pub fn next_deadline(&self) -> Option<Duration>;
    pub fn stopped(&self) -> bool;           // every stop phase is finished
    pub fn view(&self) -> View<'_>;          // devices, models, script states, ...
}
```

### Immediate calls: `Host`

```rust
pub trait Host {
    // Transport: reads the live registry, never a cached copy.
    fn sessions(&self) -> Vec<SessionId>;
    fn protocol(&self, id: &SessionId) -> Result<Protocol, Reject>;
    fn send(&mut self, id: &SessionId, payload: &[u8]) -> Result<Token, Reject>;
    /// Removes the session at once. Its `Down` is queued as a later input.
    fn close(&mut self, id: &SessionId);
    fn generation_budget(&self) -> (u64, u64);
    fn extend_generations(&mut self, floor: u64, ceiling: u64) -> Result<(), Reject>;

    // Output. Called in the order the runtime decides, bounded, never blocking.
    fn publish(&mut self, ctx: &Context, payload: String, retired: bool) -> Result<(), String>;
    fn emit(&mut self, event: Event);
    fn changed(&mut self, change: Change<'_>);   // devices, script state, models, durable, ...

    // Work that finishes later: the host returns it as an `Input`.
    fn start(&mut self, job: Job) -> Result<(), Refused>;
    fn request_stop(&mut self, binding: u64);    // raised when a session goes stale

    // Management requests, and bridge checks (defaults: no bridge).
    fn wanted(&self, request: Token) -> bool;    // the caller still waits
    fn resolve(&mut self, request: Token, reply: Reply);
    fn quiesce(&mut self, id: &str, incarnation: u64) -> Result<bool, String> { Ok(false) }
}
```

Contract: every method returns at once, performs no waiting I/O, and **must not call back into
`Runtime`**. `start` only queues the job. What a call produces (the `Down` of a `close`, say)
is queued by the host and fed as an input after the current one returns. The daemon's
broadcast channel already does this; the wasm host keeps a queue. A host that can run a job
synchronously still returns its result as a later `Input`, never from inside `start`.

### Deferred work: `Job` and `Input`

| `Job` | Comes back as `Input` | Daemon | wasm |
| --- | --- | --- | --- |
| `Store(bytes)` | `Stored(result)` | `spawn_blocking`, atomic file replace | bytes to the JS host, then its confirmation |
| `Prepare` / `PrepareReload` | `Prepared { .., Result<Compiled> }` | `spawn_blocking` | compile in Rust, one per step |
| `Attach { binding, Compiled }` | (accepted or refused by `start`) | spawn a `Worker` | create a `Host` |
| `Invoke { sequence, binding, function, input }` | `Invoked { sequence, Outcome }` | worker thread | run in Rust, one per step |
| `Reload { binding, Compiled }` | `Reloaded { .. }` | worker thread | run in Rust |
| `Retire { binding }` | `Retired { context, Option<Outcome> }` | join the worker | run `__drop`, drop the host |
| `CloseAndWait` / `Deregister` | `Step(lifecycle StepResult)` | async task | conn finished / not offered |

**Storage decisions are the core's** (`state::Store`): the next state, its bytes, stale-write
and capacity checks, the generation block, and what may follow a failed write. A host only
replaces bytes. The core holds the only copy of the state, and it changes when `Stored`
reports success.

**Job order.** `Invoke`, `Reload` and `Retire` of one binding run in the order they were
started; different bindings are independent. A host must also keep these rules of today's
worker:

- After `request_stop`, work that has not begun is not run: each queued call returns `Invoked`
  with `Stopped`, each queued reload `Reloaded` with `Stopped`. The call that is running
  finishes. `__drop` runs last and its output returns in `Retired`.
- Every started job returns exactly one input, also after a stop. A job refused by `start`
  returns none. An attach that only waits for a retirement is never started, so a refused
  `Compiled` is not needed again.
- A host error that ends a worker without `Retire` is reported as `WorkerLost { binding }`. The
  core then treats the device as having no script, as `Owner::generation` does today for a
  stopped worker.

Other inputs: `Transport(broker::Event)`, `Lost(count)`, `Metadata`, `Delivered { token }`,
`Tick`, `Management(request)`, `Cloud(notification)`, `Reconcile`, `Stop`, `TransportDown`.

`Compiled` passes through the core as a value. The core owns *which* script may run and whose
result counts (binding, session, generation, retirement, capacity). The host owns *running* it.
That splits `scripts::Owner`: its fencing moves, its workers stay.

### Work at the end of every input

Today some work runs at the top of each loop turn, whatever woke it. The core does it at the
end of every `input`, in this order: start eligible metadata writes; start reaping retired
bindings and retry a deferred attach; check for a low generation budget; advance the stop
phase. `Stored` first applies the durable state, then a deferred lifecycle action, so that the
action goes before a new metadata batch, as today.

### Input held during a reload

The core holds the input, not the host, so every host behaves the same. While a reload is in
flight (semantics 7) it accepts `Reloaded`, `Stop` and `TransportDown` at once and queues the
rest in arrival order:

- `Transport` events go to a queue of `event_capacity` entries and 1 MiB of payload. Beyond
  either, the queued events are dropped, `Lost(count)` is reported once, and the core
  reconciles against the live registry when the reload ends. This is the daemon's lagged
  broadcast today.
- Job results and deliveries are bounded by the limits of the jobs themselves and are kept.
- Management requests beyond `event_capacity` are resolved as `Busy`. `Tick` is not queued: the
  deadline is simply still due afterwards.

The daemon does not read its channels while a reload is in flight, so there the queues stay
empty and today's backpressure is unchanged.

### Why not a list of actions, as in the broker

The broker's actions include writes that take time and may fail, so it must stop between them.
Here nothing waits inside one input, but the results of immediate calls steer control flow
(fact 1) and effects must stay interleaved with state other threads read (fact 2). With a list,
the core would guess those results or stop after every output. With `Host`, each call happens
at the line where it happens today, so extraction is a move rather than a redesign. Tests use a
recording `Host` and compare its log, which is the same thing as an action list.

<a id="semantics"></a>
## Semantics to preserve

The core's tests pin each of these before the daemon switches.

1. **State before output.** `Change` precedes the `Event` and the publication that depend on it
   (fact 2). Device snapshot before `Event::Lifecycle`; script state and `ScriptExecuted`
   before outputs; `retired_scripts` before retired output.
2. **Reconcile against the live registry** before accepting a completion, attaching,
   reloading, retrying or running a management command. The registry may have replaced a
   session whose event has not arrived yet. `up` refuses a stale generation, a device being
   removed, and one over capacity, closing each session.
3. **Completions are released per device in admission order**, and a held completion still
   uses admission budget.
4. **A result counts only if** its binding, session and generation are all current. An output
   error stops that call's remaining outputs; a script error is reported after the outputs it
   did emit.
5. **Initialization first.** After attach or a configured reload, `__init` is admitted before
   any other input, and then the buffered data, in order. If it cannot be admitted, buffered
   data is still attempted, as today.
6. **Preparation limits:** two in flight, reloads included; one attempt per session and model;
   a failed attempt drops buffered input until retried; 16 packets per device, 64 KiB per
   packet, 1 MiB in total. After each completed preparation every device is tried again.
   While a retirement is pending, completed preparations wait.
7. **Reload holds back every other input until it finishes.** Today `reload_request` awaits
   inside the loop, so nothing else runs, and it re-checks stop and currency afterwards.
   `ctx` state kept means timers are rebound to the new generation; otherwise they are dropped.
   If `__init` cannot be admitted after a configured reload, the request fails although the
   new generation is in place.
8. **Timers:** 64 names per device, fired only for an online device whose session and
   generation match. Lifecycle `Tick` runs before due timers.
9. **`on_drop`:** may publish, may not send or set a timer. Its output waits for the offline
   report and is discarded if a successor session, forget or re-pairing comes first. On
   shutdown it is published immediately.
10. **One storage job at a time**, with at most one deferred lifecycle action. Metadata is
    written only for a device whose ledger entry is durable. Generation refill below
    `low_water`, disabled after a failure. After a failed write it is unknown whether the old or
    the new bytes are stored: every later write is refused until the host reopens the store
    from what is stored, and no generation of a block whose write failed is ever issued.
11. **Forget:** bridge conflict and pending-pairing checks, quiesce, close, deregister, persist.
    The captured registration stays the same across retries.
12. **Priority when several things are ready.** The `biased` select order is fixed today:
    retirements, reload preparation, preparation, deliveries, results, cloud, script commands,
    cleanup, stop, attach, storage, closes, commands, metadata, admissions, transport, deadline.
    The daemon's pump keeps it. The core does not depend on it, and tests shuffle it.
13. **Stop phases:** reconcile; wait for storage and closes; join preparations; retire all
    scripts and publish held output; cancel management requests; drain results without
    dispatching them; flush metadata; final cleanup state. A stop seen during a reload
    resolves that reload as `Stopped`.
14. **Worker admission:** 16 queued or unconsumed calls per device, `Busy` beyond that. A fault
    keeps the generation, so a faulted driver can still be reloaded.

Two changes are possible and must be measured rather than assumed away:

- **Admission release.** A worker slot is freed today when the task awaiting the result drops
  it, slightly before the loop sees the result. If the core counted slots, they would be freed
  slightly later. The daemon therefore keeps the worker's own semaphore and reports `Busy`
  from `start`; the core does not count.
- **Generation visibility.** `Owner::generation` reads the worker's status, which moves as the
  worker finishes a reload. The core learns it from `Reloaded`. Point 7 hides the difference,
  because no other input runs in between. It must be rechecked if point 7 is ever relaxed.

<a id="hosts"></a>
## The two hosts

### Daemon

`rusthinq-app` keeps `Runtime` and `Handle`, `Shared`, `Storage`, the workers, the bridge
adapters, retained cleanup, external MQTT, management and the driver watcher. Its `Runtime`
becomes the `select!` loop plus `impl Host`, which writes `Shared` at the points it is written
today. `tokio::time::Instant` becomes a `Duration` since the existing `epoch`
(`impl Deadline for Duration`), so paused-clock tests keep working. Reads of `Shared` from
other threads keep their locks. Firmware protection and the cloud deploy cache stay in the
pump, around the `Ready` input.

### wasm

`rusthinq-wasm` implements `Host` in Rust over its own `Registry` and connections, so the
module still imports nothing:

- **Broker events go straight to the runtime** when a connection's batch is produced, not
  through JS and back.
- **`send`** checks the registry, reserves a place (`outbound_capacity`, as the daemon's
  channel does) and queues a command for that connection. JS keeps its per-connection chain
  and one-batch-at-a-time rule. The delivery returns as `Delivered`.
- **`publish`** appends to an output queue that each reply carries: the driver's
  `{topic, payload, retain}`, uninterpreted. IL meaning, retained values and entity cleanup
  belong to the consumer, as they do in rusthinq-homeassistant (`retained.py`).
- **Jobs run one per `runtime_step` call**, so JS can yield to its sockets between drivers.
  Rhai's operation limit bounds a call but not its wall time.
- **`__command`**: an op takes `device`, `prop`, `value`, captures the current session and
  generation, and invokes it, as `mqtt_commands.rs` does.

New ops, roughly: `runtime_open { state, config }`, `runtime_step`, `runtime_stored`,
`runtime_tick`, `runtime_command`, `runtime_forget`, `runtime_stop`. Existing engine and broker
ops stay for tests and tools. Whether that needs ABI 2 is settled in step 5.

**Start order matters.** Generations must never repeat across restarts. The host loads the
stored state, the runtime reserves a generation block, the host confirms it is durable, and
only then is the registry created and listening allowed. Today the wasm broker defaults to
floor 0, which is safe only for tests.

**Storage** is one opaque byte string in the daemon's checkpoint format (version 2). The host
must replace it atomically, confirm only once it is durable, and report a failure or a lost
confirmation as failed. The instance then writes nothing more; the host opens a new one from
what is stored. It holds device ids and models: the host must not put it
where it is served publicly. On Homey, `/userdata` is.

**A trap loses the instance:** every connection, `ctx` state and timer. The host opens a new
instance from the last confirmed state, reserves a new block and lets appliances reconnect.
`on_drop` does not run, so the host must mark devices unavailable itself.

ThinQ1 and the LG bridge are not offered by this wasm host yet.

<a id="steps"></a>
## Steps

**Gate: step 4 waits for the live appliance check of the broker's step 3.** Otherwise a fault
found on a real appliance could belong to either change. Steps 1 to 3 may go first: the old
loop keeps running, and steps 1 and 2 only move code.

Live check so far (2026-12-02, master `e362801` on a production install): 14 ThinQ2
appliances came back after a restart, with their bridges, and commands worked. Open: timesync,
reconnects within and beyond grace, a longer run, fresh provisioning, and one unexplained
`Malformed` close before a session was ready (the appliance then reconnected).

Each step leaves the daemon working, with
`check-0.2.sh` passing, as one reviewable change.

1. **Types and storage decisions** (done). The crate, with `Context`, `DeviceMetadata`, `State`,
   `GenerationBlock` and `state::Store`: everything `Storage` decided, in two phases (a write,
   then its result). `Storage` is now the file host of it. ThinQ1 `Metadata` moved to
   `rusthinq-broker`, since the server produces it. The old paths re-export them.
   `impl Deadline for Duration`. No behaviour change.
2. **Script fencing** (done). `bindings::Bindings` decides binding, session, generation,
   retirement and capacity; `scripts::Owner` keeps the workers and shows it their live status
   before each decision, so the generation is still read where it was. Pure tests for
   semantics 4 and the attach, retire and stop rules of 14. The queue limit stays the worker's.
3. **Core beside the old loop** (done). `runtime::Runtime` + `Host`, with recording-host tests
   for [semantics](#semantics) 1 to 11, 13 and 14, and random completion order. `Event` and
   `Callbacks` moved to the crate; the old paths re-export them. The old loop still runs.
   Instead of replaying recorded input, the app's integration tests ran on both loops until
   step 4.

   Differences from the old loop, kept: a failed join at stop drops
   only that script's `on_drop` output, where the old loop dropped all of it; and with a
   ThinQ2-only transport the protocol of a bound device is read from the registry, where the
   old loop assumed ThinQ2.
4. **Switch the daemon** (done, in one change: a mixed state between lifecycle and scripts
   would have kept both loops alive longer). `rusthinq-app`'s `Runtime` assembles the host and
   its handles, `runtime/pump.rs` runs the core, and the old loop is gone. `scripts::Owner` is
   the worker budget only. **Not to be released before the rest of the live check:** `on_drop`
   and reconnects around grace, forget and re-pair, fresh provisioning, a longer run. Done
   live on the core: restart, commands, driver reload.
5. **wasm host** (done; not tried on a real appliance or on Homey). `rusthinq-wasm` implements
   `Host` over its broker and sources (`src/runtime.rs`), and `js/runtime.mjs` runs it over
   Node sockets. The pump stays in this repository, next to the ABI it drives. ABI 1 still:
   ops were only added. Where it differs from the plan above:
   - Broker events are queued in the module and taken by the next `runtime_step`, so the core
     never runs inside a connection's batch. `runtime_tick` is part of `runtime_step`.
   - `runtime_delivered` returns a delivery; `runtime_reload` also retries a failed
     preparation; `runtime_devices` lists what the host may show.
   - `stop` waits for every connection to end first, as the daemon does. Otherwise the
     sessions still count and `on_drop` output is discarded.

   Measured in Node 22 on an arm64 server, with rusthinq-scripts: preparing a driver takes a
   median of 13 ms and at most 145 ms (the first one, cold), `__init` a median of 2 ms and at
   most 66 ms. Wasm memory is 3.6 MB with all 103 sources, 6.6 MB with 11 drivers prepared and
   47.5 MB with all 103. Not measured: a Homey Pro. A 66 ms call holds Node's event loop that
   long; Rhai's operation limit is the only bound.

Step 5 gives a provisioned ThinQ2 appliance a full path from its MQTT socket to IL.
Provisioning a new one still needs HTTPS ([out of scope](#later)). Reconnecting
does not seem to need it. Measured on a server (2026-12-02): after a daemon restart, 14
appliances opened 14 connections to the MQTT port and none to the HTTPS port; one appliance
(AIR_910604_WW) did the same after a power cycle. So HTTPS need not come before step 5. The
capture ran on the server, so it does not rule out a `/route` request that went to LG without
being redirected, and the other models were not power cycled.

<a id="testing"></a>
## Testing

- **Recording host:** table-driven inputs → ordered log of calls, with `now` advanced by hand.
  Includes `send` / `publish` / `start` failing at each position.
- **Order fuzzing:** the same inputs with job completions in random order, checking invariants:
  no output from a stale binding, per-device order, one storage job, every request resolved
  exactly once.
- **Existing tests unchanged:** the app's `runtime*` integration tests (54 today, of which
  `runtime_mqtt` 14 and `runtime_scripts` 13), plus the management, driver watch, external
  MQTT and cloud tests.
- **wasm parity:** the same recorded session natively and in Node, comparing publications and
  frames, over every driver when a scripts checkout is given.

<a id="risks"></a>
## Risks

| Risk | Answer |
| --- | --- |
| Subtle ordering changes that tests do not see | Synchronous `Host` keeps today's call points; the app tests on both loops; live check |
| A host breaks the contract (blocks, re-enters) | `&mut self` stops direct re-entry; document the rest; wasm jobs only queue |
| A driver stalls Node's event loop | One job per step, measurements in step 5; a worker thread is the fallback |
| `Host` grows into a second API to keep stable | It is internal to the workspace; only the JSON ABI is versioned |
| More code to maintain if no second host ships | Steps 1–4 stand alone as pure, testable runtime logic; step 5 is separate |

<a id="later"></a>
## Out of scope

- **HTTPS provisioning and ThinQ1** (`https.rs`, `provisioning.rs`, `thinq1_http.rs`, the
  ThinQ1 `run` loop), and certificate minting: later steps of the same kind. A host needs
  provisioning before it can adopt a new appliance.
- LG account, cloud bridge and firmware relay: moving to `rusthinq-cloud`, see
  `docs/sans-io-bridge.md`.
- External MQTT, retained inventory, management API, driver file watching: they stay in the
  daemon.
- IL interpretation and any platform mapping: the consumer's.
- Relaxing semantics 7 (reload holds back everything) to one device. Worth doing, but as its
  own behaviour change.

<a id="decisions"></a>
## Decisions

Settled 2026-12-02.

| Question | Decision |
| --- | --- |
| Where does it live? | New `rusthinq-runtime`, so tokio stays out of the dependency graph |
| Actions or a `Host` trait? | `Host` for immediate calls, `Job` / `Input` for work that finishes later |
| Who runs drivers? | The host. The core never owns a `scripting::Host` or a thread |
| Reload semantics | Keep today's global hold; relax later |
| Retained IL state | Stays outside the core: external MQTT in the daemon, the consumer elsewhere |
| Storage | The core decides what is written; a host replaces bytes. One format: the daemon's checkpoint |
| Input during a reload | Held by the core, bounded, overflow is `Lost` and a reconcile |
| When to start | Steps 1–3 now; step 4 only after the live broker check |
