// Runs the app runtime (sessions, drivers, timers, storage) over the wasm broker.
//
//   const host = await RuntimeHost.open(engine, { load, save, onPublish, onEvent });
//   tls.createServer(options, (socket) => host.serve(socket)).listen(8883);
//   await host.command('device-id', 'power', 'true');
//   await host.stop();
//
// `load()` returns the bytes last saved, or null. `save(bytes)` must replace them atomically
// and resolve only once they are durable: nothing is admitted before the first save. The
// bytes name devices and models, so they must not be served publicly (on Homey, /userdata is).
//
// After a trap (`onTrap`) the instance is gone and every connection was dropped: open a new
// engine from the last saved bytes. `on_drop` did not run then, so mark the devices unavailable yourself.
//
// With `lg`, the LG bridge runs too (`cloud.mjs` answers what it asks of the host):
//
//   lg: { load, savePairings, saveCredentials }
//
// `load()` returns `{pairings, credentials}` as last saved (either may be null);
// `savePairings(bytes)` must replace them atomically and resolve once durable;
// `saveCredentials(credentials)` stores `{country, refresh}`, or deletes them for null, the
// same way: a sign-in is used only once its credentials are stored. Both hold LG account
// secrets and device keys: keep them private. Then `host.lg(command, fields)` manages it
// (`login {country}` → `{url}`, `complete {url}`, `refresh`, `logout`, `pair`, `adopt`,
// `enable`, `unpair`, as rusthinq-wasm's `lg_command`), `host.lgStatus()` reports it, and
// `onEvent` gets `lg_status`, `lg_account`, `lg_inventory` and `lg_log` events.
import crypto from 'node:crypto';
import { ApplianceBroker, systemClock } from './broker.mjs';
import { LgSockets, answer as lgAnswer } from './cloud.mjs';
import { RusthinqError } from './rusthinq-wasm.mjs';

const base64 = (bytes) => Buffer.from(bytes).toString('base64');

export class RuntimeHost {
  #engine;
  #options;
  #broker;
  #started = performance.now();
  #timer = null;
  #scheduled = null;
  #requests = new Map();
  #nextRequest = 0;
  #saving = Promise.resolve();
  #trapped = null;
  #stopping = null;
  #closed = false;
  #draining = false;
  #onStopped = null;
  #lgSockets;
  #lgSaving = Promise.resolve();

  /**
   * @param {import('./rusthinq-wasm.mjs').RusthinqWasm} engine configured and with its sources
   * @returns {Promise<RuntimeHost>} once the first generation block is saved
   */
  static async open(engine, options) {
    const host = new RuntimeHost(engine, options);
    const stored = await options.load();
    const opened = engine.call('runtime_open', {
      ...options.settings, unix_ms: Date.now(), state_b64: stored == null ? null : base64(stored),
    });
    const [{ store }] = opened.out;
    let error = null;
    try {
      await options.save(Buffer.from(store, 'base64'));
    } catch (failure) {
      error = String(failure?.message ?? failure);
    }
    // With an error this rejects, and nothing was admitted.
    host.#handle(host.#call('runtime_stored', { error }));
    if (options.lg) {
      const { pairings = null, credentials = null } = (await options.lg.load()) ?? {};
      host.#handle(host.#call('lg_open', {
        // A new client ID each start, as the daemon's.
        client_id: crypto.randomBytes(32).toString('hex'),
        pairings_b64: pairings == null ? null : base64(pairings),
        credentials,
        local_names: options.lg.localNames ?? [],
      }));
    }
    return host;
  }

  constructor(engine, options) {
    this.#engine = engine;
    this.#options = { onPublish: () => {}, onEvent: () => {}, onDiagnostic: () => {}, onTrap: () => {}, ...options };
    this.#broker = new ApplianceBroker(engine, {
      onEvent: () => this.#kick(),
      onEnd: () => { this.#kick(); this.#stopRuntime(); },
      onDiagnostic: (text) => this.#options.onDiagnostic(text),
      clock: this.#options.clock ?? systemClock,
      writeTimeoutMs: this.#options.writeTimeoutMs,
    });
    this.#lgSockets = new LgSockets(
      (conn, event) => this.#background(() => this.#handle(this.#call('lg_socket', { conn, ...event }))),
      { connect: this.#options.lg?.connect },
    );
    // Whichever op trapped, the broker's included.
    engine.onTrap((trap) => this.#trap(trap));
  }

  /** Take over an accepted (TLS) socket; null when admission failed. `protocol` as the broker's. */
  serve(socket, options) {
    return this.#broker.serve(socket, options);
  }

  /** What a ThinQ1 appliance told about itself over HTTPS (`https.mjs`'s `onMetadata`). Throws when it cannot be taken. */
  metadata(metadata) {
    if (this.#trapped) throw this.#trapped;
    if (this.#closed) throw new RusthinqError('stopped', 'stopped');
    const { device_id, model_name, device_type, model_id, sw_version } = metadata;
    this.#act(() => this.#handle(this.#call('runtime_metadata', { device_id, model_name, device_type, model_id, sw_version })));
  }

  /** A property write for a device's driver. Resolves once the call is admitted. */
  command(device, prop, value) {
    return this.#request('runtime_command', { device, prop, value: String(value) });
  }

  /** Prepare the device's driver again from the current sources. */
  reload(device) {
    return this.#request('runtime_reload', { device });
  }

  /** Forget a device. Resolves once the removal started; a `removed` event ends it. */
  forget(device) {
    return this.#request('runtime_forget', { device });
  }

  devices() {
    return this.#engine.call('runtime_devices').devices;
  }

  /** An LG bridge command (`lg_command`'s); resolves with its result. */
  lg(command, fields = {}) {
    return this.#request('lg_command', { ...fields, command });
  }

  /** `{account, devices}`: the LG account and each paired device's bridge. */
  lgStatus() {
    return this.#engine.call('lg_status');
  }

  /**
   * Where a TLS connection on the HTTPS port goes, from the bytes read so far:
   * `{incomplete}`, `{refuse}`, `{relay: host}` or `{local: name}` (`js/firmware.mjs`).
   */
  firmwareRoute(hello) {
    return this.#call('lg_firmware_route', { hello_b64: base64(hello) });
  }

  /** The relay limits the daemon keeps too: `{relays, timeout_ms}`. */
  firmwareLimits() {
    return this.#call('lg_firmware_limits', {});
  }

  /** A local handshake for `name` ended; a failure lets the appliance's retry through. */
  firmwareHandshake(name, ok) {
    return this.#call('lg_firmware_handshake', { name, ok });
  }

  sessions() {
    return this.#broker.sessions();
  }

  /** Close every connection, run `on_drop`, and resolve once everything is saved. */
  stop() {
    if (this.#trapped) return Promise.reject(this.#trapped);
    this.#stopping ??= new Promise((resolve, reject) => {
      this.#onStopped = { resolve, reject };
      this.#lgSockets.closeAll();
      this.#background(() => this.#broker.stop());
      this.#stopRuntime();
    });
    return this.#stopping;
  }

  /** Once every connection ended: a session that is still there would keep `on_drop` unsaid. */
  #stopRuntime() {
    if (!this.#onStopped || this.#draining || this.#broker.size > 0) return;
    this.#draining = true;
    this.#background(() => this.#handle(this.#call('runtime_stop')));
  }

  #call(op, fields = {}) {
    return this.#engine.call(op, {
      ...fields, mono_ms: Math.floor(performance.now() - this.#started), unix_ms: Date.now(),
    });
  }

  /** From a timer or a finished job: there is no caller to reject. */
  #background(run) {
    try {
      this.#act(run);
    } catch (error) {
      this.#options.onDiagnostic(`runtime: ${error?.message ?? error}`);
    }
  }

  /** Run the engine; a trap ends this host. */
  #act(run) {
    if (this.#trapped || this.#closed) return undefined;
    try {
      return run();
    } catch (error) {
      if (error instanceof RusthinqError) throw error;
      this.#trap(error);
      return undefined;
    }
  }

  #trap(error) {
    if (this.#trapped || this.#closed) return;
    this.#trapped = error;
    clearTimeout(this.#timer);
    clearImmediate(this.#scheduled);
    for (const { reject } of this.#requests.values()) reject(error);
    this.#requests.clear();
    this.#onStopped?.reject(error);
    this.#broker.abandon();
    this.#lgSockets.closeAll();
    this.#guard(() => this.#options.onTrap(error));
  }

  #request(op, fields) {
    if (this.#trapped) return Promise.reject(this.#trapped);
    if (this.#closed) return Promise.reject(new RusthinqError('stopped', 'stopped'));
    const request = ++this.#nextRequest;
    return new Promise((resolve, reject) => {
      this.#requests.set(request, { resolve, reject });
      try {
        this.#act(() => this.#handle(this.#call(op, { ...fields, request })));
      } catch (error) {
        this.#requests.delete(request);
        reject(error);
      }
    });
  }

  /** One step per turn of the event loop, so sockets are served between driver jobs. */
  #kick() {
    if (this.#scheduled || this.#trapped || this.#closed) return;
    this.#scheduled = setImmediate(() => {
      this.#scheduled = null;
      this.#background(() => this.#handle(this.#call('runtime_step')));
    });
  }

  #handle(reply) {
    for (const item of reply.out) this.#run(item);
    clearTimeout(this.#timer);
    if (reply.more) this.#kick();
    if (reply.next_deadline_ms != null) {
      const delay = Math.max(0, reply.next_deadline_ms - (performance.now() - this.#started));
      // setTimeout's own limit; an early step only looks again.
      this.#timer = setTimeout(() => this.#kick(), Math.min(Math.ceil(delay) + 1, 2 ** 31 - 1));
      this.#timer.unref?.();
    }
    if (reply.stopped && this.#onStopped) {
      this.#closed = true;
      clearTimeout(this.#timer);
      for (const { reject } of this.#requests.values()) reject(new RusthinqError('stopped', 'stopped'));
      this.#requests.clear();
      this.#saving.then(() => this.#onStopped.resolve());
    }
  }

  #run(item) {
    if (item.store !== undefined) {
      const bytes = Buffer.from(item.store, 'base64');
      this.#saving = this.#saving
        .then(() => this.#options.save(bytes))
        .then(() => null, (error) => String(error?.message ?? error ?? 'save failed'))
        .then((error) => this.#background(() => this.#handle(this.#call('runtime_stored', { error }))));
    } else if (item.send) {
      const { device, generation, payload, receipt } = item.send;
      this.#broker.send({ device, generation }, payload)
        .catch(() => 'failed')
        .then((delivery) => this.#background(() => this.#handle(this.#call('runtime_delivered', { receipt, delivery }))));
    } else if (item.close !== undefined) {
      this.#broker.destroy(item.close);
    } else if (item.publish) {
      this.#guard(() => this.#options.onPublish(item.publish));
    } else if (item.reply) {
      const waiting = this.#requests.get(item.reply.request);
      this.#requests.delete(item.reply.request);
      const { error, result } = item.reply;
      if (error) waiting?.reject(new RusthinqError(error.kind, error.message ?? error.kind));
      else waiting?.resolve(result);
    } else if (item.event) {
      this.#guard(() => this.#options.onEvent(item.event));
    } else if (item.poll !== undefined) {
      this.#broker.wake(item.poll);
    } else {
      this.#runLg(item);
    }
  }

  #runLg(item) {
    if (item.lg_effect) {
      const { id, ...effect } = item.lg_effect;
      lgAnswer(effect, { request: this.#options.lg?.request })
        .then((answer) => this.#background(() => this.#handle(this.#call('lg_answer', { id, answer }))))
        .catch((error) => this.#options.onDiagnostic(`LG effect failed: ${error?.message ?? error}`));
    } else if (item.lg_store) {
      const { id, b64 } = item.lg_store;
      const bytes = Buffer.from(b64, 'base64');
      this.#lgSaving = this.#lgSaving
        .then(() => this.#options.lg.savePairings(bytes))
        .then(() => null, (error) => String(error?.message ?? error ?? 'save failed'))
        .then((error) => this.#background(() => this.#handle(this.#call('lg_stored', { id, error }))));
    } else if (item.lg_credentials) {
      const { id, credentials } = item.lg_credentials;
      this.#lgSaving = this.#lgSaving
        .then(() => this.#options.lg.saveCredentials(credentials))
        .then(() => null, (error) => String(error?.message ?? error ?? 'save failed'))
        .then((error) => this.#background(() => this.#handle(this.#call('lg_credentials_stored', { id, error }))));
    } else if (item.lg_connect) {
      this.#lgSockets.open(item.lg_connect);
    } else if (item.lg_write) {
      this.#lgSockets.write(item.lg_write.conn, item.lg_write.b64);
    } else if (item.lg_close !== undefined) {
      this.#lgSockets.close(item.lg_close);
    }
  }

  /** A consumer's exception must not skip the items behind it. */
  #guard(run) {
    try {
      run();
    } catch (error) {
      this.#options.onDiagnostic(`consumer failed: ${error?.message ?? error}`);
    }
  }
}
