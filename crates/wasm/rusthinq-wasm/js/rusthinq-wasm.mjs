// Loader for rusthinq_wasm.wasm (wasm32-unknown-unknown). No dependencies; Node 18+ or a browser.
// The ABI is documented in crates/wasm/rusthinq-wasm/src/lib.rs; types are in rusthinq-wasm.d.mts.

/** A request the engine answered with `{error}`. The instance stays usable. */
export class RusthinqError extends Error {
  constructor(kind, message) {
    super(`${kind}: ${message}`);
    this.name = 'RusthinqError';
    this.kind = kind;
  }
}

/** The module trapped (a Rust panic). Discard the instance and prepare devices again. */
export class RusthinqTrap extends Error {
  constructor(cause, panic) {
    super(panic ? `rusthinq-wasm trapped: ${panic}` : `rusthinq-wasm trapped: ${cause.message}`);
    this.name = 'RusthinqTrap';
    this.cause = cause;
    this.panic = panic;
  }
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export class RusthinqWasm {
  #exports;
  #trapped = null;
  #trapListeners = [];

  /** @param {BufferSource | WebAssembly.Module} wasm */
  static async load(wasm) {
    const module = wasm instanceof WebAssembly.Module ? wasm : await WebAssembly.compile(wasm);
    const instance = await WebAssembly.instantiate(module, {});
    return new RusthinqWasm(instance);
  }

  constructor(instance) {
    this.#exports = instance.exports;
  }

  #take(packed) {
    const ptr = Number(BigInt.asUintN(64, packed) >> 32n);
    const len = Number(BigInt.asUintN(64, packed) & 0xffffffffn);
    const text = decoder.decode(new Uint8Array(this.#exports.memory.buffer, ptr, len));
    this.#exports.rq_free(ptr, len);
    return text;
  }

  /** Send one raw request object; returns the response object, `{error}` included. */
  request(request) {
    if (this.#trapped) throw this.#trapped;
    const bytes = encoder.encode(JSON.stringify(request));
    const e = this.#exports;
    const ptr = e.rq_alloc(bytes.length);
    try {
      new Uint8Array(e.memory.buffer, ptr, bytes.length).set(bytes);
      return JSON.parse(this.#take(e.rq_call(ptr, bytes.length)));
    } catch (error) {
      if (!(error instanceof WebAssembly.RuntimeError)) throw error;
      let panic = null;
      try {
        const packed = e.rq_panic();
        if (packed !== 0n) panic = this.#take(packed);
      } catch {
        // The message is diagnostics only.
      }
      this.#trapped = new RusthinqTrap(error, panic);
      for (const listener of this.#trapListeners) listener(this.#trapped);
      throw this.#trapped;
    } finally {
      if (!this.#trapped) e.rq_free(ptr, bytes.length);
    }
  }

  /** Like `request`, but throws `RusthinqError` for `{error}`. */
  call(op, args = {}) {
    const response = this.request({ ...args, op });
    if (response.error) throw new RusthinqError(response.error.kind, response.error.message);
    return response;
  }

  /** Called once with the RusthinqTrap, before the trapping call throws it. Must not throw. */
  onTrap(listener) { this.#trapListeners.push(listener); }
  get trapped() { return this.#trapped; }
  abi() { return this.call('abi'); }
  configure(settings) { return this.call('configure', settings); }
  sources(sources) { return this.call('sources', sources); }
  prepare(request) { return this.call('prepare', request); }
  invoke(request) { return this.call('invoke', request); }
  describe(request) { return this.call('describe', request); }
  revision(id, model) { return this.call('revision', { id, model }).revision; }
  drop(id) { return this.call('drop', { id }).dropped; }
  devices() { return this.call('devices').devices; }
}
