// Types for rusthinq-wasm.mjs. Keep in step with crates/rusthinq-wasm/src/lib.rs (ABI_VERSION).

export type ErrorKind =
  | 'invalid_request' | 'invalid_config' | 'unknown_device' | 'sources' | 'input_exceeded'
  | 'unknown_connection' | 'stale_session' | 'wrong_transport' | 'payload_exceeded' | 'invalid_json'
  | 'busy' | 'stopped' | 'worker' | 'compile' | 'execution' | 'faulted' | 'stale'
  | 'generation_exhausted' | 'certificate';

export interface EngineError { kind: ErrorKind; message: string | null }

export interface Limits {
  source_bytes?: number; string_bytes?: number; operations?: number; outputs?: number;
  output_bytes?: number; state_keys?: number; state_bytes?: number; worker_capacity?: number;
  input_bytes?: number;
}

export interface Settings {
  topic_prefix?: string;
  /** Any subset; unspecified limits take their defaults. */
  limits?: Limits;
  /** Device id → model. */
  bindings?: Record<string, string>;
}

/** Name (without `.rhai`) → source text. */
export interface Sources {
  drivers?: Record<string, string>;
  modules?: Record<string, string>;
}

export interface SourceFile { path: string; sha256: string }
export interface Identity { driver: SourceFile; modules: SourceFile[]; digest: string }

export interface PrepareRequest {
  id: string;
  model: string;
  thinq2?: boolean;
  /** Default true. */
  consumer?: boolean;
  metadata?: [modelName: string, swVersion: string] | null;
  /** Message seed: the wall clock in ms, as the daemon uses. */
  seed: number;
}
export interface Prepared {
  generation: number;
  /** 16 hex digits. */
  revision: string | null;
  identity: Identity | null;
  /** On a reload: the driver's `ctx` state carried over. */
  state_kept: boolean;
}

export type Output =
  | { publish: string }
  | { send: string }
  | { timer: { name: string; after_ms: number | null } };

export interface InvokeRequest { id: string; generation: number; function: string; input: string }
export interface Invoked { generation: number; outputs: Output[]; error: EngineError | null }

export interface DescribeRequest { id: string; data_hex: string; to_device?: boolean }

export declare class RusthinqError extends Error {
  readonly kind: ErrorKind;
}
export declare class RusthinqTrap extends Error {
  readonly cause: WebAssembly.RuntimeError;
  readonly panic: string | null;
}

export declare class RusthinqWasm {
  static load(wasm: BufferSource | WebAssembly.Module): Promise<RusthinqWasm>;
  constructor(instance: WebAssembly.Instance);
  /** Set once the module trapped; every later call throws it. */
  readonly trapped: RusthinqTrap | null;
  /** Called once, before the trapping call throws. Must not throw. */
  onTrap(listener: (trap: RusthinqTrap) => void): void;
  request(request: { op: string; [key: string]: unknown }): any;
  call(op: string, args?: Record<string, unknown>): any;
  abi(): { abi: number; version: string };
  configure(settings: Settings): Record<string, never>;
  sources(sources: Sources): { drivers: number; modules: number };
  prepare(request: PrepareRequest): Prepared;
  invoke(request: InvokeRequest): Invoked;
  describe(request: DescribeRequest): { description: unknown };
  revision(id: string, model: string): string;
  drop(id: string): boolean;
  devices(): { id: string; generation: number }[];
}

// ---- Appliance broker (js/broker.mjs) ----

export interface Session { device: string; generation: number }

/** Appliance events. Byte fields are base64 (`b64`); `reason` is the Rust Disconnect, e.g. "Eof". */
export type ApplianceEvent =
  | { type: 'up'; session: Session }
  | { type: 'ready'; session: Session; deploy: unknown }
  | { type: 'data'; session: Session; b64: string }
  | { type: 'sent'; session: Session; b64: string }
  | { type: 'response'; session: Session; body: unknown }
  | { type: 'down'; session: Session; reason: string }
  | { type: 'cloud_bound'; session: Session; b64: string }
  | { type: 'bridged_cloud_bound'; session: Session; bridge_generation: number; b64: string }
  | { type: 'publish_ignored'; session: Session; reason: string; topic: string; b64: string }
  | { type: 'bridge_changed'; session: Session; bridge_generation: number; active: boolean }
  | { type: 'will'; generation: number; session: Session | null; topic: string; b64: string; qos: number; retain: boolean };

export interface BrokerSettings {
  max_payload?: number; outbound_capacity?: number; idle_timeout_ms?: number;
  max_connections?: number; generation_floor?: number; generation_ceiling?: number;
}

export interface ClockSample {
  /** Wall clock, ms. */
  mid: number;
  /** UTC [year % 100, month0, day, hour, minute, second, weekday from Sunday]. */
  calendar: [number, number, number, number, number, number, number];
}
