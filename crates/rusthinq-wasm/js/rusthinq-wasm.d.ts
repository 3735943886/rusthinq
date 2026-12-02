// Types for rusthinq-wasm.mjs. Keep in step with crates/rusthinq-wasm/src/lib.rs (ABI_VERSION).

export type ErrorKind =
  | 'invalid_request' | 'invalid_config' | 'unknown_device' | 'sources' | 'input_exceeded'
  | 'busy' | 'stopped' | 'worker' | 'compile' | 'execution' | 'faulted' | 'stale'
  | 'generation_exhausted';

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
