import type { ApplianceEvent, BrokerSettings, ClockSample, RusthinqWasm, Session } from './rusthinq-wasm.mjs';

export declare function systemClock(): ClockSample;

export type Delivery = 'sent' | 'failed' | 'unknown';

export interface Socket {
  on(event: 'data', listener: (data: Uint8Array) => void): unknown;
  on(event: 'end' | 'close', listener: () => void): unknown;
  on(event: 'error', listener: (error: Error) => void): unknown;
  write(data: Uint8Array, callback: (error?: Error | null) => void): unknown;
  pause(): unknown;
  resume(): unknown;
  destroy(): unknown;
  readonly destroyed: boolean;
  readonly writable: boolean;
}

export declare class ApplianceBroker {
  constructor(engine: RusthinqWasm, options?: {
    onEvent?: (event: ApplianceEvent) => void;
    onDiagnostic?: (text: string) => void;
    /** A connection ended, with or without a session. */
    onEnd?: (conn: number) => void;
    clock?: () => ClockSample;
    writeTimeoutMs?: number;
  });
  configure(settings: BrokerSettings): Record<string, never>;
  /** The connection id, or null when admission failed (the socket is closed). */
  serve(socket: Socket, options?: { protocol?: 'thinq1' | 'thinq2' }): number | null;
  /** Rejects with RusthinqError (e.g. 'stale_session') before queueing. */
  send(session: Session, payload: string): Promise<Delivery>;
  /** The core has work for this connection (the LG bridge's): run it. */
  wake(conn: number): void;
  close(session: Session): void;
  destroy(conn: number): void;
  stop(): void;
  /** After a trap: drop every connection without asking the engine. */
  abandon(): void;
  readonly size: number;
  sessions(): Session[];
}
