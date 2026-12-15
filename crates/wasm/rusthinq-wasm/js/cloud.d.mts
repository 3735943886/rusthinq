import type { request } from 'node:https';
import type { connect } from 'node:tls';

export type LgAnswer = Record<string, unknown>;
/** One HTTPS exchange for the LG API, as the daemon's client makes it. */
export declare function send(
  request: { method: string; url: string; headers: [string, string][]; body?: string | null; timeout_ms?: number | null },
  options?: { request?: typeof request },
): Promise<LgAnswer>;
/** The answer to an `lg_effect` (its fields other than `id`). */
export declare function answer(effect: Record<string, unknown>, options?: { request?: typeof request }): Promise<LgAnswer>;
/** LG's TLS connections for `lg_connect`, `lg_write` and `lg_close`. */
export declare class LgSockets {
  constructor(
    report: (conn: number, event: { event: 'connected' | 'data' | 'closed'; b64?: string; error?: string; rejected?: boolean }) => void,
    options?: { connect?: typeof connect },
  );
  open(item: { conn: number; host: string; port: number; ca: string | null; certificate: string | null; key: string | null }): void;
  write(conn: number, b64: string): void;
  close(conn: number): void;
  closeAll(): void;
  readonly size: number;
}
