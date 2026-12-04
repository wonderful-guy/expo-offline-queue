import { vi } from 'vitest';
import { createQueue, memoryStorage } from '../src/index.js';
import type {
  AppStateAdapter,
  HandlerMap,
  NetworkAdapter,
  OfflineQueue,
  QueueEventName,
  QueueEvents,
  QueueOptions,
  StorageAdapter,
} from '../src/index.js';

/** Lets pending promises and due fake timers run. */
export async function settle(ms = 0): Promise<void> {
  for (let i = 0; i < 5; i++) await vi.advanceTimersByTimeAsync(0);
  if (ms > 0) await vi.advanceTimersByTimeAsync(ms);
  for (let i = 0; i < 5; i++) await vi.advanceTimersByTimeAsync(0);
}

export interface Deferred<T = void> {
  promise: Promise<T>;
  resolve(value: T): void;
  reject(error: unknown): void;
}

export function deferred<T = void>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

export interface FakeNetwork extends NetworkAdapter {
  set(online: boolean): void;
  listenerCount(): number;
}

export function fakeNetwork(initial = true): FakeNetwork {
  let online = initial;
  const listeners = new Set<(online: boolean) => void>();
  return {
    async isOnline() {
      return online;
    },
    subscribe(listener) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    set(value) {
      online = value;
      for (const l of listeners) l(value);
    },
    listenerCount: () => listeners.size,
  };
}

export interface FakeAppState extends AppStateAdapter {
  foreground(): void;
}

export function fakeAppState(): FakeAppState {
  const listeners = new Set<() => void>();
  return {
    onForeground(listener) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    foreground() {
      for (const l of listeners) l();
    },
  };
}

/** Deterministic ids: id-1, id-2, ... */
export function counterIds(prefix = 'id'): () => string {
  let n = 0;
  return () => `${prefix}-${++n}`;
}

export type TipPayload = { amountCents: number; workerId: string };

export function makeQueue<H extends HandlerMap>(
  options: Partial<QueueOptions<H>> & { handlers: H; storage?: StorageAdapter },
): OfflineQueue<H> {
  return createQueue<H>({
    storage: options.storage ?? memoryStorage(),
    generateId: counterIds(),
    random: () => 0.5,
    ...options,
    backoff: { baseMs: 1000, maxMs: 60_000, factor: 2, jitter: 0, ...options.backoff },
  });
}

/** Records events in order as "name" or "name:detail". */
export function recordEvents<H extends HandlerMap>(queue: OfflineQueue<H>, names: QueueEventName[]): string[] {
  const log: string[] = [];
  for (const name of names) {
    queue.on(name, (payload: QueueEvents[typeof name]) => {
      const job = 'job' in payload ? payload.job : null;
      log.push(job ? `${name}:${job.id}` : name);
    });
  }
  return log;
}

export function stored(storage: StorageAdapter & { dump(): Record<string, string> }, key = 'expo-offline-queue') {
  const raw = storage.dump()[key];
  if (raw === undefined) return null;
  return JSON.parse(raw) as {
    format: number;
    version: number;
    jobs: Array<Record<string, unknown>>;
    failed: Array<Record<string, unknown>>;
  };
}
