// @vitest-environment node
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import { asyncStorageAdapter, memoryStorage } from '../src/index.js';
import type { HandlerMap, Job, JobContext, MemoryStorage, QueueOptions, StorageAdapter } from '../src/index.js';
import { deferred, fakeNetwork, makeQueue, settle, stored } from './helpers.js';
import type { Deferred, TipPayload } from './helpers.js';

type TipHandler = (tip: TipPayload, ctx: JobContext) => Promise<void>;
const tip: TipPayload = { amountCents: 500, workerId: 'w1' };
const KEY = 'expo-offline-queue';

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date('2026-01-01T00:00:00Z'));
});
afterEach(() => {
  vi.useRealTimers();
});

function rawJob(overrides: Partial<Job> = {}): Job {
  return {
    id: 'job-1',
    type: 'tip',
    payload: tip,
    idempotencyKey: 'key-1',
    groupKey: null,
    dedupeKey: null,
    seq: 1,
    createdAt: 0,
    status: 'pending',
    attempts: 0,
    nextAttemptAt: 0,
    lastError: null,
    failedAt: null,
    failureReason: null,
    ...overrides,
  };
}

function envelope(jobs: Job[], failed: Job[] = [], version = 1): string {
  return JSON.stringify({ format: 1, version, jobs, failed });
}

describe('restarts', () => {
  test('jobs enqueued offline survive a restart and run with the original key', async () => {
    const storage = memoryStorage();
    const first = makeQueue({ storage, handlers: { tip: vi.fn<TipHandler>(async () => {}) }, network: fakeNetwork(false) });
    await first.start();
    const job = await first.enqueue('tip', tip, { groupKey: 'w1' });
    await first.stop();

    const handler = vi.fn<TipHandler>(async () => {});
    const second = makeQueue({ storage, handlers: { tip: handler } });
    await second.start();
    await settle();
    expect(handler).toHaveBeenCalledTimes(1);
    expect(handler.mock.calls[0]![0]).toEqual(tip);
    expect(handler.mock.calls[0]![1].idempotencyKey).toBe(job.idempotencyKey);
  });

  test('a job that was running when the app was killed runs again with the SAME key', async () => {
    const storage = memoryStorage();
    const hang = vi.fn<TipHandler>(() => new Promise(() => {}));
    const first = makeQueue({ storage, handlers: { tip: hang } });
    await first.start();
    const job = await first.enqueue('tip', tip);
    await settle();
    expect(stored(storage)?.jobs[0]).toMatchObject({ status: 'running', attempts: 1 });
    await first.stop(); // the outcome of the in-flight attempt is never recorded, like a kill

    const handler = vi.fn<TipHandler>(async () => {});
    const second = makeQueue({ storage, handlers: { tip: handler } });
    await second.start();
    await settle();
    expect(hang.mock.calls[0]![1].idempotencyKey).toBe(job.idempotencyKey);
    expect(handler.mock.calls[0]![1]).toMatchObject({ idempotencyKey: job.idempotencyKey, attempt: 2 });
    expect(stored(storage)?.jobs).toHaveLength(0);
  });

  test('a job killed mid-attempt on its last attempt moves to failed as Interrupted', async () => {
    const storage = memoryStorage({ [KEY]: envelope([rawJob({ status: 'running', attempts: 3 })]) });
    const handler = vi.fn<TipHandler>(async () => {});
    const queue = makeQueue({ storage, handlers: { tip: handler }, maxAttempts: 3 });
    await queue.start();
    await settle();
    expect(handler).not.toHaveBeenCalled();
    expect(queue.getSnapshot().failed[0]).toMatchObject({
      idempotencyKey: 'key-1',
      failureReason: 'max-attempts',
      lastError: { name: 'Interrupted' },
    });
  });

  test('the failed list and the backoff schedule survive a restart', async () => {
    const storage = memoryStorage();
    let n = 0;
    const flaky = vi.fn<TipHandler>(async (t) => {
      n += 1;
      throw t.workerId === 'bad' ? Object.assign(new Error('declined'), { permanent: true }) : new Error(`try ${n}`);
    });
    const options = {
      storage,
      isRetryable: (e: unknown) => !(e instanceof Error && 'permanent' in e),
      backoff: { baseMs: 10_000 },
    };
    const first = makeQueue({ ...options, handlers: { tip: flaky } });
    await first.start();
    await first.enqueue('tip', { amountCents: 1, workerId: 'bad' });
    await first.enqueue('tip', tip);
    await settle(3000);
    await first.stop();

    const handler = vi.fn<TipHandler>(async () => {});
    const second = makeQueue({ ...options, handlers: { tip: handler } });
    await second.start();
    expect(second.getSnapshot().failed.map((j) => j.lastError.message)).toEqual(['declined']);
    await settle(6999);
    expect(handler).not.toHaveBeenCalled(); // 10s backoff measured from the failure, not the restart
    await settle(1);
    expect(handler).toHaveBeenCalledTimes(1);
  });

  test('a stored job whose type has no handler anymore moves to failed instead of crashing', async () => {
    const storage = memoryStorage({ [KEY]: envelope([rawJob({ type: 'legacyRefund' })]) });
    const queue = makeQueue({ storage, handlers: { tip: vi.fn<TipHandler>(async () => {}) } });
    await queue.start();
    expect(queue.getSnapshot().failed[0]).toMatchObject({ type: 'legacyRefund', failureReason: 'no-handler' });
  });

  test('new jobs after a restart keep FIFO order behind restored ones', async () => {
    const storage = memoryStorage({ [KEY]: envelope([rawJob({ seq: 7, groupKey: 'g' })]) });
    const order: string[] = [];
    const handler = vi.fn<TipHandler>(async (_, ctx) => {
      order.push(ctx.idempotencyKey);
    });
    const queue = makeQueue({ storage, handlers: { tip: handler } });
    const fresh = await queue.enqueue('tip', tip, { groupKey: 'g' });
    expect(fresh.seq).toBe(8);
    await queue.start();
    await settle();
    expect(order).toEqual(['key-1', fresh.idempotencyKey]);
  });
});

describe('storage writes', () => {
  /** Storage whose first write is slow, so an unserialized second write would finish first. */
  function slowStorage(): MemoryStorage & { inFlight: number; maxInFlight: number; writes: number } {
    const inner = memoryStorage();
    const s = {
      inFlight: 0,
      maxInFlight: 0,
      writes: 0,
      getItem: (k: string) => inner.getItem(k),
      removeItem: (k: string) => inner.removeItem(k),
      dump: () => inner.dump(),
      async setItem(k: string, v: string) {
        s.writes += 1;
        s.inFlight += 1;
        s.maxInFlight = Math.max(s.maxInFlight, s.inFlight);
        await new Promise((r) => setTimeout(r, s.writes === 1 ? 50 : 5));
        await inner.setItem(k, v);
        s.inFlight -= 1;
      },
    };
    return s;
  }

  test('20 racing enqueues are all persisted, writes never overlap, and they are coalesced', async () => {
    const storage = slowStorage();
    const queue = makeQueue({ storage, handlers: { tip: vi.fn<TipHandler>(async () => {}) } });
    const all = Promise.all(
      Array.from({ length: 20 }, (_, i) => queue.enqueue('tip', { amountCents: i, workerId: 'w' })),
    );
    await settle(200);
    const jobs = await all;
    expect(storage.maxInFlight).toBe(1);
    expect(storage.writes).toBeLessThanOrEqual(3);
    const persisted = stored(storage)!.jobs.map((j) => j.id);
    expect(persisted).toEqual(jobs.map((j) => j.id));
  });

  test('if the write fails, enqueue rejects and the job is not queued', async () => {
    const inner = memoryStorage();
    let failNext = false;
    const storage: StorageAdapter & { dump(): Record<string, string> } = {
      getItem: (k) => inner.getItem(k),
      removeItem: (k) => inner.removeItem(k),
      dump: () => inner.dump(),
      async setItem(k, v) {
        await new Promise((r) => setTimeout(r, 10));
        if (failNext) {
          failNext = false;
          throw new Error('disk full');
        }
        await inner.setItem(k, v);
      },
    };
    const handler = vi.fn<TipHandler>(async () => {});
    const queue = makeQueue({ storage, handlers: { tip: handler } });
    failNext = true;
    const lost = queue.enqueue('tip', { amountCents: 1, workerId: 'lost' });
    lost.catch(() => undefined);
    await vi.advanceTimersByTimeAsync(1); // first write is now in flight
    const kept = queue.enqueue('tip', { amountCents: 2, workerId: 'kept' });
    await settle(50);
    await expect(lost).rejects.toThrow('disk full');
    const keptJob = await kept;
    // The write that carried "kept" must not also carry the job whose write failed.
    expect(stored(storage)?.jobs.map((j) => j.id)).toEqual([keptJob.id]);
    await queue.start();
    await settle(50);
    expect(handler.mock.calls.map(([t]) => t.workerId)).toEqual(['kept']);
    expect(stored(storage)?.jobs).toEqual([]);
  });

  test('a job whose enqueue write fails never runs, even if the scheduler sees it first', async () => {
    const inner = memoryStorage();
    let hold: Deferred | null = null;
    const storage: StorageAdapter = {
      getItem: (k) => inner.getItem(k),
      removeItem: (k) => inner.removeItem(k),
      async setItem(k, v) {
        if (hold) await hold.promise;
        await inner.setItem(k, v);
      },
    };
    const gate = deferred();
    const started: string[] = [];
    const handler = vi.fn<TipHandler>(async (t) => {
      started.push(t.workerId);
      if (t.workerId === 'a') await gate.promise;
    });
    const queue = makeQueue({ storage, handlers: { tip: handler }, concurrency: 2 });
    await queue.start();
    await queue.enqueue('tip', { amountCents: 1, workerId: 'a' });
    await settle();
    hold = deferred();
    const b = queue.enqueue('tip', { amountCents: 2, workerId: 'b' });
    b.catch(() => undefined);
    await settle();
    gate.resolve(); // "a" finishes and the scheduler looks for more work while b's write is in flight
    await settle();
    const release = hold;
    hold = null;
    release.reject(new Error('disk full'));
    await expect(b).rejects.toThrow('disk full');
    await settle(60_000);
    expect(started).toEqual(['a']);
    expect(queue.getSnapshot().pending).toHaveLength(0);
  });

  test('a failed background write is reported as an error event', async () => {
    const inner = memoryStorage();
    let writes = 0;
    const storage: StorageAdapter = {
      getItem: (k) => inner.getItem(k),
      removeItem: (k) => inner.removeItem(k),
      async setItem(k, v) {
        writes += 1;
        if (writes === 2) throw new Error('write failed');
        await inner.setItem(k, v);
      },
    };
    const queue = makeQueue({ storage, handlers: { tip: vi.fn<TipHandler>(async () => {}) } });
    const errors: string[] = [];
    queue.on('error', ({ during, error }) => errors.push(`${during}:${(error as Error).message}`));
    await queue.start();
    await queue.enqueue('tip', tip);
    await settle();
    expect(errors).toEqual(['persist:write failed']);
    expect(queue.getSnapshot().pending).toHaveLength(0); // the job still ran
  });

  test('a storage read error rejects start() and emits an error event', async () => {
    const storage: StorageAdapter = {
      getItem: () => Promise.reject(new Error('keychain locked')),
      setItem: async () => {},
      removeItem: async () => {},
    };
    const queue = makeQueue({ storage, handlers: { tip: vi.fn<TipHandler>(async () => {}) } });
    const errors = vi.fn();
    queue.on('error', errors);
    await expect(queue.start()).rejects.toThrow('keychain locked');
    expect(errors).toHaveBeenCalledWith(expect.objectContaining({ during: 'load' }));
  });

  test('asyncStorageAdapter and sync storage both work', async () => {
    const data = new Map<string, string>();
    const asyncStorage = {
      getItem: vi.fn(async (k: string) => data.get(k) ?? null),
      setItem: vi.fn(async (k: string, v: string) => void data.set(k, v)),
      removeItem: vi.fn(async (k: string) => void data.delete(k)),
    };
    const a = makeQueue({ storage: asyncStorageAdapter(asyncStorage), handlers: { tip: vi.fn<TipHandler>(async () => {}) } });
    await a.enqueue('tip', tip);
    expect(asyncStorage.getItem).toHaveBeenCalledWith(KEY);
    expect(asyncStorage.setItem).toHaveBeenCalledWith(KEY, expect.stringContaining('"format":1'));

    const syncData = new Map<string, string>();
    const syncStorage: StorageAdapter = {
      getItem: (k) => syncData.get(k) ?? null,
      setItem: (k, v) => void syncData.set(k, v),
      removeItem: (k) => void syncData.delete(k),
    };
    const b = makeQueue({ storage: syncStorage, handlers: { tip: vi.fn<TipHandler>(async () => {}) }, storageKey: 'q2' });
    await b.enqueue('tip', tip);
    expect(JSON.parse(syncData.get('q2')!).jobs).toHaveLength(1);
  });
});

describe('corrupted state and migrations', () => {
  async function startWith(raw: string, extra: Partial<Pick<QueueOptions<HandlerMap>, 'version' | 'migrate'>> = {}) {
    const storage = memoryStorage({ [KEY]: raw });
    const queue = makeQueue({ storage, handlers: { tip: vi.fn<TipHandler>(async () => {}) }, ...extra });
    const quarantined = vi.fn();
    queue.on('quarantined', quarantined);
    await queue.start();
    return { storage, queue, quarantined };
  }

  test('invalid JSON is moved to a quarantine key and the queue starts empty', async () => {
    const { storage, queue, quarantined } = await startWith('{"format":1,"jobs":[');
    const quarantineKey = `${KEY}:quarantine:${Date.now()}`;
    expect(quarantined).toHaveBeenCalledWith({ storageKey: KEY, quarantineKey, reason: 'invalid JSON' });
    expect(storage.dump()[quarantineKey]).toBe('{"format":1,"jobs":[');
    expect(stored(storage)).toMatchObject({ jobs: [], failed: [] });
    await queue.enqueue('tip', tip);
    expect(stored(storage)?.jobs).toHaveLength(1);
  });

  test('valid JSON with a malformed job is quarantined, not half-loaded', async () => {
    const bad = { ...rawJob(), idempotencyKey: 42 };
    const { queue, quarantined } = await startWith(
      JSON.stringify({ format: 1, version: 1, jobs: [rawJob({ id: 'ok' }), bad], failed: [] }),
    );
    expect(quarantined.mock.calls[0]![0].reason).toMatch(/index 1 is malformed/);
    expect(queue.getSnapshot().pending).toHaveLength(0);
  });

  test('quarantined data is not quarantined again on the next start', async () => {
    const { storage } = await startWith('garbage');
    const again = makeQueue({ storage, handlers: { tip: vi.fn<TipHandler>(async () => {}) } });
    const quarantined = vi.fn();
    again.on('quarantined', quarantined);
    await again.start();
    expect(quarantined).not.toHaveBeenCalled();
    expect(Object.keys(storage.dump()).filter((k) => k.includes('quarantine'))).toHaveLength(1);
  });

  test('migrate upgrades jobs stored by an older app version', async () => {
    const oldJob = rawJob({ payload: { amount: 5, worker: 'w1' } });
    const handler = vi.fn<TipHandler>(async () => {});
    const storage = memoryStorage({ [KEY]: envelope([oldJob], [], 1) });
    const migrate = vi.fn((state: { jobs: Job[]; failed: Job[] }, from: number) => {
      expect(from).toBe(1);
      return {
        jobs: state.jobs.map((j) => {
          const p = j.payload as { amount: number; worker: string };
          return { ...j, payload: { amountCents: p.amount * 100, workerId: p.worker } };
        }),
        failed: state.failed,
      };
    });
    const queue = makeQueue({ storage, handlers: { tip: handler }, version: 2, migrate });
    await queue.start();
    await settle();
    expect(handler.mock.calls[0]![0]).toEqual({ amountCents: 500, workerId: 'w1' });
    expect(handler.mock.calls[0]![1].idempotencyKey).toBe('key-1');
  });

  test('an older version without migrate, a newer version, or a throwing migrate is quarantined', async () => {
    const a = await startWith(envelope([rawJob()], [], 1), { version: 2 });
    expect(a.quarantined.mock.calls[0]![0].reason).toMatch(/needs a migrate function/);

    const b = await startWith(envelope([rawJob()], [], 3), { version: 2 });
    expect(b.quarantined.mock.calls[0]![0].reason).toMatch(/newer than 2/);

    const c = await startWith(envelope([rawJob()], [], 1), {
      version: 2,
      migrate: () => {
        throw new Error('bad mapping');
      },
    });
    expect(c.quarantined.mock.calls[0]![0].reason).toMatch(/bad mapping/);
    expect(c.queue.getSnapshot().pending).toHaveLength(0);
  });
});
