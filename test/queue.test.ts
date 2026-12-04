// @vitest-environment node
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import { computeBackoff, memoryStorage, PermanentError } from '../src/index.js';
import type { JobContext } from '../src/index.js';
import { deferred, makeQueue, recordEvents, settle, stored } from './helpers.js';
import type { TipPayload } from './helpers.js';

type TipHandler = (tip: TipPayload, ctx: JobContext) => Promise<void>;
const tip: TipPayload = { amountCents: 500, workerId: 'w1' };

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date('2026-01-01T00:00:00Z'));
});
afterEach(() => {
  vi.useRealTimers();
});

describe('running jobs', () => {
  test('enqueue resolves after the job is written to storage', async () => {
    const storage = memoryStorage();
    const queue = makeQueue({ storage, handlers: { tip: vi.fn<TipHandler>(async () => {}) } });
    const job = await queue.enqueue('tip', tip);
    const state = stored(storage);
    expect(state?.jobs).toHaveLength(1);
    expect(state?.jobs[0]).toMatchObject({ id: job.id, idempotencyKey: job.idempotencyKey, status: 'pending' });
  });

  test('runs the handler with the payload, idempotency key, attempt and signal, then removes the job', async () => {
    const handler = vi.fn<TipHandler>(async () => {});
    const storage = memoryStorage();
    const queue = makeQueue({ storage, handlers: { tip: handler } });
    await queue.start();
    const job = await queue.enqueue('tip', tip);
    await settle();
    expect(handler).toHaveBeenCalledTimes(1);
    const [payload, ctx] = handler.mock.calls[0]!;
    expect(payload).toEqual(tip);
    expect(ctx.idempotencyKey).toBe(job.idempotencyKey);
    expect(ctx.attempt).toBe(1);
    expect(ctx.signal).toBeInstanceOf(AbortSignal);
    expect(queue.getSnapshot().pending).toHaveLength(0);
    expect(stored(storage)?.jobs).toHaveLength(0);
  });

  test('rejects an unknown job type and a non-serializable payload', async () => {
    const queue = makeQueue({ handlers: { tip: vi.fn<TipHandler>(async () => {}) } });
    // @ts-expect-error unknown type is a compile error too
    await expect(queue.enqueue('payout', tip)).rejects.toThrow(/No handler/);
    await expect(
      queue.enqueue('tip', undefined as unknown as TipPayload),
    ).rejects.toThrow(/JSON-serializable/);
  });

  test('payload is stored as JSON, so the handler sees the same value with or without a restart', async () => {
    const handler = vi.fn<(p: { at: unknown; note?: unknown }) => Promise<void>>(async () => {});
    const queue = makeQueue({ handlers: { log: handler } });
    await queue.start();
    await queue.enqueue('log', { at: new Date('2026-01-01T00:00:00Z'), note: undefined });
    await settle();
    expect(handler.mock.calls[0]![0]).toEqual({ at: '2026-01-01T00:00:00.000Z' });
  });

  test('uses a caller supplied idempotency key', async () => {
    const handler = vi.fn<TipHandler>(async () => {});
    const queue = makeQueue({ handlers: { tip: handler } });
    await queue.start();
    await queue.enqueue('tip', tip, { idempotencyKey: 'server-issued-key' });
    await settle();
    expect(handler.mock.calls[0]![1].idempotencyKey).toBe('server-issued-key');
  });

  test('emits enqueued, started, succeeded and drained in order', async () => {
    const queue = makeQueue({ handlers: { tip: vi.fn<TipHandler>(async () => {}) } });
    const log = recordEvents(queue, ['enqueued', 'started', 'succeeded', 'drained']);
    await queue.start();
    const job = await queue.enqueue('tip', tip);
    await settle();
    expect(log).toEqual([`enqueued:${job.id}`, `started:${job.id}`, `succeeded:${job.id}`, 'drained']);
  });

  test('on() returns an unsubscribe function, and a throwing listener does not break the queue', async () => {
    const queue = makeQueue({ handlers: { tip: vi.fn<TipHandler>(async () => {}) } });
    const seen: string[] = [];
    const off = queue.on('enqueued', () => seen.push('a'));
    off();
    queue.on('succeeded', () => {
      throw new Error('listener bug');
    });
    const uncaught = vi.fn();
    const original = globalThis.queueMicrotask;
    globalThis.queueMicrotask = (cb) => original(() => {
      try {
        cb();
      } catch (error) {
        uncaught(error);
      }
    });
    try {
      await queue.start();
      await queue.enqueue('tip', tip);
      await settle();
    } finally {
      globalThis.queueMicrotask = original;
    }
    expect(seen).toEqual([]);
    expect(uncaught).toHaveBeenCalledWith(expect.objectContaining({ message: 'listener bug' }));
    expect(queue.getSnapshot().pending).toHaveLength(0);
  });
});

describe('retries and backoff', () => {
  test('sends the same idempotency key on every attempt', async () => {
    let calls = 0;
    const handler = vi.fn<TipHandler>(async () => {
      calls += 1;
      if (calls < 3) throw new Error('503');
    });
    const queue = makeQueue({ handlers: { tip: handler } });
    await queue.start();
    const job = await queue.enqueue('tip', tip);
    await settle(1000);
    await settle(2000);
    expect(handler).toHaveBeenCalledTimes(3);
    const keys = handler.mock.calls.map(([, ctx]) => ctx.idempotencyKey);
    expect(keys).toEqual([job.idempotencyKey, job.idempotencyKey, job.idempotencyKey]);
    expect(handler.mock.calls.map(([, ctx]) => ctx.attempt)).toEqual([1, 2, 3]);
  });

  test('waits baseMs * factor^(n-1) between attempts and never runs early', async () => {
    const handler = vi.fn<TipHandler>(async () => {
      throw new Error('down');
    });
    const queue = makeQueue({ handlers: { tip: handler }, maxAttempts: 10 });
    const delays: number[] = [];
    queue.on('retryScheduled', ({ delayMs }) => delays.push(delayMs));
    await queue.start();
    await queue.enqueue('tip', tip);
    await settle();
    expect(handler).toHaveBeenCalledTimes(1);
    await settle(999);
    expect(handler).toHaveBeenCalledTimes(1);
    await settle(1);
    expect(handler).toHaveBeenCalledTimes(2);
    await settle(1999);
    expect(handler).toHaveBeenCalledTimes(2);
    await settle(1);
    expect(handler).toHaveBeenCalledTimes(3);
    await settle(4000);
    expect(handler).toHaveBeenCalledTimes(4);
    expect(delays).toEqual([1000, 2000, 4000, 8000]);
    expect(queue.getSnapshot().pending[0]!.nextAttemptAt).toBe(Date.now() + 8000);
  });

  test('caps the delay at maxMs, also for waits longer than one timer hop', async () => {
    const handler = vi.fn<TipHandler>(async () => {
      throw new Error('down');
    });
    const queue = makeQueue({
      handlers: { tip: handler },
      maxAttempts: 10,
      backoff: { baseMs: 60_000, factor: 10, maxMs: 150_000 },
    });
    const delays: number[] = [];
    queue.on('retryScheduled', ({ delayMs }) => delays.push(delayMs));
    await queue.start();
    await queue.enqueue('tip', tip);
    await settle(60_000);
    await settle(149_999);
    expect(handler).toHaveBeenCalledTimes(2);
    await settle(1);
    expect(handler).toHaveBeenCalledTimes(3);
    expect(delays).toEqual([60_000, 150_000, 150_000]);
  });

  test('computeBackoff applies jitter to a share of the delay', () => {
    const opts = { baseMs: 1000, maxMs: 60_000, factor: 2, jitter: 0.5 };
    expect(computeBackoff(3, opts, () => 0)).toBe(2000);
    expect(computeBackoff(3, opts, () => 0.999999)).toBe(4000);
    expect(computeBackoff(3, { ...opts, jitter: 1 }, () => 0)).toBe(0);
    expect(computeBackoff(3, { ...opts, jitter: 0 }, () => 0.3)).toBe(4000);
    expect(computeBackoff(20, opts, () => 0.999999)).toBe(60_000);
  });

  test('retryScheduled carries the attempt, delay and serialized error', async () => {
    const queue = makeQueue({
      handlers: { tip: vi.fn<TipHandler>(async () => {
        throw new TypeError('Network request failed');
      }) },
    });
    const events: unknown[] = [];
    queue.on('retryScheduled', ({ attempt, delayMs, error, job }) =>
      events.push({ attempt, delayMs, error, lastError: job.lastError }),
    );
    await queue.start();
    await queue.enqueue('tip', tip);
    await settle();
    const error = { name: 'TypeError', message: 'Network request failed' };
    expect(events).toEqual([{ attempt: 1, delayMs: 1000, error, lastError: error }]);
  });

  test('moves a job to the failed list after maxAttempts', async () => {
    const handler = vi.fn<TipHandler>(async () => {
      throw new Error('still down');
    });
    const storage = memoryStorage();
    const queue = makeQueue({ storage, handlers: { tip: handler }, maxAttempts: 3 });
    const failedEvents = vi.fn();
    queue.on('failed', failedEvents);
    await queue.start();
    const job = await queue.enqueue('tip', tip);
    await settle(1000);
    await settle(2000);
    await settle(60_000);
    expect(handler).toHaveBeenCalledTimes(3);
    const [failed] = queue.getSnapshot().failed;
    expect(failed).toMatchObject({
      id: job.id,
      idempotencyKey: job.idempotencyKey,
      status: 'failed',
      attempts: 3,
      failureReason: 'max-attempts',
      lastError: { name: 'Error', message: 'still down' },
    });
    expect(failedEvents).toHaveBeenCalledTimes(1);
    expect(stored(storage)?.failed).toHaveLength(1);
    expect(stored(storage)?.jobs).toHaveLength(0);
  });

  test('fails right away when isRetryable returns false or the handler throws PermanentError', async () => {
    const queue = makeQueue({
      handlers: {
        declined: vi.fn<TipHandler>(async () => {
          throw Object.assign(new Error('card declined'), { status: 402 });
        }),
        invalid: vi.fn<TipHandler>(async () => {
          throw new PermanentError('amount must be positive');
        }),
      },
      isRetryable: (error) => !(error instanceof Error && 'status' in error && error.status === 402),
    });
    await queue.start();
    await queue.enqueue('declined', tip);
    await queue.enqueue('invalid', tip);
    await settle();
    const failed = queue.getSnapshot().failed;
    expect(failed.map((j) => [j.type, j.attempts, j.failureReason])).toEqual([
      ['declined', 1, 'not-retryable'],
      ['invalid', 1, 'not-retryable'],
    ]);
  });

  test('timeoutMs aborts a hanging attempt and retries it', async () => {
    const signals: AbortSignal[] = [];
    let calls = 0;
    const handler = vi.fn<TipHandler>((_, ctx) => {
      signals.push(ctx.signal);
      calls += 1;
      return calls === 1 ? new Promise(() => {}) : Promise.resolve();
    });
    const queue = makeQueue({ handlers: { tip: handler }, timeoutMs: 5000 });
    const errors: string[] = [];
    queue.on('retryScheduled', ({ error }) => errors.push(error.name));
    await queue.start();
    await queue.enqueue('tip', tip);
    await settle(5000);
    expect(signals[0]!.aborted).toBe(true);
    expect(errors).toEqual(['TimeoutError']);
    await settle(1000);
    expect(handler).toHaveBeenCalledTimes(2);
    expect(queue.getSnapshot().pending).toHaveLength(0);
  });

  test('validates maxAttempts and concurrency', () => {
    const handlers = { tip: vi.fn<TipHandler>(async () => {}) };
    expect(() => makeQueue({ handlers, maxAttempts: 0 })).toThrow(RangeError);
    expect(() => makeQueue({ handlers, concurrency: 1.5 })).toThrow(RangeError);
  });
});

describe('failed list', () => {
  async function failedQueue() {
    let fail = true;
    const handler = vi.fn<TipHandler>(async () => {
      if (fail) throw new PermanentError('rejected');
    });
    const storage = memoryStorage();
    const queue = makeQueue({ storage, handlers: { tip: handler } });
    await queue.start();
    const job = await queue.enqueue('tip', tip);
    await settle();
    return { queue, handler, storage, job, heal: () => (fail = false) };
  }

  test('retry(id) runs the job again with the same idempotency key and a fresh attempt count', async () => {
    const { queue, handler, storage, job, heal } = await failedQueue();
    heal();
    expect(await queue.retry(job.id)).toBe(true);
    await settle();
    expect(handler).toHaveBeenCalledTimes(2);
    expect(handler.mock.calls[1]![1]).toMatchObject({ idempotencyKey: job.idempotencyKey, attempt: 1 });
    expect(queue.getSnapshot().failed).toHaveLength(0);
    expect(stored(storage)).toMatchObject({ jobs: [], failed: [] });
  });

  test('discard(id) drops a failed job for good; unknown ids return false', async () => {
    const { queue, handler, storage, job } = await failedQueue();
    expect(await queue.discard(job.id)).toBe(true);
    expect(await queue.discard(job.id)).toBe(false);
    expect(await queue.retry('nope')).toBe(false);
    expect(queue.getSnapshot().failed).toHaveLength(0);
    expect(stored(storage)?.failed).toHaveLength(0);
    await settle(60_000);
    expect(handler).toHaveBeenCalledTimes(1);
  });
});

describe('cancel', () => {
  test('a cancelled pending job never runs and is removed from storage', async () => {
    const handler = vi.fn<TipHandler>(async () => {});
    const storage = memoryStorage();
    const queue = makeQueue({ storage, handlers: { tip: handler } });
    const job = await queue.enqueue('tip', tip);
    expect(await queue.cancel(job.id)).toBe(true);
    expect(await queue.cancel(job.id)).toBe(false);
    await queue.start();
    await settle();
    expect(handler).not.toHaveBeenCalled();
    expect(stored(storage)?.jobs).toHaveLength(0);
  });

  test('cancelling a running job aborts its signal and ignores its outcome', async () => {
    const gate = deferred();
    let signal: AbortSignal | undefined;
    const handler = vi.fn<TipHandler>(async (_, ctx) => {
      signal = ctx.signal;
      await gate.promise;
      throw new Error('late failure');
    });
    const queue = makeQueue({ handlers: { tip: handler } });
    const failed = vi.fn();
    const retry = vi.fn();
    queue.on('failed', failed);
    queue.on('retryScheduled', retry);
    await queue.start();
    const job = await queue.enqueue('tip', tip);
    await settle();
    expect(queue.getSnapshot().isFlushing).toBe(true);
    await queue.cancel(job.id);
    expect(signal?.aborted).toBe(true);
    gate.resolve();
    await settle(60_000);
    expect(handler).toHaveBeenCalledTimes(1);
    expect(failed).not.toHaveBeenCalled();
    expect(retry).not.toHaveBeenCalled();
    expect(queue.getSnapshot()).toMatchObject({ pending: [], failed: [], isFlushing: false });
  });
});

describe('dedupe', () => {
  test('enqueuing the same dedupeKey while it is pending returns the existing job', async () => {
    const handler = vi.fn<TipHandler>(async () => {});
    const queue = makeQueue({ handlers: { tip: handler } });
    const enqueued = vi.fn();
    queue.on('enqueued', enqueued);
    const a = await queue.enqueue('tip', tip, { dedupeKey: 'tip:order-42' });
    const b = await queue.enqueue('tip', { ...tip, amountCents: 999 }, { dedupeKey: 'tip:order-42' });
    expect(b.id).toBe(a.id);
    expect(b.idempotencyKey).toBe(a.idempotencyKey);
    expect(enqueued).toHaveBeenCalledTimes(1);
    await queue.start();
    await settle();
    expect(handler).toHaveBeenCalledTimes(1);
    expect(handler.mock.calls[0]![0].amountCents).toBe(500);
  });

  test('two concurrent enqueues with the same dedupeKey create one job', async () => {
    const queue = makeQueue({ handlers: { tip: vi.fn<TipHandler>(async () => {}) } });
    const [a, b] = await Promise.all([
      queue.enqueue('tip', tip, { dedupeKey: 'double-tap' }),
      queue.enqueue('tip', tip, { dedupeKey: 'double-tap' }),
    ]);
    expect(a.id).toBe(b.id);
    expect(queue.getSnapshot().pending).toHaveLength(1);
  });

  test('a failed job still dedupes, so a double tap cannot create a second charge', async () => {
    const queue = makeQueue({
      handlers: { tip: vi.fn<TipHandler>(async () => {
        throw new PermanentError('nope');
      }) },
    });
    await queue.start();
    const a = await queue.enqueue('tip', tip, { dedupeKey: 'k' });
    await settle();
    const b = await queue.enqueue('tip', tip, { dedupeKey: 'k' });
    expect(b).toMatchObject({ id: a.id, status: 'failed' });
    await queue.discard(a.id);
    const c = await queue.enqueue('tip', tip, { dedupeKey: 'k' });
    expect(c.id).not.toBe(a.id);
  });

  test('after success the same dedupeKey creates a new job with a new key', async () => {
    const handler = vi.fn<TipHandler>(async () => {});
    const queue = makeQueue({ handlers: { tip: handler } });
    await queue.start();
    const a = await queue.enqueue('tip', tip, { dedupeKey: 'k' });
    await settle();
    const b = await queue.enqueue('tip', tip, { dedupeKey: 'k' });
    await settle();
    expect(b.idempotencyKey).not.toBe(a.idempotencyKey);
    expect(handler).toHaveBeenCalledTimes(2);
  });
});
