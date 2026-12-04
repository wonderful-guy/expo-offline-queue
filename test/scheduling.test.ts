// @vitest-environment node
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import { appStateAdapter, netInfoAdapter, PermanentError } from '../src/index.js';
import type { JobContext, NetInfoStateLike } from '../src/index.js';
import { deferred, fakeAppState, fakeNetwork, makeQueue, settle } from './helpers.js';
import type { Deferred } from './helpers.js';

type Handler = (payload: { n: number }, ctx: JobContext) => Promise<void>;

beforeEach(() => {
  vi.useFakeTimers();
  vi.setSystemTime(new Date('2026-01-01T00:00:00Z'));
});
afterEach(() => {
  vi.useRealTimers();
});

/** A handler whose calls you finish by hand. `log` records the order jobs started in. */
function gatedHandler() {
  const log: number[] = [];
  const gates = new Map<number, Deferred>();
  const handler = vi.fn<Handler>(async ({ n }) => {
    log.push(n);
    const gate = deferred();
    gates.set(n, gate);
    await gate.promise;
  });
  return {
    handler,
    log,
    finish: (n: number) => gates.get(n)!.resolve(),
    fail: (n: number, error: unknown = new Error('fail')) => gates.get(n)!.reject(error),
  };
}

describe('group ordering', () => {
  test('jobs in the same group run one at a time, in enqueue order', async () => {
    const h = gatedHandler();
    const queue = makeQueue({ handlers: { op: h.handler }, concurrency: 4 });
    await queue.start();
    for (const n of [1, 2, 3]) await queue.enqueue('op', { n }, { groupKey: 'tip-77' });
    await settle();
    expect(h.log).toEqual([1]);
    h.finish(1);
    await settle();
    expect(h.log).toEqual([1, 2]);
    h.finish(2);
    await settle();
    h.finish(3);
    await settle();
    expect(h.log).toEqual([1, 2, 3]);
    expect(queue.getSnapshot().pending).toHaveLength(0);
  });

  test('a failing head blocks its group while it backs off, but other groups keep going', async () => {
    const h = gatedHandler();
    const queue = makeQueue({ handlers: { op: h.handler } });
    await queue.start();
    await queue.enqueue('op', { n: 1 }, { groupKey: 'a' });
    await queue.enqueue('op', { n: 2 }, { groupKey: 'a' });
    await queue.enqueue('op', { n: 3 }, { groupKey: 'b' });
    await settle();
    h.fail(1);
    await settle();
    expect(h.log).toEqual([1, 3]); // 2 waits behind 1, b is not blocked
    h.finish(3);
    await settle(1000);
    expect(h.log).toEqual([1, 3, 1]); // head retried before 2
    h.finish(1);
    await settle();
    expect(h.log).toEqual([1, 3, 1, 2]);
  });

  test('a permanently failed head keeps blocking its group until it is discarded', async () => {
    const h = gatedHandler();
    const queue = makeQueue({ handlers: { op: h.handler } });
    await queue.start();
    const head = await queue.enqueue('op', { n: 1 }, { groupKey: 'acct' });
    await queue.enqueue('op', { n: 2 }, { groupKey: 'acct' });
    await settle();
    h.fail(1, new PermanentError('rejected'));
    await settle(60_000);
    expect(h.log).toEqual([1]);
    expect(queue.getSnapshot().failed.map((j) => j.id)).toEqual([head.id]);
    await queue.discard(head.id);
    await settle();
    expect(h.log).toEqual([1, 2]);
  });

  test('retrying a failed head puts it back in front of its group with the same key', async () => {
    const h = gatedHandler();
    const keys: string[] = [];
    h.handler.mockImplementation(async ({ n }, ctx) => {
      h.log.push(n);
      keys.push(ctx.idempotencyKey);
      if (n === 1 && h.log.length === 1) throw new PermanentError('first try rejected');
    });
    const queue = makeQueue({ handlers: { op: h.handler } });
    await queue.start();
    const head = await queue.enqueue('op', { n: 1 }, { groupKey: 'acct' });
    await queue.enqueue('op', { n: 2 }, { groupKey: 'acct' });
    await settle();
    await queue.retry(head.id);
    expect(queue.getSnapshot().pending.map((j) => j.id)[0]).toBe(head.id);
    await settle();
    expect(h.log).toEqual([1, 1, 2]);
    expect(keys[0]).toBe(head.idempotencyKey);
    expect(keys[1]).toBe(head.idempotencyKey);
  });

  test('ungrouped jobs run in enqueue order with concurrency 1, and a backing-off job does not block them', async () => {
    const h = gatedHandler();
    const queue = makeQueue({ handlers: { op: h.handler } });
    await queue.start();
    for (const n of [1, 2, 3]) await queue.enqueue('op', { n });
    await settle();
    h.fail(1);
    await settle();
    h.finish(2);
    await settle();
    expect(h.log).toEqual([1, 2, 3]);
  });

  test('concurrency runs different groups in parallel but never two jobs of one group', async () => {
    const h = gatedHandler();
    const queue = makeQueue({ handlers: { op: h.handler }, concurrency: 2 });
    await queue.start();
    await queue.enqueue('op', { n: 1 }, { groupKey: 'a' });
    await queue.enqueue('op', { n: 2 }, { groupKey: 'a' });
    await queue.enqueue('op', { n: 3 }, { groupKey: 'b' });
    await queue.enqueue('op', { n: 4 }, { groupKey: 'c' });
    await settle();
    expect(h.log).toEqual([1, 3]);
    h.finish(3);
    await settle();
    expect(h.log).toEqual([1, 3, 4]);
    h.finish(1);
    await settle();
    expect(h.log).toEqual([1, 3, 4, 2]);
  });
});

describe('network and app state', () => {
  test('does nothing while offline and flushes when the network comes back', async () => {
    const handler = vi.fn<Handler>(async () => {});
    const network = fakeNetwork(false);
    const queue = makeQueue({ handlers: { op: handler }, network });
    await queue.start();
    await queue.enqueue('op', { n: 1 });
    await settle(60_000);
    expect(handler).not.toHaveBeenCalled();
    expect(queue.getSnapshot().isOnline).toBe(false);
    network.set(true);
    await settle();
    expect(handler).toHaveBeenCalledTimes(1);
    expect(queue.getSnapshot().isOnline).toBe(true);
  });

  test('going offline pauses the queue after the running job; reconnect skips the backoff wait', async () => {
    const h = gatedHandler();
    const network = fakeNetwork(true);
    const queue = makeQueue({ handlers: { op: h.handler }, network, backoff: { baseMs: 30_000 } });
    await queue.start();
    await queue.enqueue('op', { n: 1 });
    await queue.enqueue('op', { n: 2 });
    await settle();
    network.set(false);
    h.fail(1, new TypeError('Network request failed'));
    await settle(120_000);
    expect(h.log).toEqual([1]); // job 2 did not start while offline, job 1 did not retry
    network.set(true);
    await settle();
    expect(h.log).toEqual([1, 1]); // retried right away, not after 30s
  });

  test('coming to the foreground retries jobs that are waiting on backoff', async () => {
    const h = gatedHandler();
    const appState = fakeAppState();
    const queue = makeQueue({ handlers: { op: h.handler }, appState, backoff: { baseMs: 60_000 } });
    await queue.start();
    await queue.enqueue('op', { n: 1 });
    await settle();
    h.fail(1);
    await settle(1000);
    expect(h.log).toEqual([1]);
    appState.foreground();
    await settle();
    expect(h.log).toEqual([1, 1]);
  });

  test('stop() unsubscribes from the adapters', async () => {
    const network = fakeNetwork(true);
    const appState = fakeAppState();
    const onForeground = vi.spyOn(appState, 'onForeground');
    const queue = makeQueue({ handlers: { op: vi.fn<Handler>(async () => {}) }, network, appState });
    await queue.start();
    await queue.start();
    expect(network.listenerCount()).toBe(1);
    expect(onForeground).toHaveBeenCalledTimes(1);
    await queue.stop();
    expect(network.listenerCount()).toBe(0);
    expect(queue.getSnapshot().isStarted).toBe(false);
  });

  test('netInfoAdapter treats only a definite "no" as offline and skips repeated values', async () => {
    let listener: ((s: NetInfoStateLike) => void) | undefined;
    const unsubscribe = vi.fn();
    const netInfo = {
      fetch: vi.fn(async (): Promise<NetInfoStateLike> => ({ isConnected: true, isInternetReachable: null })),
      addEventListener: (l: (s: NetInfoStateLike) => void) => {
        listener = l;
        return unsubscribe;
      },
    };
    const adapter = netInfoAdapter(netInfo);
    expect(await adapter.isOnline()).toBe(true);
    const seen: boolean[] = [];
    const off = adapter.subscribe((online) => seen.push(online));
    listener!({ isConnected: true, isInternetReachable: true });
    listener!({ isConnected: true, isInternetReachable: null });
    listener!({ isConnected: true, isInternetReachable: false });
    listener!({ isConnected: false, isInternetReachable: null });
    listener!({ isConnected: null, isInternetReachable: undefined });
    expect(seen).toEqual([true, false, true]);
    off();
    expect(unsubscribe).toHaveBeenCalled();
  });

  test('appStateAdapter fires only on the move to "active"', () => {
    let listener: ((s: string) => void) | undefined;
    const remove = vi.fn();
    const appState = {
      currentState: 'active',
      addEventListener: (_type: 'change', l: (s: string) => void) => {
        listener = l;
        return { remove };
      },
    };
    const onForeground = vi.fn();
    const off = appStateAdapter(appState).onForeground(onForeground);
    listener!('active');
    listener!('inactive');
    listener!('background');
    listener!('active');
    listener!('active');
    expect(onForeground).toHaveBeenCalledTimes(1);
    off();
    expect(remove).toHaveBeenCalled();
  });
});
