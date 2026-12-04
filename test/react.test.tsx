import { act, cleanup, render, renderHook, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import type { ReactNode } from 'react';
import { PermanentError } from '../src/index.js';
import type { JobContext, OfflineQueue } from '../src/index.js';
import { OfflineQueueProvider, useOfflineQueue } from '../src/react.js';
import { deferred, fakeNetwork, makeQueue, settle } from './helpers.js';
import type { TipPayload } from './helpers.js';

type Handlers = { tip: (tip: TipPayload, ctx: JobContext) => Promise<void> };
const tip: TipPayload = { amountCents: 500, workerId: 'w1' };

beforeEach(() => {
  vi.useFakeTimers();
});
afterEach(() => {
  cleanup();
  vi.useRealTimers();
});

function wrapper(queue: OfflineQueue<Handlers>) {
  return ({ children }: { children: ReactNode }) => (
    <OfflineQueueProvider queue={queue}>{children}</OfflineQueueProvider>
  );
}

describe('useOfflineQueue', () => {
  test('throws a clear error outside the provider', () => {
    vi.spyOn(console, 'error').mockImplementation(() => {});
    expect(() => renderHook(() => useOfflineQueue())).toThrow(/inside <OfflineQueueProvider>/);
  });

  test('the provider starts the queue; enqueue shows the job as pending until it succeeds', async () => {
    const gate = deferred();
    const queue = makeQueue<Handlers>({ handlers: { tip: () => gate.promise } });
    const { result } = renderHook(() => useOfflineQueue<Handlers>(), { wrapper: wrapper(queue) });
    await act(() => settle());
    expect(result.current.isStarted).toBe(true);

    await act(async () => {
      await result.current.enqueue('tip', tip);
      await settle();
    });
    expect(result.current.pending).toHaveLength(1);
    expect(result.current.pending[0]).toMatchObject({ type: 'tip', status: 'running', payload: tip });
    expect(result.current.isFlushing).toBe(true);

    await act(async () => {
      gate.resolve();
      await settle();
    });
    expect(result.current.pending).toHaveLength(0);
    expect(result.current.isFlushing).toBe(false);
  });

  test('failed jobs appear in the hook and can be retried or discarded', async () => {
    let reject = true;
    const queue = makeQueue<Handlers>({
      handlers: {
        tip: async () => {
          if (reject) throw new PermanentError('declined');
        },
      },
    });
    const { result } = renderHook(() => useOfflineQueue<Handlers>(), { wrapper: wrapper(queue) });
    await act(async () => {
      await result.current.enqueue('tip', tip);
      await result.current.enqueue('tip', { ...tip, workerId: 'w2' });
      await settle();
    });
    expect(result.current.failed.map((j) => j.lastError.message)).toEqual(['declined', 'declined']);

    reject = false;
    const [first, second] = result.current.failed;
    await act(async () => {
      await result.current.retry(first!.id);
      await result.current.discard(second!.id);
      await settle();
    });
    expect(result.current.failed).toHaveLength(0);
    expect(result.current.pending).toHaveLength(0);
  });

  test('isOnline follows the network adapter', async () => {
    const network = fakeNetwork(false);
    const queue = makeQueue<Handlers>({ handlers: { tip: async () => {} }, network });
    const { result } = renderHook(() => useOfflineQueue<Handlers>(), { wrapper: wrapper(queue) });
    await act(() => settle());
    expect(result.current.isOnline).toBe(false);
    act(() => network.set(true));
    expect(result.current.isOnline).toBe(true);
  });

  test('components re-render from the same snapshot and keep a stable result when nothing changed', async () => {
    const queue = makeQueue<Handlers>({ handlers: { tip: async () => {} }, network: fakeNetwork(false) });
    function Count() {
      const { pending } = useOfflineQueue<Handlers>();
      return <span data-testid="count">{pending.length}</span>;
    }
    render(
      <OfflineQueueProvider queue={queue}>
        <Count />
        <Count />
      </OfflineQueueProvider>,
    );
    await act(async () => {
      await queue.enqueue('tip', tip);
      await queue.enqueue('tip', tip);
    });
    expect(screen.getAllByTestId('count').map((n) => n.textContent)).toEqual(['2', '2']);

    const { result, rerender } = renderHook(() => useOfflineQueue<Handlers>(), { wrapper: wrapper(queue) });
    const before = result.current;
    rerender();
    expect(result.current).toBe(before);
  });

  test('autoStart={false} leaves starting to the app', async () => {
    const queue = makeQueue<Handlers>({ handlers: { tip: async () => {} } });
    const start = vi.spyOn(queue, 'start');
    render(<OfflineQueueProvider queue={queue} autoStart={false} />);
    await act(() => settle());
    expect(start).not.toHaveBeenCalled();
  });
});
