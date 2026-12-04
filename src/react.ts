import { createContext, createElement, useContext, useEffect, useMemo, useSyncExternalStore } from 'react';
import type { ReactElement, ReactNode } from 'react';
import type { FailedJob, HandlerMap, OfflineQueue, PendingJob } from './types.js';

const QueueContext = createContext<OfflineQueue<HandlerMap> | null>(null);

export interface OfflineQueueProviderProps<H extends HandlerMap> {
  /** Create the queue once, at module scope, not inside a component. */
  queue: OfflineQueue<H>;
  /** Call `queue.start()` on mount. Default true. */
  autoStart?: boolean;
  children?: ReactNode;
}

/**
 * Makes a queue available to `useOfflineQueue`. It starts the queue but does
 * not stop it on unmount: the queue should live as long as the app.
 */
export function OfflineQueueProvider<H extends HandlerMap>({
  queue,
  autoStart = true,
  children,
}: OfflineQueueProviderProps<H>): ReactElement {
  const value = queue as unknown as OfflineQueue<HandlerMap>;
  useEffect(() => {
    if (!autoStart) return;
    // Load errors are also emitted as an "error" event; listen there to report them.
    value.start().catch(() => undefined);
  }, [value, autoStart]);
  return createElement(QueueContext.Provider, { value }, children);
}

export interface UseOfflineQueueResult<H extends HandlerMap> {
  enqueue: OfflineQueue<H>['enqueue'];
  retry: OfflineQueue<H>['retry'];
  discard: OfflineQueue<H>['discard'];
  cancel: OfflineQueue<H>['cancel'];
  flush: OfflineQueue<H>['flush'];
  pending: readonly PendingJob[];
  failed: readonly FailedJob[];
  isOnline: boolean;
  isFlushing: boolean;
  isStarted: boolean;
}

/**
 * Reads queue state with useSyncExternalStore, so every component sees the
 * same snapshot. Pass your handler map type for a typed `enqueue`:
 * `useOfflineQueue<typeof handlers>()`.
 */
export function useOfflineQueue<H extends HandlerMap = HandlerMap>(): UseOfflineQueueResult<H> {
  const ctx = useContext(QueueContext);
  if (!ctx) throw new Error('useOfflineQueue must be used inside <OfflineQueueProvider>');
  const queue = ctx as unknown as OfflineQueue<H>;
  const snapshot = useSyncExternalStore(queue.subscribe, queue.getSnapshot, queue.getSnapshot);
  return useMemo(
    () => ({
      enqueue: queue.enqueue,
      retry: queue.retry,
      discard: queue.discard,
      cancel: queue.cancel,
      flush: queue.flush,
      pending: snapshot.pending,
      failed: snapshot.failed,
      isOnline: snapshot.isOnline,
      isFlushing: snapshot.isFlushing,
      isStarted: snapshot.isStarted,
    }),
    [queue, snapshot],
  );
}
