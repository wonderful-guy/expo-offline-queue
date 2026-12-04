import { computeBackoff, DEFAULT_BACKOFF } from './backoff.js';
import { PermanentError, TimeoutError, toJobError } from './errors.js';
import { defaultIdGenerator } from './ids.js';
import { readState, serializeEnvelope } from './persisted.js';
import { createSerialWriter } from './storage.js';
import type {
  BackoffOptions,
  EnqueueOptions,
  FailedJob,
  FailureReason,
  HandlerMap,
  Job,
  JobContext,
  JobError,
  JobHandler,
  OfflineQueue,
  PayloadOf,
  PendingJob,
  QueueEventName,
  QueueEvents,
  QueueOptions,
  QueueSnapshot,
} from './types.js';

type Mutable<T> = { -readonly [K in keyof T]: T[K] };
type InternalJob = Mutable<Job>;

const DEFAULT_STORAGE_KEY = 'expo-offline-queue';

const copy = <J extends Job>(job: InternalJob): J => ({ ...job }) as J;

const hasOwn = (obj: object, key: string): boolean => Object.prototype.hasOwnProperty.call(obj, key);

// Android warns about timers longer than a minute, so long waits are split into
// one-minute hops. Each hop just re-checks what is due.
const MAX_TIMER_MS = 60_000;

function positiveInt(name: string, value: number): number {
  if (!Number.isInteger(value) || value < 1) throw new RangeError(`${name} must be a positive integer, got ${value}`);
  return value;
}

/**
 * Creates a persistent job queue. Framework free: it only needs a storage
 * adapter and handlers, so it runs the same in React Native, Node and tests.
 */
export function createQueue<H extends HandlerMap>(options: QueueOptions<H>): OfflineQueue<H> {
  const {
    storage,
    handlers,
    network,
    appState,
    isRetryable = () => true,
    timeoutMs,
    storageKey = DEFAULT_STORAGE_KEY,
    version = 1,
    migrate,
    now = () => Date.now(),
    random = Math.random,
  } = options;
  const backoff: BackoffOptions = { ...DEFAULT_BACKOFF, ...options.backoff };
  const maxAttempts = positiveInt('maxAttempts', options.maxAttempts ?? 8);
  const concurrency = positiveInt('concurrency', options.concurrency ?? 1);
  const generateId = options.generateId ?? defaultIdGenerator(random);

  // In-memory state is the source of truth once loaded. Storage is a mirror
  // written through a serial writer.
  let jobs: InternalJob[] = [];
  let failed: InternalJob[] = [];
  let nextSeq = 1;

  let loading: Promise<void> | null = null;
  let starting: Promise<void> | null = null;
  let active = false;
  let online = true;
  let generation = 0;
  let timer: ReturnType<typeof setTimeout> | null = null;
  let unsubscribers: Array<() => void> = [];
  const running = new Map<string, AbortController>();

  const eventListeners = new Map<QueueEventName, Set<(payload: never) => void>>();
  const storeListeners = new Set<() => void>();
  let snapshot: QueueSnapshot = buildSnapshot();

  // Jobs whose enqueue is waiting for its first write. If that write fails they
  // are removed from memory, so "enqueue rejected" always means "not queued".
  const unconfirmed = new Set<InternalJob>();

  const writer = createSerialWriter(storage, storageKey, () => {
    const included = [...unconfirmed];
    return {
      value: serializeEnvelope(version, { jobs, failed }),
      onSuccess: () => {
        for (const job of included) unconfirmed.delete(job);
      },
      onFailure: () => {
        if (included.length === 0) return;
        for (const job of included) unconfirmed.delete(job);
        jobs = jobs.filter((j) => !included.includes(j));
        changed();
      },
    };
  });

  function emit<E extends QueueEventName>(event: E, payload: QueueEvents[E]): void {
    const set = eventListeners.get(event);
    if (!set) return;
    for (const listener of [...set]) {
      try {
        (listener as (p: QueueEvents[E]) => void)(payload);
      } catch (error) {
        // A broken listener must not stop the queue. Rethrow outside our call stack
        // so it still reaches the app's global error handler.
        queueMicrotask(() => {
          throw error;
        });
      }
    }
  }

  function buildSnapshot(): QueueSnapshot {
    return Object.freeze({
      pending: Object.freeze(jobs.map((j) => copy<PendingJob>(j))),
      failed: Object.freeze(failed.map((j) => copy<FailedJob>(j))),
      isOnline: online,
      isFlushing: running.size > 0,
      isStarted: active,
    });
  }

  function changed(): void {
    snapshot = buildSnapshot();
    for (const listener of [...storeListeners]) listener();
  }

  function persist(): Promise<void> {
    return writer.write();
  }

  function persistQuietly(): void {
    persist().catch((error: unknown) => emit('error', { error, during: 'persist' }));
  }

  function moveToFailed(job: InternalJob, reason: FailureReason, error: JobError): void {
    jobs = jobs.filter((j) => j !== job);
    job.status = 'failed';
    job.lastError = error;
    job.failedAt = now();
    job.failureReason = reason;
    failed.push(job);
  }

  async function doLoad(): Promise<void> {
    const result = await readState(storage, storageKey, version, migrate);
    let loadedJobs: InternalJob[] = [];
    let loadedFailed: InternalJob[] = [];
    if (result.kind === 'corrupt') {
      const quarantineKey = `${storageKey}:quarantine:${now()}`;
      await storage.setItem(quarantineKey, result.raw);
      await storage.setItem(storageKey, serializeEnvelope(version, { jobs: [], failed: [] }));
      emit('quarantined', { storageKey, quarantineKey, reason: result.reason });
    } else if (result.kind === 'ok') {
      loadedJobs = result.state.jobs.map((j) => ({ ...j }));
      loadedFailed = result.state.failed.map((j) => ({ ...j }));
    }

    jobs = loadedJobs.filter((j) => j.status !== 'failed').sort((a, b) => a.seq - b.seq);
    failed = [...loadedFailed, ...loadedJobs.filter((j) => j.status === 'failed')];
    nextSeq = Math.max(0, ...jobs.map((j) => j.seq), ...failed.map((j) => j.seq)) + 1;

    const t = now();
    for (const job of [...jobs]) {
      if (!hasOwn(handlers, job.type)) {
        moveToFailed(job, 'no-handler', { name: 'Error', message: `No handler registered for job type "${job.type}"` });
        continue;
      }
      if (job.status === 'running') {
        // The app died mid-attempt. The server may or may not have applied it,
        // which is exactly what the idempotency key is for: run it again with the same key.
        job.status = 'pending';
        job.nextAttemptAt = t;
        if (job.attempts >= maxAttempts) {
          moveToFailed(job, 'max-attempts', {
            name: 'Interrupted',
            message: 'The app stopped while the last attempt was running',
          });
        }
      }
    }
    changed();
  }

  function load(): Promise<void> {
    if (!loading) {
      loading = doLoad().catch((error: unknown) => {
        loading = null;
        emit('error', { error, during: 'load' });
        throw error;
      });
    }
    return loading;
  }

  function clearTimer(): void {
    if (timer !== null) {
      clearTimeout(timer);
      timer = null;
    }
  }

  /** Starts every job that is due and allowed to run, then sets one timer for the next due job. */
  function pump(): void {
    clearTimer();
    if (!active || !online) return;
    const t = now();
    // A permanently failed job keeps blocking its group until it is retried or discarded.
    const blocked = new Set<string>();
    for (const job of failed) if (job.groupKey !== null) blocked.add(job.groupKey);
    let wakeAt = Infinity;
    for (const job of jobs) {
      if (job.groupKey !== null) {
        if (blocked.has(job.groupKey)) continue;
        blocked.add(job.groupKey); // only the head of each group may run
      }
      if (job.status === 'running') continue;
      if (unconfirmed.has(job)) continue; // never run a job before it is on disk
      if (job.nextAttemptAt > t) {
        wakeAt = Math.min(wakeAt, job.nextAttemptAt);
        continue;
      }
      if (running.size >= concurrency) break;
      void runJob(job);
    }
    if (wakeAt !== Infinity) timer = setTimeout(pump, Math.min(MAX_TIMER_MS, Math.max(0, wakeAt - t)));
  }

  function finish(): void {
    changed();
    if (jobs.length === 0 && running.size === 0) emit('drained', {});
    pump();
  }

  async function runJob(job: InternalJob): Promise<void> {
    const gen = generation;
    const controller = new AbortController();
    running.set(job.id, controller);
    job.status = 'running';
    job.attempts += 1;
    const attempt = job.attempts;
    changed();

    // Record the attempt before calling the handler, so a crash loop still
    // counts toward maxAttempts. The idempotency key is already on disk.
    try {
      await persist();
    } catch (error) {
      emit('error', { error, during: 'persist' });
    }
    if (gen !== generation) return;
    if (controller.signal.aborted || !jobs.includes(job)) {
      // Cancelled while the write was in flight.
      running.delete(job.id);
      changed();
      pump();
      return;
    }

    emit('started', { job: copy<PendingJob>(job), attempt });
    const handler = handlers[job.type] as JobHandler<unknown>;
    const ctx: JobContext = {
      idempotencyKey: job.idempotencyKey,
      attempt,
      signal: controller.signal,
      jobId: job.id,
    };

    let failure: { error: unknown } | null = null;
    let timeout: ReturnType<typeof setTimeout> | undefined;
    try {
      const work = Promise.resolve().then(() => handler(job.payload, ctx));
      if (timeoutMs === undefined) {
        await work;
      } else {
        await Promise.race([
          work,
          new Promise<never>((_, reject) => {
            timeout = setTimeout(() => {
              const error = new TimeoutError(`Attempt timed out after ${timeoutMs}ms`);
              controller.abort(error);
              reject(error);
            }, timeoutMs);
          }),
        ]);
      }
    } catch (error) {
      failure = { error };
    } finally {
      if (timeout !== undefined) clearTimeout(timeout);
    }

    // After stop() the outcome is not recorded. The job stays "running" in
    // storage and runs again, with the same key, on the next start.
    if (gen !== generation) return;
    running.delete(job.id);
    if (!jobs.includes(job)) {
      // cancel() already removed it and persisted that.
      changed();
      pump();
      return;
    }

    if (!failure) {
      jobs = jobs.filter((j) => j !== job);
      persistQuietly();
      emit('succeeded', { job: copy<PendingJob>(job), attempt });
      finish();
      return;
    }

    const error = toJobError(failure.error);
    const permanent = failure.error instanceof PermanentError || !isRetryable(failure.error, copy(job));
    if (permanent || attempt >= maxAttempts) {
      moveToFailed(job, permanent ? 'not-retryable' : 'max-attempts', error);
      persistQuietly();
      emit('failed', { job: copy<FailedJob>(job), error });
      finish();
      return;
    }

    const delayMs = computeBackoff(attempt, backoff, random);
    job.status = 'pending';
    job.lastError = error;
    job.nextAttemptAt = now() + delayMs;
    persistQuietly();
    emit('retryScheduled', { job: copy<PendingJob>(job), attempt, delayMs, error });
    finish();
  }

  function flush(): void {
    const t = now();
    for (const job of jobs) if (job.status === 'pending' && job.nextAttemptAt > t) job.nextAttemptAt = t;
    pump();
  }

  function setOnline(value: boolean): void {
    if (value === online) return;
    online = value;
    changed();
    if (online) flush();
    else clearTimer();
  }

  async function startOnce(): Promise<void> {
    await load();
    let sawEvent = false;
    if (network) {
      unsubscribers.push(
        network.subscribe((value) => {
          sawEvent = true;
          setOnline(value);
        }),
      );
    }
    if (appState) unsubscribers.push(appState.onForeground(flush));
    if (network) {
      let initial = true;
      try {
        initial = await network.isOnline();
      } catch {
        // Unknown connectivity: assume online and let failures back off.
      }
      if (!sawEvent) online = initial;
    }
    active = true;
    changed();
    pump();
  }

  const queue: OfflineQueue<H> = {
    start() {
      if (!starting) {
        starting = startOnce().catch((error: unknown) => {
          starting = null;
          throw error;
        });
      }
      return starting;
    },

    async stop() {
      generation += 1;
      active = false;
      starting = null;
      loading = null;
      clearTimer();
      for (const unsubscribe of unsubscribers) unsubscribe();
      unsubscribers = [];
      for (const controller of running.values()) controller.abort(new Error('Queue stopped'));
      running.clear();
      changed();
      await writer.idle();
    },

    async enqueue<T extends keyof H & string>(
      type: T,
      payload: PayloadOf<H, T>,
      opts: EnqueueOptions = {},
    ): Promise<Job<PayloadOf<H, T>>> {
      if (!hasOwn(handlers, type)) throw new Error(`No handler registered for job type "${type}"`);
      // Round-trip through JSON so the handler sees the same value before and after a restart.
      const json = JSON.stringify(payload);
      if (json === undefined) throw new TypeError('Job payload must be JSON-serializable');
      await load();

      if (opts.dedupeKey !== undefined) {
        const existing = [...jobs, ...failed].find((j) => j.dedupeKey === opts.dedupeKey);
        if (existing) return copy<Job<PayloadOf<H, T>>>(existing);
      }

      const t = now();
      const job: InternalJob = {
        id: generateId(),
        type,
        payload: JSON.parse(json) as unknown,
        idempotencyKey: opts.idempotencyKey ?? generateId(),
        groupKey: opts.groupKey ?? null,
        dedupeKey: opts.dedupeKey ?? null,
        seq: nextSeq++,
        createdAt: t,
        status: 'pending',
        attempts: 0,
        nextAttemptAt: t,
        lastError: null,
        failedAt: null,
        failureReason: null,
      };
      jobs.push(job);
      unconfirmed.add(job);
      changed();
      // If the write fails, the writer has already taken the job back out of
      // memory. Not on disk means not queued; the caller decides what to tell the user.
      await persist();
      emit('enqueued', { job: copy<PendingJob>(job) });
      pump();
      return copy<Job<PayloadOf<H, T>>>(job);
    },

    async retry(id) {
      await load();
      const job = failed.find((j) => j.id === id);
      if (!job) return false;
      failed = failed.filter((j) => j !== job);
      job.status = 'pending';
      job.attempts = 0;
      job.nextAttemptAt = now();
      job.failedAt = null;
      job.failureReason = null;
      // Back into its original place, so it runs before later jobs in its group.
      const index = jobs.findIndex((j) => j.seq > job.seq);
      if (index === -1) jobs.push(job);
      else jobs.splice(index, 0, job);
      changed();
      await persist();
      pump();
      return true;
    },

    async discard(id) {
      await load();
      const job = failed.find((j) => j.id === id);
      if (!job) return false;
      failed = failed.filter((j) => j !== job);
      changed();
      await persist();
      pump();
      return true;
    },

    async cancel(id) {
      await load();
      const job = jobs.find((j) => j.id === id);
      if (!job) return false;
      jobs = jobs.filter((j) => j !== job);
      const controller = running.get(id);
      if (controller) {
        controller.abort(new Error('Job cancelled'));
        running.delete(id);
      }
      changed();
      await persist();
      if (jobs.length === 0 && running.size === 0) emit('drained', {});
      pump();
      return true;
    },

    flush,

    on(event, listener) {
      let set = eventListeners.get(event);
      if (!set) {
        set = new Set();
        eventListeners.set(event, set);
      }
      const entry = listener as (payload: never) => void;
      set.add(entry);
      return () => {
        set.delete(entry);
      };
    },

    subscribe(listener) {
      storeListeners.add(listener);
      return () => {
        storeListeners.delete(listener);
      };
    },

    getSnapshot() {
      return snapshot;
    },
  };

  return queue;
}
