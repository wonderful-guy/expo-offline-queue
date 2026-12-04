/**
 * String key/value storage. Matches the shape of AsyncStorage and the sync
 * `getItem`/`setItem` API of expo-secure-store. Methods may be sync or async.
 */
export interface StorageAdapter {
  getItem(key: string): Promise<string | null> | string | null;
  setItem(key: string, value: string): Promise<void> | void;
  removeItem(key: string): Promise<void> | void;
}

/** Tells the queue whether the device can reach the network. */
export interface NetworkAdapter {
  isOnline(): Promise<boolean>;
  /** Called with the new value when connectivity changes. Returns an unsubscribe function. */
  subscribe(listener: (online: boolean) => void): () => void;
}

/** Tells the queue when the app comes back to the foreground. */
export interface AppStateAdapter {
  /** Returns an unsubscribe function. */
  onForeground(listener: () => void): () => void;
}

export interface BackoffOptions {
  /** Delay after the first failed attempt. Default 1000. */
  baseMs: number;
  /** Upper bound for a single delay. Default 300000 (5 minutes). */
  maxMs: number;
  /** Growth per attempt. Default 2. */
  factor: number;
  /**
   * Share of the delay that is randomized, from 0 to 1. 0 means no jitter,
   * 1 means "full jitter" (anywhere between 0 and the delay). Default 0.5.
   */
  jitter: number;
}

export interface JobError {
  name: string;
  message: string;
}

export type JobStatus = 'pending' | 'running' | 'failed';

export type FailureReason = 'not-retryable' | 'max-attempts' | 'no-handler';

export interface Job<P = unknown> {
  readonly id: string;
  readonly type: string;
  readonly payload: P;
  /** Created once at enqueue time and sent on every attempt, across restarts. */
  readonly idempotencyKey: string;
  readonly groupKey: string | null;
  readonly dedupeKey: string | null;
  /** Monotonic insertion order. Used to keep FIFO order inside a group. */
  readonly seq: number;
  readonly createdAt: number;
  readonly status: JobStatus;
  /** Attempts started so far. Counted before the handler runs, so a crash still counts. */
  readonly attempts: number;
  /** Epoch ms. The job will not start before this time. */
  readonly nextAttemptAt: number;
  readonly lastError: JobError | null;
  readonly failedAt: number | null;
  readonly failureReason: FailureReason | null;
}

export type PendingJob<P = unknown> = Job<P> & { readonly status: 'pending' | 'running' };

export type FailedJob<P = unknown> = Job<P> & {
  readonly status: 'failed';
  readonly lastError: JobError;
  readonly failedAt: number;
  readonly failureReason: FailureReason;
};

export interface JobContext {
  /** Send this to your server (for example as the `Idempotency-Key` header). */
  idempotencyKey: string;
  /** 1 on the first try. */
  attempt: number;
  /** Aborted when the job is cancelled, times out, or the queue stops. */
  signal: AbortSignal;
  jobId: string;
}

export type JobHandler<P> = (payload: P, ctx: JobContext) => Promise<unknown>;

/** Map of job type to handler. `never` lets handlers declare any payload type. */
export type HandlerMap = Record<string, JobHandler<never>>;

export type PayloadOf<H extends HandlerMap, T extends keyof H> = H[T] extends (
  payload: infer P,
  ctx: JobContext,
) => Promise<unknown>
  ? P
  : never;

export interface EnqueueOptions {
  /** Jobs with the same group run one at a time, in enqueue order. */
  groupKey?: string;
  /** If a job with this key is still in the queue (pending, running or failed), enqueue returns it instead. */
  dedupeKey?: string;
  /** Use your own key (for example one your server issued). Generated if omitted. */
  idempotencyKey?: string;
}

/** What `migrate` receives and returns. */
export interface PersistedJobs {
  jobs: Job[];
  failed: Job[];
}

export interface QueueOptions<H extends HandlerMap> {
  storage: StorageAdapter;
  handlers: H;
  network?: NetworkAdapter;
  appState?: AppStateAdapter;
  backoff?: Partial<BackoffOptions>;
  /** Total attempts before a job moves to the failed list. Default 8. */
  maxAttempts?: number;
  /** Return false to fail the job right away. Errors that are `PermanentError` are never retried. */
  isRetryable?: (error: unknown, job: Job) => boolean;
  /** How many jobs may run at once (from different groups). Default 1. */
  concurrency?: number;
  /** Abort an attempt that takes longer than this and treat it as a retryable failure. Off by default. */
  timeoutMs?: number;
  /** Storage key for the queue state. Default "expo-offline-queue". */
  storageKey?: string;
  /** Version of your payload shapes. Bump it and pass `migrate` when they change. Default 1. */
  version?: number;
  /** Upgrades stored jobs from an older `version`. If it throws, the stored state is quarantined. */
  migrate?: (state: PersistedJobs, fromVersion: number) => PersistedJobs | Promise<PersistedJobs>;
  now?: () => number;
  /** Used for jitter. Default Math.random. */
  random?: () => number;
  /** Used for job ids and idempotency keys. Default crypto.randomUUID when available. */
  generateId?: () => string;
}

export interface QueueEvents {
  enqueued: { job: PendingJob };
  started: { job: PendingJob; attempt: number };
  succeeded: { job: PendingJob; attempt: number };
  retryScheduled: { job: PendingJob; attempt: number; delayMs: number; error: JobError };
  failed: { job: FailedJob; error: JobError };
  drained: Record<string, never>;
  /** Stored state could not be read and was moved aside instead of crashing the app. */
  quarantined: { storageKey: string; quarantineKey: string; reason: string };
  /** A storage write or a load failed. The queue keeps its in-memory state. */
  error: { error: unknown; during: 'load' | 'persist' };
}

export type QueueEventName = keyof QueueEvents;

export interface QueueSnapshot {
  /** Jobs still to be done, in order. Includes the ones running now. */
  pending: readonly PendingJob[];
  failed: readonly FailedJob[];
  isOnline: boolean;
  /** True while at least one job is running. */
  isFlushing: boolean;
  isStarted: boolean;
}

export interface OfflineQueue<H extends HandlerMap = HandlerMap> {
  /** Loads persisted jobs, subscribes to the adapters and starts processing. Safe to call twice. */
  start(): Promise<void>;
  /** Stops processing and aborts running attempts. Their outcome is not recorded, so they run again (same key) on the next start. */
  stop(): Promise<void>;
  /** Resolves once the job is written to storage. */
  enqueue<T extends keyof H & string>(
    type: T,
    payload: PayloadOf<H, T>,
    options?: EnqueueOptions,
  ): Promise<Job<PayloadOf<H, T>>>;
  /** Moves a failed job back to the queue with the same idempotency key and a fresh attempt budget. */
  retry(id: string): Promise<boolean>;
  /** Removes a failed job for good. */
  discard(id: string): Promise<boolean>;
  /** Removes a pending or running job. A request already sent cannot be taken back. */
  cancel(id: string): Promise<boolean>;
  /** Runs every waiting job now, ignoring the backoff delay. Called on reconnect and on foreground. */
  flush(): void;
  on<E extends QueueEventName>(event: E, listener: (payload: QueueEvents[E]) => void): () => void;
  /** For useSyncExternalStore. */
  subscribe(listener: () => void): () => void;
  getSnapshot(): QueueSnapshot;
}
