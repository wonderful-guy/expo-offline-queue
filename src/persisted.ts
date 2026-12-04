import type { FailureReason, Job, JobStatus, PersistedJobs, StorageAdapter } from './types.js';

/** Layout of the stored JSON. Bumped only if this library changes its own format. */
export const FORMAT = 1;

export interface Envelope {
  format: typeof FORMAT;
  /** The app's payload version (QueueOptions.version). */
  version: number;
  jobs: Job[];
  failed: Job[];
}

export function serializeEnvelope(version: number, state: PersistedJobs): string {
  const envelope: Envelope = { format: FORMAT, version, jobs: state.jobs, failed: state.failed };
  return JSON.stringify(envelope);
}

const STATUSES: readonly JobStatus[] = ['pending', 'running', 'failed'];
const REASONS: readonly FailureReason[] = ['not-retryable', 'max-attempts', 'no-handler'];

const isObject = (v: unknown): v is Record<string, unknown> =>
  typeof v === 'object' && v !== null && !Array.isArray(v);
const isFiniteNumber = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v);
const isStringOrNull = (v: unknown): v is string | null => v === null || typeof v === 'string';
const isNumberOrNull = (v: unknown): v is number | null => v === null || isFiniteNumber(v);

function isJobError(v: unknown): boolean {
  return v === null || (isObject(v) && typeof v.name === 'string' && typeof v.message === 'string');
}

export function isJob(v: unknown): v is Job {
  return (
    isObject(v) &&
    typeof v.id === 'string' &&
    v.id.length > 0 &&
    typeof v.type === 'string' &&
    'payload' in v &&
    typeof v.idempotencyKey === 'string' &&
    v.idempotencyKey.length > 0 &&
    isStringOrNull(v.groupKey) &&
    isStringOrNull(v.dedupeKey) &&
    isFiniteNumber(v.seq) &&
    isFiniteNumber(v.createdAt) &&
    STATUSES.includes(v.status as JobStatus) &&
    isFiniteNumber(v.attempts) &&
    v.attempts >= 0 &&
    isFiniteNumber(v.nextAttemptAt) &&
    isJobError(v.lastError) &&
    isNumberOrNull(v.failedAt) &&
    (v.failureReason === null || REASONS.includes(v.failureReason as FailureReason))
  );
}

function checkJobs(state: unknown): string | null {
  if (!isObject(state) || !Array.isArray(state.jobs) || !Array.isArray(state.failed)) {
    return 'jobs and failed must be arrays';
  }
  const bad = [...state.jobs, ...state.failed].findIndex((j) => !isJob(j));
  if (bad !== -1) return `job at index ${bad} is malformed`;
  return null;
}

export type LoadResult =
  | { kind: 'empty' }
  | { kind: 'ok'; state: PersistedJobs }
  | { kind: 'corrupt'; raw: string; reason: string };

/**
 * Reads, validates and migrates stored state. Never throws for bad data; it
 * returns `corrupt` so the caller can quarantine it. Storage errors (the read
 * itself failing) do throw, because guessing would risk losing jobs.
 */
export async function readState(
  storage: StorageAdapter,
  key: string,
  version: number,
  migrate: ((state: PersistedJobs, fromVersion: number) => PersistedJobs | Promise<PersistedJobs>) | undefined,
): Promise<LoadResult> {
  const raw = await storage.getItem(key);
  if (raw === null) return { kind: 'empty' };

  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return { kind: 'corrupt', raw, reason: 'invalid JSON' };
  }
  if (!isObject(parsed) || parsed.format !== FORMAT || !isFiniteNumber(parsed.version)) {
    return { kind: 'corrupt', raw, reason: 'unknown format' };
  }
  const shapeError = checkJobs(parsed);
  if (shapeError) return { kind: 'corrupt', raw, reason: shapeError };

  let state: PersistedJobs = { jobs: parsed.jobs as Job[], failed: parsed.failed as Job[] };
  const from = parsed.version;
  if (from === version) return { kind: 'ok', state };
  if (from > version) {
    return { kind: 'corrupt', raw, reason: `stored version ${from} is newer than ${version}` };
  }
  if (!migrate) {
    return { kind: 'corrupt', raw, reason: `stored version ${from} needs a migrate function to reach ${version}` };
  }
  try {
    state = await migrate(state, from);
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    return { kind: 'corrupt', raw, reason: `migration from version ${from} failed: ${message}` };
  }
  const migratedError = checkJobs(state);
  if (migratedError) return { kind: 'corrupt', raw, reason: `migration output invalid: ${migratedError}` };
  return { kind: 'ok', state: { jobs: state.jobs, failed: state.failed } };
}
