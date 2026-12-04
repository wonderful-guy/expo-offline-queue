import type { JobError } from './types.js';

/** Throw this from a handler when retrying cannot help (for example a 4xx validation error). */
export class PermanentError extends Error {
  override name = 'PermanentError';
}

/** Thrown into a running attempt when `timeoutMs` passes. Retryable. */
export class TimeoutError extends Error {
  override name = 'TimeoutError';
}

export function toJobError(error: unknown): JobError {
  if (error instanceof Error) return { name: error.name, message: error.message };
  if (typeof error === 'string') return { name: 'Error', message: error };
  try {
    return { name: 'Error', message: JSON.stringify(error) ?? String(error) };
  } catch {
    return { name: 'Error', message: String(error) };
  }
}
