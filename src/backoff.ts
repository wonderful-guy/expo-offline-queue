import type { BackoffOptions } from './types.js';

export const DEFAULT_BACKOFF: BackoffOptions = {
  baseMs: 1000,
  maxMs: 5 * 60_000,
  factor: 2,
  jitter: 0.5,
};

/**
 * Delay before the next attempt, after `attempt` attempts have failed.
 * The capped exponential delay is `min(maxMs, baseMs * factor^(attempt - 1))`.
 * Jitter keeps the top of that range and randomizes the rest, so a fleet of
 * phones coming back online at once does not hit the server in lockstep.
 */
export function computeBackoff(
  attempt: number,
  options: BackoffOptions,
  random: () => number = Math.random,
): number {
  const exp = options.baseMs * Math.pow(options.factor, Math.max(0, attempt - 1));
  const capped = Math.min(options.maxMs, exp);
  const jitter = Math.min(1, Math.max(0, options.jitter));
  return Math.round(capped * (1 - jitter + jitter * random()));
}
