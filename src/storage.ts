import type { StorageAdapter } from './types.js';

export interface MemoryStorage extends StorageAdapter {
  /** Copy of everything stored, for tests and debugging. */
  dump(): Record<string, string>;
}

/** In-memory storage. Useful for tests and for web previews. Nothing survives a reload. */
export function memoryStorage(initial: Record<string, string> = {}): MemoryStorage {
  const data = new Map<string, string>(Object.entries(initial));
  return {
    async getItem(key) {
      return data.get(key) ?? null;
    },
    async setItem(key, value) {
      data.set(key, value);
    },
    async removeItem(key) {
      data.delete(key);
    },
    dump() {
      return Object.fromEntries(data);
    },
  };
}

/** The subset of @react-native-async-storage/async-storage this library uses. */
export interface AsyncStorageLike {
  getItem(key: string): Promise<string | null>;
  setItem(key: string, value: string): Promise<void>;
  removeItem(key: string): Promise<void>;
}

/**
 * Wraps the AsyncStorage module you pass in. The package is not a dependency
 * of this library, so you control its version.
 *
 *   import AsyncStorage from '@react-native-async-storage/async-storage';
 *   const storage = asyncStorageAdapter(AsyncStorage);
 */
export function asyncStorageAdapter(asyncStorage: AsyncStorageLike): StorageAdapter {
  return {
    getItem: (key) => asyncStorage.getItem(key),
    setItem: (key, value) => asyncStorage.setItem(key, value),
    removeItem: (key) => asyncStorage.removeItem(key),
  };
}

/** What the serial writer stores, plus hooks that run right after the write settles. */
export interface PreparedWrite {
  value: string;
  onSuccess?: () => void;
  onFailure?: () => void;
}

/**
 * Serializes writes to one key. Each write calls `prepare()` at the moment it
 * starts, so it always stores the latest in-memory state, and writes never
 * overlap, so a slow early write cannot land after (and overwrite) a later one.
 * Calls made while a write is waiting to start share that write.
 *
 * The hooks run before the next write is prepared, so the caller can roll back
 * memory for a failed write without racing the write that comes after it.
 */
export function createSerialWriter(
  storage: StorageAdapter,
  key: string,
  prepare: () => PreparedWrite,
): { write(): Promise<void>; idle(): Promise<void> } {
  let tail: Promise<void> = Promise.resolve();
  let waiting: Promise<void> | null = null;

  const run = async (): Promise<void> => {
    waiting = null;
    const prepared = prepare();
    try {
      await storage.setItem(key, prepared.value);
    } catch (error) {
      prepared.onFailure?.();
      throw error;
    }
    prepared.onSuccess?.();
  };

  return {
    write() {
      if (waiting) return waiting;
      const next = tail.then(run);
      waiting = next;
      tail = next.catch(() => undefined);
      return next;
    },
    idle() {
      return tail;
    },
  };
}
